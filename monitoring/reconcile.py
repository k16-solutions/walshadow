import argparse
import asyncio
import fcntl
import json
import logging
import math
import re
import subprocess
import tempfile
import tomllib
from dataclasses import dataclass
from pathlib import Path
from time import monotonic, time

from prometheus_client import CollectorRegistry, start_http_server
from prometheus_client.core import GaugeMetricFamily

logger = logging.getLogger(__name__)

LAST_SUCCESS = "walshadow_reconcile_last_success_timestamp"
LAST_MISMATCH = "walshadow_reconcile_last_mismatch_timestamp"
METRICS = {
    "walshadow_reconcile_mismatched_rows": "Rows with confirmed differences after settlement.",
    LAST_SUCCESS: "Unix time of the last settled comparison.",
    LAST_MISMATCH: "Unix time of the last confirmed difference, or zero if none.",
    "walshadow_reconcile_duration_seconds": "Duration of the last settled comparison.",
}
LABELS = ("tenant", "schema", "table")
DEFAULTS = {"timeout_secs": 300, "settle_secs": 30}
LIMITS = {
    "interval_seconds": 86_400,
    "max_rows": 1_000_000,
    "max_mib": 256,
    "timeout_secs": 3600,
    "settle_secs": 1800,
}


@dataclass
class Job:
    labels: dict[str, str]
    interval: int
    command: list[str]
    timeout: int
    report: dict | None = None

    def refresh(self, lock):
        try:
            result = subprocess.run(
                self.command,
                check=False,
                pass_fds=(lock,),
                timeout=self.timeout,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
            )
            if result.returncode == 2:
                error = json.loads(result.stdout)
                if (
                    not isinstance(error, dict)
                    or error.keys() != {"status", "error"}
                    or error["status"] != "error"
                    or not re.fullmatch(r"[A-Za-z0-9 ,._()-]{1,160}", error["error"])
                ):
                    raise ValueError
                logger.warning(
                    "Reconciliation %s exited 2 (%s)", self.labels, error["error"]
                )
                return
            if result.returncode not in (0, 1):
                logger.warning(
                    "Reconciliation %s exited %d", self.labels, result.returncode
                )
                return
            output = json.loads(result.stdout)
            (report,) = output["tables"]
            mismatch = report["walshadow_reconcile_mismatched_rows"]
            report[LAST_MISMATCH] = (
                report[LAST_SUCCESS]
                if mismatch
                else (self.report or {}).get(LAST_MISMATCH, 0)
            )
            if (
                output["oracle"] is not False
                or output["status"] != ("equal", "mismatch")[result.returncode]
                or any(report[key] != value for key, value in self.labels.items())
                or any(
                    not math.isfinite(report[key]) or report[key] < 0 for key in METRICS
                )
                or report[LAST_SUCCESS] == 0
                or (mismatch > 0) != (result.returncode == 1)
                or (mismatch and report["passes"] != 2)
            ):
                raise ValueError
            self.report = report
        except (
            OSError,
            subprocess.TimeoutExpired,
            KeyError,
            TypeError,
            ValueError,
        ) as error:
            logger.warning(
                "Reconciliation %s failed (%s)", self.labels, type(error).__name__
            )

    async def poll(self, lock, workers):
        while True:
            async with workers:
                start = monotonic()
                await asyncio.to_thread(self.refresh, lock)
            await asyncio.sleep(self.interval - (monotonic() - start) % self.interval)


class Schedule:
    def __init__(self, config):
        self.cluster = config["cluster"]
        self.jobs = []
        if not isinstance(self.cluster, str) or not self.cluster.strip():
            raise ValueError
        sizes = {}
        if not isinstance(config["sizes"], dict):
            raise TypeError
        for size, overrides in config["sizes"].items():
            settings = DEFAULTS | overrides
            if (
                "interval_seconds" not in settings
                or any(
                    type(v) is not int or not 1 <= v <= LIMITS.get(k, 0)
                    for k, v in settings.items()
                )
                or settings["settle_secs"] >= settings["timeout_secs"]
            ):
                raise ValueError
            sizes[size] = settings
        seen = set()
        for reader in config["reader"]:
            tenant, schema = reader["tenant"], reader["schema"]
            if (
                not re.fullmatch(r"[a-z0-9_-]{1,63}", tenant)
                or not re.fullmatch(r"[a-zA-Z0-9_]{1,63}", schema)
                or not re.fullmatch(
                    r"[a-zA-Z0-9_]{1,255}", reader["snowflake_database"]
                )
                or not re.fullmatch(r"[a-zA-Z0-9_]{1,255}", reader["snowflake_schema"])
                or not Path(reader["config"]).is_absolute()
                or not isinstance(reader["tables"], dict)
                or not reader["tables"]
            ):
                raise ValueError
            for table, size in reader["tables"].items():
                key = tenant, schema, table
                if (
                    key in seen
                    or size not in sizes
                    or not re.fullmatch(r"[a-zA-Z0-9_]{1,63}", table)
                    or table.upper().startswith("_WS_")
                ):
                    raise ValueError
                seen.add(key)
                options = sizes[size].copy()
                interval = options.pop("interval_seconds")
                command = [
                    "walshadow-reconcile",
                    f"--config={reader['config']}",
                    f"--tenant={tenant}",
                    f"--table={schema}.{table}",
                    f"--snowflake-database={reader['snowflake_database']}",
                    f"--snowflake-schema={reader['snowflake_schema']}",
                ]
                command.extend(
                    f"--{option.replace('_', '-')}={value}"
                    for option, value in options.items()
                )
                self.jobs.append(
                    Job(
                        dict(zip(LABELS, key)),
                        interval,
                        command,
                        options["timeout_secs"] + 5,
                    )
                )
        if not self.jobs:
            raise ValueError

    def inventory(self, enabled, previous=None):
        starts = {}
        if previous is not None:
            (group,) = previous["groups"]
            if not group["name"].startswith("walshadow.reconcile."):
                raise ValueError
            for rule in group["rules"]:
                if rule["record"] == "walshadow:reconcile:enabled_timestamp":
                    if not re.fullmatch(r"vector\([0-9]+\)", rule["expr"]):
                        raise ValueError
                    starts[frozenset(rule["labels"].items())] = rule["expr"]
        rules = []
        for job in self.jobs:
            labels = {"cluster": self.cluster, **job.labels}
            start = starts.get(frozenset(labels.items()), f"vector({enabled})")
            for metric, value in (
                ("interval_seconds", f"vector({job.interval})"),
                ("enabled_timestamp", start),
            ):
                rules.append(
                    {
                        "record": "walshadow:reconcile:" + metric,
                        "expr": value,
                        "labels": labels,
                    }
                )
        return {
            "groups": [{"name": "walshadow.reconcile." + self.cluster, "rules": rules}]
        }

    def collect(self):
        reports = [job.report for job in self.jobs if job.report is not None]
        for name, description in METRICS.items():
            metric = GaugeMetricFamily(name, description, labels=LABELS)
            for report in reports:
                metric.add_metric([report[key] for key in LABELS], report[name])
            yield metric

    async def run(self, lock):
        workers = asyncio.Semaphore(2)
        await asyncio.gather(*(job.poll(lock, workers) for job in self.jobs))


def main():
    parser = argparse.ArgumentParser(
        description="Schedule read-only, settled table comparisons."
    )
    parser.add_argument("config", type=Path)
    actions = parser.add_subparsers(dest="action", required=True)
    inventory = actions.add_parser("inventory")
    inventory.add_argument(
        "rules", type=Path, help="Create or update the generated rule file"
    )
    run = actions.add_parser("run")
    run.add_argument("--listen", default="127.0.0.1")
    run.add_argument("--port", type=int, default=9492)
    args = parser.parse_args()
    with args.config.open("rb") as f:
        try:
            schedule = Schedule(tomllib.load(f))
        except (KeyError, TypeError, ValueError):
            parser.error("Invalid reconciliation schedule, see reconcile.toml")
        if args.action == "inventory":
            try:
                previous = (
                    json.loads(args.rules.read_text()) if args.rules.exists() else None
                )
                rules = schedule.inventory(int(time()), previous)
            except (KeyError, TypeError, ValueError, AttributeError):
                parser.error("Invalid existing reconciliation inventory")
            with tempfile.TemporaryDirectory(dir=args.rules.parent) as tmp:
                path = Path(tmp) / args.rules.name
                path.write_text(json.dumps(rules, indent=2) + "\n")
                path.replace(args.rules)
            return
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            parser.error("Reconciliation already running for this schedule")
        registry = CollectorRegistry()
        registry.register(schedule)
        start_http_server(args.port, addr=args.listen, registry=registry)
        asyncio.run(schedule.run(f.fileno()))


if __name__ == "__main__":
    main()
