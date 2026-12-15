import asyncio
import fcntl
import json
import subprocess
import sys
import tempfile
import tomllib
import unittest
from pathlib import Path
from unittest.mock import patch

import reconcile
from prometheus_client import CollectorRegistry, generate_latest

ROOT = Path(__file__).resolve().parent


def comparison(status="equal", timestamp=100, duration=31.25):
    table = {
        "tenant": "acme",
        "schema": "public",
        "table": "orders",
        "passes": 1 if status == "equal" else 2,
        "walshadow_reconcile_mismatched_rows": int(status == "mismatch"),
        "walshadow_reconcile_last_success_timestamp": timestamp,
        "walshadow_reconcile_duration_seconds": duration,
        "unsettled_rows": int(status == "unsettled"),
    }
    return {"status": status, "oracle": False, "tables": [table]}


class ScheduleTest(unittest.TestCase):
    def setUp(self):
        self.config = tomllib.loads((ROOT / "reconcile.toml").read_text())
        self.schedule = reconcile.Schedule(self.config)
        self.small, self.large = self.schedule.jobs
        self.registry = CollectorRegistry()
        self.registry.register(self.schedule)

    def scrape(self):
        return generate_latest(self.registry).decode()

    def test_inventory_needs_neither_readers_nor_a_running_worker(self):
        rules = self.schedule.inventory(123)
        subprocess.run(
            ["promtool", "check", "rules", "--lint-fatal"],
            input=json.dumps(rules),
            text=True,
            check=True,
        )
        jobs = rules["groups"][0]["rules"]
        self.assertEqual(len(jobs), 4)
        for job, interval in [(self.small, 900), (self.large, 86400)]:
            self.assertEqual(job.interval, interval)
            self.assertEqual(
                {
                    rule["record"]: rule["expr"]
                    for rule in jobs
                    if rule["labels"] == {"cluster": "test", **job.labels}
                },
                {
                    "walshadow:reconcile:interval_seconds": f"vector({interval})",
                    "walshadow:reconcile:enabled_timestamp": "vector(123)",
                },
            )
        self.assertNotIn("tenant=", self.scrape())

    def test_inventory_preserves_activation_only_for_continuous_jobs(self):
        first = self.schedule.inventory(0)
        reader = self.config["reader"][0]
        reader["tables"] = {"orders": "small", "additional": "small"}
        self.config["reader"].extend(
            [reader | {"tenant": "globex"}, reader | {"schema": "billing"}]
        )
        changed = reconcile.Schedule(self.config)
        updated = changed.inventory(29 * 60, first)
        for rule in updated["groups"][0]["rules"]:
            if rule["record"] == "walshadow:reconcile:enabled_timestamp":
                unchanged = rule["labels"] == {"cluster": "test", **self.small.labels}
                self.assertEqual(
                    rule["expr"], "vector(0)" if unchanged else "vector(1740)"
                )
        self.assertEqual(changed.inventory(1800, updated), updated)
        restored = self.schedule.inventory(1800, updated)
        self.assertEqual(restored["groups"][0]["rules"][-1]["expr"], "vector(1800)")
        other = reconcile.Schedule(self.config | {"cluster": "other"})
        self.assertEqual(other.inventory(1800, updated), other.inventory(1800))

    def test_inventory_command_updates_the_existing_rules_file(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "reconciliation.rules.yaml"
            command = [
                sys.executable,
                ROOT / "reconcile.py",
                ROOT / "reconcile.toml",
                "inventory",
                path,
            ]
            subprocess.run(command, check=True, timeout=5)
            first = json.loads(path.read_text())
            first["groups"][0]["rules"][1]["expr"] = "vector(123)"
            path.write_text(json.dumps(first))
            subprocess.run(command, check=True, timeout=5)
            self.assertEqual(json.loads(path.read_text()), first)
            subprocess.run(
                ["promtool", "check", "rules", "--lint-fatal", path], check=True
            )
            first["groups"][0]["rules"][1]["expr"] = "time()"
            path.write_text(json.dumps(first))
            result = subprocess.run(
                command, check=False, capture_output=True, timeout=5
            )
            self.assertEqual(result.returncode, 2)
            self.assertEqual(json.loads(path.read_text()), first)

    def test_table_mappings_are_bound_to_one_reader_and_size(self):
        reader = self.config["reader"][0]
        self.config["reader"].append(
            reader
            | {
                "config": "/etc/walshadow/globex-reader.toml",
                "tenant": "globex",
                "schema": "billing",
                "snowflake_database": "GLOBEX",
                "snowflake_schema": "Billing",
                "tables": {"orders": "large"},
            }
        )
        job = reconcile.Schedule(self.config).jobs[-1]
        self.assertEqual(
            job.labels, {"tenant": "globex", "schema": "billing", "table": "orders"}
        )
        self.assertEqual(job.interval, 86400)
        self.assertEqual(job.command[0], "walshadow-reconcile")
        self.assertEqual(
            dict(option.split("=", 1) for option in job.command[1:]),
            {
                "--config": "/etc/walshadow/globex-reader.toml",
                "--tenant": "globex",
                "--table": "billing.orders",
                "--snowflake-database": "GLOBEX",
                "--snowflake-schema": "Billing",
                "--max-rows": "100000",
                "--max-mib": "128",
                "--timeout-secs": "900",
                "--settle-secs": "30",
            },
        )
        self.assertNotIn("--oracle", job.command)

    def test_cli_uses_the_validated_deadlines_even_with_default_settings(self):
        self.assertIn("--timeout-secs=300", self.small.command)
        self.assertIn("--settle-secs=30", self.small.command)
        self.assertEqual(self.small.timeout, 305)
        self.config["sizes"]["small"].update(timeout_secs=15, settle_secs=4)
        job = reconcile.Schedule(self.config).jobs[0]
        self.assertIn("--timeout-secs=15", job.command)
        self.assertIn("--settle-secs=4", job.command)
        self.assertEqual(job.timeout, 20)

    def test_cli_errors_explain_the_failed_run_without_replacing_the_last_report(self):
        self.small.report = comparison()["tables"][0]
        before = self.small.report
        with patch("reconcile.subprocess.run") as run:
            run.return_value.returncode = 2
            for message in (
                "cannot read config",
                "PostgreSQL cursor timeout",
                "run timeout",
            ):
                run.return_value.stdout = json.dumps(
                    {"status": "error", "error": message}
                )
                with self.assertLogs(reconcile.logger) as logs:
                    self.small.refresh(10)
                self.assertIn(message, str(logs.output))
                self.assertIs(self.small.report, before)
            for payload in (
                {"status": "equal", "error": "secret"},
                {"status": "error", "error": {"token": "secret"}},
                {"status": "error", "error": "postgres://user:secret@host"},
                {"status": "error", "error": "cannot read config\nsecret"},
                {"status": "error", "error": "secret", "tables": []},
            ):
                run.return_value.stdout = json.dumps(payload)
                with self.assertLogs(reconcile.logger) as logs:
                    self.small.refresh(10)
                self.assertNotIn("secret", str(logs.output))
                self.assertIs(self.small.report, before)

    def test_comparison_cli_accepts_all_scheduled_limits(self):
        self.config["sizes"]["small"] = reconcile.LIMITS
        with tempfile.TemporaryDirectory() as directory:
            self.config["reader"][0]["config"] = str(Path(directory) / "missing.toml")
            job = reconcile.Schedule(self.config).jobs[0]
            result = subprocess.run(
                job.command, check=False, capture_output=True, timeout=5
            )
        self.assertEqual(result.returncode, 2)
        self.assertEqual(json.loads(result.stdout)["error"], "cannot read config")

    @patch("reconcile.subprocess.run")
    def test_confirmation_survives_recovery_between_scrapes(self, run):
        self.config["sizes"]["small"].update(interval_seconds=10, settle_secs=1)
        schedule = reconcile.Schedule(self.config)
        job, other = schedule.jobs
        registry = CollectorRegistry()
        registry.register(schedule)
        for code, output in [
            (1, comparison("mismatch", 2, 1.25)),
            (0, comparison("equal", 11, 0.25)),
        ]:
            run.return_value.returncode = code
            run.return_value.stdout = json.dumps(output)
            job.refresh(10)
        for name, value in [
            ("mismatched_rows", 0),
            ("duration_seconds", 0.25),
            ("last_success_timestamp", 11),
            ("last_mismatch_timestamp", 2),
        ]:
            metric = f"walshadow_reconcile_{name}"
            self.assertEqual(registry.get_sample_value(metric, job.labels), value)
            self.assertIsNone(registry.get_sample_value(metric, other.labels))
        run.return_value.returncode = 1
        run.return_value.stdout = json.dumps(comparison("mismatch", 22, 1.25))
        job.refresh(10)
        self.assertEqual(
            registry.get_sample_value(reconcile.LAST_MISMATCH, job.labels), 22
        )

    @patch("reconcile.subprocess.run")
    def test_only_settled_reports_replace_the_complete_snapshot(self, run):
        run.return_value.returncode = 1
        run.return_value.stdout = json.dumps(comparison("mismatch"))
        self.small.refresh(10)
        args = run.call_args.args[0]
        self.assertEqual(args[0], "walshadow-reconcile")
        self.assertIn("--table=public.orders", args)
        self.assertNotIn("--oracle", args)
        self.assertEqual(run.call_args.kwargs["pass_fds"], (10,))
        success = self.scrape()
        labels = '{schema="public",table="orders",tenant="acme"}'
        for name, value in (
            ("mismatched_rows", 1.0),
            ("duration_seconds", 31.25),
            ("last_success_timestamp", 100.0),
            ("last_mismatch_timestamp", 100.0),
        ):
            self.assertIn(f"walshadow_reconcile_{name}{labels} {value}", success)
        for code, output in (
            (2, "sensitive detail"),
            (3, json.dumps(comparison("unsettled", 150))),
            (1, json.dumps(comparison())),
            (0, "partial"),
        ):
            run.return_value.returncode = code
            run.return_value.stdout = output
            with self.assertLogs(reconcile.logger) as logs:
                self.small.refresh(10)
            self.assertNotIn("sensitive detail", str(logs.output))
            self.assertEqual(self.scrape(), success)
        run.return_value.returncode = 0
        run.return_value.stdout = json.dumps(comparison(timestamp=200))
        self.small.refresh(10)
        self.assertIn(f"walshadow_reconcile_mismatched_rows{labels} 0.0", self.scrape())
        self.assertIn(
            f"walshadow_reconcile_last_success_timestamp{labels} 200.0", self.scrape()
        )
        self.assertIn(
            f"walshadow_reconcile_last_mismatch_timestamp{labels} 100.0", self.scrape()
        )

    @patch("reconcile.subprocess.run")
    def test_bad_first_run_cannot_create_a_success_or_page(self, run):
        for code, status in ((2, "error"), (3, "unsettled")):
            run.return_value.returncode = code
            run.return_value.stdout = json.dumps(comparison(status))
            with self.assertLogs(reconcile.logger):
                self.small.refresh(10)
        report = comparison("mismatch")
        for target, key, value in (
            (report, "oracle", True),
            (report["tables"][0], "passes", 1),
            (report["tables"][0], "tenant", "another"),
            (report["tables"][0], "walshadow_reconcile_duration_seconds", -1),
            (report["tables"][0], "walshadow_reconcile_last_success_timestamp", 0),
        ):
            with patch.dict(target, {key: value}), self.assertLogs(reconcile.logger):
                run.return_value.returncode = 1
                run.return_value.stdout = json.dumps(report)
                self.small.refresh(10)
        for error in (FileNotFoundError(), subprocess.TimeoutExpired("cli", 5)):
            run.side_effect = error
            with self.assertLogs(reconcile.logger):
                self.small.refresh(10)
        self.assertNotIn("tenant=", self.scrape())

    def test_reject_ambiguous_jobs_or_unbounded_options(self):
        small = self.config["sizes"]["small"]
        reader = self.config["reader"][0]
        for target, changes in (
            (small, {"interval_seconds": 0}),
            (small, {"interval_seconds": True}),
            (small, {"interval_seconds": 86401}),
            (small, {"oracle": True}),
            (small, {"max_rows": "--oracle"}),
            (small, {"max_mib": 257}),
            (small, {"settle_secs": 30, "timeout_secs": 30}),
            (reader, {"snowflake_database": "--oracle"}),
            (reader, {"snowflake_schema": "db.schema"}),
            (reader, {"tenant": "bad\nlabel"}),
            (reader, {"tenant": "Acme"}),
            (reader, {"tenant": "a" * 64}),
            (reader, {"schema": "other.public"}),
            (reader, {"tables": {"_ws_internal": "small"}}),
            (reader, {"tables": {"orders": "unconfigured"}}),
            (self.config, {"reader": [reader, reader]}),
            (self.config, {"reader": []}),
        ):
            with (
                self.subTest(changes=changes),
                patch.dict(target, changes),
                self.assertRaises(ValueError),
            ):
                reconcile.Schedule(self.config)

    def test_a_second_runner_cannot_start_jobs_on_the_same_file(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "schedule.toml"
            path.write_bytes((ROOT / "reconcile.toml").read_bytes())
            with path.open("rb") as locked:
                fcntl.flock(locked, fcntl.LOCK_EX)
                result = subprocess.run(
                    [sys.executable, ROOT / "reconcile.py", path, "run"],
                    check=False,
                    capture_output=True,
                    timeout=5,
                    text=True,
                )
            self.assertEqual(result.returncode, 2)
            self.assertIn("already running", result.stderr)

    def test_slow_comparisons_skip_missed_ticks_without_overlap(self):
        async def poll():
            with (
                patch.object(self.small, "refresh") as refresh,
                patch.object(reconcile, "monotonic", side_effect=[10, 930]),
                patch.object(asyncio, "sleep", side_effect=InterruptedError) as sleep,
                self.assertRaises(InterruptedError),
            ):
                await self.small.poll(10, asyncio.Semaphore(1))
            refresh.assert_called_once_with(10)
            sleep.assert_awaited_once_with(880)

        asyncio.run(poll())
