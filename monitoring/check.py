import argparse
import json
import re
import subprocess
import sys
import tomllib
from collections import defaultdict
from pathlib import Path

import yaml
from prometheus_client.openmetrics.parser import text_string_to_metric_families
from reconcile import METRICS, Schedule

ROOT = Path(__file__).resolve().parent
DOCS = "https://github.com/k16-solutions/walshadow/blob/main/docs/"


def check_alerts():
    groups = yaml.safe_load((ROOT / "rules.yaml").read_text())["groups"]
    tests = yaml.safe_load((ROOT / "rules.test.yaml").read_text())["tests"]
    fires = set()
    silent = set()
    for test in tests:
        for case in test["alert_rule_test"]:
            if not case["exp_alerts"]:
                silent.add(case["alertname"])
            for alert in case["exp_alerts"]:
                fires.add((case["alertname"], alert["exp_labels"]["severity"]))

    guide = (ROOT.parent / "docs" / "operations.md").read_text()
    if guide.count("### First checks\n") != 1:
        raise ValueError("Provide a shared First checks section for all runbooks")
    names = set()
    for group in groups:
        for rule in group["rules"]:
            if "alert" not in rule:
                continue
            name = rule["alert"]
            labels = rule["labels"]
            severity = labels["severity"]
            if (
                not labels.get("cluster")
                or not labels.get("tenant")
                or severity not in {"page", "ticket", "info"}
            ):
                raise ValueError(
                    f"{name}: require cluster, tenant and a supported severity"
                )
            key = name, severity
            if key in names or key not in fires or name not in silent:
                raise ValueError(
                    f"{key}: require a unique rule and both firing and non-firing tests"
                )
            names.add(key)
            url = rule["annotations"]["runbook_url"]
            expected = f"{DOCS}operations.md#{name.lower()}"
            if url != expected:
                raise ValueError(f"{name}: set runbook_url to {expected}")
            heading = f"### {name}\n"
            if guide.count(heading) != 1:
                raise ValueError(f"{name}: require exactly one dedicated runbook")
            section = guide.split(heading, 1)[1].split("\n#", 1)[0]
            for step in (
                "**What fired**",
                "**Impact**",
                "[**First checks**](#first-checks)",
                "**Likely causes**",
                "**Fix**",
                "**Escalate**",
            ):
                if not re.search(rf"^- {re.escape(step)} \S", section, re.MULTILINE):
                    raise ValueError(f"{name}: add a runbook entry for {step}")
    print(
        f"Checked {len(names)} alerts for test coverage, routing labels and runbook links",
        flush=True,
    )
    return [rule["expr"] for group in groups for rule in group["rules"]]


def check_dashboards():
    files = sorted((ROOT / "dashboards").glob("*.json"))
    names = {"fleet", "tenant", "source", "loads", "snowflake"}
    if {f.stem for f in files} != names:
        raise ValueError(
            "Expected fleet, tenant, source, loads and snowflake dashboards"
        )
    queries = []
    for path in files:
        dashboard = json.loads(path.read_text())
        if dashboard["uid"] != f"walshadow-{path.stem}":
            raise ValueError(f"{path}: dashboard UID must match filename")
        targets = {link["url"] for link in dashboard["links"]}
        if targets != {f"/d/walshadow-{name}" for name in names - {path.stem}}:
            raise ValueError(f"{path}: link to each of the other dashboards")
        variables = {v["name"] for v in dashboard["templating"]["list"]}
        if not {"datasource", "cluster"} <= variables:
            raise ValueError(f"{path}: configure Prometheus and cluster variables")
        ids = set()
        for panel in dashboard["panels"]:
            if panel["id"] in ids:
                raise ValueError(f"{path}: duplicate panel id")
            ids.add(panel["id"])
            if panel["type"] == "row":
                continue
            if not panel.get("targets"):
                raise ValueError(f"{path}: missing target for {panel['title']}")
            for target in panel["targets"]:
                expr = target["expr"].replace("$__rate_interval", "5m")
                if "$cluster" not in expr:
                    raise ValueError(
                        f"{path}: scope {panel['title']} to the selected cluster"
                    )
                for name in variables:
                    expr = expr.replace("$" + name, "fixture")
                if "$" in expr:
                    raise ValueError(f"{path}: unresolved variable in {expr}")
                queries.append(
                    {"record": f"dashboard_{path.stem}_{len(queries)}", "expr": expr}
                )
    payload = {"groups": [{"name": "dashboard_queries", "rules": queries}]}
    subprocess.run(
        ["promtool", "check", "rules"],
        input=yaml.safe_dump(payload),
        text=True,
        check=True,
    )
    return [q["expr"] for q in queries]


def check_metrics(exposition, expressions):
    schedule = Schedule(tomllib.loads((ROOT / "reconcile.toml").read_text()))
    job = schedule.jobs[0]
    job.report = job.labels | dict.fromkeys(METRICS, 1)
    samples = defaultdict(list)
    for family in text_string_to_metric_families(exposition):
        for sample in family.samples:
            samples[sample.name].append(sample.labels)

    for family in schedule.collect():
        for sample in family.samples:
            samples[sample.name].append(sample.labels | {"job": "walshadow-reconcile"})

    required = defaultdict(set)
    for expr in expressions:
        for name, selector in re.findall(r"\b(walshadow_\w+)(?:\{([^}]*)\})?", expr):
            if name in {"walshadow_release", "walshadow_volume"} or name.startswith(
                ("walshadow_pg_", "walshadow_config_reload_")
            ):
                continue
            if (
                name.startswith("walshadow_snowflake_")
                and name != "walshadow_snowflake_delivery_seconds_total"
            ):
                continue
            required[name].update(re.findall(r"(\w+)\s*[=!]", selector))
    for name in METRICS:
        required[name].update(("tenant", "schema", "table"))
    required["walshadow_tenant_info"].add("dbname")
    required["walshadow_tenant_buffer_bytes"].add("buffer")
    required["walshadow_tenant_replication_latency_seconds_bucket"].add("le")
    required["walshadow_tenant_evictions_total"].add("reason")
    if missing := required.keys() - samples.keys():
        raise ValueError(f"Missing monitoring metrics: {sorted(missing)}")
    for name, labels in required.items():
        for series in samples[name]:
            if missing := (labels - {"cluster", "pod"}) - series.keys():
                raise ValueError(f"{name}: missing labels {sorted(missing)}")

    evictions = {"stall", "lag", "error", "open", "attach"}
    for name, label, expected in (
        ("walshadow_tenant_evictions_total", "reason", evictions),
        ("walshadow_tenant_detach_reason", "reason", evictions | {"operator"}),
        ("walshadow_tenant_info", "phase", {"active", "detached"}),
        ("walshadow_tenant_info", "destination", {"snowflake"}),
        ("walshadow_emitter_blocks_total", "destination", {"snowflake"}),
        ("walshadow_emitter_xacts_total", "destination", {"snowflake"}),
        ("walshadow_position_lsn", "at", {"received", "ack", "floor"}),
        ("walshadow_log_events_total", "target", {"walshadow::snowflake"}),
    ):
        if missing := expected - {series[label] for series in samples[name]}:
            raise ValueError(f"{name}: missing {label} values {sorted(missing)}")
    print(
        f"Checked {len(required)} daemon and reconciliation metrics against samples",
        flush=True,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--metrics",
        type=Path,
        help="Use a representative daemon OpenMetrics fixture instead of running the Rust example",
    )
    args = parser.parse_args()
    expressions = check_alerts() + check_dashboards()
    exposition = (
        args.metrics.read_text()
        if args.metrics
        else subprocess.check_output(
            ["cargo", "run", "--quiet", "--locked", "--example", "monitoring-fixture"],
            cwd=ROOT.parent,
            text=True,
        )
    )
    check_metrics(exposition, expressions)
    subprocess.run(
        [sys.executable, "-m", "unittest", "test_reconcile"], cwd=ROOT, check=True
    )
    subprocess.run(
        ["promtool", "check", "rules", "--lint-fatal", "rules.yaml"],
        cwd=ROOT,
        check=True,
    )
    subprocess.run(
        ["promtool", "test", "rules", "rules.test.yaml"], cwd=ROOT, check=True
    )
