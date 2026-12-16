import json
import subprocess
import unittest

import yaml
from check import ROOT


class DashboardTest(unittest.TestCase):
    def test_scrape_example_joins_every_job_to_one_source(self):
        example = ROOT / "prometheus.yml"
        subprocess.run(["promtool", "check", "config", str(example)], check=True)
        config = yaml.safe_load(example.read_text())
        self.assertEqual(config["rule_files"], ["rules.yaml"])
        labels = {
            job["job_name"]: job["static_configs"][0]["labels"]
            for job in config["scrape_configs"]
        }
        self.assertEqual(
            set(labels),
            {
                "walshadow",
                "walshadow-reloader",
                "walshadow-postgres",
                "walshadow-heartbeat",
                "walshadow-account",
            },
        )
        self.assertEqual(
            {entry["cluster"] for entry in labels.values()}, {"staging-pg-a"}
        )
        self.assertEqual(labels["walshadow"], labels["walshadow-reloader"])
        for key in ("kubernetes_cluster", "namespace", "pod", "walshadow_release"):
            self.assertTrue(labels["walshadow"][key])

    def test_first_event_and_kubernetes_labels(self):
        panels = {}
        for name in ("snowflake", "fleet", "source"):
            dashboard = json.loads((ROOT / "dashboards" / f"{name}.json").read_text())
            for panel in dashboard["panels"]:
                for target in panel.get("targets", []):
                    if target["refId"] == "A":
                        panels[name, panel["id"]] = (
                            target["expr"]
                            .replace("$cluster", "fixture")
                            .replace("$daemon", "cdc-0")
                        )
        series = {
            'walshadow_log_events_total{cluster="fixture",level="ERROR",target="walshadow::snowflake"}': "_ 1x16",
            'walshadow_log_events_total{cluster="fixture",level="WARN",target="walshadow::snowflake"}': "_ 1x16",
            'walshadow_log_events_total{cluster="other",level="ERROR",target="walshadow::snowflake"}': "_ 100x16",
            'walshadow_pg_expected_slot_present{cluster="fixture",slot_name="gone"}': "1 0x16",
            'walshadow_pg_slot_active{cluster="fixture",slot_name="live",wal_status="reserved"}': "1x17",
            'up{job="walshadow-reloader",kubernetes_cluster="east",namespace="cdc",pod="cdc-0",cluster="fixture",walshadow_release="cdc"}': "1x17",
            'kube_pod_container_status_restarts_total{kubernetes_cluster="east",namespace="cdc",pod="cdc-0",cluster="eks",container="walshadow"}': "0+1x17",
            'up{job="walshadow-reloader",kubernetes_cluster="west",namespace="cdc",pod="cdc-0",cluster="other",walshadow_release="cdc"}': "1x17",
            'kube_pod_container_status_restarts_total{kubernetes_cluster="west",namespace="cdc",pod="cdc-0",cluster="eks-west",container="walshadow"}': "0+7x17",
        }
        cases = [
            ("snowflake", 4, "1m", 1),
            ("snowflake", 4, "6m", 1),
            ("snowflake", 4, "16m", 0),
            ("snowflake", 10, "1m", 2),
            ("snowflake", 10, "2m", 2),
            ("snowflake", 10, "6m", 0),
            ("source", 2, "0m", 0),
            ("source", 2, "1m", 1),
            ("fleet", 10, "3m", 3),
        ]
        test = {
            "interval": "1m",
            "input_series": [
                {"series": name, "values": values} for name, values in series.items()
            ],
            "promql_expr_test": [
                {
                    "expr": f"sum({panels[dashboard, panel]})",
                    "eval_time": time,
                    "exp_samples": [{"labels": "{}", "value": value}],
                }
                for dashboard, panel, time, value in cases
            ],
        }
        subprocess.run(
            ["promtool", "test", "rules", "/dev/stdin"],
            input=yaml.safe_dump(
                {"rule_files": [str(ROOT / "rules.yaml")], "tests": [test]}
            ),
            text=True,
            check=True,
        )
