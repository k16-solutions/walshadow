import runpy
import subprocess
import sys
import tomllib
import unittest
from pathlib import Path
from unittest.mock import Mock, call, patch

import exporter
import sqlglot
import yaml
from prometheus_client import CollectorRegistry, generate_latest
from sqlglot import exp

from snowflake import connector

ROOT = Path(__file__).resolve().parent


def configuration(name):
    return tomllib.loads((ROOT / f"{name}.toml").read_text())


class ExporterTest(unittest.TestCase):
    def setUp(self):
        connect = patch.object(connector, "connect")
        self.connect = connect.start()
        self.addCleanup(connect.stop)
        self.cursor = self.connect.return_value.cursor.return_value
        self.config = configuration("heartbeat")

    def scrape(self, probe):
        registry = CollectorRegistry()
        registry.register(probe)
        data = generate_latest(registry)
        subprocess.run(["promtool", "check", "metrics"], input=data, check=True)
        return data.decode()

    def test_age_increases_without_another_query_and_expires(self):
        self.config["views"]["acme"]["schema"] = 'Case."Sensitive'
        probe = exporter.Exporter(self.config)
        self.cursor.execute.return_value.fetchall.return_value = [("acme", 990.5)]
        with patch.object(exporter.time, "monotonic", return_value=20):
            probe.refresh()
        self.cursor.execute.assert_called_once_with(
            exporter.HEARTBEAT,
            ["acme", '"ACME"."Case.""Sensitive"."walshadow_heartbeat"'],
        )
        options = self.connect.call_args.kwargs
        self.assertEqual(options["role"], "WALSHADOW_HEARTBEAT_READER")
        self.assertEqual(options["paramstyle"], "qmark")
        self.assertEqual(
            options["session_parameters"]["STATEMENT_TIMEOUT_IN_SECONDS"], 8
        )
        self.connect.return_value.close.assert_not_called()
        self.cursor.close.assert_called_once()
        self.assertEqual(options["warehouse"], "WALSHADOW_MONITOR_XS")
        with (
            patch.object(exporter.time, "monotonic", return_value=25),
            patch.object(exporter.time, "time", return_value=1000),
        ):
            data = self.scrape(probe)
            self.assertIn('heartbeat_probe_success{tenant="acme"} 1.0', data)
            self.assertIn('heartbeat_freshness_seconds{tenant="acme"} 9.5', data)
        with (
            patch.object(exporter.time, "monotonic", return_value=40),
            patch.object(exporter.time, "time", return_value=1020),
        ):
            self.assertIn(
                'heartbeat_freshness_seconds{tenant="acme"} 29.5', self.scrape(probe)
            )
        with patch.object(exporter.time, "monotonic", return_value=50):
            stale = self.scrape(probe)
            self.assertNotIn("heartbeat_freshness_seconds{", stale)
            self.assertIn('heartbeat_probe_success{tenant="acme"} 0.0', stale)
        self.connect.assert_called_once()

    def test_future_heartbeat_fails_only_the_skewed_tenant(self):
        self.config["views"]["ahead"] = dict(
            self.config["views"]["acme"], database="AHEAD"
        )
        probe = exporter.Exporter(self.config)
        self.cursor.execute.return_value.fetchall.return_value = [
            ("acme", 1001),
            ("ahead", 1001.001),
        ]
        with patch.object(exporter.time, "time", return_value=1000):
            probe.refresh()
            data = self.scrape(probe)
        self.assertIn('heartbeat_probe_success{tenant="ahead"} 0.0', data)
        self.assertNotIn('heartbeat_freshness_seconds{tenant="ahead"}', data)
        self.assertIn('heartbeat_probe_success{tenant="acme"} 1.0', data)
        self.assertIn('heartbeat_freshness_seconds{tenant="acme"} 0.0', data)

    def test_error_drops_old_value_without_logging_exception_text(self):
        probe = exporter.Exporter(self.config)
        self.cursor.execute.return_value.fetchall.return_value = [("acme", 123)]
        probe.refresh()
        self.assertIn("heartbeat_freshness_seconds{", self.scrape(probe))
        self.cursor.execute.side_effect = connector.OperationalError("sensitive detail")
        with self.assertLogs(exporter.logger, level="WARNING") as logs:
            probe.refresh()
        self.assertNotIn("sensitive detail", str(logs.output))
        self.connect.assert_called_once()
        self.connect.return_value.close.assert_called_once()
        data = self.scrape(probe)
        self.assertIn('heartbeat_probe_success{tenant="acme"} 0.0', data)
        self.assertNotIn("heartbeat_freshness_seconds{", data)

        self.cursor.execute.side_effect = None
        probe.refresh()
        self.assertEqual(self.connect.call_count, 2)
        self.assertIn("heartbeat_freshness_seconds{", self.scrape(probe))

    def test_reuses_sessions_and_drops_failed_logins(self):
        probe = exporter.Exporter(self.config)
        self.connect.side_effect = connector.OperationalError("sensitive login")
        with self.assertLogs(exporter.logger, level="WARNING") as logs:
            probe.refresh()
        self.assertNotIn("sensitive login", str(logs.output))
        self.connect.side_effect = None
        self.cursor.execute.return_value.fetchall.return_value = [("acme", 123)]
        probe.refresh()
        probe.refresh()
        self.assertEqual(self.connect.call_count, 2)
        self.assertEqual(self.cursor.close.call_count, 2)
        self.connect.return_value.close.assert_not_called()
        probe.close()
        probe.close()
        self.connect.return_value.close.assert_called_once()

    def test_missing_and_empty_views_do_not_hide_other_tenants(self):
        self.config["views"].update(
            {
                "missing": dict(self.config["views"]["acme"], database="BAD"),
                "empty": dict(self.config["views"]["acme"], database="EMPTY"),
            }
        )
        probe = exporter.Exporter(self.config)

        def execute(sql, bindings):
            self.assertEqual(sql.count('MAX("ts")'), len(bindings) // 2)
            if "missing" in bindings:
                raise connector.ProgrammingError("missing view")
            result = Mock()
            result.fetchall.return_value = [
                (t, None if t == "empty" else 99) for t in bindings[::2]
            ]
            return result

        self.cursor.execute.side_effect = execute
        probe.refresh()
        data = self.scrape(probe)
        self.assertIn('heartbeat_probe_success{tenant="missing"} 0.0', data)
        self.assertIn('heartbeat_probe_success{tenant="empty"} 0.0', data)
        self.assertIn('heartbeat_freshness_seconds{tenant="acme"}', data)
        self.assertEqual(data.count("heartbeat_freshness_seconds{"), 1)
        self.assertLessEqual(self.cursor.execute.call_count, 5)

    def test_account_queries_are_separate_and_errors_invalidate_both(self):
        probe = exporter.Exporter(configuration("account"))
        self.cursor.execute.return_value.fetchone.return_value = (12.5,)
        self.cursor.execute.return_value.fetchall.return_value = [
            ("acme", "merge", 12, 1, 2.5, 1000)
        ]
        probe.refresh()
        self.assertEqual(
            self.connect.call_args.kwargs["warehouse"], "WALSHADOW_MONITOR_XS"
        )
        self.assertEqual(
            self.cursor.execute.call_args_list,
            [
                call(exporter.CREDITS, ["WALSHADOW_WH"]),
                call(exporter.HISTORY, ["WALSHADOW_WH", '["acme"]']),
            ],
        )
        data = self.scrape(probe)
        self.assertNotIn("heartbeat_", data)
        self.assertIn(
            'walshadow_snowflake_warehouse_credits_24h{warehouse="WALSHADOW_WH"} 12.5',
            data,
        )
        for key, value in zip(
            exporter.QUERY_METRICS, (12.0, 1.0, 2.5, 1000.0), strict=True
        ):
            self.assertIn(
                f'walshadow_snowflake_{key}{{kind="merge",tenant="acme",warehouse="WALSHADOW_WH"}} {value}',
                data,
            )
        self.cursor.execute.side_effect = connector.OperationalError()
        with self.assertLogs(exporter.logger, level="WARNING"):
            probe.refresh()
        data = self.scrape(probe)
        self.assertIn(
            'walshadow_snowflake_account_probe_success{warehouse="WALSHADOW_WH"} 0.0',
            data,
        )
        self.assertNotIn("warehouse_credits_24h", data)
        self.assertNotIn("query_failures_1h", data)

    def test_failed_transaction_without_a_merge_has_no_duration(self):
        probe = exporter.Exporter(configuration("account"))
        self.cursor.execute.return_value.fetchone.return_value = (0,)
        self.cursor.execute.return_value.fetchall.return_value = [
            ("acme", "merge", 0, 1, None, 0)
        ]
        probe.refresh()
        data = self.scrape(probe)
        labels = '{kind="merge",tenant="acme",warehouse="WALSHADOW_WH"}'
        self.assertIn(f"walshadow_snowflake_query_failures_1h{labels} 1.0", data)
        self.assertIn(f"walshadow_snowflake_queries_1h{labels} 0.0", data)
        self.assertNotIn("walshadow_snowflake_query_p95_seconds{", data)

    def test_bounds_and_role_separation(self):
        for override in (
            {"role": ""},
            {"views": {}},
            {"views": {str(i): self.config["views"]["acme"] for i in range(65)}},
            {"views": {"bad label": self.config["views"]["acme"]}},
            {"account": configuration("account")["account"]},
        ):
            with self.subTest(override=override), self.assertRaises(ValueError):
                exporter.Exporter(self.config | override)
        probe = exporter.Exporter(self.config)
        self.assertEqual(exporter.read_heartbeats(self.cursor, probe.views, -1), {})
        self.cursor.execute.assert_not_called()
        self.connect.assert_not_called()

    def test_invalid_connection_and_view_fields_do_not_connect(self):
        for key in ("connection_name", "role", "warehouse"):
            for value in (" ", 1, "bad\0name"):
                with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                    exporter.Exporter(self.config | {key: value})
            with self.subTest(missing=key), self.assertRaises(ValueError):
                exporter.Exporter({k: v for k, v in self.config.items() if k != key})
        for key in ("database", "schema", "view"):
            for value in ("", 1, "bad\0name", "x" * 256):
                with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                    view = self.config["views"]["acme"] | {key: value}
                    exporter.Exporter(self.config | {"views": {"acme": view}})
        for key in ("role", "warehouse"):
            with self.subTest(key=key), self.assertRaises(ValueError):
                exporter.Exporter(self.config | {key: "x" * 256})
        with self.assertRaises(TypeError):
            exporter.Exporter(self.config | {"views": []})
        account = configuration("account")
        account["account"]["monitored_warehouse"] = " "
        with self.assertRaises(ValueError):
            exporter.Exporter(account)
        del account["account"]["monitored_warehouse"]
        self.assertEqual(exporter.Exporter(account).warehouse, account["warehouse"])
        account["account"]["warehouse_budget_credits"] = 0
        with self.assertRaises(ValueError):
            exporter.Exporter(account)
        self.connect.assert_not_called()

    def test_exporter_script_serves_the_named_profile(self):
        self.cursor.execute.return_value.fetchall.return_value = [("acme", 123)]
        with (
            patch.object(sys, "argv", ["exporter.py", str(ROOT / "heartbeat.toml")]),
            patch("prometheus_client.start_http_server") as server,
            patch("time.sleep", side_effect=StopIteration),
            self.assertRaises(StopIteration),
        ):
            runpy.run_path(str(ROOT / "exporter.py"), run_name="__main__")
        self.assertEqual(
            self.connect.call_args.kwargs["connection_name"], "walshadow_heartbeat"
        )
        self.connect.return_value.close.assert_called_once()
        self.assertEqual(server.call_args.args, (9490,))
        self.assertEqual(server.call_args.kwargs["addr"], "127.0.0.1")
        registry = server.call_args.kwargs["registry"]
        self.assertEqual(
            registry.get_sample_value("heartbeat_probe_success", {"tenant": "acme"}), 1
        )

    def test_queries_are_bounded_single_selects(self):
        queries = yaml.safe_load((ROOT / "postgres-exporter.yaml").read_text())
        for name, query in queries.items():
            (statement,) = sqlglot.parse(query["query"], read="postgres")
            self.assertIsInstance(statement, exp.Select)
            self.assertFalse(statement.find(exp.DML, exp.DDL))
            columns = [next(iter(column)) for column in query["metrics"]]
            self.assertEqual(statement.named_selects, columns)
            if name == "walshadow_pg_slot":
                self.assertEqual(statement.args["limit"].expression.this, "64")
                self.assertIn("slot_type = 'physical'", query["query"])
            else:
                self.assertFalse(statement.args.get("group"))
                self.assertTrue(statement.find(exp.AggFunc))
        for query in (exporter.HEARTBEAT, exporter.HISTORY, exporter.CREDITS):
            (statement,) = sqlglot.parse(query, read="snowflake")
            self.assertIsInstance(statement, exp.Select)
            self.assertFalse(statement.find(exp.DML, exp.DDL))
            self.assertTrue(statement.find(exp.AggFunc))
        for query in (exporter.HISTORY, exporter.CREDITS):
            self.assertIn("warehouse_name = ?", query)
            self.assertIn("start_time >= DATEADD", query)
            self.assertIn("start_time < DATEADD", query)


if __name__ == "__main__":
    unittest.main()
