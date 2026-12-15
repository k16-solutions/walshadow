import argparse
import json
import logging
import math
import re
import time
import tomllib
from contextlib import closing
from pathlib import Path

logger = logging.getLogger(__name__)

MAX_CLOCK_SKEW_SECONDS = 1

HEARTBEAT = """
SELECT ? AS tenant, DATE_PART(epoch_millisecond, MAX("ts")) / 1000.0
FROM IDENTIFIER(?)
"""

CREDITS = """
SELECT COALESCE(SUM(credits_used), 0)
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
WHERE warehouse_name = ?
  AND start_time >= DATEADD(hour, -27, DATE_TRUNC(hour, CURRENT_TIMESTAMP()))
  AND start_time < DATEADD(hour, -3, DATE_TRUNC(hour, CURRENT_TIMESTAMP()))
"""

HISTORY = """
WITH tagged AS (
    SELECT TRY_PARSE_JSON(query_tag) AS tag, query_type, execution_status,
           total_elapsed_time, rows_inserted, rows_updated, rows_deleted
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
    WHERE warehouse_name = ?
      AND start_time >= DATEADD(minute, -105, CURRENT_TIMESTAMP())
      AND start_time < DATEADD(minute, -45, CURRENT_TIMESTAMP())
), scoped AS (
    SELECT tag:tenant::VARCHAR AS tenant, tag:kind::VARCHAR AS kind,
           query_type, execution_status, total_elapsed_time,
           COALESCE(rows_inserted, 0) + COALESCE(rows_updated, 0) + COALESCE(rows_deleted, 0) AS changed_rows
    FROM tagged
    WHERE ARRAY_CONTAINS(tag:tenant, PARSE_JSON(?))
      AND tag:kind::VARCHAR IN ('merge', 'copy', 'ddl', 'receipt', 'verify', 'cleanup')
), measured AS (
    SELECT *, (kind <> 'merge' OR query_type = 'MERGE') AS include_stats
    FROM scoped
)
SELECT tenant, kind, SUM(IFF(include_stats, 1, 0)),
       SUM(IFF(LOWER(execution_status) = 'success', 0, 1)),
       PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY IFF(include_stats, total_elapsed_time, NULL)) / 1000.0,
       SUM(IFF(include_stats, changed_rows, 0))
FROM measured
GROUP BY 1, 2
"""

QUERY_METRICS = {
    "queries_1h": "Tagged statements, MERGE only for merge tags, in the hour ending 45 minutes ago.",
    "query_failures_1h": "Failed tagged statements in the hour ending 45 minutes ago.",
    "query_p95_seconds": "Tagged statement p95 duration, MERGE only for merge tags, in the hour ending 45 minutes ago.",
    "changed_rows_1h": "Rows changed by tagged statements, MERGE only for merge tags, in the hour ending 45 minutes ago.",
}


def quote_identifier(value):
    if not isinstance(value, str) or not value or "\0" in value or len(value) > 255:
        raise ValueError("Expected a Snowflake identifier of 1 to 255 characters")
    return '"' + value.replace('"', '""') + '"'


def validate_config(config):
    for key in ("connection_name", "role", "warehouse"):
        value = config.get(key)
        if not isinstance(value, str) or not value.strip() or "\0" in value:
            raise ValueError("Set connection_name, role and warehouse")
        if key != "connection_name" and len(value) > 255:
            raise ValueError("Expected a Snowflake identifier of 1 to 255 characters")
    if ("views" in config) == ("account" in config):
        raise ValueError("Configure views or account in separate exporter processes")
    views = config.get("views", {})
    if not isinstance(views, dict):
        raise TypeError("Configure a view for each tenant")
    tenants = list(views) if "views" in config else config["account"]["tenants"]
    if (
        not isinstance(tenants, list)
        or not 1 <= len(tenants) <= 64
        or any(not re.fullmatch(r"[a-z0-9_-]{1,63}", tenant) for tenant in tenants)
        or len(set(tenants)) != len(tenants)
    ):
        raise ValueError("Configure 1 to 64 distinct Walshadow tenant ids")
    return tenants, [
        (
            tenant,
            ".".join(quote_identifier(view[k]) for k in ("database", "schema", "view")),
        )
        for tenant, view in views.items()
    ]


def read_heartbeats(cursor, views, deadline):
    from snowflake import connector

    if time.monotonic() >= deadline:
        return {}
    sql = " UNION ALL ".join([HEARTBEAT] * len(views))
    bindings = [value for pair in views for value in pair]
    try:
        return dict(cursor.execute(sql, bindings).fetchall())
    except connector.ProgrammingError:
        if len(views) == 1:
            return {}
        middle = len(views) // 2
        return read_heartbeats(cursor, views[:middle], deadline) | read_heartbeats(
            cursor, views[middle:], deadline
        )


class Exporter:
    def __init__(self, config):
        self.tenants, self.views = validate_config(config)
        self.connection = config["connection_name"]
        self.role = config["role"]
        self.probe_warehouse = config["warehouse"]
        self.client = None
        if self.views:
            self.interval = 15
        else:
            self.warehouse = config["account"].get(
                "monitored_warehouse", self.probe_warehouse
            )
            if not isinstance(self.warehouse, str) or not self.warehouse.strip():
                raise ValueError("Set monitored_warehouse to the replication warehouse")
            quote_identifier(self.warehouse)
            self.budget = float(config["account"]["warehouse_budget_credits"])
            if not math.isfinite(self.budget) or self.budget <= 0:
                raise ValueError("Set a positive warehouse_budget_credits")
            self.interval = 900
        self.snapshot = None

    def close(self):
        from snowflake import connector

        if self.client is not None:
            client, self.client = self.client, None
            try:
                client.close()
            except (connector.Error, OSError) as error:
                logger.warning("Snowflake disconnect failed (%s)", type(error).__name__)

    def refresh(self):
        from snowflake import connector

        timeout = 8 if self.views else 45
        try:
            if self.client is None:
                self.client = connector.connect(
                    connection_name=self.connection,
                    warehouse=self.probe_warehouse,
                    role=self.role,
                    paramstyle="qmark",
                    login_timeout=5,
                    query_timeout=timeout,
                    request_timeout=5,
                    session_parameters={
                        "QUERY_TAG": "walshadow_monitor",
                        "STATEMENT_TIMEOUT_IN_SECONDS": timeout,
                        "STATEMENT_QUEUED_TIMEOUT_IN_SECONDS": timeout,
                    },
                )
            with closing(self.client.cursor()) as cursor:
                if self.views:
                    data = read_heartbeats(
                        cursor, self.views, time.monotonic() + timeout
                    )
                else:
                    credits = cursor.execute(CREDITS, [self.warehouse]).fetchone()[0]
                    rows = cursor.execute(
                        HISTORY, [self.warehouse, json.dumps(self.tenants)]
                    ).fetchall()
                    data = credits, rows
            self.snapshot = time.monotonic(), data
            if self.views and not data:
                self.close()
        except (connector.Error, OSError) as error:
            self.snapshot = None
            self.close()
            logger.warning("Snowflake probe failed (%s)", type(error).__name__)

    def collect(self):
        from prometheus_client.core import GaugeMetricFamily

        snapshot = self.snapshot
        data = None
        if snapshot is not None and time.monotonic() - snapshot[0] < 2 * self.interval:
            data = snapshot[1]
        if self.views:
            success = GaugeMetricFamily(
                "heartbeat_probe_success",
                "Read a heartbeat timestamp within the allowed clock skew.",
                labels=["tenant"],
            )
            age = GaugeMetricFamily(
                "heartbeat_freshness_seconds",
                "Seconds since latest replicated source heartbeat.",
                labels=["tenant"],
            )
            now = time.time()
            for tenant in self.tenants:
                timestamp = data.get(tenant) if data else None
                seconds = now - float(timestamp) if timestamp is not None else None
                if seconds is None or seconds < -MAX_CLOCK_SKEW_SECONDS:
                    success.add_metric([tenant], 0)
                    continue
                success.add_metric([tenant], 1)
                age.add_metric([tenant], max(0, seconds))
            yield success
            yield age
            return

        success = GaugeMetricFamily(
            "walshadow_snowflake_account_probe_success",
            "Read both usage views.",
            labels=["warehouse"],
        )
        success.add_metric([self.warehouse], int(data is not None))
        yield success
        if data is None:
            return
        credits, rows = data
        for name, help_text, value in (
            (
                "warehouse_credits_24h",
                "Warehouse credits for 24 complete hours ending 3h ago.",
                credits,
            ),
            (
                "warehouse_budget_credits",
                "Configured daily credit budget for this warehouse.",
                self.budget,
            ),
        ):
            metric = GaugeMetricFamily(
                "walshadow_snowflake_" + name, help_text, labels=["warehouse"]
            )
            metric.add_metric([self.warehouse], float(value))
            yield metric
        for index, (name, help_text) in enumerate(QUERY_METRICS.items(), 2):
            metric = GaugeMetricFamily(
                "walshadow_snowflake_" + name,
                help_text,
                labels=["warehouse", "tenant", "kind"],
            )
            for row in rows:
                if row[index] is not None:
                    metric.add_metric(
                        [self.warehouse, row[0], row[1]], float(row[index])
                    )
            yield metric


def main():
    from prometheus_client import CollectorRegistry, start_http_server

    parser = argparse.ArgumentParser(
        description="Poll Snowflake with a named read-only connector profile and serve /metrics."
    )
    parser.add_argument("config", type=Path, help="heartbeat.toml or account.toml")
    parser.add_argument("--listen", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9490)
    args = parser.parse_args()
    with args.config.open("rb") as f:
        exporter = Exporter(tomllib.load(f))
    registry = CollectorRegistry()
    registry.register(exporter)
    start_http_server(args.port, addr=args.listen, registry=registry)
    with closing(exporter):
        while True:
            start = time.monotonic()
            exporter.refresh()
            time.sleep(max(0, start + exporter.interval - time.monotonic()))


if __name__ == "__main__":
    main()
