#!/usr/bin/env bash
set -euo pipefail

queries="$(cd "$(dirname "$0")" && pwd)/postgres-exporter.yaml"
work=$(mktemp -d)
export PGHOST=$work PGUSER=postgres PGDATABASE=postgres HOME=$work
unset PGSERVICE PGOPTIONS PGPORT PGPASSWORD PGPASSFILE
exporter_pid=
cleanup() {
    local status=$?
    if [[ -n "$exporter_pid" ]]; then
        kill "$exporter_pid" 2>/dev/null || true
        wait "$exporter_pid" || true
    fi
    if (( status != 0 )); then
        for log in "$work"/{init,postgres,exporter}.log "$work/metrics"; do
            if [[ -f "$log" ]]; then tail -n 80 "$log" >&2; fi
        done
    fi
    if [[ -f "$work/pg/postmaster.pid" ]]; then
        pg_ctl -D "$work/pg" -w -m immediate stop
    fi
    rm -rf -- "$work"
}
trap cleanup EXIT
initdb -D "$work/pg" -U postgres --locale=C --encoding=UTF8 --auth=trust --no-sync > "$work/init.log"
pg_ctl -D "$work/pg" -l "$work/postgres.log" -o "-k $work -c listen_addresses='' -c max_slot_wal_keep_size=1GB -c jit=off" -w start
psql -XqAt -v ON_ERROR_STOP=1 <<'SQL'
CREATE ROLE monitor LOGIN IN ROLE pg_read_all_stats;
ALTER ROLE monitor SET default_transaction_read_only = on;
ALTER ROLE monitor SET statement_timeout = '3s';
SELECT pg_create_physical_replication_slot('walshadow_cluster', true);
SELECT pg_create_physical_replication_slot('walshadow', false);
SELECT pg_create_physical_replication_slot('unrelated', true);
CHECKPOINT;
SQL
scrape() {
    : > "$work/exporter.log"
    DATA_SOURCE_NAME="host=$work user=monitor dbname=postgres sslmode=disable" \
        postgres_exporter --web.listen-address=127.0.0.1:0 --extend.query-path="$queries" \
        --disable-default-metrics --disable-settings-metrics \
        --no-collector.{database,locks,replication,replication_slot,roles,stat_bgwriter,stat_database,stat_progress_vacuum,stat_user_tables,statio_user_tables,wal} \
        > "$work/exporter.log" 2>&1 &
    exporter_pid=$!
    local port
    for _ in {1..100}; do
        port=$(sed -nE 's/.*Listening on.*address=127\.0\.0\.1:([0-9]+).*/\1/p' "$work/exporter.log")
        [[ -z "$port" ]] || break
        sleep 0.03
    done
    if [[ -z "$port" ]] || ! curl -fsS --noproxy '*' --max-time 5 "http://127.0.0.1:$port/metrics" > "$work/metrics"; then
        exit 1
    fi
    kill "$exporter_pid"
    wait "$exporter_pid" || true
    exporter_pid=
    if grep 'level=ERROR' "$work/exporter.log"; then exit 1; fi
    promtool check metrics < "$work/metrics"
    grep -x 'pg_up 1' "$work/metrics"
    grep -x 'pg_exporter_last_scrape_error 0' "$work/metrics"
}
scrape
expected=$(PGUSER=monitor psql -XqAt -v ON_ERROR_STOP=1 -c "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) FROM pg_replication_slots WHERE slot_name='walshadow_cluster' AND current_setting('transaction_read_only')='on'")
python3 - "$work/metrics" "$expected" <<'PY'
import sys
from prometheus_client.parser import text_string_to_metric_families
from pathlib import Path
samples = {
    (s.name, s.labels.get("slot_name")): s for family in
    text_string_to_metric_families(Path(sys.argv[1]).read_text()) for s in family.samples
    if s.name.startswith("walshadow_pg_")
}
assert {slot for _, slot in samples} == {None, "walshadow_cluster", "walshadow"}
assert all(name != "walshadow_pg_expected_slot_present" for name, _ in samples)
slot = "walshadow_cluster"
assert samples["walshadow_pg_slot_info", slot].labels["wal_status"] == "reserved"
assert samples["walshadow_pg_slot_retained_bytes", slot].value == int(sys.argv[2]) > 0
assert samples["walshadow_pg_slot_retained_bytes", "walshadow"].value == 0
assert samples["walshadow_pg_slot_active", slot].value == 0
assert samples["walshadow_pg_slot_limit_bytes", slot].value == 1024**3
assert samples["walshadow_pg_source_wal_bytes_total", None].value > 0
assert samples["walshadow_pg_source_oldest_xact_seconds", None].value >= 0
assert samples["walshadow_pg_source_active_sessions", None].value >= 0
assert samples["walshadow_pg_source_copies_in_progress", None].value == 0
PY
PYTHONPATH="$(dirname "$queries")" python3 - <<'PY' | psql -XqAt -v ON_ERROR_STOP=1 > "$work/history"
import sqlglot
from exporter import HISTORY
from sqlglot import exp

history = sqlglot.parse_one(HISTORY, read="snowflake")
for predicate in history.find_all(exp.Where):
    assert "query_type" not in predicate.sql().lower()
history.args["with_"].set("expressions", [history.ctes[-1]])
history.ctes[0].this.find(exp.Table).replace(sqlglot.parse_one("""
    SELECT * FROM (VALUES
        ('acme', 'merge', 'MERGE',  'SUCCESS',  2500, 10),
        ('acme', 'merge', 'INSERT', 'FAIL',    20000, 90),
        ('acme', 'merge', 'COMMIT', 'FAIL',    30000,  0),
        ('acme', 'merge', 'BEGIN',  'SUCCESS',     1,  0),
        ('acme', 'copy',  'COPY',   'SUCCESS',  3000, 20),
        ('other','merge', 'BEGIN',  'FAIL',      100,  0)
    ) AS scoped(tenant, kind, query_type, execution_status, total_elapsed_time, changed_rows)
""", read="postgres").args["from_"].this)
print(history.order_by("tenant", "kind").sql(dialect="postgres"))
PY
diff -u - "$work/history" <<'RESULT'
acme|copy|1|0|3|20
acme|merge|1|2|2.5|10
other|merge|0|1||0
RESULT
psql -XqAt -v ON_ERROR_STOP=1 -c "ALTER ROLE monitor SET walshadow.monitor_slot = 'unrelated'"
pg_ctl -D "$work/pg" -l "$work/postgres.log" -o "-k $work -c listen_addresses='' -c jit=off" -w restart
scrape
grep -E '^walshadow_pg_slot_limit_bytes\{.*slot_name="unrelated".*\} -1$' "$work/metrics"
grep -E '^walshadow_pg_expected_slot_present\{.*slot_name="unrelated".*\} 1$' "$work/metrics"
if grep -E '^walshadow_pg_slot_.*slot_name="walshadow' "$work/metrics"; then exit 1; fi
psql -XqAt -v ON_ERROR_STOP=1 -c "SELECT pg_drop_replication_slot('unrelated')"
scrape
grep -E '^walshadow_pg_expected_slot_present\{.*slot_name="unrelated".*\} 0$' "$work/metrics"
psql -XqAt -v ON_ERROR_STOP=1 -c "ALTER ROLE monitor SET walshadow.monitor_slot = 'wrong_name'"
scrape
grep -E '^walshadow_pg_expected_slot_present\{.*slot_name="wrong_name".*\} 0$' "$work/metrics"
psql -XqAt -v ON_ERROR_STOP=1 -c "ALTER ROLE monitor SET walshadow.monitor_slot = 'walshadow_cluster'"
pg_ctl -D "$work/pg" -w stop
touch "$work/pg/standby.signal"
pg_ctl -D "$work/pg" -l "$work/postgres.log" -o "-k $work -c listen_addresses='' -c jit=off" -w start
psql -XqAt -v ON_ERROR_STOP=1 -c "SELECT pg_is_in_recovery() AND EXISTS (SELECT FROM pg_replication_slots WHERE slot_name = 'walshadow_cluster')" | grep -x t
scrape
grep -E '^walshadow_pg_expected_slot_present\{.*slot_name="walshadow_cluster".*\} 0$' "$work/metrics"
if grep -E '^walshadow_pg_slot_' "$work/metrics"; then exit 1; fi
