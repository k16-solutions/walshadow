# Replicate many databases through one daemon

A cluster that hosts one database per client needs neither one daemon nor
one replication slot per client. Physical WAL already carries every
database, and walshadow's shadow already replays every database's catalogs.
With tenants, one daemon reads the cluster through **one physical slot** and
**one shadow**, and each tenant follows one database into its own
destination.

Each tenant owns its descriptor history, transaction buffer, pipeline,
destination, state directory and table rules. A router hands every record
to the tenant whose database wrote it. The slot's flush position is the
least any attached tenant can resume from.

## Configure

Declare `[tenants]` and one `[tenant.<id>]` table per client. A tenant table
carries `dbname` plus the sections a single-database config would carry at
the top level: `[destination]`, `[snowflake]` or `[ch]`, `[stream]`,
`[table.*]`, `[namespace.*]`, `[runtime_config]`, `[system_columns]`,
`[toast]`. Cluster-wide sections stay at the top: `[source]` (endpoint,
credentials, slot and the **admin database** in `dbname`), `[memory]`,
`[bootstrap]`, `[backup]`, `[snowflake_policy]`.

```toml
[source]
host = "pg.internal"
user = "walshadow_repl"
dbname = "postgres"          # admin database the pump connects to
sslmode = "verify-full"
slot = "walshadow_cluster"

[tenants]
stall_timeout_secs = 300     # evict a tenant whose queue refuses records this long
max_lag_bytes = 21474836480  # evict a tenant trailing the pump by more (optional)
# retry_initial_backoff_secs = 60  # enable automatic retries after eviction
# retry_max_backoff_secs = 3600    # backoff cap, default max(initial, 3600)
decoder_pool_size = 2        # per-tenant pool defaults
inserter_pool_size = 2
bridge_workers = 2           # shadow bridge workers per tenant database
capacity = 64                # tenant pools shadow reserves worker slots for
```

Put each tenant in its own fragment, `<config>.d/60-tenant-<id>.toml`, so
`ctl tenant` can manage it:

```toml
[tenant.acme]
dbname = "acme"
initial_load = "copy"        # for tables in scope when it attaches
# max_lag_bytes = …           # overrides [tenants]
# state = "detached"          # keep configured, stop replicating

[tenant.acme.destination]
kind = "snowflake"

[tenant.acme.snowflake]
account_url = "https://org-acct.snowflakecomputing.com/"
user = "WALSHADOW_ACME"
role = "WALSHADOW_ACME"
warehouse = "WALSHADOW_WH"
database = "ACME"
ack_after = "apply"          # or "outbox", see below
[tenant.acme.snowflake.auth]
method = "jwt"
account = "ORG-ACCT"
private_key_file = "/run/secrets/walshadow/acme.p8"
# public_key_fingerprint = "SHA256:…" # optional; derived from the key
[tenant.acme.snowflake.state]
directory = "/var/lib/walshadow/snowflake/acme"
max_bytes = 10737418240
[tenant.acme.snowflake.stage]
bucket = "walshadow-stage"
prefix = "acme"
region = "us-east-2"
name = "ACME.WALSHADOW_INTERNAL.WALSHADOW_STAGE"

[tenant.acme.stream]
replicate_all = true
```

Tenant ids are 1–63 characters of `[a-z0-9_-]`; `default` is reserved for
the implicit single-database tenant. Two tenants may not follow
one database. With no `[tenants]` and no `[tenant.*]` the daemon runs the
single-database layout unchanged.

### Destinations

Tenants write disjoint destinations, so no table, channel, receipt or state
lock is ever shared. The daemon and `ctl` refuse a config where two tenants:

- write one Snowflake database (account and database), whatever their
  `internal_schema`: public views are named per database and schema, not per
  internal schema
- share a Snowflake state directory
- reach one ClickHouse database on one host and port, through `[ch]
  database`, a namespace or table `target_database`, a named instance or a
  tee. Two tenants left at the default database collide, so give each its own

A route a tenant's runtime config rows (`config_table`, `config_namespace`)
resolve outside its reserved ClickHouse databases is refused before publishing
an existing mapping. The prior snapshot remains in effect and the rejection is
logged. Creating a new destination outside these scopes fails the tenant's DDL
and evicts it. Reservations are fixed at attachment: detach and re-attach to
expand them after updating the tenant config.

Snowflake replicates each declarative partition as a table of its own, as
before partition routing existed; `route`, `tee`, `target_instance` and
`[ch.instances]` are ClickHouse-only and refused with a Snowflake
destination.

The replication role needs `CONNECT` on every tenant database and the
privileges a single-database deployment needs there (runtime-config tables,
`COPY` initial loads).

### Standby COPY

Set `[source] replica_host` or `replica_user` to route bulk reads to a hot
standby. Grant the standby login `REPLICATION`, `CONNECT` on each tenant
database, `USAGE` on selected schemas and `SELECT` on selected tables.
For tables with row security, use a login exempt from their policies.
COPY sets `row_security = off` to prevent silently omitting rows.
Allow both physical replication and SQL connections in `pg_hba.conf`.
COPY uses the default access to `pg_stat_replication` and
`pg_stat_wal_receiver`. It needs no `pg_read_all_stats` membership or
`EXECUTE` on `pg_control_system()` or `pg_control_checkpoint()`.

When COPY seeds the TOAST mirror (default `clickhouse` mode), grant
`USAGE` on schema `pg_toast` and `SELECT` on each selected table's TOAST
heap. Find the heap with `SELECT reltoastrelid::regclass FROM pg_class
WHERE oid = 'app.orders'::regclass AND reltoastrelid <> 0`.

Reserve one WAL sender on the standby per concurrent COPY, in addition to
other replication clients. Route both connections to the same standby.
COPY checks the replication connection's identity and WAL history against
the source and refuses to read from the primary if verification fails.

## Manage tenants

```bash
walshadow-stream ctl tenant list
walshadow-stream ctl tenant add acme --dbname acme --spec acme.toml
walshadow-stream ctl tenant show acme
walshadow-stream ctl tenant update acme --dbname acme --spec acme.toml
walshadow-stream ctl tenant detach acme
walshadow-stream ctl tenant attach acme
walshadow-stream ctl tenant remove acme
walshadow-stream ctl --tenant acme tables          # table commands in one tenant
walshadow-stream ctl --tenant acme add public orders --initial-load copy
```

A spec holds the tenant's sections without the `tenant.<id>.` prefix
(`[snowflake]`, `[stream]`, `[table.public.orders]`, …); `--spec -` reads
stdin. Every change is validated against the whole merged config before it
lands, then reloaded; SIGHUP after editing fragments by hand does the same.
Run `walshadow-stream validate --config <path>` in CI or pre-install hooks to
run the config-parsing and destination checks boot and reload run against root
config, `.d` fragments and tenant declarations offline; with `registry = "sql"`,
it validates the mirrored `70-registry.toml` if present without connecting to
PostgreSQL. It fails when neither the path nor its `.d` fragments exist, so a
mistyped path does not pass. Checks needing CLI arguments, files or connections
(key and state files, the TOAST dir, the bridge database seat limit, bootstrap
resolution) run only at startup.

| Change | Effect |
|---|---|
| New tenant | Attaches mid-stream, primes, initial-loads its tables, then streams |
| Table rules, pause-free tuning | Applies live through the tenant's own reload |
| Snowflake role, warehouse, user, credential files, statement timeout | Applies live |
| `dbname`, or Snowflake account, database, internal schema, stage, schema mapping | Detaches and re-attaches with fresh initial loads: durable state is bound to them |
| Snowflake channels, pools, merge interval, state, `ack_after`, `landing_tables` | Rejected until restart |
| `state = "detached"` / `ctl tenant detach` | Stops routing, stops holding WAL, keeps the destination |
| Removal | Same as detach, and forgets the tenant |

### SQL registry

Instead of config fragments, the registry can be rows in the admin database,
which fits provisioning systems that already write SQL:

```toml
[tenants]
registry = "sql"
registry_schema = "walshadow"   # table walshadow.tenant, created on first use
registry_poll_secs = 10
```

`ctl tenant` then writes rows; rows written directly take effect within one
poll. Columns: `id`, `dbname`, `spec` (the tenant table as TOML, without
`dbname`), `state` (`active` or `detached`). The daemon mirrors the rows into
`<config>.d/70-registry.toml`; edit the table, not the mirror. Keep
credentials as file references in the spec, as in config.

## How attaching works

A tenant added while the daemon streams gets no special slot or snapshot:

1. At a position the pump has routed every earlier record up to and shadow
   has replayed, walshadow seeds the tenant's descriptor history from
   shadow's catalog and starts routing its records, with nothing in scope.
2. It reads `F = pg_snapshot_xmax(pg_current_snapshot())`, waits until
   `pg_snapshot_xmin(...) ≥ F`, and takes `S = pg_current_wal_lsn()`. Every
   commit after `S` belongs to a transaction the tenant saw whole.
3. Once the pump passes `S`, the tenant's tables opt in with their initial
   loads, bounded at the next barrier past `S`, exactly like
   [table opt-ins](table-selection.md#choose-initial-load). Commits before
   `S` drain as nothing; the initial load covers them.

Tables in scope at `S` and their initial loads persist in
`<spill-dir>/tenants/<id>/tenant.toml`, so a restart resumes unfinished
loads and never re-primes an active tenant. A long-running or prepared
transaction delays priming; the daemon logs what it waits for every minute.

Use `copy` (default) or `none` for tenants. `base_backup` and `object_store`
initial loads read the whole cluster, which for one client database is
rarely worth it.

## Isolation and WAL retention

One slot is shared, so a tenant that cannot keep up would hold WAL on the
primary for every tenant. Three limits keep one client from affecting the
rest:

- A tenant whose queue refuses records, or whose flush, idle or close step
  blocks, for `stall_timeout_secs` is evicted.
- A tenant whose resume floor trails the pump by more than `max_lag_bytes`
  is evicted. Without `max_lag_bytes`, set in `[tenants]` or per tenant, a
  slow tenant holds WAL until it catches up or stalls.
- A tenant whose pipeline fails, in any callback, is evicted. In the
  single-database layout a pipeline error still stops the daemon, as before.

At startup all tenants with active cursors share one `stall_timeout_secs`
budget for retrying transient ClickHouse, source and shadow failures. A
successful retry preserves the cursor. When another retry would exceed the
budget, the affected tenant follows the open-failure policy below. Each
remaining tenant still gets its first attempt. New attachments wait in the
queue during an outage so other tenants can keep streaming. The daemon requests
shadow bridge workers only for databases being opened or already attached.
It releases those workers on eviction or detach.

An evicted tenant is detached and quarantined. It stops holding WAL.
`tenant.toml` persists the reason class, sanitized detail (up to 512 bytes),
detach time, quarantine state and next retry time. Details containing URLs
or password assignments are withheld. Every eviction remains quarantined
by default across config reloads, SIGHUP, registry polls and daemon restarts.
Fixing the config and
reloading does not immediately re-attach a quarantined tenant. `ctl tenant
attach`, `ctl tenant remove` followed by `ctl tenant add`, a detach observed by
the session followed by setting `state = "active"`, or a scheduled retry clears
quarantine and re-attaches with fresh initial loads. Direct registry or config
edits that remove and re-add a tenant between reconciles require
`ctl tenant attach`.
Legacy `tenant.toml` files without quarantine fields re-attach once after
upgrade without migration. The other tenants never stop.

Set `[tenants] retry_initial_backoff_secs` (and optionally
`retry_max_backoff_secs`, default `max(retry_initial_backoff_secs, 3600)`) to
retry all quarantined tenants automatically with exponential backoff capped at the
max. The next retry time
persists in `tenant.toml` across restarts. The backoff count resets only after
the tenant stays active for `retry_max_backoff_secs` (or 3600s when no backoff
is configured), or on an operator clear as described above. Operator detaches (`ctl tenant detach` or
`state = "detached"`) are not evictions and never auto-retry. When an operator detaches a
quarantined tenant, the current reason in metrics and `ctl tenant list` is
`operator`. The saved state retains the earlier eviction for diagnosis.

`ctl tenant list` shows the detach timestamp and reason for detached tenants.
A tenant with an unreadable state file reports phase `unreadable` and cannot
attach or retry until a reload reads the state or an operator runs `ctl tenant attach`.

`ack_after = "outbox"` (Snowflake) acknowledges a batch once it is fsynced
in the tenant's local outbox and applies it in the background. A Snowflake
outage then fills that tenant's state directory, bounded by
`state.max_bytes`, instead of holding the primary's WAL. The state
directory then holds rows no other copy has: put it on durable, backed-up
storage. The default, `apply`, acknowledges after the verified apply
receipt.

## Monitor

Tenant mode samples pipeline metrics at most once a second. Each tenant has
a `tenant` label. Daemon-wide pipeline metrics aggregate across tenants.

Each scrape shows up to 20 source tables by inserted rows and 20 by unmapped
rows. Decoder skips retain up to 20 series per reason. A table can leave
the list as rankings change. Use aggregate counters for totals.
The status log reports the attached count and up to three tenants with the
largest resume lag. Queue depth breaks ties, then tenant ID. Use the
per-tenant metrics for the full list.

- Counters, histograms and `walshadow_worker_seconds_total` sum attached
  tenants plus a session baseline folded in on detach, so detaching or
  re-attaching a tenant never resets an aggregate counter. Shared emitter
  counters (`walshadow_emitter_rows_total`, `walshadow_emitter_blocks_total`,
  `walshadow_emitter_xacts_total`, `walshadow_emitter_unsupported_relations_total`)
  sum separately per `destination` label, keeping a retired baseline per
  destination.
- `walshadow_oracle_*_total` also includes the bootstrap oracle, so it can
  exceed the sum of `walshadow_tenant_oracle_*_total`.
- Gauges sum attached tenants only.
- `walshadow_resident_payload_peak_bytes` tracks the maximum of its prior
  value, the summed current residency across ticks and every tenant's own
  budget peak, so it never reads below one tenant's peak.
- `walshadow_position_lsn{at="decoder_commit"}` takes the minimum non-zero
  drain position across attached tenants.
- `walshadow_commit_timestamp_seconds{at="ack"}` reports the commit timestamp
  of the attached tenant with the lowest ack LSN (taking the maximum timestamp
  when several share that LSN), skipping tenants without an acknowledged commit
  and idle tenants whose ack moved past their last commit on heartbeats while
  any active or lagging tenant has a timestamp. When every attached tenant with
  a timestamp is idle on heartbeats, it reports the newest acknowledged commit
  timestamp among them.

Every declared tenant (`priming`, `active`, `pending`, `detached` or `unreadable`) exports:

| Metric | Meaning |
|---|---|
| `walshadow_tenant_info{tenant,dbname,phase,destination}` | `priming`, `active`, `pending`, `detached` or `unreadable`, and `clickhouse` or `snowflake` |
| `walshadow_tenant_detach_reason{tenant,reason}` | One series with value `1` for the current reason of each detached tenant (`stall`, `lag`, `error`, `open`, `attach`, `operator`) |
| `walshadow_tenant_evictions_total{tenant,reason}` | Cumulative evictions by cause (`stall`, `lag`, `error`, `open`, `attach`) |
| `walshadow_tenant_lag_bytes` | Pump position minus the tenant's resume floor |
| `walshadow_tenant_max_lag_bytes` | Configured lag limit, including tenant overrides. Absent when unset |
| `walshadow_tenant_resume_safe_lsn` | What the slot holds back to for this tenant |
| `walshadow_tenant_ack_lsn` | Contiguous destination acknowledgment |
| `walshadow_tenant_ack_commit_timestamp_seconds` | Highest acknowledged source commit time (Unix seconds, high-water mark); absent until a commit is acknowledged |
| `walshadow_tenant_replication_latency_seconds` | Commit-to-acknowledgment latency histogram per confirmed commit (1 ms doubling to 131 s) |
| `walshadow_tenant_queue_depth` | Records waiting for the tenant's decoder |
| `walshadow_tenant_xacts_active` | Transactions the tenant buffers |
| `walshadow_tenant_rows_emitted_total` | Rows delivered |
| `walshadow_tenant_backfill_copy_rows` | Rows its COPY initial loads shipped |

`walshadow_tenant_ack_commit_timestamp_seconds` holds the highest acknowledged
source commit time (high-water mark) for that tenant and advances only when a
commit for it is acknowledged; restarting the daemon clears it until the next
commit is acknowledged. While a tenant's database is idle, the gauge holds that
high-water mark even as `walshadow_tenant_ack_lsn` moves over idle WAL, so
`time() - walshadow_tenant_ack_commit_timestamp_seconds` grows with database
idleness unless periodic heartbeat writes keep it moving. Initial loads, table
backfills and aborts do not move the gauge or record samples in
`walshadow_tenant_replication_latency_seconds`. While a tenant is priming,
commits in its database can advance the gauge before its initial loads reach the
destination; watch the tenant's phase and initial-load progress alongside it.
With Snowflake `ack_after = "outbox"`, acknowledgment happens on local outbox
fsync, so both series measure commit to outbox durability rather than commit to
Snowflake apply; they can keep advancing during a Snowflake outage while the
outbox accepts batches, and acknowledgments stall once the outbox reaches
`state.max_bytes`.

Attached tenants (`priming` and `active`) also export:

| Metric | Meaning |
|---|---|
| `walshadow_tenant_decoder_commit_lsn` | Highest commit drained for this tenant |
| `walshadow_tenant_xact_bytes_in_memory` | Allocated bytes across buffered transactions |
| `walshadow_tenant_spill_xacts_active` | Buffered transactions with active spill files |
| `walshadow_tenant_spill_bytes_active` | Bytes held in active transaction spill files |
| `walshadow_tenant_drain_resident_bytes` | Resident bytes inside an active commit drain |
| `walshadow_tenant_toast_xact_spool_bytes` | Bytes in transaction TOAST body spool files |
| `walshadow_tenant_resident_payload_bytes` | Bytes held by live memory-budget permits |
| `walshadow_tenant_memory_budget_waits_total` | Budget acquisitions that waited for release |
| `walshadow_tenant_memory_budget_overshoots_total` | Requests admitted above a budget compartment |
| `walshadow_tenant_buffer_bytes{tenant,buffer}` | Insert pipeline `insert_output` and `batcher_open` bytes |
| `walshadow_tenant_oracle_blocks_total` | Oracle Native blocks returned and validated |
| `walshadow_tenant_oracle_rows_total` | Rows carried by oracle blocks |
| `walshadow_tenant_oracle_errors_total` | Oracle request, transport or validation failures |
| `walshadow_tenant_oracle_conversion_errors_total` | Oracle requests failed on an unconvertible PG Datum |

Alert on `walshadow_tenant_lag_bytes` approaching `max_lag_bytes`, and on
`phase="detached"` for a tenant you expect active.

## Compare a standby with Snowflake

Build the reader from the repository root with
`cargo build --locked --manifest-path tools/reconcile/Cargo.toml`.
Copy [example.toml](../tools/reconcile/example.toml) to a private location.
Use one config per active tenant and source namespace. Match names and
case to the tenant's actual PostgreSQL database and Snowflake public views.

1. On a physical standby use a dedicated non-superuser, with `CONNECT`,
   schema `USAGE` and `SELECT` only on the comparison tables. Verify that it
   can execute `pg_control_system()` and `pg_control_checkpoint()` for the
   cluster identity check. Set `postgres.password_file` and
   `postgres.sslrootcert` to the password and CA files. Use a DNS name
   covered by the standby certificate.
2. Give the Snowflake role `USAGE` on the database, public-view schema and
   a small reader warehouse, plus `SELECT` on just the views being checked.
   Set `snowflake.auth.private_key_file` for the configured JWT user.
   The reader reuses a signed token for up to 14 minutes per run, then
   rereads the key and signs a new token. For OAuth replace that section
   with `method = "oauth"` and `token_file`. Each request reads the token file.
   Restrict all credential files to the reader.
3. Put a trusted HTTPS reverse proxy in front of the daemon's plain HTTP
   `/metrics` endpoint. Restrict access to the reader and serve the raw
   response without redirects. Set the root `metrics_url` to that URL. If
   using private roots, `https_ca_file` at the root must contain the CAs for
   both the proxy and Snowflake. It replaces the default HTTPS trust store.

Run a small table first. The default limits per table and side are 10,000
rows and 32 MiB. Each pass checks one extra row. Exceeding `--max-rows`
fails the run without reporting a partial comparison. Check standby load
and warehouse credits before increasing the limit. Use `--rows-per-second`
to pace standby reads.

```sh
tools/reconcile/target/debug/walshadow-reconcile \
  --config /run/secrets/reconcile.toml --tenant test \
  --table public.orders --snowflake-database TRIAL --snowflake-schema Public \
  --max-rows 10000 --rows-per-second 500
```

A difference is checked again after `--settle-secs` (default 30). Exit 0
means equal, 1 confirms a difference, 2 means the comparison failed or was
incomplete, and 3 means the reads have not settled. Check replication lag
and retry an unsettled run. Use `--oracle` only with a quiet source, the
matching `--metrics-url` and a `--target-lsn` covered by tenant acknowledgment
and standby replay. Missing delivery metrics fail the check.

### Schedule read-only reconciliation

Build `cargo build --release --locked --manifest-path tools/reconcile/Cargo.toml`.
Put `walshadow-reconcile` on PATH and install `prometheus-client` from
[monitoring requirements](../monitoring/requirements.txt). Copy
[reconcile.toml](../monitoring/reconcile.toml) outside the repo. Give each
tenant and PostgreSQL schema a [reader config](../tools/reconcile/example.toml)
with a standby, SELECT-only roles and absolute credential paths. Map each
table to a size. Set intervals up to one day, longer than two scans and
settlement. Size row and byte limits for the full table. The CLI prints
JSON. Only the scheduled runner exports comparison metrics.

Each pass holds a read-only `REPEATABLE READ` snapshot on the standby.
At the default 1,000 rows per second, allow about 100 seconds for
100,000 rows or 17 minutes for one million, plus query overhead. A
difference triggers a second pass after settlement. Set `timeout_secs`
for both passes, the Snowflake reads and `settle_secs`. The default
300-second timeout cannot cover a million-row pass.

With `hot_standby_feedback=on`, long snapshots can delay vacuum cleanup
on the primary and increase bloat. With feedback off, WAL replay can
cancel conflicting reads, which return exit 2. A larger
`max_standby_streaming_delay` trades fewer cancellations for more replay
lag. The limit applies to total replay delay for streamed WAL across
queries. Stagger separate schedules for large tables and watch
replay lag, recovery conflicts and primary vacuum progress before
expanding coverage.

```bash
python3 monitoring/reconcile.py /etc/walshadow/schedule.toml inventory reconciliation.rules.yaml
promtool check rules --lint-fatal reconciliation.rules.yaml
python3 monitoring/reconcile.py /etc/walshadow/schedule.toml run
```

Opt in by loading the generated inventory alongside [rules.yaml](../monitoring/rules.yaml)
in Prometheus. Keep one inventory file per schedule. When tables change,
pass the same file to `inventory` and reload Prometheus. The command replaces
the file atomically and keeps the original start time for each cluster,
tenant, schema and table. Removing a table and adding it back starts a new
interval. Leave the file in place across runner restarts.

Scrape `127.0.0.1:9492/metrics` as `walshadow-reconcile` with `cluster`
matching the schedule. Scrape and evaluate every 15s. Retain more than 48h
of Prometheus history for daily jobs. The rules combine the last 30 minutes
of scrapes with maxima recorded every 15 minutes to bridge gaps without
scanning two days of raw samples.
Run one copy per schedule. It starts at most two comparisons at once and
skips missed ticks for busy tables.

### Investigate a reconciliation mismatch

`ReconciliationMismatch` pages on a difference that survives the CLI's
second read (exit 1). The runner keeps `walshadow_reconcile_last_mismatch_timestamp`
even when a comparison returns equal before the next scrape. The page stays
active for at least 90s from confirmation to cover scrape and evaluation
delays and Alertmanager's default 30s group wait. After that, a newer equal
result or two intervals without a settled result clears it. A missed scrape
alone does not clear it.

Check the latest `walshadow_reconcile_mismatched_rows`, standby replay,
tenant delivery lag, reader mapping and the public view. Repeat the read-only
comparison with the same limits and settlement delay. Escalate persistent
differences before repair.

### Restore scheduled reconciliation

`ReconciliationNotRunning` tickets after two table intervals since the last
settled result or the table's first inventory entry. Check the runner,
scrape labels, reader access, timeouts and scan limits. Errors (exit 2)
and changing rows (exit 3) leave the last result untouched. On repeated
exit 2, check the runner's error message and standby conflict counts.
Repeated cancellations can trigger this ticket. Confirm
`walshadow_reconcile_last_success_timestamp` advances on exit 0 or 1.

## Monitor with Prometheus and Grafana

Use [the scrape example](../monitoring/prometheus.yml) for one source.
Replace the target addresses and labels. Give every job the same `cluster`,
the source cluster ID. Repeat the target groups for other sources. For
Kubernetes discovery, set `job`, `cluster` and `walshadow_release` with
endpoint relabelings and keep `namespace` and `pod` on the daemon and
reloader. Scrape each endpoint once. Remove the reloader target if disabled.
Set the same `kubernetes_cluster` label on the daemon, reloader,
kube-state-metrics and kubelet volume scrapes for each Kubernetes cluster.
Use distinct values across clusters, even when namespace and release names match.
Keep `cluster` for the PostgreSQL source on Walshadow jobs.

Kubernetes needs a chart with the PodMonitor relabelings and reload sidecar
from [#45](https://github.com/k16-solutions/walshadow/pull/45), or an equivalent
PodMonitor. Check the target labels in Prometheus before enabling alerts.
If the sidecar is absent, omit its scrape and the `ConfigReload*` rules.

1. Run postgres_exporter 0.18.1 against the primary with
   the [read-only login settings](../monitoring/postgres-exporter.yaml) and set
   `walshadow.monitor_slot` to the expected physical slot. Disable unused
   collectors to avoid scanning every tenant database on each scrape.
   Use the same Bash flags as [the scrape test](../monitoring/test-postgres.sh).

   ```bash
   postgres_exporter --extend.query-path=monitoring/postgres-exporter.yaml \
     --disable-default-metrics --disable-settings-metrics \
     --no-collector.{database,locks,replication,replication_slot,roles,stat_bgwriter,stat_database,stat_progress_vacuum,stat_user_tables,statio_user_tables,wal}
   ```
2. Install `monitoring/requirements.txt` in a Python 3.12 virtual environment.
   Set up separate read-only Snowflake connector profiles as described in
   [heartbeat.toml](../monitoring/heartbeat.toml) and
   [account.toml](../monitoring/account.toml). Match tenant IDs and quoted view
   names to the replication configuration. Run the example commands on the
   Prometheus host. Both exporters bind to loopback and reuse their sessions.

   Give each profile USAGE on a separate X-Small monitoring warehouse, shown
   as `WALSHADOW_MONITOR_XS`. This keeps probes out of the replication queue.
   Set `account.monitored_warehouse` to the replication warehouse whose credits
   and query tags you track. Older configs default to the connection warehouse.
   Scope the account reader to the `SNOWFLAKE.USAGE_VIEWER` and
   `SNOWFLAKE.GOVERNANCE_VIEWER` database roles. These grant access to metering
   and query history, including account-wide SQL text. Restrict the profile and
   keep it separate from the heartbeat reader.
3. For an authorized staging source, apply [role.sql](../tools/heartbeat/role.sql)
   once and provision its restricted login separately. Run
   `psql -v replication_role=NAME -f tools/heartbeat/install.sql` in each approved
   tenant database. Use [the writer config](../tools/heartbeat/example.toml)
   for both the writer and heartbeat exporter. Review and apply the replication
   rules from `python3 -m tools.heartbeat.writer CONFIG tables`. Once the view
   exists, run `python3 -m tools.heartbeat.writer CONFIG --authorization /run/heartbeat/authorization.toml run`
   with a [separately provisioned authorization file](../tools/heartbeat/authorization.example.toml).
   The writer holds one verified PostgreSQL connection per database. Budget
   one backend per tenant and confirm the connection limit before rollout.
   A timestamp over one second ahead of the exporter fails the probe.
   Check both clocks before investigating delivery.

   The default `interval_seconds = 15` updates even idle databases. Each tenant
   can trigger a load and MERGE every 15 seconds at the default merge interval.
   This keeps replication compute awake. Probes every 15 seconds can keep the
   monitoring warehouse awake too. For large staging fleets, increase
   `interval_seconds` and account for the coarser resolution in the 60-second
   freshness threshold and burn-rate tests. Keep writer updates at least
   15 seconds apart.
4. Put [rules.yaml](../monitoring/rules.yaml) next to the Prometheus config.
   Run `promtool check config monitoring/prometheus.yml` against the edited
   example, reload Prometheus and verify `up{cluster="staging-pg-a"}` with
   your cluster ID. Check every configured tenant reports
   `heartbeat_probe_success == 1` and a nonnegative age.
   `TenantLagNearEviction` uses each tenant's effective `max_lag_bytes`.
   A tenant without a positive limit has no lag percentage alert.
5. In Grafana, import all five [dashboard JSON files](../monitoring/dashboards)
   with their original UIDs. Open the fleet dashboard, select the Prometheus
   data source and source cluster, then follow its links to the other views.

## Shadow

Each tenant database gets its own pool of bridge workers in shadow, started
and stopped by a launcher as tenants come and go (`walshadow.tenant_databases`
in `walshadow_tenants.conf`, reloaded live). `capacity` reserves
`max_worker_processes` slots up front, since that setting needs a shadow
restart to change. An external, operator-managed shadow must load the
module and list tenant databases itself.

## Current limits

- A tenant follows exactly one database. `[database.*]` sections are
  refused in either layout ([several databases](multi-database.md)).
- Changing which ClickHouse databases a tenant's config reaches takes effect
  when the tenant re-attaches or the daemon restarts; until then its DDL
  stays inside the databases it opened with.
- `[toast] mode = "shadow"` and the local store (`mode = "local"` or
  `new_mode = "local"`) are single-database only.
- Greenfield bootstrap with tenants builds shadow only (`direct` mode);
  tenants then initial-load with `copy`.
- `--start-lsn` is single-database only.
- Moving from the single-database layout to tenants starts tenants afresh:
  declare the database as a tenant and let it initial-load.
