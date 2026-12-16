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

[bootstrap]
copy_concurrency = 8         # row COPY sessions across all tenants

[tenants]
stall_timeout_secs = 300     # evict a tenant whose queue refuses records this long
max_lag_bytes = 21474836480  # evict a tenant trailing the pump by more (optional)
# retry_initial_backoff_secs = 60  # enable automatic retries after eviction
# retry_max_backoff_secs = 3600    # backoff cap, default max(initial, 3600)
decoder_pool_size = 2        # per-tenant pool defaults
inserter_pool_size = 2
bridge_workers = 2           # shadow bridge workers per tenant database
capacity = 64                # shadow bridge pools, maximum 256
# max_resident_bytes = 2147483648  # optional shared buffer budget, 2 GiB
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

Snowflake accounts compare by HTTPS origin. Host case, a trailing `/` and
an explicit `:443` neither create a distinct destination nor trigger a fresh
initial load. See [Snowflake state ownership](snowflake.md) before upgrading.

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
mistyped path does not pass. With `credential_dir`, validation checks existing
path components and symlinks without reading credentials. Credential contents,
state files, the TOAST dir, the bridge database seat limit and bootstrap
resolution are checked at startup or when used.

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

`ctl tenant` writes rows with `id`, `dbname`, `spec` (the tenant table as
TOML, without `dbname` or `state`) and `state` (`active` or `detached`). Edit
the table directly or use `ctl tenant`. The daemon owns the generated
`<config>.d/70-registry.toml` mirror. Keep credentials as file references
and set the operator's [Snowflake policy](snowflake.md).

Treat registry writers as trusted operators. The daemon creates the table
and revokes table privileges from `PUBLIC` on creation and whenever a later
sync observes a public grant. Audit existing grants and role
memberships separately. If another role provisions tenants, grant only that
role `USAGE` on the schema and the required `SELECT`, `INSERT`, `UPDATE` and
`DELETE` privileges on the table.

A poll commits its SQL snapshot before checking files or publishing the
mirror. A control command keeps validation inside its five-second transaction
budget so invalid changes roll back. Statements have a two-second timeout.

Each poll checks the rows against the current policy, tenant limits, other
destinations and operator fragments before replacing the mirror. An invalid
new row stays out. An invalid edit keeps the previous declaration in effect
only while it still passes validation. Valid changes to other tenants still
apply. Deleting a row removes its mirrored declaration. If the current policy
invalidates the mirror while the daemon is down, startup polls SQL and checks
the rebuilt mirror before attaching tenants.

Check `ctl tenant list` for `REGISTRY_ERROR`. A new rejected row shows
`rejected` as its phase. A tenant still running its previous declaration
keeps its live phase. The daemon logs the tenant id and a reason without the
spec. Correct or remove the row to clear the error on the next successful poll.
The `ctl` commands validate changes in the SQL transaction. If publishing the
mirror or reloading fails after commit, the error says the change was saved
in SQL. Check the row before retrying.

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

## Cluster load limits

### Upgrade notes

When upgrading from per-database COPY limits, check `[bootstrap] copy_concurrency`.
The default now allows eight concurrent row COPY sessions across the entire
daemon, even without a memory cap. New attaches, retries and backup fallbacks
can queue behind another tenant's load. Allow one additional source session
for TOAST seeds. Live apply waits for a table's seed at opt-in, so seeds
share a separate slot and can run while all row COPY slots are busy.

Set `[tenants] capacity` to at most 256 before upgrading. Larger values
exceed the bridge worker limit and now fail startup.

### Memory budget

Set `[tenants] max_resident_bytes` to budget transaction buffers, decoded
payloads and insert output together. Omit it to keep independent per-tenant
memory limits. Restart to change either shared limit, or to change
`capacity` while a memory limit is in effect.

- Each tenant spills above the smaller of `--xact-buffer-max` and one third
  of the budget divided by `capacity`. Empty slots keep their share so a
  live attach never has to shrink another tenant's transaction buffer.
- The remainder splits equally between shared payload and output pools.
  Each reserves half for work needed to finish an admitted batch. The
  daemon reduces drain, TOAST body and live batch sizes to fit. The payload
  admission share must exceed the 16 MiB TOAST spool threshold.
- Each tenant can reserve at most half the admission bytes in each pool,
  shared across its workers and concurrent loads. Smaller local limits still
  apply. When a shared pool fills, a tenant holding less
  memory can pass a heavier waiter once. The existing stall and lag limits
  still apply to a tenant that stops making progress.

Leave room for shadow, WAL queues, planning, COPY channels, allocator
overhead and destination libraries when setting a pod limit. An oversized
row or a value that grows during encoding can exceed a reservation so its
owner can finish.

### Sizing example

For ClickHouse, divide shared payload admission by `capacity` to estimate
the threshold that flushes all open tables. Divide again by
`inserter_pool_size` for the per-table INSERT threshold. With a 2 GiB
budget, one third reserved for transactions, `capacity = 64` and two
inserters, these thresholds are about 5.3 MiB and 2.7 MiB. They apply
even with one active tenant so new attaches leave running batches alone.
High capacity can produce more small parts to merge. Local limits, TOAST
headroom, row counts and flush timers can reduce block sizes further.

A local PostgreSQL 18 and ClickHouse run used three COPY slots, one bridge
worker per tenant, `capacity = 100`, a 2 GiB shared budget and a 3 MiB
transaction limit. Each database seeded 50 rows, then held one transaction
inserting 5,000 rows with a 1,000-byte text field. All tenants spilled
before committing together. Allow roughly 2.3 MiB of buffered transaction
data and 2.9 MiB of scratch per tenant at that point for this workload.

| Active databases | Verified rows | Peak sampled budget usage | Daemon peak RSS |
|---:|---:|---:|---:|
| 10 | 50,500 | 22 MiB | 313 MiB |
| 50 | 252,500 | 112 MiB | 522 MiB |
| 100 | 505,000 | 224 MiB | 845 MiB |

With 53 databases, `capacity = 64` and a 576 MiB shared budget, the
daemon waited for memory 109 times, delivered all 267,650 rows with no
reservation overshoots and reached 681 MiB RSS. Short peaks between
samples can cause waits even when observed usage stays below the limit.
Size the pod against measured RSS plus shadow and headroom. Repeat with
representative transactions and destinations before sizing a deployment.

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

While a Snowflake tenant with a `max_lag_bytes` limit retries a transient
Snowflake or S3 outage, its full decoder queue spills incoming records to
temporary files in the tenant's `--scratch-dir` directory. The pump keeps
feeding other tenants. The worker drains the backlog in order when delivery
resumes. Spilling never acknowledges WAL. A restart replays unacknowledged
records from the retained WAL. Size the scratch volume for up to
`max_lag_bytes` of backlog. The lag limit evicts a tenant whose outage
outlasts it, and a failed spill or a stalled tenant with a hard apply error
can still cause eviction. Without a lag limit the queue blocks and
`stall_timeout_secs` applies. The tenant reads its limit when it opens.

At startup the daemon retries transient source, shadow and destination
failures in rounds. While no saved tenant can resume, it keeps the original
cursors and retries with a delay of up to ten seconds. Recovery does not
start a fresh initial load. The pump waits during this outage, so monitor
WAL retention. Once the first saved tenant opens, the remaining tenants
share one `stall_timeout_secs` retry budget. An isolated failure past
that budget follows the open-failure policy below, so one unavailable
tenant cannot indefinitely delay the tenants that recovered.
New attachments wait in the queue during an outage so other tenants can keep
streaming. The daemon requests shadow bridge workers only for databases
being opened or already attached.
It releases those workers on eviction or detach.

An evicted tenant is detached and quarantined. It stops holding WAL.
`tenant.toml` persists the reason class, sanitized detail (up to 512 bytes),
detach time, quarantine state and next retry time. Diagnostics retain login
errors and endpoint names while masking URL user information, query strings,
credential assignments, authorization headers and private keys. Every eviction
remains quarantined by default across config reloads, SIGHUP, registry polls and daemon restarts.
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
outage then fills that tenant's state directory up to `state.max_bytes`.
Once full, further batches wait and the primary retains their WAL. The state
directory then holds rows no other copy has: put it on durable, backed-up
storage. The default, `apply`, acknowledges after the verified apply
receipt.

## Collect daemon logs

`walshadow-stream` writes text logs to stderr by default. Add
`--log-format json` to the daemon command for one JSON object per line.
Use `--log-format text` to select text explicitly. Both formats use
`RUST_LOG` (default `warn,walshadow=info`). OTLP trace export is independent.

Filter on `target` and `level`. Tenant lifecycle events carry `fields.tenant`.
Snowflake delivery events add `fields.table` and `fields.batch` when known.
Match the durable batch ID across retries and recovery. Retry events carry
`fields.reason_class` and, for HTTP responses, `fields.status`. For example,
`receipt_missing` means no apply receipt was found after commit.
`receipt_mismatch` means the row counts disagree. A tenant-wide preflight
has neither a table nor a batch. Check `fields.sanitized_error` for the
cause of a retry, cleanup or prewarm failure. To see each successful batch,
set `RUST_LOG=warn,walshadow=info,walshadow::snowflake=debug`.

```sh
jq 'select(.fields.tenant == "acme") | [.timestamp, .level, .fields.table, .fields.batch, .fields.message]' daemon.jsonl
```

JSON omits raw errors, SQL, and dependency message bodies. Use `ctl status`
for tenant state. The flag leaves `ctl`, `init`, validation and command-line
usage diagnostics unchanged.

## Monitor

Compare `walshadow_tenants_copy_active` with `walshadow_tenants_copy_limit`
and watch the rate of `walshadow_tenants_copy_waits_total`. With a memory
budget, compare `walshadow_tenants_resident_bytes` with
`walshadow_tenants_max_resident_bytes`. A rising
`walshadow_tenants_memory_waits_total` records contention for the shared
pools. Watch `walshadow_tenants_memory_overshoots_total` for requests
that outgrow their reservations. Check `walshadow_tenants_xact_buffer_max_bytes`,
`walshadow_tenants_payload_limit_bytes` and
`walshadow_tenants_output_limit_bytes` for the effective split. Track
`walshadow_process_resident_memory_bytes` separately for pod sizing.

Alert when `walshadow_tenant_registry_rejected_rows` is nonzero. This gauge
counts rejected SQL rows at the last successful poll across all tenants.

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
