# Snowflake destination (qualification release)

The Snowflake destination is opt-in. It consumes PostgreSQL WAL into a durable local
queue, sends small batches through Snowpipe Streaming Named Channels, stages larger
batches as Parquet in S3, and applies verified batches to typed current-state tables.
ClickHouse remains the default destination. Each destination needs its own state
directory; many client databases can share one daemon and slot as
[tenants](tenants.md), each with its own Snowflake database.

The integrated path supports `none`, `copy`, `base_backup`, and `object_store`
table loads, direct and object-store bootstrap, pending backup-row visibility,
and journaled snapshot publication. TRUNCATE and compatible schema changes use
new physical generations so a stale batch cannot repopulate a cleared table.
These paths have local tests but have **not been qualified against a live
Snowflake account and source workload**. Automatic source failover, unsupported
key/type changes, and transitions the daemon cannot prove safe stop progress.
Tables require a stable, unique, non-null replica identity or primary key.

Keys support built-in booleans, integers, numeric, finite floats, binary, text,
UUIDs, and finite date/time types. Numeric scale, signed floating zero, and
blank-padded `character` keys are canonicalized. Custom key types and key
definitions requiring non-binary collation equivalence need a supported surrogate
key. Other source columns use native Snowflake booleans, numbers, binary and
date/time where lossless; unconstrained/oversized numerics, JSON, arrays, domains,
and other PostgreSQL-rendered values remain text. Nonfinite native floats,
nonfinite numeric values mapped to NUMBER, and out-of-range native date/time
values stop delivery.

[Schema changes](#snowflake-migrations) can block delivery
while an initial load or unresolved pending visibility makes a projection
unsafe. The default DROP policy retains the destination. Explicit
`drop_table_strategy = "drop"` removes the owned public view and retains
internal history. Superseded generations, landing rows, receipts and journals
currently have no automatic garbage collection.

## Read replicated views

Query the public view granted to your reader role. Select the business
columns by name. The view shows one current row per live key. A delete
removes the row from the view once applied. Internal storage retains
tombstones, which the view filters with `_WS_DELETED = FALSE`. Keep readers
out of the internal schema. Use a separate source for a history of changes.

In Grafana, open **Walshadow · Tenant**, select the source cluster and
tenant, and check **Heartbeat age**. The exporter reads the latest heartbeat
from Snowflake. Require `heartbeat_probe_success == 1` and a current
`heartbeat_freshness_seconds` sample. The supplied alerts budget 99.9% of
active samples at 60 seconds or less. Confirm the agreed target for your
deployment with the tenant owner. A missing probe leaves freshness unknown.
A fresh heartbeat alone cannot prove that another table has finished loading.

Check [migration guidance](#snowflake-migrations) before
changing a reader. A table rename can expose the new name with the old
columns briefly. A generation switch replaces the view with change tracking
enabled and copies grants. Replacement resets change history and can make
a stream stale. Pause affected consumers, check stream staleness and
dynamic table refresh history, and agree a new baseline before resuming.
Recreate stale streams from a coordinated cutover point and reconcile any
gap. Verify a successful refresh of each dependent dynamic table or
reinitialize it with the owner.

Report [stale data](operations.md#freshness-breach) or
[unexpected results](operations.md#confirmed-mismatch) privately to the
tenant owner and replication on-call. Include tenant, view, UTC time,
query ID, expected and actual counts and the last good result. Keep row
values and credentials out of the report. Request a
[new baseline](operations.md#reinitialize-after-an-incompatible-table-change)
through the same owners. During a rebuild the old view may remain readable
with stale data. Wait for a verified handoff before switching readers.

## Snowflake migrations

Before changing a replicated PostgreSQL table, check the selected schema,
table, key and downstream readers. Wait for initial loads and pending
visibility checks to finish. Share the proposed DDL privately with the
replication owner. Check the [view contract](#read-replicated-views)
for the effect on readers.

### Safe for replication

- Add a nullable column with no default or a supported constant default.
  Test how existing rows project the default. A default that requires
  PostgreSQL text rendering can block the change.
- Rename or drop a non-key column after readers stop using the old name.
  Use explicit column lists. Check streams after the view changes.
- Create an ordinary secondary index that does not supply replica identity.

### Coordinate before applying

- For a table rename, check selection rules and reserve an unused target
  name in the same destination schema. Update reader queries. Snowflake
  renames the view and replaces its projection separately, so readers can
  briefly see the new name with the old columns.
- For `TRUNCATE`, agree when readers should see an empty generation and
  how to verify later inserts. A source `DROP TABLE` retains a stale view
  by default. The explicit drop policy removes the view. Move readers first.
- Schedule rewrites such as `VACUUM FULL` and `CLUSTER` with the source
  owner. They preserve rows. Budget for locks, WAL and catch-up time.
- Check the effective key before changing `REPLICA IDENTITY`, dropping
  a constraint or dropping a unique index. Verify routing before a schema
  move. Keep replicated tables logged. `SET UNLOGGED` stops WAL coverage.

### Plan a new baseline

- Rebuild for a changed key, including a key column rename or removal,
  a column type or nullability change, or a new `NOT NULL` column even
  with a default.
- Rebuild for a move across destination schemas, reuse of a prior rename
  target, or a gap in WAL coverage. Restore logged storage first.
- Send the replication owner the tenant, source relation, old and new
  definitions, proposed window, reader dependencies and rollback plan.
  Follow [reinitialization](operations.md#reinitialize-after-an-incompatible-table-change).
  Treat the prior view as stale until the owner verifies the replacement,
  grants and subsequent writes and authorizes cutover.

### Check migration SQL in CI

Use Python 3.12 and a pinned checkout of this repository at `$WALSHADOW`.
Pass the changed UTF-8 SQL files as separate arguments.

```bash
python3 -m pip install --only-binary :all: -r "$WALSHADOW/tools/migrations/requirements.txt"
python3 "$WALSHADOW/tools/migrations/check.py" -- migrations/012_orders.sql
```

The checker parses top-level PostgreSQL 18 SQL offline. It treats every
table in the input as replicated. It cannot inspect stored code or dynamic
SQL. Review those separately. It warns on anonymous blocks and possible
key changes, including constraint and index drops. Review `DROP OWNED`
like a table drop. Any `CASCADE` drop can remove key columns, so it
warns for both rules.

For `ALTER TABLE ONLY` on a qualified table, repeat `--key public orders id`
before `--` for every primary and replica identity column. Use exact catalog
names without SQL quotes. These hints allow non-key column drops and
renames. Recursive changes still warn because a child may use a different
key. The checker discards all hints after a possible key, identity or
routing change, a drop or an anonymous block, even with an exception.

Exit 0 means no outstanding warnings. Exit 1 requires review. Exit 2 means
the check could not finish. For a planned change, put the reviewed rule
and reason on the line immediately before the statement. The exception
covers only that statement and the named rule. Separate multiple rule
names with commas.

```sql
-- walshadow: allow rename Readers switch during the agreed maintenance window
ALTER TABLE public.orders RENAME TO purchases;
```

## Install and configure

```bash
cargo build --release --bin walshadow-stream
cp config/snowflake.toml /etc/walshadow/snowflake.toml
# Edit PostgreSQL/Snowflake identifiers, paths, stage location, and selected tables.
walshadow-stream validate --config /etc/walshadow/snowflake.toml
```

The example is [config/snowflake.toml](../config/snowflake.toml). Select exactly
one destination with `[destination] kind = "snowflake"`; do not include `[ch]`.
`walshadow-stream init` currently writes ClickHouse configuration, so edit the
Snowflake TOML directly. Use `--config` (the existing `--ch-config` spelling is
an alias) to supply the file.

`walshadow-stream validate --config <path>` loads root config, sibling `.d`
fragments in lexical order and tenant declarations, running the config-parsing
and destination checks boot and reload run without connecting to PostgreSQL or
Snowflake. Checks needing CLI arguments, files or connections (key and state
files, the TOAST dir, the bridge database seat limit, bootstrap resolution) run
only at startup. It prints errors with file and key to stderr and exits
non-zero on failure, including when neither the path nor its `.d` fragments
exist.

`database` and `internal_schema` take ASCII letters, digits and underscores
only, because Snowpipe Streaming addresses them by name. The stage bucket,
region and name are checked when the file loads, and each `prefix` segment
takes letters, digits, `_` and `-`. A value outside these rules refuses to
start instead of stopping delivery at the first batch.

The source database and what durable state is bound to (account, database,
internal schema, stage, schema mapping) are fixed for the session; changing
them needs fresh state (with tenants, a detach and re-attach). Role,
warehouse, user, credential file paths, `statement_timeout_secs` and
`sql_async` reload live; channel, pool, merge-interval, state, `ack_after`
and `landing_tables` settings apply on restart. Credential file contents can rotate without restarting. Source
endpoint changes retain the existing planned-switchover checks.

Reads and idempotent DDL (receipt probes, batch completeness checks, view
listings, `CREATE … IF NOT EXISTS`) run synchronously: Snowflake answers one
that finishes within 45 seconds in the submission itself, and the daemon
polls only when it answers that the statement is still running. `COPY`,
`MERGE` transactions and view switches are submitted asynchronously, so no
request is held open while a write runs. Set `sql_async = true` to submit
everything asynchronously where a proxy between the daemon and Snowflake
drops a request held for tens of seconds.

Statements poll until `statement_timeout_secs` (default 6 hours), refreshing
credentials as they go. Transient transport failures (throttling, 5xx,
timeouts, dropped connections, S3 upload failures, an expired streaming
token) retry the batch with backoff; the batch stays durable and every retry
checks its apply receipt first. A full outbox
(`state.max_bytes`) holds deliveries until applied batches release space
instead of stopping. Restarts replace a public view only when its definition
changed, so change tracking and downstream streams survive them. Applied
manifests and TOAST history below the durable resume floor are reclaimed
once a minute. Live batches seal at 50,000 rows, 8 MiB, or 250 ms by
default; verified live batches then coalesce up to 64 MiB or 15 seconds before
MERGE, with at most four tables merging concurrently. Snapshot and pending-row
applies bypass that wait; snapshot batches are verified outside the table lock
and every verified batch of the same generation joins one MERGE and one receipt
transaction, so a large table's initial load does not apply one file at a time.
Every grouped receipt is read back before any batch in it is marked applied.
Shutdown/DDL drains wait for outstanding receipts.

Table setup, snapshot-generation preparation, publication and the restart
prewarm are metadata round trips rather than warehouse work. They run up to
`metadata_concurrency` relations at a time (default 32, 1..=256), independent
of `max_in_flight`. Each relation keeps its own table lock and journal.

A completed greenfield bootstrap records its published relations as finished
initial loads in the backfill ledger, so the `initial_load` opt-in seed after
bootstrap or any restart does not copy them again.

Keep Snowflake credentials out of TOML. Choose one of:

- `method = "oauth"` with `token_file` pointing to a file atomically replaced
  by an external OAuth refresh process. The transport reads it for each request.
  When the file contents change, streaming ingest re-discovers the ingest host
  and exchanges a new scoped token.
- `method = "jwt"` with `account` and `private_key_file` (an unencrypted PKCS#8
  or PKCS#1 RSA PEM key readable only by the daemon). The transport derives the
  `SHA256:` public-key fingerprint from the key and signs a short-lived JWT,
  re-signing when the key file changes or Snowflake rejects the token. Set
  `public_key_fingerprint` only to pin an expected `SHA256:` fingerprint;
  omitting it lets the key file rotate without changing config.

`account_url` accepts only HTTPS hosts with at least one DNS label under
`snowflakecomputing.com` or `snowflakecomputing.cn` by default, rejecting bare
suffixes and IP literals. Standard PrivateLink hosts
(`<account>.<region>.privatelink.snowflakecomputing.com`) are already allowed by
default; add `allowed_host_suffixes` only for custom DNS or proxies; Snowpipe
Streaming ingest-host discovery requires the ingest host to sit under the same
suffix that `account_url` matched.
`[snowflake_policy]` can be set only from operator config files and the control
socket (which is operator-trusted, like the files), never from tenant specs
(`[tenant.<id>]`, `ctl tenant`) or SQL registry rows:

```toml
[snowflake_policy]
allowed_host_suffixes = ["snowflake-proxy.example.internal"] # extra DNS suffixes for custom DNS or proxies
credential_dir = "/run/secrets/walshadow"                    # confine token_file and private_key_file
```

When `credential_dir` is set, both `credential_dir` and each `token_file` or
`private_key_file` must be absolute paths. Config load checks path shape
lexically after resolving `.` and `..` without requiring credential files to
exist yet; each credential read canonicalizes the target and requires a regular
file inside the canonical `credential_dir`. Leaving `credential_dir` unset is
opt-in and allows any path; production deployments set it.

Use the AWS SDK's renewable credential chain (instance/task role, web identity,
or configured profile) for S3; no AWS access key belongs in the Snowflake
configuration. The daemon needs `s3:PutObject` and `s3:GetObject` on its dedicated
prefix. It writes checksum-named objects with conditional create and verifies
an existing object's bytes before reusing it. Protect and back up the local
state directory: outbox batches, pending rows, generation journals, and TOAST
history must survive restarts. Since TOAST history lives there, the `[toast]`
local store (`mode = "local"` or `new_mode = "local"`) is refused for
Snowflake. `snowflake.state.max_bytes` bounds logical
outbox, pending-row, and TOAST bytes; RocksDB files, indexes, compaction space,
and temporary Parquet files need additional free disk space. It is not a disk
quota. Stage files are immutable and currently have no automatic deletion;
keep them available through replay and apply-receipt verification, then manage
retention deliberately.

### Landing table storage

Every replicated row passes through a landing table and is deleted from it
once its batch is applied. In a permanent table each deleted row is still
billed through Time Travel and seven days of Fail-safe. With
`landing_tables = "transient"` the daemon creates landing tables as transient
tables with `DATA_RETENTION_TIME_IN_DAYS = 0`, which keep neither. Nothing is
lost by that: a row stays in the local outbox until its apply receipt, and
state tables and the receipts table are always permanent.

The default is `"permanent"`, because Snowflake's documentation does not say
whether a Snowpipe Streaming high-performance pipe accepts a transient
standard table, and this has not been run against a live account. Confirm it
before enabling it in production: add the setting to the live-test
configuration and run the runtime test in
[Verification and qualification](#verification-and-qualification), which
streams through Named Channels into a landing table of the configured type.

The setting applies to landing tables created after it takes effect: new
relations, and every relation after its next schema change. Snowflake cannot
convert an existing table, so an existing landing table keeps its type. If a
pipe on a transient table is refused, table setup stops before any row is
delivered. The error carries the query id of the failing `CREATE PIPE`,
which names the landing table in Snowflake's query history. Set
`"permanent"`, drop that empty landing table, and restart.

## Snowflake prerequisites

Provision a database, warehouse, role, and S3-backed external stage before the
daemon starts. The stage URL must be exactly the configured bucket and prefix,
with a trailing slash. For example, adapt these statements and the IAM role
trust policy to your account:

```sql
CREATE STORAGE INTEGRATION WALSHADOW_S3
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'S3'
  STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::123456789012:role/snowflake-walshadow-read'
  ENABLED = TRUE
  STORAGE_ALLOWED_LOCATIONS = ('s3://replace-with-dedicated-bucket/walshadow/replica-db/');

CREATE STAGE REPLICA_DB.WALSHADOW_INTERNAL.WALSHADOW_STAGE
  URL = 's3://replace-with-dedicated-bucket/walshadow/replica-db/'
  STORAGE_INTEGRATION = WALSHADOW_S3
  FILE_FORMAT = (TYPE = PARQUET);
```

Grant the runtime role warehouse usage, database usage and schema creation,
table/view/pipe creation in the target and internal schemas, DML and SELECT on
its managed tables, and stage usage. The Snowflake storage-integration role
needs read access to the same S3 prefix. Follow Snowflake's
[S3 storage integration setup](https://docs.snowflake.com/en/user-guide/data-load-s3-config-storage-integration)
for the generated IAM principal and external ID, and its
[SQL API authentication guide](https://docs.snowflake.com/en/developer-guide/sql-api/authenticating)
for key-pair or OAuth setup. Set the Snowflake user's `AUTOCOMMIT` to `TRUE`, as
required by the [SQL API](https://docs.snowflake.com/en/developer-guide/sql-api/intro).

## Run and observe

Provide PostgreSQL authentication externally (for example, through a protected
`WALSHADOW_PG_URL` environment variable) and start with the configured slot:

```bash
walshadow-stream --config /etc/walshadow/snowflake.toml --bootstrap-mode off
```

The example selects `public.orders` with `initial_load = "copy"`, so existing
rows are loaded from a PostgreSQL SQL snapshot while WAL continues. `none`
only copies future changes. `base_backup` reads a fresh physical backup;
`object_store` requires `[backup]` with a continuous wal-g-compatible archive.
For an uninitialized shadow, choose direct or object-store bootstrap as in
[configuration](configuration.md#backup-archive). Backup modes retain undecided
rows with both deciding transaction IDs; they promote a surviving row only
after the durable outcome and Snowflake apply receipt are known.

The first start performs Snowflake preflight and replays pending durable batches.
Do not run a second daemon against the same slot, Snowflake tables, or state
directory. Monitor process errors, source-to-destination freshness, queue size,
Named Channel rejected-row counts, and S3/COPY failures. Shared emitter metrics
(`walshadow_emitter_rows_total`, `walshadow_emitter_blocks_total`,
`walshadow_emitter_xacts_total`, and
`walshadow_emitter_unsupported_relations_total`) carry
`destination="snowflake"` (or `destination="clickhouse"` on ClickHouse
deployments). The labelled series are absent until the destination is known and
in metrics-only runs. One-to-one PromQL matching between these four counters and
unlabelled series needs `ignoring(destination)` or `sum(...)`. Snowflake batch
delivery time exports as `walshadow_snowflake_delivery_seconds_total` once a
Snowflake destination is known and counts toward
`walshadow_worker_seconds_total{worker="inserter",state="busy"}`;
`walshadow_inserter_ch_seconds_total` no longer counts Snowflake delivery and
reads `0` on Snowflake deployments. A streaming offset alone
does not prove a complete batch; the daemon checks the landing batch and an
apply receipt before acknowledging source progress. Stop and investigate any
rejected row or unsupported schema transition. Keep the S3 prefix and local
state together across restarts. A new daemon must use the same source identity,
configuration fingerprint, and state directory; do not delete a staged object
while its batch may still be retried.

In the single-database Snowflake layout, `walshadow_replication_latency_seconds`
and `walshadow_commit_timestamp_seconds{at="ack"}` measure commit-to-acknowledgment
latency and freshness as on ClickHouse. With `ack_after = "outbox"`, acknowledgment
happens on local outbox fsync, so those metrics measure commit to outbox durability
rather than commit to Snowflake apply; they can keep advancing during a Snowflake
outage while the outbox accepts batches, and acknowledgments stall once the outbox
reaches `state.max_bytes`.

Snowflake plans each committed transaction in memory before it ships. Its WAL
records and resolved TOAST values must fit the memory budget's admission share:
`[memory] resident_payload_max` less its value reserve, or `[ch] plan_disk_max`
if that is smaller. The default budget is half the host's or cgroup's memory.
ClickHouse spills larger plans to disk as ClickHouse column chunks, which
Snowflake can't read, so a larger transaction stops the daemon with an error
naming `resident_payload_max`. Raise it, with memory to match, if your source
commits transactions that large.

### Respond to delivery alerts

Select the source cluster and tenant in the Snowflake dashboard. The delivery
panels and tenant alerts require a daemon that exports
`walshadow_snowflake_outbox_capacity_bytes`. On older daemons the log-based
alerts stay active. During a staggered upgrade the rules select the signal
per daemon. The `walshadow_snowflake_batches_total` recording rule reads
the transport and result counter `walshadow_snowflake_batch_attempts_total`.
Use `walshadow_snowflake_batches{phase}` for the current queue.

- A hard apply error, a rejected row or a 401 or 403 pages the operator.
  Check the failing batch, schema, credential mount and warehouse grants.
  Preserve the outbox and confirm receipt readback after recovery.
- Outbox usage opens a ticket at 80% and pages at 95%. A zero remaining
  capacity also pages. Check pending rows, TOAST and retained WAL before
  increasing the budget. If verified batches are waiting, compare MERGE
  duration and concurrency against landing throughput.
- Check transport failures after more than ten retries in five minutes.
  For a blocked schema change, check the DDL and outstanding generations.
  Check landing and receipt cleanup after a failed maintenance run.
- The credential ticket measures time since the mounted file was last
  modified. At 90 days, verify rotation. An unknown modification time does
  not trigger this ticket.

### Query tags

Every SQL API request sets `parameters.query_tag` to a compact JSON object for
`QUERY_HISTORY` cost attribution:

```json
{"tenant":"acme","schema":"public","table":"orders","kind":"merge"}
```

- `tenant` is the configured tenant id (`default` in the single-database layout).
- `schema` and `table` are the unquoted target schema and table names, omitted
  on statements not tied to one table (preflight, shared schema and receipts
  DDL, receipts pruning).
- `kind` classifies the SQL API request: `merge`, `copy`, `ddl`, `receipt`,
  `verify` or `cleanup`. A MERGE transaction's receipt write carries `merge`,
  and the separate receipt readback carries `receipt`. Row values never appear
  in the tag.

Snowpipe Streaming ingest is not a SQL statement, so its cost shows in Snowpipe
Streaming usage rather than `QUERY_HISTORY`.

## Verification and qualification

Local checks exercise protocol responses and deterministic Parquet without live
credentials:

```bash
cargo test --lib destination::snowflake
cargo nextest run --workspace --all-targets --locked
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
RUSTDOCFLAGS='-D warnings' cargo doc --no-deps --lib --bins
make -C pgext
make -C pgext faultshim.so
```

Ignored live tests use an explicit config path and create then drop isolated
Snowflake schemas. They fail if invoked without that path or credentials. The
runtime test also requires the configured external S3 stage and renewable AWS
credentials for upload:

```bash
WALSHADOW_SNOWFLAKE_LIVE_CONFIG=/etc/walshadow/snowflake.toml \
  cargo test --test snowflake_live -- --ignored --nocapture
```

The SQL test covers typed version ordering. The runtime test exercises Named
Channel streaming, Parquet/S3 COPY, snapshot publication with later WAL,
delete/reinsert ordering, durable reopen, and TRUNCATE. It uses synthetic
source rows, so it does not prove PostgreSQL WAL decoding or the full daemon
path. It retains checksum-addressed S3 files for the configured retention
policy; it drops only its own Snowflake schemas.

The local benchmark runner can poll the public Snowflake view for single-row,
sustained, and interleaved workloads while writing to the real PostgreSQL
source. Start the daemon with a dedicated test table first, then run, for
example:

```bash
cargo run -p walshadow-bench --bin walshadow-local-bench -- \
  --bench sustained --dest snowflake \
  --snowflake-config /etc/walshadow/snowflake.toml \
  --snowflake-table REPLICA_DB.PUBLIC.USERS \
  --table demo.users --rate 500 --duration-secs 1800
```

The runner issues source TRUNCATE and waits for the public view to empty; it
does not directly clear Snowflake storage. Its current-state count and probe
measurements do not establish full value equality, initial-load or bootstrap
performance, or cloud cost. A production qualification still requires three
matched source/daemon workload runs against ClickHouse and Snowflake, at least
80% current-state throughput,
p95 freshness at most 60 seconds, stable backlog for 30 minutes, exact values
with no missing or resurrected rows, and ingestion/warehouse/S3/network costs.
Do not treat local mocks or a passing SQL-only live test as that qualification.

The result gate accepts measured JSON and refuses omitted fields:

```bash
cargo run -p walshadow-bench --bin walshadow-snowflake-qualify -- measurements.json
```

Use a `workload_id` and a `runs` array with at least three entries. Each run
needs a distinct `run_id`, the same `source_input_sha256` (SHA-256 of the
source workload definition and seed), and `clickhouse` and `snowflake` metric
objects. Each metric object needs `throughput_rows_per_sec`, `expected_rows`,
`actual_rows`, `missing_rows`, `resurrected_rows`, `value_mismatches`, and
`ingest_usd`, `warehouse_usd`, `s3_usd`, `network_usd`. Snowflake additionally
needs `p95_freshness_ms`, `backlog_window_secs`, `backlog_start_rows`, and
`backlog_end_rows`, sampled after warmup. The validator requires at least 1800
seconds of backlog observation with no net growth, all costs present, exact
rows, and the throughput/freshness thresholds in every repetition. It checks
the supplied measurements; operators must retain source queries, time series,
and billing exports that substantiate them.

The local and EC2 benchmark engines now query the public current-state view
through the Snowflake SQL API. Use isolated source tables and schemas for each
run; capture full row/value equality, backlog time series, and billing data
separately. Until live workloads and those checks are complete, the validator
remains a gate for supplied measurements rather than proof of qualification.
