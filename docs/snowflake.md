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

Compatible DDL includes nullable/default column additions and non-key column
drop/rename, plus table rename. Key/type changes require reinitialization. DDL
stops while an initial load or unresolved pending visibility would make its
projection unsafe. The default DROP policy retains the destination; explicit
`drop_table_strategy = "drop"` removes the owned public view and retains internal
history. Superseded generations, landing rows, receipts and journals currently
have no automatic garbage collection.

Table rename is journaled and recoverable, but uses separate Snowflake rename
and view-replacement statements: readers can briefly see the new view name
with its previous projection when both change together.

Current-state view publication explicitly enables change tracking and copies
reader grants. Replacing a view still resets its change history and can make
existing Snowflake streams stale; downstream refresh/reinitialization needs
separate validation.

## Install and configure

Clone [the K16 fork](https://github.com/k16-solutions/walshadow) with
`--recurse-submodules` and put the source PostgreSQL major's binaries on
`PATH`. Build from the
repository root with the [development dependencies](development.md).
Run as the daemon user with write access to `/etc/walshadow` and
`/var/lib/walshadow`. Replace the sample source URL and table with yours.

```bash
cargo build --release --locked --bin walshadow-stream
make -C pgext PG_CONFIG="$(command -v pg_config)"
export PATH="${CARGO_TARGET_DIR:-$PWD/target}/release:$PATH"
unset WALSHADOW_CH_URL
export WALSHADOW_PG_URL='postgres://walshadow_repl@postgres.example.internal:5432/app?sslmode=require&slot=walshadow_snowflake'
walshadow-stream init --destination snowflake \
    --config /etc/walshadow/snowflake.toml --table public orders
```

Supply your PostgreSQL URL through a protected environment or `--source-url`.
Use an existing physical slot or omit `&slot=…` for slotless operation.
`init` probes PostgreSQL and lists tables. It skips ClickHouse and makes no
Snowflake or S3 requests. Leave `WALSHADOW_CH_URL` unset when starting the
daemon, since it would add a conflicting `[ch]` section.

Repeat `--table SCHEMA TABLE`, use `--all-tables` with optional `--schema`, or
choose interactively. Snowflake init sets `[stream] replicate_all = false`,
so only selected tables replicate. Check their keys against the requirements
above. The file has mode `0600` and includes any password in the PostgreSQL
URL. To supply that password only at runtime, remove `password` from
`[source]` and keep `WALSHADOW_PG_URL` in the daemon's protected environment.

Keep `[destination] kind = "snowflake"`. The generated `account_url` and
`stage.bucket` are empty so validation fails until you set both. Replace
the other examples with your provisioned values before starting.

| Section | Values to set |
|---|---|
| `[snowflake]` | Set `account_url` to the HTTPS account origin. Set `user`, `role`, `warehouse`, `database` and `internal_schema` to the provisioned identifiers. |
| `[snowflake.auth]` | For `method = "oauth"`, set `token_file` to the refreshed token's path. For `method = "jwt"`, remove `token_file` and set `account` and `private_key_file`. |
| `[snowflake.state]` | Choose a private, persistent `directory` and a positive `max_bytes` budget. The example uses 10 GiB. |
| `[snowflake.stage]` | Set `bucket`, `region`, a dedicated `prefix` without leading or trailing slashes and the three-part `name`, for example `REPLICA_DB.WALSHADOW_INTERNAL.WALSHADOW_STAGE`. See [prerequisites](#snowflake-prerequisites). |

For setup without a PostgreSQL connection, edit a copy of
[config/snowflake.toml](../config/snowflake.toml), including its `[source]`
and table settings. Check the resulting file with the same command.

```bash
walshadow-stream validate --config /etc/walshadow/snowflake.toml
```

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

The account identity is the HTTPS origin. Changing host case, a trailing
`/` or an explicit `:443` keeps the same state. A different port changes the
identity. When upgrading from a version that hashes the literal URL, keep
`account_url` spelled exactly as before for the first start. The daemon
checks the source and destination ownership record and pending data before
updating the record in place. Subsequent starts accept equivalent spellings.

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

Allow only suffixes whose subdomains you control. A registry writer can
choose any host under an allowed suffix and send credentials to it. Config
validation rejects public suffixes in the bundled Public Suffix List, including
private entries such as `cloudfront.net`, and the shared `amazonaws.com` and
`amazonaws.com.cn` domains. The list cannot identify every shared domain.

`[snowflake_policy]` can be set only from operator config files and the control
socket (which is operator-trusted, like the files), never from tenant specs
(`[tenant.<id>]`, `ctl tenant`) or SQL registry rows:

```toml
[snowflake_policy]
allowed_host_suffixes = ["snowflake-proxy.example.internal"] # extra DNS suffixes for custom DNS or proxies
credential_dir = "/run/secrets/walshadow"                    # confine token_file and private_key_file
```

Set `credential_dir` in production. Without it, credential paths are
unrestricted. With it, the directory, `token_file` and `private_key_file`
must be absolute paths. Config validation and reads walk existing components
under the configured directory, following symlinks before processing `..`.
Each step must stay inside the directory. Validation allows a missing mount or
file, but rejects `..` after a missing component and existing targets other
than regular files. Validation does not read credential contents.

Each read repeats the check, including before reusing a cached JWT. The
daemon opens the checked file through Linux `/proc/self/fd` and reads that
same file even if Kubernetes replaces the Secret symlink and removes the old
version. A missing file during lookup gets one retry. Keep procfs mounted.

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

For a fresh managed shadow, run from the repository root with matching
PostgreSQL tools on `PATH`.

```bash
install -d -m 700 /var/lib/walshadow/{shadow-data,out,spill,socket}
walshadow-stream --config /etc/walshadow/snowflake.toml \
    --bootstrap-mode direct --bootstrap-shadow-data-dir /var/lib/walshadow/shadow-data \
    --out-dir /var/lib/walshadow/out --spill-dir /var/lib/walshadow/spill \
    --shadow-socket-dir /var/lib/walshadow/socket --walsender-bind 127.0.0.1:5433 \
    --bridge-lib-dir "$PWD/pgext"
```

The daemon and `validate` accept `--ch-config` as an alias for `--config`.
Outside the container, `init` and `validate` also read `WALSHADOW_CH_CONFIG`.
Pass `--config` explicitly to the daemon. In the
[container entrypoint](configuration.md#container-entrypoint), set
`WALSHADOW_CONFIG` to the mounted config path. It takes precedence over
`WALSHADOW_CH_CONFIG` for `init` and the daemon. The entrypoint supplies
the bind address and reads `WALSHADOW_SHADOW_DATA`, `WALSHADOW_OUT_DIR`,
`WALSHADOW_SPILL_DIR` and `WALSHADOW_SHADOW_SOCKET_DIR` for the daemon
paths. Invoke `walshadow-stream validate` directly in the container,
bypassing the entrypoint.

For either destination, `--bootstrap-mode` overrides `[bootstrap] mode`,
which defaults to `direct` when omitted. The entrypoint passes
`WALSHADOW_BOOTSTRAP_MODE` only when set and no explicit flag is present.
`direct` takes a base backup from PostgreSQL. `object_store` reads a wal-g
backup configured in `[backup]`. An initialized shadow resumes in any mode.
After the first bootstrap, use `off` to refuse an empty shadow directory.
The checked-in example sets `off`, so keep the explicit override on first start.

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
Named Channel rejected-row counts, and S3/COPY failures. A streaming offset alone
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
credentials. Prepare PostgreSQL, ClickHouse and WAL fixtures as in
[development](development.md#wal-fixtures-and-coverage) before running the full suite.

```bash
make -C pgext test-deps PG_CONFIG="$(command -v pg_config)"
cargo test --locked --lib snowflake::
WALSHADOW_REQUIRE_TOOLS=1 cargo nextest run --workspace --all-targets --locked
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
RUSTDOCFLAGS='-D warnings' cargo doc --no-deps --lib --bins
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
source. The runner truncates the source table. Use a dedicated, replicated
table with `id bigint PRIMARY KEY`, `name text` and `email text`. Set
`--pg-host`, `--pg-port`, `--pg-user` and `--pg-dbname` for the benchmark
source. The defaults are `127.0.0.1:5432`, user and database `postgres`.
Use the exact case of the Snowflake view name.

```bash
cargo run -p walshadow-bench --bin walshadow-local-bench -- \
  --bench sustained --dest snowflake \
  --snowflake-config /etc/walshadow/snowflake.toml \
  --snowflake-table REPLICA_DB.demo.users \
  --table demo.users --rate 500 --duration-secs 1800
```

The runner waits for the public view to empty after TRUNCATE. Its counts and
probes do not establish full value equality, initial-load or bootstrap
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
