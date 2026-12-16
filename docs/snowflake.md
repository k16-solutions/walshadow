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

### Snowflake and matched EC2 runs

Use a disposable AWS account and Snowflake database. The source is the
stack's PostgreSQL 17 fixture with trust authentication. Never point it at
production. Choose one row per stack and review each interactive apply.

| Set up with `./stack.sh` | `streamer` | `clickhouse` | `snowflake` |
| --- | --- | --- | --- |
| `up walshadow` | `walshadow` | true | false |
| `provision walshadow snowflake` | `walshadow` | false | true |
| `provision walshadow matched` | `walshadow` | true | true |

For either Snowflake mode, install Python 3.11+ and supply the ARN of an
existing S3 reader role for a test storage integration in the benchmark AWS
account. Keep this environment for subsequent applies and teardown.
Follow the [EC2 setup](../bench/README.md#ec2) from the repository root through
`cd bench/ec2`. Stop before the first stack command.

```sh
export TF_VAR_snowflake_reader_role_arn='<test-integration-reader-role-arn>'
export BENCH_SNOWFLAKE_DIR="$HOME/.config/walshadow-bench"
install -d -m 0700 "$BENCH_SNOWFLAKE_DIR"
mode=snowflake                 # or matched
./stack.sh provision walshadow "$mode"
terraform -chdir=terraform output -raw snowflake_stage_url
```

`provision` applies infrastructure without starting replication. Use the exact
output URL, including the trailing slash, for the test integration's allowed
location and the Parquet stage `BENCH.WALSHADOW_INTERNAL.WALSHADOW_STAGE`.
Follow the [Snowflake prerequisites](#snowflake-prerequisites)
for trust, permissions and key-pair authentication. Give the writer access to
the new test database. Set `AUTO_SUSPEND` (for example `AUTO_SUSPEND = 60`
with `AUTO_RESUME = TRUE`) on the benchmark warehouse so it suspends while
the stack sits idle between runs. Give the observer role USAGE on the
warehouse, database, measured schemas and `WALSHADOW_INTERNAL` (the SQL
session schema). Grant SELECT only on the public views it measures. The
observer needs no access to internal tables.

Put two unencrypted PKCS#8 RSA private keys, `daemon.p8` and `observer.p8`,
and the following `bench.toml` in `$BENCH_SNOWFLAKE_DIR`, outside the checkout.
Use owner-only permissions (0600) for all three files. Substitute uppercase
identifiers for the test resources.

```toml
account = "ORG-ACCOUNT"
database = "BENCH"
warehouse = "BENCH_WH"

[daemon]
user = "BENCH_WRITER"
role = "BENCH_WRITE"

[observer]
user = "BENCH_READER"
role = "BENCH_READ"
```

```sh
./stack.sh up walshadow "$mode"
# After the initial copies, grant the observer SELECT on BENCH."demo"."users"
# and BENCH."public"."walshadow_heartbeat".
./stack.sh bench run sf-users --dest snowflake --snowflake-table BENCH.demo.users
if [ "$mode" = matched ]; then
  ./stack.sh bench run ch-users --dest clickhouse
fi
```

The deploy scripts generate each TOML from the selected identity and
Terraform stage. SSH carries the config and key to that node's read-only
mount. Keep local state, Terraform output, logs and results private.
The daemon uses its instance profile for S3. In matched mode two slotless
daemons read the same source changes and keep independent state volumes.
ClickHouse uses port 9484 and Snowflake uses 9485, or 9484 when alone.
`--dest` chooses which destination the suite polls. Initial-load and bootstrap
benchmarks require ClickHouse.

Both Snowflake modes initialize pgbench at scale 1 on a fresh source.
Run a separate workload after the initial copy. Stop writes before comparing
counts and balances.

```sh
(
  cd ec2-source-pg
  source ../lib.sh
  node_init
  "${SSH[@]}" 'sudo docker exec source pgbench -n -U postgres -c 2 -j 1 -T 30 postgres'
  "${SSH[@]}" 'sudo docker exec source psql -U postgres -d postgres -c "SELECT count(*), sum(abalance) FROM public.pgbench_accounts"'
)
```

After replication catches up, compare the source result with
`SELECT COUNT(*), SUM("abalance") FROM BENCH."public"."pgbench_accounts"`.
Snowflake also receives branches and tellers. The history table has no key,
so both destinations skip it in matched mode. Snowflake selects the three
keyed pgbench tables, `demo.users` and `public.walshadow_heartbeat`.

`./stack.sh bench run --dest snowflake` starts a heartbeat writer on the
disposable source for the duration of the run and removes it when the run
exits, so idle stacks do not keep the warehouse awake. It updates one
heartbeat row every second as `bench_heartbeat`. The Snowflake suite reads
the latest replicated timestamp from the same database as the measured view.
For a direct benchmark invocation, add
`--snowflake-heartbeat-table BENCH.public.walshadow_heartbeat` to opt in.
The observer only reads this view.

Each shape samples after warmup and every 15 seconds while it runs.
Keep `<shape>.measurements.json` with its commit-to-visible probes in
`<shape>.txt`. For a single `--run-name`, the shape is `bench`. To check
the nearest-rank p95, subtract each `heartbeat_at_ms` from its
`observed_at_ms`, floor at zero, sort and take rank `ceil(0.95 * count)`.
A null timestamp, failed query or clock lead over one second fails the
shape. The file records the raw `heartbeat_freshness_seconds` series and
Snowflake p50, p95 and p99 in milliseconds. It supplies the freshness
fields for qualification. Combine it with throughput, comparison, cost
and backlog evidence before running the gate.

Fetch results before running `./stack.sh down --all`. This destroys the
managed nodes, network, writer profile and role, and empties and deletes
the generated benchmark bucket. Plain `down` refuses to discard the stage.
Remove the test Snowflake objects and revoke the integration's location
separately. Terraform leaves the supplied reader role and Snowflake resources
under their owner's control.
