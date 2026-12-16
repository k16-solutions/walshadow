# Replication benchmarks

## Transaction spill

Run buffer admission, spill encoding, commit drain, and cleanup without servers:

```sh
cargo bench --bench xact_spill -- --buffer-bytes 1048576 --rows 7821
cargo bench --bench xact_spill -- --buffer-bytes 1048576 --rows 781 --transactions 80
cargo bench --bench xact_spill -- --rows 111108 --transactions 2
```

Use `--dir` to select filesystem; default `target`. Avoid tmpfs for disk benchmarks.
Defaults use 1 KiB text payloads and three repeats. Verify every row's payload,
xid, LSN order, descriptor, and file cleanup. Write timing includes allocation
and admission; read timing includes reader setup, verified drain, and unlink.
Report spill bytes alongside throughput: final memory tails can avoid disk.
Compare equal spill bytes when isolating I/O improvements.

Files follow disposable-spill semantics: no fsync, immediate replay, then unlink.
Results include page cache and codec costs; they do not measure sustained device
bandwidth or PostgreSQL-to-ClickHouse lag. Buffer peak reports post-admission
payload estimates; use process RSS to measure allocator and I/O buffer overhead.

## Spool replay

Measure writes and replay for bootstrap deferred spool and emit plan spool:

```sh
cargo bench --bench spool_read -- --rows 200000 --payload-bytes 256
cargo bench --bench spool_read -- --plan-only --planner --mapped --rows 1000 --payload-bytes 0
cargo bench --bench spool_read -- --plan-only --planner --mapped --rows 200000 --payload-bytes 256 --relations 8 --control-every 10000
```

Use `--planner` to run `Planner::plan_batch` over drained slices built before
timing starts. Rows enter as WAL insert records and encode from tuple views. Use
`--mapped` to assign frozen routes over an int4 and a text column. By default,
heaps have no mapping: planning counts and discards them without encoding.
Use `--relations` to cycle through relation descriptors, one per row.
Use `--control-every` to insert unrelated schema controls and clear cached routes.
Use `--plan-only` to skip deferred spool measurements. Plans spill to disk when
encoded chunks exceed default 1 MiB memory limit.

Read `plan_total` for combined write and replay time per sample. For plans in
memory, byte counts report allocated chunk bytes; for spilled plans, encoded
file size. Route caching measures descriptor identity checks and reuse of cached
references. Measurements exclude mapping resolution, WAL draining, TOAST I/O,
control execution, and PostgreSQL/ClickHouse I/O.

## pgbench workload

Small-transaction source load for queueing worker throughput, see
[pgbench/README.md](pgbench/README.md)

## Local runs

Start PostgreSQL, ClickHouse, and walshadow with SQL runtime config installed
Run from repository root, override endpoint flags as needed

```sh
cargo run --release -p walshadow-bench --bin walshadow-local-bench -- \
  --bench initial-load --initial-load-mode base-backup \
  --seed-rows 25000000 --row-width 128 \
  --pg-host 127.0.0.1 --ch-host 127.0.0.1 \
  --initial-load-database demo --count-interval-ms 250 \
  --metrics-url http://127.0.0.1:9484/metrics \
  --initial-load-timeout-secs 1800 | tee /tmp/initial-load.txt
```

Choose `copy`, `base-backup`, or `object-store` with `--initial-load-mode`
For object-store, configure daemon archive source and pass
`--prepare-cmd /path/to/create-backup.sh` to capture seeded table before opt-in
Load benchmarks require daemon stage metrics and support walshadow only

Each run creates and seeds a fresh table, drains seed WAL, then opts into replication
Results include time to visible rows, time to settlement, and row verification
Use `--target-load-secs 300` to report a suggested seed count, then fix rows and
width across comparisons

For streaming workloads, use `--bench single-row`, `sustained`, `interleaved`,
or `interleaved-long` against an already replicated `demo.users` table
Use `--help` for endpoint and workload flags

## Greenfield bootstrap

```sh
cargo run --release -p walshadow-bench --bin walshadow-local-bench -- \
  --bench bootstrap --seed-rows 25000000 --row-width 128 \
  --metrics-url http://127.0.0.1:9484/metrics \
  --stop-cmd /path/to/stop-benchmark-shadow.sh \
  --reset-cmd /path/to/reset-benchmark-shadow.sh | tee /tmp/bootstrap.txt
```

Provide hooks for your deployment:

- Stop hook: stop daemon and wait for process exit
- Reset hook: clear benchmark shadow data and completion markers, install
  `BENCH_BOOTSTRAP_CONFIG` in daemon TOML config, then launch daemon against same
  endpoints and return immediately
- Optional prepare hook: create object-store backup after seed and stop

Hooks receive quoted `BENCH_SOURCE_TABLE`, `BENCH_DESTINATION_TABLE`, and
`BENCH_BOOTSTRAP_CONFIG` in environment
Install generated config after conflicting namespace settings, for example:

```sh
printf '%s' "$BENCH_BOOTSTRAP_CONFIG" > /path/to/ch-config.d/benchmark.toml
```

Configure direct or object-store bootstrap source on daemon
`--initial-load-mode` selects per-table loads only
Use `exec` in hooks for subprocesses requiring timeout cancellation
Bootstrap timing includes reset hook and startup, excludes seed, stop, and prepare

## EC2

Install Terraform, AWS CLI, SSH, and Docker or Podman
Set account and profile in ignored `bench/ec2/aws.local.env`:

```sh
cat > bench/ec2/aws.local.env <<'CONFIG'
BENCH_AWS_ACCOUNT=<account-id>
BENCH_AWS_PROFILE=<profile>
CONFIG
aws sso login --profile=<profile>

docker build -f docker/Dockerfile --build-arg PG_MAJOR=17 -t walshadow:local .
cd bench/ec2
./stack.sh up walshadow
./stack.sh bench run walshadow-run
./stack.sh bench initial-load base-copy --initial-load-mode copy --seed-rows 25000000
./stack.sh bench initial-load base-backup --initial-load-mode base-backup --seed-rows 25000000
./stack.sh bench bootstrap fresh-shadow \
  --stop-cmd /opt/bench/stop-shadow.sh --reset-cmd /opt/bench/reset-shadow.sh
./stack.sh bench fetch walshadow-run
```

Run one setup at a time, streaming workloads truncate source table
Choose `up peerdb` for PeerDB or `up pg` for physical PostgreSQL replication
Pass `--dest postgres` to `bench run` for `pg`
Review Terraform plan when swapping setups, swaps can destroy ClickHouse node

EC2 runs execute inside VPC and save logs, provenance, and graphs under
`bench/results/<name>/`, use a fresh name for each run
Provision hooks and dependencies under runner's `/opt/bench`, mounted into
benchmark container, SSH keys are not copied automatically
Metrics endpoint resolves automatically from walshadow node state

Set `BENCH_REUSE_STACK=1` to skip provisioning and driver deployment for repeated runs
Set `BENCH_EXPECTED_REVISION` to full daemon commit ID to check image revision label
Set `DATA_VOLUME` during walshadow deployment to isolate shadow state

```sh
./profile.sh walshadow 60       # capture CPU profile, teardown fetches it
./stack.sh status
./stack.sh down                 # remove streamer, keep source, destination, runner
./stack.sh down --all           # remove all resources when finished
```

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
From `bench/ec2`, after building the daemon image and configuring AWS above:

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
Follow the [Snowflake prerequisites](../docs/snowflake.md#snowflake-prerequisites)
for trust, permissions and key-pair authentication. Give the writer access to
the new test database. Give the observer role USAGE on the warehouse,
database, measured schemas and `WALSHADOW_INTERNAL` (the SQL session schema).
Grant SELECT only on the public views it measures. The observer needs no
access to internal tables.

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
# After the initial copies, grant the observer access to BENCH."demo"."users".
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
keyed pgbench tables and `demo.users`.

Fetch results before running `./stack.sh down --all`. This destroys the
managed nodes, network, writer profile and role, and empties and deletes
the generated benchmark bucket. Plain `down` refuses to discard the stage.
Remove the test Snowflake objects and revoke the integration's location
separately. Terraform leaves the supplied reader role and Snowflake resources
under their owner's control.

## Compare runs

Run from repository root, pass captured logs or EC2 result directories:

```sh
cargo run --release -p walshadow-bench --bin walshadow-bench-plot -- \
  --run bench/results/base-run --label base \
  --run bench/results/optimize-run --label optimize \
  --out bench/results/comparison
```

For local runs, pass `--run /tmp/initial-load.txt`
Outputs include PNG graphs, `summary.csv`, `summary.json`, and `stages.csv`
EC2 generates graphs before fetching, `bench plot` and `bench fetch` need no AWS credentials

Repeat with matching mode, rows, width, source size, hardware, PostgreSQL version,
daemon config, and sampling flags, use same label for repeats of one revision
Remove prior benchmark tables, SQL config rows, and generated TOML fragment between
comparisons, base backup transfers whole cluster
Keep stdout logs and adjacent `provenance.txt` for revision attribution

Stage metrics cover bootstrap, shadow replay, COPY, insert flush, publication,
and settlement, include waits and overlap, so do not sum into wall-time percentages
