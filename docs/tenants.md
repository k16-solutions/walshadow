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

Before onboarding a tenant, [review configuration writers](#review-configuration-writers)
for its database and the admin database. Revoke application grants on the
registry, including those inherited through group roles. Keep direct writes
for audited emergency access. The daemon creates the table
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

### Review configuration writers

**High risk.** The source database owner reviews write access before onboarding
and after grant changes. A writer can expand replication scope, start a
backfill or interrupt delivery. Keep the schema and tables under a dedicated
administrator role and install [runtime tables](configuration.md#source-side-runtime-config)
as that role through a private libpq service. Give the daemon read access to
runtime tables.

```bash
psql -X "service=source-admin" -v ON_ERROR_STOP=1 \
    -v walshadow_schema=walshadow \
    -f sql/runtime_config_install.sql
```

| Table | Effect on Snowflake |
|---|---|
| `config_global` | `id = 1` holds the default `drop_table_strategy`. The ClickHouse batch limits (`row_budget`, `byte_budget`, `flush_timeout_ms`), `compression`, `retry_max_attempts` and `detach_strategy` do not control the Snowflake delivery path. |
| `config_namespace` | `namespace` scopes `auto_create` and `drop_table_strategy`. `target_database` and `auto_create_name` cannot redirect a Snowflake table. Partitions have their own tables, independent of `detach_strategy`. |
| `config_table` | `namespace`, `relname` and `match` select rules. `replicate` changes scope and `initial_load` can start a load. Conflicting `target_database` or `target_table` overrides can stop routing. `order_by`, `primary_key`, `engine`, `partition_by`, `route` and metadata names (`lsn`, `xid`, `commit_ts`, `is_deleted`, `leaf`) cannot redesign Snowflake tables. |
| `config_column` | `namespace`, `relname`, `attname` and `match` select columns. A `target_type` override can block delivery. `nan`, `pos_inf` and `neg_inf` are ClickHouse substitutions. |
| `tenant` | The optional [SQL registry](#sql-registry) selects a database and destination through `id`, `dbname`, `spec` and `state`. `updated_at` is writable metadata and cannot prove who made a change. |

Run the [writer report](../sql/config_writers.sql) in every source database
with runtime tables and in the registry database. Set the schema for each
run. Use a private libpq service and keep the output with the access review.

```bash
psql -X "service=source-audit" -v walshadow_schema=walshadow -f sql/config_writers.sql
```

A blank owner means the expected ordinary table is missing. Confirm every
enabled table exists. The schema row lists logins with ownership or `CREATE`. Table
rows include ownership, column and table writes, `TRUNCATE` and `TRIGGER`.
The report includes grants to `PUBLIC`, inherited privileges and roles a
login can assume with `SET ROLE`. It lists potential access without testing
connections, row policies or privileged functions. A login with `ADMIN OPTION`
on a writer role, or on a role that can `SET ROLE` to one, counts as a writer
because it can grant itself that role. A non-superuser `CREATEROLE` login holds
`ADMIN OPTION` on every role it creates.

Review the actual grants before applying this example as the owner. Replace
the application login, group and reader names. Remove any application
membership or `ADMIN OPTION` in owner or writer roles and correct default privileges too.

```sql
BEGIN;
REVOKE CREATE ON SCHEMA walshadow FROM PUBLIC, app_login, writer_group, walshadow_reader;
REVOKE ALL ON walshadow.config_global, walshadow.config_namespace,
              walshadow.config_table, walshadow.config_column
    FROM PUBLIC, app_login, writer_group, walshadow_reader;
GRANT USAGE ON SCHEMA walshadow TO walshadow_reader;
GRANT SELECT ON walshadow.config_global, walshadow.config_namespace,
                walshadow.config_table, walshadow.config_column
    TO walshadow_reader;
COMMIT;
```

Review registry grants separately. Rerun the report and block onboarding
until every remaining writer has an approved operational role.

### Audit changes

Route the daemon's INFO target `walshadow::audit` to separate retention.
Keep `walshadow::audit=info` in `RUST_LOG` when filtering other logs.
Each mutating socket request records its wire command, Unix time in
milliseconds, tenant IDs where applicable and peer UID, GID and PID when
available. Check `outcome` for `ok`, `rejected` or `saved_error` (saved but a
later step failed). The diff reports `create`, `remove`, or sections added
(`+`), changed (`~`) or removed (`-`). Reloads and unchanged or rejected
requests report `none`. Values and error text stay out of the event.

The control socket has mode `0600`. A peer normally runs as the daemon user
or root. Its UID alone cannot identify an operator. Correlate the time and
PID with the access logs for the session that ran `ctl`.

A successful SQL mirror write records one `registry-sync` per changed tenant
outside the command's own change. Unchanged declarations and rejected edits
that keep the last declaration produce no sync event. Pending attribution
lives in memory. If shutdown interrupts `tenant-put` after SQL commits but
before the mirror changes, the next daemon can report the change as
`registry-sync`.

To identify direct SQL writers, give each writer a distinct PostgreSQL login.
On a server with pgAudit, enable `pgaudit.log = 'write'` and
`pgaudit.log_relation = on` for registry writers. Include the login, database
and session ID (`%u %d %c`) in `log_line_prefix`. Keep
`pgaudit.log_statement` and `pgaudit.log_parameter` off to avoid logging
tenant specifications. Match the registry relation and time to the database
audit trail. A shared login still requires the caller's own audit log.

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

An evicted tenant is detached: it stops holding WAL, and
`tenant.toml` records why. Fix the cause, then `ctl tenant attach`; the
tenant re-attaches with fresh initial loads. The other tenants never stop.

`ack_after = "outbox"` (Snowflake) acknowledges a batch once it is fsynced
in the tenant's local outbox and applies it in the background. A Snowflake
outage then fills that tenant's state directory, bounded by
`state.max_bytes`, instead of holding the primary's WAL. The state
directory then holds rows no other copy has: put it on durable, backed-up
storage. The default, `apply`, acknowledges after the verified apply
receipt.

## Monitor

Alert when `walshadow_tenant_registry_rejected_rows` is nonzero. This gauge
counts rejected SQL rows at the last successful poll across all tenants.

Every tenant reports under a `tenant` label:

| Metric | Meaning |
|---|---|
| `walshadow_tenant_info{tenant,dbname,phase}` | `priming`, `active`, `pending` or `detached` |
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

Alert on `walshadow_tenant_lag_bytes` approaching `max_lag_bytes`, and on
`phase="detached"` for a tenant you expect active.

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
