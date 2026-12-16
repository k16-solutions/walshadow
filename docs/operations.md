# Operate walshadow

Keep daemon state on persistent storage, monitor lag and backfills, and use
pause only for bounded maintenance windows. For a page or ticket, start with
[alert runbooks](#alert-runbooks). For planned work, see
[tenant changes](#manage-a-snowflake-tenant), [credentials](#rotate-credentials),
[source changes](#change-the-source-or-availability-zone) and
[daemon maintenance](#maintain-the-daemon-and-storage).

## Check status

```bash
walshadow-stream ctl status
```

Primary fields:

| Field | Meaning |
|---|---|
| `paused` | source consumption intentionally frozen |
| `dbname` | source database `[source]` names |
| `databases` | every replicated database and its selected tables |
| `rows_synced` | rows sent since process start |
| `backfills_pending` | tables still loading existing rows |
| `lag_bytes`, `lag_seconds` | shadow replay distance from source |
| `source_received` | newest source position received |
| `drain` | newest committed position decoded |
| `emitter_ack` | newest contiguous position acknowledged by ClickHouse |
| `shadow_replay` | newest position applied by managed shadow |
| `source_swap_pending` | requested source endpoint has not completed handoff |
| `crossing_blocked_on` | timeline crossing is parked on named proof |

Each replicated relation is one `[[tables]]` entry:

| Field | Meaning |
|---|---|
| `source_table` | `<dbname>.<schema>.<table>` on the source |
| `destination_instance` | ClickHouse connection name; `default` selects `[ch]` |
| `destination_table` | `<database>.<table>` in ClickHouse, after `target_database` / `target_table` overrides |
| `initial_load` | configured mode: `none`, `copy`, `base_backup`, `object_store` |
| `cdc` | relation is in CDC scope |

Healthy steady state has `drain`, `emitter_ack`, and `shadow_replay` moving
toward `source_received`. Short differences are expected while batches flush

For tenant dashboards and alerts, see [Monitor with Prometheus and Grafana](tenants.md#monitor-with-prometheus-and-grafana).

WAL positions are one family, `walshadow_position_lsn{at}`, all from
walshadow's own view and all written in one status tick:

| `at` | Meaning |
|---|---|
| `source_head` | newest `server_wal_end` heard from the source socket; present only while `walshadow_source_mode{mode="streaming"}` is 1: archive catch-up, reconnects, pauses and timeline crossings leave it out, and so does a fresh connection until its first message. After a pause or a crossing on the same connection it shows the previous head until the next message |
| `received` | the further of the reported source head and the pump's dispatch frontier (what the pump has pushed into the decode queue), not WAL held locally |
| `filter`, `decoder_commit`, `ack` | filter dispatch, highest drained commit, and ClickHouse ack positions |
| `shadow_replay`, `floor` | shadow Postgres replay position and the durable resume floor |
| `pause_consumed`, `pause_received`, `promotion_target_replay`, `promotion_target_receive`, `timeline_switch` | present only during a pause, a promotion check, or after a timeline crossing |
| `catalog_boundary_stalled` | replay target of a catalog boundary the shadow has not reached; present only while one is stalled |

A member is absent while its position is unknown. Because every member comes
from the same tick, `walshadow_position_lsn{at="source_head"} - ignoring(at)
walshadow_position_lsn{at="ack"}` has no scrape skew, while subtracting the ack from a
primary LSN scraped elsewhere shows a sawtooth at high WAL rates. A gap in
`source_head` means walshadow cannot see the source head, not that it has
caught up.

Lag in time rather than bytes:

| `walshadow_commit_timestamp_seconds{at}` | Meaning |
|---|---|
| `at="source"` | commit time of the newest source transaction the pump has read; absent until the first commit |
| `at="ack"` | commit time of the newest transaction ClickHouse has acknowledged; advances when `position_lsn{at="ack"}` passes a commit and holds while the ack moves over idle WAL, absent until the first acked commit |

`commit_timestamp_seconds{at="source"} - ignoring(at) commit_timestamp_seconds{at="ack"}`
is how far ClickHouse is behind what the pump has read, and stays correct while
the source is idle. It does not include WAL the pump has yet to read, so it
under-reports during archive catch-up or a restart catch-up.
`time() - commit_timestamp_seconds{at="ack"}` covers that too, and also counts
source idleness as lag. The two views answer different questions: bytes say how
much WAL is still to process, seconds say how stale the destination is.

`walshadow_replication_latency_seconds` is a histogram of the delay of each
transaction: the time from its commit on the source to ClickHouse confirming
it, observed once per confirmed commit. Read it as quantiles:

```promql
histogram_quantile(0.99, sum by (le) (rate(walshadow_replication_latency_seconds_bucket[5m])))
```

Buckets run from 1 ms doubling to 131 s. The commit time comes from the
source's clock and the confirmation time from the walshadow host's, so clock
skew between the two shifts every sample by the same amount. Commits delivered
during an archive catch-up are counted at their true delay, which lands in the
top buckets. Initial loads and table backfills are not counted. It has no
samples while the source commits nothing.

Set `--metrics-bind` to expose OpenMetrics text metrics, which Prometheus
scrapes directly. Counter series carry `_total`. Docker deployment uses port
9484 and includes optional provisioned dashboard

```bash
docker compose -f docker/docker-compose.yml \
    -f docker/docker-compose.grafana.yml up -d
```

Watch:

- source receive and shadow apply lag
- ClickHouse acknowledgement backlog
- row and byte throughput
- decoder queue depth
- resident memory and spill usage
- pending backfills
- timeline crossing and endpoint swap failures

If decoder queue stays deep, check `walshadow_queue_records_out_total` for
progress. Use rate of `walshadow_decoder_buffer_lock_wait_seconds_total` to
measure time spent waiting for transaction buffer lock

An initial load reports its phase through `walshadow_stage_active{stage}`:
`bootstrap` spans the whole load, and inside it `bootstrap_walk` (page walk
off the backup), `bootstrap_window` (replay of the backup window's WAL,
streamed live beside the walk or read back from the landed WAL after it),
`bootstrap_deferred` (TOAST referrers resolved against the chunk store) and
`bootstrap_gate` (undecided tuples resolved against pg_xact) light up in
turn. `walshadow_stage_seconds_total` and `_completed_total` carry the same
labels. Every bootstrap gauge keeps updating until the load hands off to
streaming, so a frozen `bootstrap_pages_walked_total` under an active
`bootstrap_gate` is expected: the walk is over, the gate pass is running.
Gate pass progress is `walshadow_stage_progress{measure="work_done"}` against
`{measure="work_total"}` for `stage="bootstrap_gate"`, and its decisions
accrue live in `walshadow_bootstrap_gate_tuples_total{verdict}`.

The daemon also logs its replication scope once at start and every hour
after, on target `walshadow::config`: per source database one
`event="shadow config"` line with the source endpoint, version, system id and
table count, then one `event="table config"` line per replicated table with
its destination. Log
pipelines can render the current table list from the newest of these lines
without a per-table metric series.

Metrics for work a source database owns carry a `database=` label: bridge
requests, descriptor log and capture counters, and config overlay counters.
Sum them when a panel wants one number for the daemon. Cluster WAL positions,
transaction buffer, insert pipeline, and process resource metrics stay
unlabelled, they are shared by every database

Alert on sustained failure to advance, not just process availability. Shadow
replay lag measures catalog progress; ClickHouse acknowledgement backlog measures
destination progress. Either can stall while daemon still answers status requests
Choose thresholds from workload's normal lag and retained-WAL budget

Grafana reads walshadow metrics only. It does not connect to source or
ClickHouse

## Pause and resume

```bash
walshadow-stream ctl pause
walshadow-stream ctl status
walshadow-stream ctl resume
```

Pause stops new WAL consumption while already accepted work can drain. Source
keeps producing WAL, so replication slot or archive usage can grow throughout
pause. Keep maintenance window bounded and verify available storage before
pausing a busy source

Pause persists in config and survives restart

## Reload config

Edit base config or operator-owned fragment, then run:

```bash
walshadow-stream ctl reload
```

SIGHUP performs same reload. Prefer `ctl apply` when several values must change
atomically or validation rollback is useful

## Restart safely

Normal stop and start resumes from persisted manifest. Keep together:

- managed shadow data directory
- filtered WAL directory
- spill directory and manifests
- config and fragment directory

Keep descriptor history, backfill ledgers, and deferred TOAST retirement state
alongside manifest. Do not empty spill directory between starts.
Daemon clears scratch directory at startup and rebuilds transaction spill from WAL

`--scratch-dir` defaults to `<spill-dir>/scratch`. It holds temporary transaction
spill, body spools and insert plans. Use local temporary storage or a separate
mount point if desired. Scratch directory must not contain spill directory or
overlap filtered WAL, shadow data or socket directories

Filtered-WAL cleanup also preserves shadow restartpoint. Do not delete segments
solely because current replay position is newer; restarted shadow may still
need them. Disabling configured retention leaves filtered segments on disk

Do not reuse state against unrelated PostgreSQL cluster. Source system-ID
mismatch fails startup

`--ignore-cursor` and `--start-lsn` intentionally discard normal resume
position. Reserve them for recovery drills or operator-directed rebuilds

## Retain source WAL

Configure a physical replication slot when not using object storage. With
object storage, archive already covers WAL retention and slots are not
necessary:

```sql
SELECT pg_create_physical_replication_slot('walshadow');
```

Then include slot in source URL or config

```toml
[source]
slot = "walshadow"
```

At startup walshadow creates configured slot when absent and reserves WAL
immediately. `init` reports SQL above so slot can exist before daemon starts

Live source moves never create target slot because a new slot cannot protect
earlier resume position. Pre-create target slot before planned switchover

Without slot, ensure object-storage archive or `wal_keep_size` covers
worst-case outage and backlog. Missing source WAL stops replication rather
than skipping data

## ClickHouse interruptions

walshadow retries bounded ClickHouse failures with reconnect and backoff. Once
retry budget expires, daemon exits and relies on process supervisor restart

Restart replays from durable floor, and generated `ReplacingMergeTree` tables
converge duplicate row versions by `_lsn`

An outage can grow source slot retention, local filtered WAL, and spill usage
Monitor all three alongside destination backlog. If required source WAL is lost,
recovery needs retained archive coverage or a fresh baseline

If ClickHouse remains unavailable:

1. Keep source WAL available through slot or archive
2. Restore ClickHouse connectivity
3. Restart walshadow if supervisor stopped retrying
4. Confirm `emitter_ack` advances
5. Confirm lag returns toward zero

## Managed shadow

Keep shadow in recovery. Do not promote it, vacuum it locally, or write into its
catalogs. Source catalog vacuum and maintenance arrive through filtered WAL
Shadow is not a data-bearing source replica

Shadow's replication connection to walshadow requires a live stream for catalog
boundary capture; archive files provide recovery fallback, not an equivalent
startup mode. Keep connection timeout enabled and investigate attachment failure
instead of bypassing it

Walshadow's shadow-facing sender trusts its client and lacks TLS/SCRAM
Keep that listener on loopback or an otherwise isolated local deployment
Source PostgreSQL and ClickHouse connection security are separate settings

Avoid long-running diagnostic queries on shadow. Sender ignores hot-standby
feedback, so query conflicts can still be canceled by recovery. Type conversion
pins output settings, but matching extension and timezone-data versions remains
a deployment responsibility

## Common startup failures

| Message | Action |
|---|---|
| PostgreSQL version below 16 | upgrade source or use compatible walshadow release |
| `wal_level` is not `logical` | change setting and restart PostgreSQL |
| no usable row key | add primary key, choose replica identity index, or use `FULL` |
| slot missing | verify primary and [prove WAL coverage](#lost-slot-recovery) before resuming |
| shadow major mismatch | rebuild image with matching `PG_MAJOR` |
| source system ID mismatch | restore correct state/source pairing or perform explicit rebuild |
| source WAL missing | restore archive coverage or rebuild from fresh baseline |
| unsupported source type change | migrate ClickHouse column and set type override |

## Manage a Snowflake tenant

Use this procedure only with the tenant API, a SQL-backed registry and a
daemon that reports applied revisions. Confirm the deployed OpenAPI schema
matches the requests below. For a file-managed release, follow the
[tenant guide](tenants.md#manage-tenants) through its configuration owner.
Never mix the two writers.

### Check placement and limits

1. Match the environment, source database, release, destination and owner
   against the approved inventory. Check that the source maps to one
   cluster. Use separate accounts or databases and stage prefixes for tests.
2. Count distinct existing declarations and outstanding reservations,
   including detached tenants. The cluster cap is the smaller of inventory
   `capacity` and `tenant_limit`. Also check the daemon's `[tenants] capacity`
   (default 64), the per-selection `max_tables` and the measured total
   table limit for this deployment. The default reserves worker slots.
   It says nothing about sustained throughput.
3. Check the last comparable load test for WAL bytes/s, row width, number
   of tables and tenants, CPU, memory including shadow, COPY slots,
   warehouse throughput and the freshness target. Multiply peak sustained
   outbox growth in bytes/s by the outage budget in seconds for local
   storage. Budget retained WAL independently using
   [source headroom](#slot-retention-emergency). Include initial loads,
   spill and space to catch up. If measurements are missing, test in
   staging first. At a limit, defer onboarding and have the platform
   owner size another placement. Never give two daemons the same slot,
   volume or destination state.

### Onboard and check progress

Use the environment's HTTPS API and a projected bearer token for audience
`walshadow-tenant-api.<environment>`. The principal needs read permission,
the requested action and access to the selected tier for create, update
and attach. Use `Content-Type: application/json` for bodies. Send a new
nonzero UUID in `Idempotency-Key` for every write. If the reply is lost,
repeat the same request with the same principal, key and payload.

1. Send `POST /tenants` with the approved selection. This example selects
   one table.

   ```json
   {"dbname":"sales","tier":"standard","tables":[{"schema":"public","name":"orders"}]}
   ```

   Omitting `tables` selects all user tables. Keep the returned `id`,
   which can differ from `dbname`. HTTP 202 means scheduled. A replay
   can return 200 with the current view.
2. Poll `GET /tenants/{id}`. Check `operation`, `state`, `step`, `error`,
   `next_attempt` and `preflight.findings`. The API checks source and
   stage, creates a key and Snowflake objects, registers a detached row,
   waits for the daemon to confirm it, refreshes the mount and activates
   the row. Allow 120 seconds for projection after a successful refresh.
3. Compare `selection` and `applied_selection`. Check `observation.phase`,
   `sampled_at`, `backfill_copy_rows`, `lag_bytes` and `freshness_seconds`.
   Samples expire after 90 seconds. A missing observation can leave the
   API at `registered` during priming. Run
   `walshadow-stream ctl tenant list`. Check the daemon's copy progress.
   A long source transaction can delay [priming](#tenantprimingtoolong).
4. Require `active`, the matching `walshadow_tenant_registry_applied`
   revision from the same target and scrape, completed initial loads,
   advancing acknowledgments, a fresh heartbeat and a settled comparison.
   Check reader access to the intended views. Share the agreed freshness
   target, [view contract](snowflake.md#read-replicated-views) and
   [migration guidance](schema-changes.md#snowflake-migrations) at handoff.
5. To replace a selection, send `PATCH /tenants/{id}` with the **complete**
   new `tables` array. Omitted fields keep their previous values. Verify
   the applied selection again. An incompatible tier change can return
   `restart_or_resync_required`. Plan that change with the release owner.

### Recover a partial operation

- If the write returned 409, read the current operation and resolve the
  conflict. Preserve the journal and existing resources. Check ownership
  before changing anything at `placement_changed` or `registry_conflict`.
- For `failed`, check the failed step and the audit event. Fix preflight
  blockers, stage ownership, secret access, grants or scrape coverage as
  indicated. For a blocked initial preflight, resubmit a corrected create
  with a new UUID. A failed update preflight leaves the old selection in use.
- While `next_attempt` is set, let the worker retry. To resume a failed
  operation after repair, send `POST /tenants/{id}/retry` with an empty
  body and a new UUID. Recheck the same tenant and checkpoint.
- If the API cannot finish, stop competing writers and obtain audited
  emergency access. Save the last applied spec and revision privately.
  Compare the journal, registry, projected key fingerprint, object ownership
  and daemon state. Repair only the failed prerequisite, restore the API
  and retry. If a manual registry repair is necessary, have the owner
  review the exact difference, record the writer and verify the resulting
  revision before resuming automation. Never forge an acknowledgment or
  erase the journal to restart a job.

### Reattach after eviction

Read the saved reason, lag, last error and next retry in
[quarantine status](tenants.md#isolation-and-wal-retention). Fix the cause
and reserve room for a fresh COPY of **every selected table**. Check whether
automatic retry already restored delivery. For an API-managed tenant,
confirm `detached`. If the API still shows a registered or active tenant,
send `POST /tenants/{id}/detach` with an empty body and wait for the
detached revision and drain. Preserve the destination.

With the owner's approval, send `POST /tenants/{id}/attach` with
`{"confirm_resync":"acme"}`, replacing `acme` with the exact tenant ID.
Verify `resync` and repeat the [activation checks](#onboard-and-check-progress).
Escalate recurring eviction before another full load.

### Reinitialize after an incompatible table change

A key or incompatible type change needs a new baseline. There is no
single-table reset endpoint. Removing a selection leaves the existing
destination behind, and retrying the old journal can hit the same conflict.

1. Stop further DDL and flag the affected view as stale. Record its source
   definition, key, last good position, grants and downstream streams.
   Preserve old state and receipts. Check whether the original definition
   can be restored safely with the database owner.
2. For a replacement, preflight the new definition. Have the release owner
   provision clean state and an isolated destination under the
   [rebuild procedure](#lost-slot-recovery). Use an explicit selection
   with `initial_load = "copy"`. If isolation for one table is unsupported,
   rebuild the tenant with its entire approved selection. Keep the prior
   destination for comparison and prevent concurrent writers.
3. Verify the new key, types, row counts, settled contents and subsequent
   changes. Restore grants, reinitialize affected streams and switch readers
   only after the owner accepts the new baseline. Retain the old state
   through the rollback window.

### Offboard

Confirm the environment, tenant ID, ownership, retention approval and
reader migration. To stop temporarily, use detach. For permanent removal,
send `DELETE /tenants/{id}` with `{"confirm_offboard":"acme"}` using the
exact tenant ID. Track `offboarding` through drain, removal, object cleanup,
key retirement and final verification. Scheduled secret deletion has a
seven-day recovery window. Keep the inventory binding until `offboarded`.

Verify the registry row is absent, the owned Snowflake user, role and
database are gone, and the tenant prefix has no objects, versions, delete
markers or pending uploads. Verify both secret deletion and mount removal.
If `volume_cleanup_required` is true, have the storage owner verify no
writer or pending work remains and retire only that tenant's state under
the approved retention procedure. Confirm the state directory is gone.
Never delete the shared PVC or reuse the retired tenant ID. Keep a private
record of unresolved retention windows and any check denied by permissions.

## Rotate credentials

Before a planned rotation, record source and destination positions,
heartbeat age and backlog. Choose one tenant or release at a time.
Keep the working credential available until the new one is proven.
Use the secret manager and projected volumes. Never put a secret in a
command line, Git, incident notes or a public issue.

### Snowflake signing key

1. Identify the tenant, service user, key owner, both public fingerprints
   and any configured `public_key_fingerprint`. For an API-managed user,
   the registry pins the key and provisioning verifies the secondary
   key. The lifecycle API has no rotation endpoint. Coordinate a reviewed
   change to the pin, secret and provisioning record with their owner.
   Stop if they cannot be updated together. A file swap alone will fail.
2. For an unpinned file-based user, generate a new key pair through the
   credential owner. Have the Snowflake administrator put the public key
   in the empty slot, normally `RSA_PUBLIC_KEY_2`. Check both fingerprints
   with `DESCRIBE USER`. Never overwrite an occupied second slot.
3. Publish the matching unencrypted PKCS#8 private key through the secret
   store. Replace `private_key_file` atomically at the same path. Verify
   secret sync, mount propagation and file access as the daemon user.
   The next request reads the change. No restart is needed.
4. Where available, compare `walshadow_snowflake_jwt_key_info` and
   `walshadow_snowflake_jwt_signed_at_timestamp_seconds` with the new
   fingerprint and cutover time. These identify the cached token.
   Confirm a new successful login, committed delivery and fresh heartbeat.
   On failure restore the previous valid version and verify delivery.
   On success have the administrator remove only the old public key,
   retire the old secret version under policy and verify another request.

For OAuth, check the external refresher's expiry margin, grants and last
successful refresh. Publish the new token by atomic replacement of
`token_file`. Confirm delivery on the next request before revoking the
old token. Page the identity owner if refresh fails or expiry is near.

### PostgreSQL replication login

1. Verify this daemon supports `[source] credentials_file`. Give the
   replacement login the required replication and catalog access and
   test the primary and any standby. Keep the old login valid during
   overlap. If only one password can be valid at a time, coordinate a
   maintenance window and plan for reconnects.
2. Replace the JSON file containing `username` and `password` as a unit.
   Confirm the new version reaches the pod. A Secret mounted with
   `subPath` misses updates. File contents need no reload. New replication,
   COPY and SQL connections read the new login. The open stream keeps
   its original login. Changing the file path changes source configuration.
3. Verify a fresh connection. Arrange a controlled reconnect with the
   source owner while WAL coverage is intact. On builds with role reporting,
   check `source_replication_role` in `walshadow-stream ctl status`,
   streaming mode and the live sender on the source. A SQL probe alone
   cannot confirm the replication login. For a same-role password change,
   verify the session start time and successful authentication after rotation.
   Check all consumers of the old login before retiring it.
4. If the new login fails, restore a still-valid credential and verify
   resumed delivery. For older deployments, a changed `WALSHADOW_PG_URL`
   requires a restart. Reloading a changed source password in configuration
   replaces the feed. Reserve `ctl source` for endpoint changes.

After either planned rotation, compare positions, settled rows and
heartbeats across the cutover. Record any gap, rejected logins and
time to recover privately.

### Suspected credential exposure

Notify the incident lead, security on-call, credential owner and affected
data owners through private incident channels. Follow the security response
plan for containment and notification. Revoke the exposed credential,
invalidate sessions and tokens, restrict access and deploy a replacement.
Skip planned overlap and never roll back to a compromised secret.

Preserve the exposure window and audit evidence. Correlate PostgreSQL
connection and audit logs, Snowflake login, query and access history,
secret reads, key changes, S3 access logs and CloudTrail data events.
Check grants, exports, object downloads, clients, times and bytes against
expected work. Record confirmed access, possible transfers, missing logs
and the assessment of whether data left the account. Missing telemetry
leaves the scope unknown. Have security review containment and evidence
before closing the incident.

## Change the source or availability zone

Record source system ID, timeline, major version, slot, floor, retained
WAL, archive coverage and the last reconciled position. Verify the
maintenance window against a measured drill for this workload. Monitor
[source storage](#slot-retention-emergency) until fully caught up.

### Planned switchover

No rebuild is expected if the target proves the frozen position and has
the required WAL. Follow [Switch PostgreSQL primaries](failover.md).

1. Check standby lineage and replay. If using physical slots, verify the
   target's own slot covers the resume position. Fence competing automation.
2. Run `walshadow-stream ctl pause`. Confirm the frozen positions in
   `walshadow-stream ctl status`. Fence writes on the old primary.
3. While the target is still in recovery, run `walshadow-stream ctl source`
   with the approved endpoint and slot. Leave credentials out of the URL
   when using a credentials file. Verify the actual target.
4. Wait for both `promotion_ready = true` and `target_in_recovery = true`.
   If blocked, inspect `promotion_blocked_on`. Before promotion the
   database owner can abort, restore the old endpoint and resume there.
5. Have the database owner promote the verified target, keeping the old
   primary fenced. Run `walshadow-stream ctl resume`. Verify the new
   timeline, cleared `crossing_blocked_on`, sender and slot, advancing
   acknowledgments and settled rows. Reconcile the durable configuration
   with the new endpoint before any restart.

### Unplanned promotion

Stop the old writer and fence the old primary. Record the fork position
and the last acknowledgments on both sides. Isolate views that may include
transactions from the abandoned timeline. Plan a [fresh rebuild](#lost-slot-recovery)
from the authoritative source. A new slot cannot undo rows already
delivered beyond a fork. Preserve divergent data for reconciliation.
Never bypass the cursor or resume on both branches.

### PostgreSQL upgrades

- **Minor within one major.** Expect a reconnect without rebuild if identity,
  lineage and WAL coverage survive. Check provider restart behavior, slot
  persistence, extension and timezone compatibility first. After restart
  verify the actual version, sender, shadow replay, heartbeat and lag.
  If the upgrade promotes another server, use the switchover procedure.
- **Major.** Plan a rebuild. Prepare the matching PostgreSQL major in the
  daemon image, shadow and bridge extension. Validate required extensions
  and preflight the new source. Fence writes for the agreed cutover,
  preserve the old state, and bootstrap fresh state and an isolated
  destination. Verify all initial loads and settled comparisons before
  switching readers. Keep the prior release available under the database
  owner's rollback plan.

### Move across availability zones

A zonal EBS volume cannot follow the pod across zones. Fence the old
writer. Restore a consistent whole-volume snapshot to a separate claim in
the target zone only if the recovery procedure has been exercised and the
source identity, timeline, WAL from the saved floor and destination state
are verified. Check the outbox and receipts before serving readers.
Otherwise budget a [full rebuild](#lost-slot-recovery). Keep the old
claim intact. Never run two writers against the same state.

## Maintain the daemon and storage

Use reviewed deployment changes for persistent configuration. Reserve
direct control-socket or registry writes for audited emergency access.
Record the release, image digest, PostgreSQL major, volume identity,
free space, lag and last settled comparison before maintenance.

### Choose reload, restart or rebuild

| Change | Required action |
|---|---|
| Table selection, role, user, warehouse, credential paths in Snowflake settings, `statement_timeout_secs` or `sql_async` | Validate and reload supported changes. Check newly selected tables for initial loads. Use the API for managed selections and tiers. |
| Snowflake channels, pools, merge interval, state budget, `ack_after` or `landing_tables` | Restart with compatible state. Existing landing tables retain their type. |
| Tenant `capacity` | Resize worker reservations and restart the managed shadow. |
| Source database, Snowflake account, database, internal schema, stage, schema mapping or `primary_role_only` | Plan fresh state and a resync. For a tenant, follow the [reattachment checks](#reattach-after-eviction). The API rejects a changed placement. |
| Missing state, incompatible format, different source system or PostgreSQL major | Restore a verified compatible pairing or [rebuild](#lost-slot-recovery). |

### Upgrade and roll back

1. Compare the running and proposed release notes, PostgreSQL major,
   bridge extension, manifest and outbox formats. Check the Snowflake
   `STATE_FORMAT_VERSION` and identity checks in `src/snowflake/state.rs`.
   Exercise the upgrade and rollback on isolated staging state first.
   A matching version number alone cannot prove rollback safety.
2. Validate rendered configuration with the candidate image. Keep the
   previous digest and configuration. Verify recovery from a consistent
   snapshot of the whole state volume and retained WAL. Pause rollout if
   a migration has no tested recovery path.
3. Canary one release. Allow a graceful drain, verify the old writer
   exited and start the candidate on the same claim. Verify
   readiness, replay, receipts, tenant activity, backlog and comparisons.
   Compare source load and delivery latency with the baseline before
   proceeding one release at a time.
4. On regression stop the rollout. Restore the prior image and config
   only if it can read the state now on disk and resume safely against
   the current destination. Otherwise fence the writer, preserve evidence
   and use the tested recovery path. Never force an old image to open a
   newer state format or rewind just the cursor.

### Drain a node

Check replacement capacity in the volume's zone and the disruption budget.
Allow the configured termination grace period. Send one graceful stop,
avoid forced eviction and expect a shadow restart. Verify the previous
writer has exited, the replacement mounts the **same** claim and volume,
and the saved floor, replay and delivery resume. Stop if the mount is empty.
For another zone follow [zone recovery](#move-across-availability-zones).

### Expand storage and raise capacity

1. **Never delete or recreate the PVC.** Match namespace, release, claim,
   PV and mount. Check the storage class permits expansion. Request a
   larger size on the bound claim through the storage owner. Leave the
   StatefulSet template and Helm `persistence.size` unchanged. Check PVC
   events, reported capacity, filesystem size, free bytes and inodes.
   Follow the driver's documented remount procedure if required.
2. To raise tenant capacity, recheck [placement limits](#check-placement-and-limits).
   Size pod CPU, memory, volume IOPS and throughput for the measured load.
   Increase `[tenants] capacity` in the reviewed startup configuration.
   It reserves `max_worker_processes` slots in the shadow. Restart, verify
   the new worker budget and bridge health, then expose the additional
   capacity in the inventory. Admit one load and recheck lag and memory.
3. If state is lost, stop automatic restarts and follow
   [lost slot recovery](#lost-slot-recovery) for a fresh baseline.
   Plan for a cluster-wide `BASE_BACKUP`, shadow replay, tenant COPY loads
   and catch-up. With `ack_after = "outbox"`, the lost volume can include
   changes already acknowledged to the source. Reconcile the gap with the
   data owner. A fresh snapshot cannot recover every historical change.

### Retention and erasure

Check the deployed retention policy, holds and oldest unresolved receipt
before cleanup. Inventory landing rows, active and superseded generations,
receipts, journals, spill, snapshots and versioned stage data. Do not
assume automatic collection or remove recovery evidence by age alone.
Use only the release's supported collector with an approved retention
boundary. If none is available, monitor growth and expand storage.

For an erasure request, verify scope and legal holds with the privacy owner.
Coordinate source deletion first so a reload cannot restore the data.
Verify the public views and have authorized owners trace residual copies
in internal tables, prior generations, stage versions, exports, snapshots
and backups. Check Snowflake Time Travel and Fail-safe for each table type.
Record expiration dates, exceptions and evidence privately. Treat data
hidden from readers and data still retained for recovery separately.
Close only after required deletion or expiry has been verified.

## Verify a procedure in staging

Before production use, have an operator other than the author run the
procedure on an isolated release. Record UTC date, operator, release and
guide revisions, workload, trigger, observed alert, actions, gaps and
recovery evidence in the private drill record. Use disposable resources
for destructive drills. Recheck after a procedure change or major release.

Measure time to detection, pause, transfer, replay, initial loads, catch-up
and verified service. Record retained WAL, peak source I/O and CPU,
Snowflake warehouse, ingestion and COPY credits, and object storage usage.
Compare with the approved recovery objectives and cost limit for the same
workload. If measurements or targets are missing, keep the readiness
decision open. Assign every gap an owner and retest after repair.

## Alert runbooks

Use the alert name to jump to its procedure. The page and ticket for a
given signal share a guide. Keep the rule bundle and operations guide at
the same release revision when investigating older installations.

### First checks

1. Record the first alert time in UTC, affected source `cluster`, slot,
   release, tenant and table if present. Match `kubernetes_cluster`,
   namespace and pod before reading logs or changing a release. A tenant
   label of `*` covers the daemon or source.
2. Open the [fleet dashboard](tenants.md#monitor-with-prometheus-and-grafana).
   Select the source and compare its slot, tenant and delivery graphs over
   the same window. Check scrape health before interpreting a missing line.
3. On the affected daemon, run `walshadow-stream ctl status` twice, a scrape
   apart. Compare `source_received`, `shadow_replay`, `drain` and `emitter_ack`.
   In tenant mode, run `walshadow-stream ctl tenant list` and check the
   affected tenant's phase, lag and last eviction. If the socket is down,
   use the last good scrape and the pod events.
4. Read recent errors for that pod and its previous container, starting
   before the first stalled position. Record the release revision, first
   failing component, sanitized reason, batch and query IDs. Keep row
   contents, connection strings, signed URLs and keys out of incidents.
5. Check [source headroom](#slot-retention-emergency) first when progress
   stops. Confirm recovery on two successive samples and check that the
   alert clears. Record any missing coverage or outstanding backfill.

Use the deployment's change process. Use the tenant API for routine
changes and reviewed GitOps for configuration. The control commands below
require authorized emergency access. Record who ran them, the target,
the reason and the result. Check for a controller that could undo the change.

### Slot retention emergency

1. Verify the primary, configured physical slot and consumer. Use a
   read-only session with the monitoring role. Set the psql variable
   `slot` to the slot name from the release. If the first query returns
   true, locate the current primary before running the second.

   ```sql
   SELECT pg_is_in_recovery();

   SELECT slot_name, active, active_pid, wal_status, restart_lsn,
          pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) AS retained_bytes,
          safe_wal_size
     FROM pg_catalog.pg_replication_slots
    WHERE slot_type = 'physical' AND slot_name = :'slot';
   ```

2. Calculate the time available **now**. Measure usable free bytes above
   the source owner's reserve on the filesystem holding `pg_wal`. Include
   other writers and other slots. Use the higher recent WAL rate over
   five and fifteen minutes from `walshadow_pg_source_wal_bytes_total`
   and compare it with actual filesystem consumption. For a stopped
   consumer, divide usable bytes by the higher positive rate in bytes/s.
   Divide positive `safe_wal_size` by the WAL rate for a second deadline.
   Use the shorter estimate, subtract time to mitigate and reassess every
   minute. For example, 30 GiB usable at 100 MiB/s buys about five minutes
   before any response margin. NULL can mean unlimited retention or a lost
   slot. If samples are missing, rates are unstable, or the reserve is
   already breached, involve the source owner immediately.
3. Compare `walshadow_tenant_lag_bytes`, tenant acknowledgments and the
   daemon floor. Repair the blocked destination or source connection
   first if it fits the remaining time. Ask the source owner to add
   space or defer optional high-WAL work. Confirm the slot actually
   advances. Another slot or the shadow may still pin the oldest WAL.
4. If one tenant holds the floor and its owner authorizes a fresh load,
   record its last good position and destination state. Detach just that
   tenant with `walshadow-stream ctl tenant detach "$tenant"` under the
   approved emergency procedure. Confirm the detached state, drain result,
   rising floor and falling retention. Reattachment needs a fresh load.
   A pause lets accepted work drain but **stops WAL consumption**. Use it
   only to contain an unsafe writer within measured headroom. Set a resume
   deadline and verify the new floor after `walshadow-stream ctl resume`.
5. If storage will fill before recovery, escalate immediately to the
   source owner and incident lead. A slot drop can make every attached
   tenant require a rebuild. For a production Walshadow slot, open the
   [internal approval list in DATA-652](https://linear.app/k16/issue/DATA-652).
   Contact one listed approver in Slack. Send the incident link, source,
   slot, remaining time, affected tenants, alternatives tried and recovery
   plan. Require explicit approval for this cluster and slot. Record the
   decision, approver and UTC time in the incident. If the list is
   inaccessible or nobody approves, **leave the slot in place** and ask
   the source owner for emergency capacity and WAL reduction.
6. After approval, preserve the verified slot identity, last required
   position, archive coverage, tenant inventory and approval record.
   Stop the matching consumer and disable automatic restart. Confirm the
   slot is inactive. Have the authorized database operator remove only the
   verified slot under the provider procedure. Confirm free space increases
   and follow [lost slot recovery](#lost-slot-recovery).

### Lost slot recovery

1. Stop restart loops. Verify the system ID, timeline, old floor, slot and
   archive history. `unreserved` can still have readable segments pending
   recycling. Restore consumption while they exist. With `lost` or a
   missing range, a new slot alone cannot recover earlier WAL.
2. Have the database owner check continuous archive coverage from the
   required position through the live handoff, including timeline history.
   Use the supported archive recovery path only with a proven chain.
   Keep the old state and destination available for comparison.
3. If coverage fails, arrange a rebuild with source and tenant owners.
   Budget source I/O, WAL, storage and initial-load time. Stop the old
   writer. Protect the old PVC and outbox, provision clean daemon and
   shadow state and a separate destination, and reserve a new physical
   slot at the correct primary before the fresh bootstrap. Never move a
   saved cursor forward to make a gap disappear.
4. Restore the reviewed database selection and credentials. Attach tenants
   in capacity-limited batches with initial loads for existing rows. Check
   source headroom between batches. Require active tenants, moving
   acknowledgments, fresh heartbeats and settled comparisons before owners
   switch readers. Retire the old state only after sign-off.

### Disk exhaustion

- **Source data and WAL**. Start [slot triage](#slot-retention-emergency).
  Verify the provider's free-space and expansion limits. Never remove
  PostgreSQL files or force WAL recycling to get space.
- **Daemon data or separate WAL PVC**. Match claim, mount and pod. Check
  bytes and inodes for shadow data, filtered WAL, outbox, spill and
  snapshots. If the gp3 storage class allows expansion, request a larger
  existing claim through the cluster storage owner. Confirm the claim's
  capacity and the mounted filesystem both grow. Check resize events if
  they differ. Preserve cursors, ledger files, journals and WAL.
- **Scratch, emptyDir and shared memory**. Compare the mount limit, pod
  memory limit, evictions and node capacity. Reduce competing loads.
  Change limits through the release and restart only after confirming
  durable state, retained WAL and recovery time. Let the daemon manage
  its scratch files.
- **Node or container filesystem**. Check node pressure, image and log
  growth with the platform owner. Restore node space or move the stopped
  pod with its original claim. Verify there is only one writer. After any
  write failure, check replay, tenant acknowledgments and reconciliation
  before declaring recovery.

### Destination outage

1. Check whether one tenant, a warehouse, Snowflake or the S3 path is
   affected. Compare transport status, service health, retries and the
   oldest durable batch. Check source headroom and outbox free space.
2. Preserve each batch, receipt and journal. Defer new initial loads.
   Check the deployed retry policy. Older releases may exhaust retries or
   evict a tenant. On releases with continuous retries, monitor spill,
   the lag limit and retained WAL even when healthy tenants still advance.
   Escalate before the shortest storage or eviction deadline.
3. Fix access, endpoint, warehouse or storage failures with the service
   owner. Resolve receipt mismatches before replay. Check
   `walshadow-stream ctl tenant list` for eviction in tenant mode.
4. For an attached tenant or single database with a latched apply error,
   [restart the daemon safely](#restart-safely). Keep the same volume,
   Snowflake state directory, outbox and journals. Startup replays pending
   batches. In this release `ctl reload` changes settings and leaves the
   error latched. On versions that explicitly support waking retries,
   use `walshadow-stream ctl reload` first and check for progress.
5. A quarantined tenant stays quarantined across restart. Check the saved
   reason and next retry time. After fixing the cause, confirm capacity
   for fresh initial loads with the owner. Wait for a scheduled retry or
   use the approved [reattachment procedure](tenants.md#isolation-and-wal-retention).
   Leave intentionally detached tenants alone.
6. Confirm receipts match, backlog shrinks and acknowledgments advance.
   Check public views and compare settled rows. Escalate missing receipts,
   divergent generations or recurring rejection to the fork maintainers
   with sanitized batch and query IDs. Involve Snowflake or AWS support
   for an unresolved service fault.

### Freshness breach

Check the most recent source heartbeat, standby replay, tenant acknowledgment,
outbox age and the public Snowflake view in that order. Compare UTC clocks.
If the source heartbeat stopped, restore its writer. If the view is fresh
but the probe is stale, repair reader access, mapping or scraping. Otherwise
follow the first stalled stage, using [destination recovery](#destination-outage)
when delivery is behind. Notify affected readers when stale data is visible.
Verify several consecutive heartbeats in the public view and confirm the
short burn window recovers. Keep tracking the long window separately.

### Confirmed mismatch

Freeze schema, routing, generation and repair changes for the affected table.
Preserve the comparison timestamp, counts, hashes, limits, settlement delay,
source replay position, public view identity and batch IDs. Check for a
recent switch or interrupted load. Let delivery catch up and repeat the
[same read-only comparison](tenants.md#investigate-a-reconciliation-mismatch).
Exit 2 or 3 leaves the result unverified. If a settled difference persists,
notify the data owner and fork maintainers before any repair. Keep affected
readers informed. Require a settled equal comparison and owner review before
unfreezing changes.

### SlotRetainedWalHigh

- **What fired** The slot exceeds half its limit for five minutes or three
  quarters immediately.
- **Impact** The next checkpoint can put the resume point at risk.
- [**First checks**](#first-checks) Compare retained bytes, free source space and
  the oldest tenant acknowledgment.
- **Likely causes** A stalled tenant, stopped consumer or burst of WAL can pin the
  floor.
- **Fix** Start the [slot retention emergency](#slot-retention-emergency)
  procedure. Verify the slot restart position advances.
- **Escalate** Page the source owner if the remaining time cannot cover catch-up.

### SlotMissing

- **What fired** The expected physical slot is absent on the monitored primary.
- **Impact** A restart could leave a gap in the required WAL.
- [**First checks**](#first-checks) Compare the configured slot, monitoring
  setting, cluster identity and current primary.
- **Likely causes** Failover, a stale exporter target or slot removal can explain
  the result.
- **Fix** Correct a stale target. If the slot really disappeared, follow [lost slot recovery](#lost-slot-recovery).
- **Escalate** Involve the source owner immediately if continuity is uncertain.

### SlotInactive

- **What fired** No consumer has held the slot for five minutes.
- **Impact** The primary keeps producing WAL while the consumer is offline.
- [**First checks**](#first-checks) Check active PID, last successful connection
  and pod health against the [retention deadline](#slot-retention-emergency).
- **Likely causes** A stopped daemon, blocked login or endpoint change can
  disconnect replication.
- **Fix** Restore the intended single consumer. Confirm active PID, advancing
  floor and decreasing retained bytes.
- **Escalate** Call the source owner now if no consumer can start within the
  available time.

### SlotLostOrUnreserved

- **What fired** The primary reports lost or unreserved WAL for the slot.
- **Impact** The daemon may no longer be able to replay from its saved floor.
- [**First checks**](#first-checks) Capture slot state, oldest needed LSN,
  timeline and archive coverage before restarting.
- **Likely causes** A lagging consumer exceeded the retention allowance or
  required segments were recycled.
- **Fix** Use [lost slot recovery](#lost-slot-recovery). Verify continuity before
  allowing live writes.
- **Escalate** Bring in the database owner and fork maintainers immediately for
  any gap.

### SlotRetentionUnlimited

- **What fired** The slot has no finite retention cap.
- **Impact** Percentage alerts cannot warn of storage exhaustion.
- [**First checks**](#first-checks) Compare retained bytes and usable source disk
  against recent WAL generation.
- **Likely causes** The primary uses an unlimited slot setting.
- **Fix** Track absolute bytes and [time to full](#slot-retention-emergency).
  Review any proposed cap against required recovery time.
- **Escalate** Involve the database owner if absolute headroom is unknown or
  shrinking.

### SourceExporterDown

- **What fired** The source scrape or one of its queries has failed for five
  minutes.
- **Impact** The slot and source pressure may be invisible.
- [**First checks**](#first-checks) Check the Prometheus target, exporter log,
  selected primary and query error metric.
- **Likely causes** Network loss, stale credentials or missing monitoring
  privileges can break collection.
- **Fix** Verify slot state directly. Restore read-only access and the exporter
  query file, then check for fresh samples.
- **Escalate** Page the database owner if retention cannot be measured.

### SourceDiskLow

- **What fired** Source free space is below 20% for five minutes or below 10%
  immediately.
- **Impact** The primary can run out of room for new WAL and writes.
- [**First checks**](#first-checks) Verify the mount, free bytes, WAL rate and all
  slots retaining old segments.
- **Likely causes** Slot lag, an archive failure or unrelated database growth can
  fill the volume.
- **Fix** Follow [slot triage](#slot-retention-emergency) and [disk recovery](#disk-exhaustion).
  Confirm free bytes rise.
- **Escalate** Involve the source owner immediately on the page or if the reserve
  is at risk.

### DaemonFloorLag

- **What fired** Received WAL is more than 10 GiB ahead of the durable floor for
  ten minutes.
- **Impact** The source must keep old WAL even while new records arrive.
- [**First checks**](#first-checks) Compare floor, shadow replay, per-tenant lag
  and spill activity.
- **Likely causes** An old transaction, blocked apply or slow shadow prevents a
  durable checkpoint.
- **Fix** Repair the first stalled stage and verify the floor moves. Recheck
  [source headroom](#slot-retention-emergency).
- **Escalate** Contact maintainers if the floor stays fixed after all stages
  advance.

### WalshadowDown

- **What fired** The known pod has no successful daemon scrape for two minutes.
- **Impact** Replication may have stopped and its progress is unobserved.
- [**First checks**](#first-checks) Check pod state and events, the PodMonitor
  target and local control socket.
- **Likely causes** A failed process, bad scrape selector or blocked metrics port
  can remove the series.
- **Fix** Restore scraping for a healthy daemon. For a failed process, check
  retained WAL and [restart safely](#restart-safely).
- **Escalate** Page the platform owner for an unavailable pod or the database
  owner for rising WAL.

### WalshadowCrashLooping

- **What fired** The container restarted at least three times in fifteen minutes.
- **Impact** Repeated startup can consume the recovery window before any WAL
  drains.
- [**First checks**](#first-checks) Read the previous container exit reason, last
  startup error, resource limits and recent rollout.
- **Likely causes** An invalid configuration, missing volume, incompatible
  extension or memory kill can recur at boot.
- **Fix** Correct the cause or revert the reviewed release with state
  compatibility checked. Watch the restart count and floor.
- **Escalate** Call the platform owner for persistent failures and maintainers
  before changing stored state.

### ShadowBridgeDown

- **What fired** A shadow database bridge has been unavailable for five minutes.
- **Impact** Catalog lookups and decoding can stall for the affected database.
- [**First checks**](#first-checks) Identify the database, worker log, shadow
  replay and worker capacity.
- **Likely causes** Worker exhaustion, extension mismatch or a stopped shadow can
  block the bridge.
- **Fix** Follow [managed shadow checks](#managed-shadow). Restore the matching
  extension and worker capacity and verify the bridge comes up.
- **Escalate** Contact maintainers on repeated worker exits or uncertain catalog
  state.

### NotReadyTooLong

- **What fired** The pod has been unready for fifteen minutes.
- **Impact** Readers may see stale data while a bootstrap or restart is
  incomplete.
- [**First checks**](#first-checks) Check the readiness target and compare
  bootstrap stage counters over two samples.
- **Likely causes** A long initial load, bad probe or stalled startup can keep
  readiness false.
- **Fix** Allow a progressing load to finish. Fix an incorrect probe or use
  [startup checks](#common-startup-failures) for a stalled stage.
- **Escalate** Involve the platform owner if readiness stays false after streaming
  resumes.

### FreshnessSLOBurnFast

- **What fired** The one-hour and five-minute heartbeat windows both exceed 14.4
  times the error budget rate.
- **Impact** A sharp delay can consume the freshness allowance quickly.
- [**First checks**](#first-checks) Compare this tenant with peers and locate the
  first late heartbeat.
- **Likely causes** A stopped writer, source interruption or delivery outage can
  cause a sudden spike.
- **Fix** Follow [freshness triage](#freshness-breach) and verify new heartbeats
  reach the public view.
- **Escalate** Notify affected readers and page the service owner while the fast
  burn continues.

### FreshnessSLOBurnSlow

- **What fired** The six-hour and thirty-minute heartbeat windows both exceed six
  times the error budget rate.
- **Impact** Sustained delay is exhausting the freshness allowance.
- [**First checks**](#first-checks) Compare the long trend with warehouse
  queueing, active loads and the tenant arrival rate.
- **Likely causes** Insufficient sustained throughput or repeated short outages
  can keep the burn elevated.
- **Fix** Use [freshness triage](#freshness-breach), stagger new loads and verify
  the backlog falls across windows.
- **Escalate** Involve the capacity owner if delivery cannot keep up with ongoing
  writes.

### FreshnessAbsolute

- **What fired** A heartbeat has been over fifteen minutes old for five minutes.
- **Impact** The tenant's public data can be substantially stale.
- [**First checks**](#first-checks) Compare the last source write, last visible
  heartbeat and the active generation.
- **Likely causes** An idle heartbeat writer, stalled apply or stale public
  mapping can hide new data.
- **Fix** Follow [freshness triage](#freshness-breach). Verify both new writes and
  advancing view timestamps.
- **Escalate** Page the tenant owner now if the public view remains stale.

### HeartbeatProbeFailed

- **What fired** A tenant probe failed or returned no usable timestamp for five
  minutes.
- **Impact** The tenant's freshness is unknown.
- [**First checks**](#first-checks) Check for a heartbeat row, UTC skew, reader
  role and current public view.
- **Likely causes** A missing row, future timestamp, changed mapping or access
  denial invalidates the sample.
- **Fix** Restore the writer, clocks or read-only view access. Require a valid age
  for this tenant.
- **Escalate** Involve the data owner if the view is missing or delivery cannot be
  verified.

### HeartbeatExporterDown

- **What fired** The heartbeat exporter has been unreachable for five minutes.
- **Impact** Freshness coverage is lost for all tenants served by that target.
- [**First checks**](#first-checks) Check the exporter process, Prometheus target,
  release labels and last successful scrape.
- **Likely causes** A crashed exporter, bad endpoint or network policy can break
  collection.
- **Fix** Restore the exporter and confirm fresh ages for all configured tenants.
  Check exposed views directly while it recovers.
- **Escalate** Contact the platform owner if the whole source has no independent
  freshness evidence.

### AckStalled

- **What fired** Received WAL keeps moving but the daemon acknowledgment has
  stayed flat across the five-minute checks.
- **Impact** Work can accumulate and pin source WAL.
- [**First checks**](#first-checks) Compare per-tenant acknowledgment, drain,
  shadow replay, active transactions and queue depths.
- **Likely causes** A slow destination or undecided transaction can hold the
  contiguous position.
- **Fix** Repair the earliest blocked stage. Watch the acknowledgment and
  [retention deadline](#slot-retention-emergency) together.
- **Escalate** Page the source owner if headroom shrinks and maintainers if no
  blocking stage is visible.

### TenantAckStalled

- **What fired** One active tenant has a stationary acknowledgment while the
  source advances.
- **Impact** That tenant can pin the shared resume position.
- [**First checks**](#first-checks) Compare its queue, outbox age, oldest
  transaction and last accepted batch with a healthy peer.
- **Likely causes** A destination retry or an unfinished transaction can hold the
  tenant back.
- **Fix** Restore the tenant's delivery path. If it still pins WAL, follow [slot triage](#slot-retention-emergency).
- **Escalate** Call the tenant owner before isolation and the source owner if
  retention is at risk.

### AckBacklogHigh

- **What fired** The received position exceeds acknowledgment by more than 5 GiB
  for ten minutes.
- **Impact** A growing queue increases recovery time and retained WAL.
- [**First checks**](#first-checks) Compare input rate with insert throughput and
  lag by tenant.
- **Likely causes** A write burst, saturated warehouse or slow initial load can
  outpace delivery.
- **Fix** Defer new loads and restore throughput at the limiting stage. Verify
  backlog falls while input continues.
- **Escalate** Contact the capacity owner if backlog still grows under normal
  input.

### TenantLagNearEviction

- **What fired** Lag reaches 70% of the tenant limit for two minutes or 90%
  immediately.
- **Impact** Crossing the limit can evict the tenant and require another initial
  load.
- [**First checks**](#first-checks) Read the tenant lag, configured limit, last
  applied batch and remaining source headroom.
- **Likely causes** A blocked destination or an undersized ingestion path can
  prevent catch-up.
- **Fix** Restore delivery and stop competing initial loads. Check [isolation and retention](tenants.md#isolation-and-wal-retention)
  before considering changes to the limit.
- **Escalate** Page the tenant and source owners when projected catch-up exceeds
  the remaining budget.

### SnowflakeApplyStopped

- **What fired** A hard Snowflake apply failure is latched.
- **Impact** A durable batch is waiting for intervention and later delivery can
  stall.
- [**First checks**](#first-checks) Identify the first failed batch and reason.
  Check schema, receipts and outbox space.
- **Likely causes** Rejected rows, authorization failures or a receipt mismatch
  can stop apply.
- **Fix** Preserve the batch and follow [destination recovery](#destination-outage).
  Verify the failure flag clears and a later batch commits.
- **Escalate** Call the delivery owner now. Escalate inconsistent receipts before
  any retry that would change data.

### SnowflakeRejectedRows

- **What fired** Snowpipe Streaming reported rejected rows in five minutes.
- **Impact** A batch cannot be treated as completely delivered.
- [**First checks**](#first-checks) Record the batch ID, table, schema revision
  and sanitized failure class.
- **Likely causes** An out-of-range value, incompatible type or stale landing
  schema can reject a row.
- **Fix** Hold the affected change, compare source and destination definitions and
  correct the mapping with the owner. Verify replay and compare settled rows.
- **Escalate** Involve the data owner immediately for any missing or ambiguous
  row.

### SnowflakeAuthFailures

- **What fired** A request returned HTTP 401 or 403 within five minutes.
- **Impact** Delivery or maintenance can lose access to the tenant destination.
- [**First checks**](#first-checks) Check account, role, service user, key
  fingerprint, clock and the most recent rotation. Keep the key private.
- **Likely causes** A stale mount, wrong role or changed network or stage policy
  can deny access.
- **Fix** Restore the intended identity and minimum grants. Verify a successful
  request and advancing acknowledgments.
- **Escalate** Contact the identity owner on an unexpected key or repeated denial.
  Involve security for an unexplained identity change.

### SnowflakeRetriesHigh

- **What fired** More than ten transport retries occurred in five minutes.
- **Impact** Delivery can lag and repeated requests can increase cost.
- [**First checks**](#first-checks) Break retries down by operation and reason.
  Check status codes and outbox age.
- **Likely causes** Throttling, transport resets or a service interruption can
  cause retry bursts.
- **Fix** Use [destination recovery](#destination-outage). Leave backoff in place
  and verify retry rate falls.
- **Escalate** Contact the provider owner if retries span multiple tenants or
  delivery stops.

### SnowflakeOutboxFilling

- **What fired** The outbox reached 80% of capacity or the 95% page threshold.
- **Impact** A full queue can block new durable work and increase retained WAL.
- [**First checks**](#first-checks) Check capacity, oldest unapplied batch, disk
  space and time to full.
- **Likely causes** Apply is slower than input, the budget is exhausted or
  capacity is zero.
- **Fix** Repair apply first. Review the configured limit and [storage headroom](#disk-exhaustion)
  together. Preserve every pending file.
- **Escalate** At the page threshold involve the source owner if the queue may
  fill before recovery.

### SnowflakeMergeFallingBehind

- **What fired** Verified batches are waiting and the oldest unapplied batch
  exceeds five minutes.
- **Impact** Landing can look healthy while public rows are stale.
- [**First checks**](#first-checks) Compare verified counts, warehouse queue time,
  tagged MERGE jobs and receipts.
- **Likely causes** A suspended or busy warehouse, a blocked query or a missing
  receipt can delay completion.
- **Fix** Restore warehouse service through its owner and confirm that batches
  leave the verified phase with matching receipts.
- **Escalate** Notify delivery owners immediately of conflicting receipts or
  continued queue growth after recovery.

### SchemaBarrierBlocked

- **What fired** A schema barrier has remained blocked for five minutes.
- **Impact** Later batches can be held behind a schema transition.
- [**First checks**](#first-checks) Compare the pending DDL, generation,
  outstanding batches and current public view.
- **Likely causes** A denied DDL operation, incompatible schema or old work
  awaiting completion can block the switch.
- **Fix** Hold further schema changes and correct the blocking operation. Verify
  the barrier clears and the expected view is active.
- **Escalate** Involve maintainers before changing a journal, pointer or
  generation by hand.

### CredentialStale

- **What fired** The mounted credential file is at least ninety days old by
  modification time.
- **Impact** A missed rotation can interrupt service. File age alone cannot prove
  key age.
- [**First checks**](#first-checks) Check the secret's version history, public
  fingerprint and mount refresh time.
- **Likely causes** Rotation may be overdue or a fresh version may have failed to
  project.
- **Fix** Ask the credential owner to verify or rotate the active key and confirm
  a successful authenticated request before retiring the previous one.
- **Escalate** Contact the credential owner immediately for an identity mismatch
  or imminent expiry.

### MaintenanceFailing

- **What fired** A maintenance run failed within two hours.
- **Impact** Landing data and receipts can accumulate while delivery continues.
- [**First checks**](#first-checks) Check the last successful cleanup, task
  errors, warehouse state and object access.
- **Likely causes** Missing cleanup privileges or a provider outage can stop
  maintenance.
- **Fix** Restore scoped access or service and verify the next scheduled run.
  Preserve objects needed by pending batches.
- **Escalate** Involve the storage owner before retention or cost limits are
  reached.

### SnowflakeErrors

- **What fired** A Snowflake error was logged in five minutes on a daemon without
  the detailed outbox signal.
- **Impact** A delivery failure may be hidden behind the aggregate log count.
- [**First checks**](#first-checks) Identify the tenant and first error from the
  daemon log. Compare public freshness with acknowledgment progress.
- **Likely causes** An older daemon may report authentication, apply or transport
  failure only in logs.
- **Fix** Use [destination recovery](#destination-outage) for the affected
  operation and verify a later successful batch.
- **Escalate** Page the delivery owner if scope or receipt integrity is uncertain.

### SnowflakeWarnings

- **What fired** A Snowflake warning was logged in five minutes without the
  detailed outbox signal.
- **Impact** Repeated warnings may precede a delivery stall.
- [**First checks**](#first-checks) Find the warning target, operation and
  recurrence. Compare lag and remaining storage.
- **Likely causes** Transport retries, cleanup delays or a nearly full outbox can
  emit warnings.
- **Fix** Restore the failing dependency and verify warning frequency and lag fall
  together.
- **Escalate** Contact the delivery owner if warnings persist with rising lag.

### TenantNotActive

- **What fired** A tenant is pending, unreadable or detached by eviction for ten
  minutes.
- **Impact** Its destination can be stale while other tenants progress.
- [**First checks**](#first-checks) Check desired state, registry revision, local
  state readability and last detach reason.
- **Likely causes** A blocked attach, invalid configuration or quarantine can
  prevent activation.
- **Fix** Correct the cause and check [attachment state](tenants.md#how-attaching-works).
  Preserve unreadable state for diagnosis.
- **Escalate** Involve the tenant owner before an initial load and maintainers if
  stored state is inconsistent.

### TenantEvicted

- **What fired** A tenant eviction was recorded within five minutes without an
  operator detach.
- **Impact** The tenant no longer follows new WAL and may need a fresh load.
- [**First checks**](#first-checks) Read its eviction reason, old cursor, retry
  schedule, delivery errors and lag limit.
- **Likely causes** A stall, lag limit, failed open or failed attach can isolate
  the tenant.
- **Fix** Correct the dependency and confirm source capacity. Follow [quarantine recovery](tenants.md#isolation-and-wal-retention)
  with the tenant owner. Verify activation and settled rows.
- **Escalate** Notify the affected owner immediately. Escalate a repeated eviction
  before another reload.

### TenantPrimingTooLong

- **What fired** The tenant has been priming for two hours.
- **Impact** Its initial boundary is incomplete and readers may lack rows.
- [**First checks**](#first-checks) Check oldest source transaction, initial-load
  progress, COPY slots and shadow replay.
- **Likely causes** An old transaction, busy source or stalled backfill can delay
  the boundary.
- **Fix** Allow active work to finish, restore blocked workers and ask the
  transaction owner to review old transactions.
- **Escalate** Contact the source owner if the blocking transaction threatens
  retained WAL.

### BackfillStuck

- **What fired** Backfill is pending with no COPY row or backup byte progress for
  twenty minutes of rolling checks.
- **Impact** Existing rows may still be absent at the destination.
- [**First checks**](#first-checks) Check active mode, pending ledger, current
  phase, available permits and source locks.
- **Likely causes** A blocked scan, transport failure or long visibility check can
  stop the counters.
- **Fix** Restore the required connection or worker, confirm the expected phase
  advances and let the saved attempt resume.
- **Escalate** Call maintainers if the ledger and active tasks disagree or a retry
  repeats without progress.

### PendingUndecidable

- **What fired** A transaction has no shadow visibility decision for five minutes.
- **Impact** Backup rows can remain pending and delay publication.
- [**First checks**](#first-checks) Check oldest pending transaction, source
  commit state, shadow replay and visibility progress.
- **Likely causes** The shadow may be behind or a transaction outcome may be
  unavailable.
- **Fix** Restore shadow replay and let the visibility check resolve. Preserve the
  ledger and avoid forcing an outcome.
- **Escalate** Contact maintainers if replay catches up but the decision remains
  missing.

### ShadowApplyLagHigh

- **What fired** Shadow apply is more than five minutes behind with outstanding
  WAL for five minutes.
- **Impact** Catalog and visibility decisions can delay live replication.
- [**First checks**](#first-checks) Compare received and replay positions,
  receiver connection, CPU and volume latency.
- **Likely causes** Resource contention, missing WAL or a receiver failure can
  delay replay.
- **Fix** Follow [managed shadow checks](#managed-shadow), restore capacity and
  confirm the replay gap narrows.
- **Escalate** Call maintainers if replay reports missing segments or a different
  timeline.

### CatalogHoldFailures

- **What fired** A catalog boundary hold failed within five minutes.
- **Impact** Decode may stop at a schema boundary to preserve correctness.
- [**First checks**](#first-checks) Record the affected database, boundary
  position, DDL and bridge errors.
- **Likely causes** Replay delay or an interrupted catalog lookup can strand a
  hold.
- **Fix** Restore replay and the database worker. Confirm decoding crosses the
  same boundary without skipping it.
- **Escalate** Notify maintainers if the same LSN fails repeatedly.

### PumpStuck

- **What fired** The pump queue stays nonempty without dispatch progress for five
  minutes of rolling checks.
- **Impact** The daemon can stop feeding otherwise healthy tenants.
- [**First checks**](#first-checks) Compare queue depth, output counters, pause
  state, catalog holds and sink backpressure.
- **Likely causes** A blocked sink, catalog hold or stalled worker can prevent
  dispatch.
- **Fix** Unblock the first stalled stage and check dispatch counters and the
  durable floor together.
- **Escalate** Involve maintainers and the source owner if the queue remains
  pinned.

### MemoryPressure

- **What fired** Budget waits exceed one per second or an overshoot persists in
  the rolling checks for five minutes.
- **Impact** Additional work may spill or stall and the pod may approach its
  memory limit.
- [**First checks**](#first-checks) Check resident usage, container limit, active
  COPY work, largest transactions and spill space.
- **Likely causes** Concurrent loads or an oversized row can exceed the available
  working set.
- **Fix** Stagger initial loads and compare the [memory budget](configuration.md#memory-budget)
  with pod headroom. Verify waits subside.
- **Escalate** Contact the capacity owner before increasing limits or when OOM
  kills recur.

### SpillGrowing

- **What fired** Active spill grows by over 1 GiB per fifteen minutes for five
  minutes.
- **Impact** Temporary work can consume the state volume and stall unrelated
  tenants.
- [**First checks**](#first-checks) Compare spill growth, oldest transaction,
  destination retries and free bytes.
- **Likely causes** A long transaction or delayed delivery can keep temporary data
  resident.
- **Fix** Restore the blocked sink or involve the transaction owner. Follow [disk recovery](#disk-exhaustion)
  if headroom is falling.
- **Escalate** Call the platform owner when storage will fill before the backlog
  drains.

### OracleErrors

- **What fired** A shadow conversion request failed in five minutes.
- **Impact** Typed conversion or validation may not complete for affected rows.
- [**First checks**](#first-checks) Find the affected type, relation, bridge
  status and first failing request ID if present.
- **Likely causes** A worker failure, unavailable extension or incompatible type
  can block conversion.
- **Fix** Restore the matching bridge and extension set. Validate the type with
  synthetic input before resuming affected loads.
- **Escalate** Contact the schema owner and maintainers if conversion keeps
  failing or types disagree.

### VolumeFilling

- **What fired** The daemon PVC is at least 80% used for five minutes or at least
  90% used now.
- **Impact** A full volume can stop processing and prevent safe checkpoints.
- [**First checks**](#first-checks) Match the exact claim and inspect free bytes,
  inodes, outbox, shadow, spill and WAL growth.
- **Likely causes** A backlog, large snapshot or expanding shadow can exhaust the
  volume.
- **Fix** Use [disk recovery](#disk-exhaustion). Verify the mounted filesystem has
  room and checkpoint writes resume.
- **Escalate** At 90% involve the platform owner immediately and check primary
  retention.

### VolumeFillPrediction

- **What fired** The six-hour trend has forecast a full PVC within one day for
  fifteen minutes.
- **Impact** The release may run out of space before routine maintenance.
- [**First checks**](#first-checks) Compare actual free-space trends with snapshot
  windows and planned loads.
- **Likely causes** A sustained backlog or a one-time large load can skew the
  forecast.
- **Fix** Review capacity with the storage owner and arrange [online expansion](#disk-exhaustion)
  for sustained growth. Recheck after the load.
- **Escalate** Call the storage owner now if expansion could take longer than the
  time remaining.

### CrossingWedged

- **What fired** The daemon cannot prove a timeline crossing.
- **Impact** Following the wrong branch could skip or duplicate changes.
- [**First checks**](#first-checks) Read `crossing_blocked_on`, the recorded
  floor, target identity, history and target slot.
- **Likely causes** A missing history file, new slot that starts too late or
  divergent timeline can block handoff.
- **Fix** Restore the missing history or archived prefix on the verified branch.
  Follow [lost slot recovery](#lost-slot-recovery) if any WAL is missing.
- **Escalate** Involve the source owner and maintainers immediately. Preserve the
  cursor until they establish continuity.

### PausedTooLong

- **What fired** Consumption has been paused for thirty minutes.
- **Impact** WAL continues to accumulate at the source.
- [**First checks**](#first-checks) Check the maintenance owner, intended end
  time, pause frontier and retained bytes.
- **Likely causes** A planned change may have overrun or a persisted pause may
  have survived restart.
- **Fix** Confirm it is safe with the change owner, then
  [resume](#pause-and-resume) and verify the floor advances.
- **Escalate** Contact the source owner if the maintenance window exceeds
  available headroom.

### EndpointSwapPending

- **What fired** The source endpoint change has been pending for ten minutes.
- **Impact** Replication may stay on the old source or wait for a safe handoff.
- [**First checks**](#first-checks) Verify old and new endpoints, system ID,
  timeline, role, slot and certificate identity.
- **Likely causes** The new endpoint may be inaccessible or lack history or a
  usable slot.
- **Fix** Correct connectivity and verify the intended primary. Follow [crossing checks](#crossingwedged)
  for a blocked proof.
- **Escalate** Contact the source owner before changing slot or timeline state.

### WalshadowErrors

- **What fired** The daemon emitted an error in the last five minutes.
- **Impact** An affected tenant or pipeline stage may be failing even with a
  healthy scrape.
- [**First checks**](#first-checks) Find the first error target, tenant, position
  and corresponding stage counters.
- **Likely causes** Configuration, I/O, decode or destination failures can raise
  this aggregate alert.
- **Fix** Use the more specific alert for that component and verify a later
  successful operation at the affected position.
- **Escalate** Contact maintainers for recurring unknown errors or any loss of
  progress.

### ConfigReloadFailed

- **What fired** A reload failed within ten minutes or has never succeeded after
  an error.
- **Impact** Requested settings may differ from the configuration in effect.
- [**First checks**](#first-checks) Compare the projected file revision, accepted
  fragment, sidecar result and daemon validation error.
- **Likely causes** Invalid values, missing mounts or a failed durable write can
  reject the update.
- **Fix** Correct the reviewed configuration and [reload](#reload-config). Confirm
  the success timestamp and actual running setting.
- **Escalate** Involve the release owner for a restart-only change or a persistent
  write error.

### ConfigReloadStalled

- **What fired** Reload attempts continue without a new success for over fifteen
  minutes and the condition persists for five minutes.
- **Impact** Configuration or credential changes may not reach the process.
- [**First checks**](#first-checks) Check sidecar attempts, last successful time,
  control socket access and resolver readiness.
- **Likely causes** The daemon may still be starting, the socket may be blocked or
  the candidate may keep failing validation.
- **Fix** Restore socket access or resolve the startup failure. Confirm one
  successful reload and the expected live value.
- **Escalate** Involve the release owner for a stuck resolver or an urgent
  rotation.

### SnowflakeAccountProbeFailed

- **What fired** Account usage collection or its scrape has failed for fifteen
  minutes.
- **Impact** Credit and tagged query alerts may be blind.
- [**First checks**](#first-checks) Check the account exporter, read-only role and
  access to metering and query history.
- **Likely causes** Expired credentials, missing history grants or scrape failures
  can hide the account data.
- **Fix** Restore the approved read path and verify a successful poll with recent
  usage windows.
- **Escalate** Contact the account owner if cost or failure coverage stays
  unavailable.

### SnowflakeWarehouseCreditBudget

- **What fired** Warehouse credits reached the configured budget for the last
  complete day ending three hours ago.
- **Impact** Shared usage can exhaust the allocation or trigger a warehouse
  suspension.
- [**First checks**](#first-checks) Compare metering history, tagged workloads and
  other users of the same warehouse over that window.
- **Likely causes** Large initial loads, retries, competing workloads or idle
  compute can raise spend.
- **Fix** Coordinate with the warehouse owner to defer optional work and verify
  current delivery capacity before changing resources.
- **Escalate** Contact the budget owner before changing limits or suspending a
  shared warehouse.

### SnowflakeTaggedQueryFailures

- **What fired** A tagged query failed in the hour ending forty-five minutes ago.
- **Impact** A previous delivery, schema or maintenance operation may still need
  attention.
- [**First checks**](#first-checks) Find the tenant, query ID, kind and subsequent
  successes in query history.
- **Likely causes** A transient warehouse error, access denial or rejected DDL can
  fail tagged statements.
- **Fix** Correlate with current batch state and use [destination recovery](#destination-outage)
  for unresolved work. Check the next complete history window.
- **Escalate** Contact the data owner if current delivery disagrees with the
  receipts.

### ReconciliationMismatch

- **What fired** A comparison found a difference after the settlement delay.
- **Impact** Readers may see incorrect rows even after apparent delivery success.
- [**First checks**](#first-checks) Identify the table, mismatch time and latest
  settled result. The confirmation stays visible for at least ninety seconds under
  normal scraping.
- **Likely causes** Late delivery, a mapping error, a generation switch or actual
  divergence can produce a difference.
- **Fix** Follow [confirmed mismatch triage](#confirmed-mismatch). Preserve
  evidence even when the next comparison is equal.
- **Escalate** Notify the data owner and maintainers for any persistent difference
  or affected reporting.

### ReconciliationNotRunning

- **What fired** Two comparison intervals elapsed without a settled result.
- **Impact** The table has no current correctness check.
- [**First checks**](#first-checks) Compare the inventory start time, last
  success, scheduler, reader access and standby conflicts.
- **Likely causes** An absent runner, a read limit, timeout or changing rows can
  prevent settlement.
- **Fix** Follow [scheduled comparison recovery](tenants.md#restore-scheduled-reconciliation).
  Verify the success timestamp advances after exit 0 or 1.
- **Escalate** Notify the data owner of repeated incomplete comparisons or a
  missing production table.
