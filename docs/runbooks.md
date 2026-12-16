# Walshadow runbooks

Planned operating procedures for Snowflake deployments:
[tenant changes](#manage-a-snowflake-tenant),
[credentials](#rotate-credentials),
[source changes](#change-the-source-or-availability-zone) and
[daemon maintenance](#maintain-the-daemon-and-storage). For a page or ticket,
start with [alert runbooks](operations.md#alert-runbooks).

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
   [source headroom](operations.md#slot-retention-emergency). Include initial loads,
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
   A long source transaction can delay [priming](operations.md#tenantprimingtoolong).
4. Require `active`, the matching `walshadow_tenant_registry_applied`
   revision from the same target and scrape, completed initial loads,
   advancing acknowledgments, a fresh heartbeat and a settled comparison.
   Check reader access to the intended views before handing over.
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
   [rebuild procedure](operations.md#lost-slot-recovery). Use an explicit selection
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
[source storage](operations.md#slot-retention-emergency) until fully caught up.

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
transactions from the abandoned timeline. Plan a [fresh rebuild](operations.md#lost-slot-recovery)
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
Otherwise budget a [full rebuild](operations.md#lost-slot-recovery). Keep the old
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
| Missing state, incompatible format, different source system or PostgreSQL major | Restore a verified compatible pairing or [rebuild](operations.md#lost-slot-recovery). |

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
   [lost slot recovery](operations.md#lost-slot-recovery) for a fresh baseline.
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
