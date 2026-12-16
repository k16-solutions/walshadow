# Operate walshadow

Keep daemon state on persistent storage, monitor lag and backfills, and use
pause only for bounded maintenance windows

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

## Monitor with Prometheus and Grafana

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
| slot missing | create named physical slot or remove slot setting |
| shadow major mismatch | rebuild image with matching `PG_MAJOR` |
| source system ID mismatch | restore correct state/source pairing or perform explicit rebuild |
| source WAL missing | restore archive coverage or rebuild from fresh baseline |
| unsupported source type change | migrate ClickHouse column and set type override |

## Install the tenant API

Deploy the daemon first. It must read `source.credentials_file` and support
the `|replica` suffix ([#28](https://github.com/k16-solutions/walshadow/pull/28)).
It must also report `walshadow_tenant_registry_applied` with the current
SQL row revision ([#49](https://github.com/k16-solutions/walshadow/pull/49)).
Verify a staging tenant reaches that revision before admitting callers.
Without these features the source login or tenant confirmation can fail.

Use one API and journal per environment. Install External Secrets with
`external-secrets.io/v1`, Kubernetes `ValidatingAdmissionPolicy` v1 and the
Prometheus Operator CRDs for ServiceMonitor, PodMonitor and PrometheusRule.
Create the daemon namespaces and `walshadow-tenant-api-<environment>`.
Use encrypted CSI storage with ReadWriteOncePod support. Assign distinct IAM
roles to the API and its External Secrets reader. Set the network policy
CIDRs for Kubernetes, PostgreSQL, HTTPS and Prometheus. Map each cluster ID in
`networkPolicy.sourceCIDRs` to its PostgreSQL CIDRs. GitOps builds this map
from `source_cidrs` and limits each rule to the matching cluster port. Use a
single list only if every source range should allow every source port. Set
`networkPolicy.prometheusPort` if the Prometheus endpoint uses a port other
than 443.

1. Provision the shared infrastructure for the environment. Deploy one daemon
   per source cluster with the SQL registry enabled. Wait for its registry
   table and tenant key ExternalSecret before accepting requests.
2. Use a role authorized to grant access to the registry, source tables and
   their TOAST relations. Apply the registry grants once per cluster in the
   admin database. Apply the preflight grants in each client database for
   each replicated schema, and repeat after adding tables. Missing access
   stops preflight with `copy_access`. Use the role names from the matching
   login secrets. Set `registry_schema` to `walshadow` for the default.

   ```sh
   psql -X -d "$admin_db" -v writer="$registry_role" -v registry_schema="$registry_schema" \
     -f deploy/tenant-api/sql/registry.sql
   psql -X -d "$client_db" -v inspector="$inspection_role" -v schema="$replicated_schema" \
     -f deploy/tenant-api/sql/preflight.sql
   ```

3. Pin the API image by digest. The Docker workflow builds it with the
   matching validation and preflight binaries. When private publishing is
   enabled, use the verified digest behind `sha-<short-sha>-tenant-api` or
   `<version>-tenant-api` in the configured ECR repository.
4. For a Helm-managed release, install `deploy/tenant-api/chart` as
   `tenant-api` in the API namespace.
   Supply the environment's values, `--set-file shared=<tenant-api.json>` from
   Terraform and `--set-file inventory=<inventory.json>` with approved clusters,
   database mappings, tiers and caller grants. See the [fixtures](../deploy/tenant-api/fixtures)
   for the schema. Keep private material in the referenced Secrets.
   The TLS Secret needs `tls.crt` and `tls.key` for
   `tenant-api.walshadow-tenant-api-<environment>.svc`. Supply its CA in
   `tlsCaConfigMap` (key `ca.crt`). For a private PostgreSQL CA,
   use `sourceCaConfigMap` with the same key. Set an HTTPS Prometheus URL.
   For private roots or authentication, set `prometheusCaConfigMap`
   (key `ca.crt`) and `prometheusTokenSecret` (key `token`) as needed.
   For a standalone staging install, run this from the repository root with
   the staging context and reviewed files.

   ```sh
   helm upgrade --install tenant-api deploy/tenant-api/chart \
     --kube-context "$context" --namespace walshadow-tenant-api-staging \
     -f "$values" --set-file shared="$shared" --set-file inventory="$inventory" --wait
   ```

5. Confirm `/healthz` returns HTTP 204 over TLS and the ServiceMonitor
   target is up. Project a short-lived service-account token with audience
   `walshadow-tenant-api.<environment>` for each authorized caller.
   Use it as a Bearer token for the
   [tenant endpoints](../deploy/tenant-api/openapi.yaml). Confirm a staging
   tenant reaches active and the daemon reports the applied revision.

Keep the journal PVC across upgrades and rollbacks. Check jobs in progress
before changing placements or policies. Collect audit events from stdout for
retention beyond the latest 100,000 local events.

## Roll out a source cluster from Git

Keep environment data in a separate private Git repository. Set `config` to
its absolute path. Store reviewed inventory in `inventory/<environment>.json`
and generated overlays in `values/<environment>/` there. Keep both out of
the public source repository and its Actions variables.
Review the source identity, release, namespace, slot, PostgreSQL major, capacity,
daemon revision, image digests and network policy before rollout. Use the
[staging example](../deploy/gitops/fixtures/inventory/staging.json) for the
shape only. Prepare the namespaces, controllers, certificates and network
access in [Install the tenant API](#install-the-tenant-api). The renderer
produces both daemon and API objects. Let one deployment pipeline manage
them with `kubectl`. Skip the standalone Helm install.

Require a reviewed private pull request for chart values, config fragments,
inventory and generated overlays. Use the tenant API for tenant changes.
Restrict writes to workloads, ConfigMaps and mounted secrets to the deployment
pipeline and the controllers that own them.

Treat pod access as control access. Deny routine users and service accounts
`pods/exec`, `pods/attach` and `pods/ephemeralcontainers`. Reserve direct
`ctl` writes and direct registry edits outside the tenant API for time-limited
emergency access. Record the incident, named operator, affected tenant and
approved change. Correlate Kubernetes audit events and session times with
`walshadow::audit`, or use a distinct database login and PostgreSQL auditing
for SQL. A socket UID or a mirror update alone cannot identify a person.
Revoke emergency access, reconcile the change through the normal path and
verify the audit trail before closing the incident.

Run these steps from the repository root with the reviewed staging inventory.
Set `tf_root` to the environment's Terraform root, `context` to the staging
Kubernetes context and `work` to an absolute private directory. Use Bash
with `set -euo pipefail`. Initialize Terraform for the staging backend first.

```sh
umask 077
inputs=(--inventory-dir "$config/inventory" --generated-dir "$config/values")
python3 deploy/gitops/render.py tfvars staging "${inputs[@]}" > "$work/clusters.tfvars.json"
terraform -chdir="$tf_root" plan -var-file="$work/clusters.tfvars.json" -out="$work/staging.plan"
```

Review the plan, including changes to existing IAM and storage bindings.
After approval, apply that plan and regenerate the matching overlays.

```sh
terraform -chdir="$tf_root" apply "$work/staging.plan"
terraform -chdir="$tf_root" output -json shared | deploy/terraform/values.sh staging "$config/values"
kubectl --context "$context" get storageclasses -o json > "$work/storage-classes.json"
python3 deploy/gitops/render.py check staging "${inputs[@]}" --storage-classes "$work/storage-classes.json"
python3 deploy/gitops/render.py render staging "${inputs[@]}" --storage-classes "$work/storage-classes.json" > "$work/staging.yaml"
kubectl --context "$context" diff -f "$work/staging.yaml" || test "$?" -eq 1
```

Use a fresh StorageClass export from the target context for each deployment.
Keep the export private. Omitting `--storage-classes` skips the storage check.
With the export, each daemon claim and the API journal must use
`ReadWriteOncePod` and an expandable, encrypted gp3 EBS CSI class with
`Retain`. Check the bound volumes and KMS keys separately. A StorageClass
describes new allocations and cannot prove how an existing volume is encrypted.

For upgrades, have private CI compare the proposal with the last approved
render from the same environment. Fetch that artifact from trusted release
storage outside the proposed change. Keep both renders and the diff private.

```sh
python3 deploy/gitops/render.py check staging "${inputs[@]}" \
    --storage-classes "$work/storage-classes.json" \
    --previous-render "$work/approved-staging.yaml"
```

Exit 3 blocks automatic rollout for review. Pod template changes flag daemon
or API restarts. Claim changes require a storage plan. Check WAL continuity,
placement and the need for a fresh load when the source, slot, registry,
tenant assignment, tier or shared destination changes. A warning does not
authorize a resync or slot drop. Require separate approval for the exact
render after review. Stop on any other nonzero exit. For the first install,
review the entire render and save the approved artifact for the next change.

Review the inventory, generated overlays and Kubernetes diff together. A diff
exit of 1 means changes. Stop on errors. Give the deployment pipeline the
exact approved manifest from trusted release storage as `$work/reviewed-staging.yaml`.
Use Cosign 3.1.6 with network access to Sigstore's TUF root and Rekor.
Authenticate to the private registry with read access to images and signatures.
From the approved revision, apply with the same inventory and overlays.

```sh
python3 deploy/gitops/render.py apply staging "${inputs[@]}" \
    --context "$context" --approved-render "$work/reviewed-staging.yaml"
```

`apply` checks the rendered bytes against the approved manifest and reads
StorageClasses directly from `--context`. It verifies each digest with
GitHub's OIDC issuer and the Docker workflow on main. The signed variant
must match the API or PostgreSQL major. Daemon signatures must also match
the selected revision tag. Rebuild older images that lack these annotations.
Only after all checks pass does the pipeline send those bytes to `kubectl`.
Restrict workload writes to this pipeline to prevent bypassing verification.

Wait for ExternalSecrets, one ready daemon per cluster, fresh WAL and API health before
onboarding tenants. Check the grants in the preceding section after registry
creation. Add tenants through the API.

Record each verified multi-platform image digest in `daemon.digests`, keyed
by the exact tag, for example `sha-0000000-pg18`. Include every deployed
PostgreSQL major. The renderer requires a pin for each tag and emits
`repository:tag@sha256:…`.

To canary a daemon build, add its digest and override `clusters.<id>.revision`
with `sha-<short-sha>` or a release version. The renderer appends the PostgreSQL
major. Confirm only that cluster's StatefulSet changes. After verifying
replication and alerting, add the remaining pins, update `daemon.revision`
and remove the override.

For rollback, stop new requests and restore the last compatible inventory,
overlays and image references together. Render, review the diff and reapply.
Keep PVCs, slots and the API journal. Applying a previous render leaves newly
added resources in place. Drain any new release and verify retained WAL before
retiring it separately. Review infrastructure reversal in its own plan.
