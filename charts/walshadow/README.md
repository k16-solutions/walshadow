# walshadow Helm chart

Runs `walshadow-stream` for one source PostgreSQL cluster. A long-running release uses

- a StatefulSet with exactly one replica. Its one container runs the daemon,
  and the daemon runs the shadow PostgreSQL as a child process
- one volume claim, `data-<release>-0`, mounted at `/var/lib/walshadow`
- a startup ConfigMap holding TOML and tenant fragments, and a live ConfigMap
- a ServiceAccount for IRSA or EKS Pod Identity
- a headless Service for the metrics port, and optionally a PodMonitor

One release is one daemon, one replication slot and one shadow. Each database
on the source cluster that you replicate is a [tenant](../../docs/tenants.md)
of that release. Use [trial mode](#bounded-trial) for a one-shot test.

## Install

Install from the OCI registry.

```bash
helm install walshadow oci://<registry>/charts/walshadow --version <version> \
  --namespace walshadow -f values.yaml
```

Set `image.repository`, `image.tag` and either `source` or `config`. The image's
PostgreSQL major must equal the source's. Set `image.digest` to the verified
image index digest (`sha256:` and 64 lowercase hexadecimal digits) to pin
the daemon, initializer, reloader and Helm test to the same build. Keep
the tag for the PostgreSQL major check. Start with
[one Snowflake tenant](ci/snowflake-tenants-values.yaml) or
[the SQL registry](ci/sql-registry-values.yaml). Replace example hosts, AZ,
volume size, credentials references, stage paths, role and endpoint CIDRs.

Use an image that implements file-backed PostgreSQL logins and the
`|replica` suffix ([#28](https://github.com/k16-solutions/walshadow/pull/28))
for generated sources. The HTTP probes and Helm test require dedicated
`/healthz` and `/readyz` handlers ([#9](https://github.com/k16-solutions/walshadow/pull/9)).
Older binaries can accept unknown TOML keys or serve metrics on both paths.
Offline validation alone cannot verify these capabilities.

## Bounded trial

Use a new Helm release with [trial values](ci/trial-values.yaml). This
requires an image with `walshadow-preflight`, `walshadow-stream validate`,
`--temporary-slot` and the mounted source login. Set a unique physical slot
name, an unused alphanumeric `trial.runId`, a deadline and a transfer cap.
Set `trial.estimatedBackupMiB` to a recent whole-cluster physical backup
size, rounded up in MiB. Include every database and tablespace even for a
one-table test. Use the transfer size before compression. Get the estimate
from existing backup records or from the source owner.

Helm rejects a backup that would consume the entire Job window even at
the configured cap. At 8192 KiB/s a 4096 MiB backup takes at least 512
seconds of the example's 900 seconds. Allow additional time for scheduling,
preflight, checkpoint, replay, COPY and verification. A successful render
cannot guarantee completion or safe source load. If the budget is too
small, use a smaller isolated source. Review any change to the transfer
cap or deadline with the source owner.

Use a standby address or PlanetScale's `source.replicaUser: "|replica"`.
The init container verifies the merged config and runs read-only metadata
preflight against a standby before opening the temporary slot.

For each ID in `trial.tenants`, project a Snowflake SERVICE username file
`<id>.user` and key `<id>.p8` via `secrets.sources`. Preparation adds the
username to a private fragment on tmpfs. Restrict each user to its test
database and test warehouse.

Before installing, verify each destination in Snowflake. Confirm the account,
database, role grants, warehouse and external stage are isolated from production.
Check the exact stage URL and the writer's access to the corresponding S3
prefix. Record the verified `dbname`, `database`, `role`, `stageName` and
`stageUrl` for each ID in `trial.verifiedDestinations`. Supply this list
independently of tenant selection. Include only selected tenants. Helm checks
the bindings against the source database name, uppercased with hyphens changed
to underscores. It cannot verify remote ownership or grants.

For ID `demo-2`, `dbname: client-2`, run `a1` and stage prefix
`experiment/demo`, the release uses the following names.

| Object | Name |
| --- | --- |
| Database | `WALSHADOW_CLIENT_2_DB` |
| Role | `WALSHADOW_CLIENT_2_ACCESS` |
| Internal schema | `WALSHADOW_RUN_A1_INTERNAL` |
| Public views | `WALSHADOW_RUN_A1_PUBLIC` |
| Existing stage | `WALSHADOW_CLIENT_2_DB.WALSHADOW_INTERNAL.WALSHADOW_STAGE` |
| Existing stage URL | `s3://walshadow-example-stage/experiment/demo/client-2/` |
| Objects relative to the stage | `trial_a1/` |

Only listed `public` tables replicate. The Job requires a fresh volume, uses
direct bootstrap, permits one COPY at a time and never retries.
`trial.bootstrapMaxRateKiB` caps base
backup transfer. WAL streaming and COPY traffic have separate costs. Check
source health, standby latency, remaining disk space and WAL retention before
starting and throughout the run. `maxLagBytes` controls tenant eviction and
cannot cap slot retention while the shadow bootstraps.

Stop at the first sign of source impact. For release `walshadow-test`, run

```bash
kubectl -n walshadow delete job walshadow-test --cascade=foreground
```

The Job deadline also ends the pod, with at most 30 seconds for shutdown.
Check `pg_replication_slots` on the primary to confirm the temporary slot is
gone. Uninstall the release and account for `data-walshadow-test-trial` and
its retained PV, EBS volume, temporary Secrets and run-specific data. Verify
ownership before removing anything. Preserve existing Snowflake stages,
grants and older schemas.

## Config

`source` generates `/etc/walshadow/walshadow.toml` with `verify-full`, a
mounted login and a Snowflake credential directory. Set `tenantRegistry.maxLagBytes`
based on source headroom. Long-running releases use the daemon's COPY
concurrency unless you set `tenantRegistry.copyConcurrency` explicitly.
The default registry uses static fragments.
Choosing `tenantRegistry.mode: sql` creates a schema and registry table on
the source. Enable it only on a source approved for registry writes.

Use `config` for a raw root TOML file.
Each entry in `tenants` is written to
`/etc/walshadow/walshadow.d/60-tenant-<id>.toml`, the file `ctl tenant`
manages. `extraFragments` adds other files to `walshadow.d/`. The formats are
the ones in [docs/configuration.md](../../docs/configuration.md) and
[docs/tenants.md](../../docs/tenants.md).

An init container copies the config into a writable `/etc/walshadow` at every
pod start, so `ctl apply` and `ctl tenant` keep working. Their changes last
until pod recreation in static mode. Changes to startup config roll the pod.
Place reloadable root overrides in `liveConfig`. After the kubelet updates
`/etc/walshadow-live/40-live.toml`, run `walshadow-stream ctl reload` or enable
`reloader.enabled`. The optional `walshadow-reload` container uses the same
image, UID and control socket as the daemon. It checks the projected
`..data` link once per second. After two stable seconds it requests a reload
on startup and each rotation. Socket failures and pending requests during
bootstrap retry after 15 seconds. A pending request does not count as a
successful or failed reload.

On first boot, init validates the projected fragment with the startup config
before saving it on the data volume. Each reload checks the fragment against
both the original startup files and the current settings. Temporary control
changes cannot mask an invalid value at restart. Later starts try the saved
`live/40-live.toml` first. If an upgrade makes that fragment invalid, init
checks the projected fragment once. If it passes, init saves it and starts
the daemon. If both fail, init exits and leaves the saved file intact.
Fix the ConfigMap and reload to apply a correction. Without the sidecar,
retry a pending manual reload once the session starts. Registry rows reload
through the registry poll. Use fresh state for destination changes.

## Credentials

Keep secrets out of Helm values. `secrets.sourceSecretName` selects a Secret
with a `source.json` key containing `username` and `password`. Its mount under
`/run/secrets/walshadow-source/` is outside the Snowflake credential directory.
Mount Snowflake keys via `secrets.sources` at `/run/secrets/walshadow/`.
Use an image with `[source] credentials_file` support for generated source
configuration. Earlier daemons ignore this setting and require an explicit
source login, for example through `WALSHADOW_PG_URL` with raw configuration.

For a long-running release, `secrets.external.enabled` uses External Secrets
Operator v1. Bind the reader's IRSA role to the default Helm full name
followed by `-secrets`, even when overriding the chart or resource name.
Allow it to list secrets and read this release's prefix in AWS Secrets Manager,
`walshadow/<environment>/<release>/`. Store the source JSON at
`source/postgres` and each private key at `tenant/<id>/snowflake-key`.
Two ExternalSecrets refresh every five minutes. The daemon reads the
mounted `source.json` on reconnect and `<id>.p8` for Snowflake requests.
Keep the combined key Secret under 1 MiB.

Use IRSA on the daemon ServiceAccount for the stage, or bind EKS Pod Identity.
Grant access to the release's S3 prefix and KMS key. Keep Kubernetes API token
automount disabled.

## Storage

Everything durable is on one volume: the shadow data directory, filtered WAL,
the spill directory and manifests, and the Snowflake state. These are only
consistent as a set, so they share a volume and get snapshotted together. Set
each Snowflake `state.directory` under `/var/lib/walshadow/snowflake/`.

Losing the volume forces a full `BASE_BACKUP` of the source and a full reload
into every destination. In `ack_after = "outbox"` mode it also loses rows
already acknowledged to the source. So:

- use a storage class with `reclaimPolicy: Retain`
- the claim is kept when the StatefulSet is deleted or scaled down
- the default access mode, `ReadWriteOncePod`, stops a second pod mounting it

The volume is pinned to one availability zone, so the pod is too.

The `persistence` values are fixed at install. Kubernetes won't change a
StatefulSet's volume template, so changing them makes `helm upgrade` fail. To
grow the volume, leave `persistence.size` alone and resize the claim, which
works online when the storage class allows expansion:

```bash
kubectl -n walshadow patch pvc data-walshadow-0 \
  -p '{"spec":{"resources":{"requests":{"storage":"500Gi"}}}}'
```

## Operations

```bash
kubectl -n walshadow logs -f walshadow-0
kubectl -n walshadow exec walshadow-0 -- walshadow-stream ctl status
kubectl -n walshadow exec walshadow-0 -- walshadow-stream ctl tenant list
```

On SIGTERM walshadow drains in-flight batches and stops the shadow, which can
take minutes, so `terminationGracePeriodSeconds` defaults to 900. A second
signal exits without draining. On a node that Karpenter manages, set the pod
annotation `karpenter.sh/do-not-disrupt: "true"` so consolidation doesn't
restart it.

Use the on-demand pool and the same zone as the volume. Set matching
resource requests and limits, leaving room for PostgreSQL, bridge workers,
transaction buffers and shared memory. Size storage and memory from measurements.
For planned node drains, ensure a replacement node fits in the same zone.
The singleton budget allows one eviction. Verify the original claim reattaches
and the shadow resumes.

Startup probes the listener. Liveness uses `/healthz`. Readiness waits for
`/readyz`, which can take hours on the first bootstrap. Set deployment
timeouts accordingly. Once ready, run `helm test walshadow -n walshadow`.
It checks health, readiness, streaming mode and a nonzero durable floor.

Enable `networkPolicy` on clusters with policy enforcement. Supply the source
primary and standby CIDRs and `sourcePort`, plus explicit HTTPS CIDRs for
Snowflake including ingest, S3 and regional STS. Set `networkPolicy.podIdentity`
for the EKS Pod Identity endpoint. DNS uses CoreDNS in `kube-system`.
Only `networkPolicy.monitoringNamespace` can scrape the metrics port. The
test hook runs there too, so grant test operators permission to create a
test pod and provision any image pull secrets in that namespace.

## Monitoring

Set `metrics.cluster` to the source identifier used by all exporters.
Enable `metrics.podMonitor.enabled` for each daemon. This scrapes the
daemon even during bootstrap, plus the reloader on port 9485 when enabled.
The reloader reports attempts, failures, latest result and last successful
reload time without logging replies. Match PodMonitor and PrometheusRule
labels to the Prometheus selectors.

Chart releases built from a checkout with `monitoring/` include the alert
rules, dashboards and PostgreSQL queries. Pull the version you installed.
For a release without these files, point `MONITORING_DIR` at the monitoring
directory from a compatible, versioned checkout before enabling these resources.

```bash
assets=$(mktemp -d)
helm pull "oci://$REGISTRY/charts/walshadow" --version "$VERSION" \
  --untar --untardir "$assets"
export CHART_DIR="$assets/walshadow"
export MONITORING_DIR="$CHART_DIR/monitoring"
```

Install the shared rules and Grafana dashboards once per monitoring stack.
Add these arguments to that release's install or upgrade. The chart preserves
Prometheus and Grafana template expressions.

```bash
monitoring=(
  --set metrics.rules.enabled=true
  --set metrics.rules.labels.release=kube-prometheus-stack
  --set-file "metrics.rules.file=$MONITORING_DIR/rules.yaml"
  --set metrics.dashboards.enabled=true
)
for dashboard in "$MONITORING_DIR"/dashboards/*.json; do
  name=$(basename "$dashboard" .json)
  monitoring+=(--set-file "metrics.dashboards.files.$name=$dashboard")
done
helm upgrade --install walshadow "$CHART_DIR" -n walshadow \
  -f values.yaml "${monitoring[@]}"
```

Grafana's sidecar must watch this namespace and the `grafana_dashboard: "1"`
label. Override it with `metrics.dashboards.labels` as needed.

### PostgreSQL metrics

Use a separate exporter release per primary. Grant its dedicated monitoring
login `CONNECT` and `pg_read_all_stats`, with `default_transaction_read_only=on`,
`statement_timeout=3s` and `walshadow.monitor_slot` set to the exact slot.
Create the Secret `walshadow-postgres-monitor` with `username` and `password`
files. Keep the replication login out of this release.

Copy [the exporter values](examples/postgres-exporter.yaml) to
`monitor-values.yaml`. Replace the example host and the cluster label.
Use a unique query ConfigMap and Secret per source in shared namespaces.
Restrict exporter ingress to Prometheus and egress to DNS and the primary.

```bash
kubectl -n walshadow create configmap walshadow-postgres-queries \
  --from-file="queries.yaml=$MONITORING_DIR/postgres-exporter.yaml"
helm install walshadow-postgres prometheus-postgres-exporter \
  --repo https://prometheus-community.github.io/helm-charts --version 8.4.0 \
  -n walshadow -f monitor-values.yaml
```

The example pins exporter 0.18.1 for custom queries and disables built-in
collectors. Restart the exporter after changing queries or credentials.
Verify `up{job="walshadow-postgres"}`, slot bytes and oldest transaction
age against the primary before relying on alerts.

## Publishing

Set `CHART_REGISTRY` and `CHART_PUBLISH_ROLE_ARN` as GitHub Actions
repository secrets. Use the private ECR host and a GitHub OIDC role in the
same account. Remove any plain variables with those names.

`.github/workflows/chart.yml` lints and renders the chart on pull requests.
On `main` it publishes each `version` to `oci://<CHART_REGISTRY>/charts/walshadow`
once. Bump the version in `Chart.yaml` with every chart change.
