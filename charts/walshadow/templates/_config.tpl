{{- define "walshadow.config" -}}
{{- if .Values.config -}}
{{- .Values.config -}}
{{- else -}}
{{- $source := .Values.source -}}
{{- $tenants := .Values.tenantRegistry -}}
[source]
host = {{ $source.host | mustToJson }}
{{- with $source.replicaHost }}
replica_host = {{ . | mustToJson }}
{{- end }}
{{- with $source.replicaUser }}
replica_user = {{ . | mustToJson }}
{{- end }}
port = {{ default 5432 $source.port | int }}
dbname = {{ default "postgres" $source.dbname | mustToJson }}
sslmode = "verify-full"
slot = {{ $source.slot | mustToJson }}
credentials_file = "/run/secrets/walshadow-source/source.json"

[snowflake_policy]
credential_dir = "/run/secrets/walshadow"

[bootstrap]
mode = "direct"
{{- if .Values.trial.enabled }}
copy_concurrency = 1
{{- else if $tenants.copyConcurrency }}
copy_concurrency = {{ $tenants.copyConcurrency | int }}
{{- end }}
{{- with $tenants.residentPayloadMax }}

[memory]
resident_payload_max = {{ include "walshadow.uint" (list . "tenantRegistry.residentPayloadMax") }}
{{- end }}

[tenants]
registry = {{ $tenants.mode | mustToJson }}
{{- if eq $tenants.mode "sql" }}
registry_schema = {{ $tenants.schema | mustToJson }}
registry_poll_secs = {{ $tenants.pollSeconds | int }}
{{- end }}
capacity = {{ $tenants.capacity | int }}
bridge_workers = {{ $tenants.bridgeWorkers | int }}
decoder_pool_size = {{ $tenants.decoderPoolSize | int }}
inserter_pool_size = {{ $tenants.inserterPoolSize | int }}
stall_timeout_secs = {{ $tenants.stallTimeoutSeconds | int }}
{{- with $tenants.maxLagBytes }}
max_lag_bytes = {{ include "walshadow.uint" (list . "tenantRegistry.maxLagBytes") }}
{{- end }}
{{- end }}
{{- end }}

{{- define "walshadow.trialTenant" -}}
{{- $trial := index . 0 -}}
{{- $id := index . 1 -}}
{{- $tenant := index . 2 -}}
{{- $binding := index $trial.verifiedDestinations $id -}}
[tenant.{{ $id }}]
dbname = {{ $tenant.dbname | mustToJson }}
initial_load = "copy"

[tenant.{{ $id }}.destination]
kind = "snowflake"

[tenant.{{ $id }}.stream]
replicate_all = false

[tenant.{{ $id }}.snowflake]
account_url = {{ $trial.accountUrl | mustToJson }}
role = {{ $binding.role | mustToJson }}
warehouse = {{ $trial.warehouse | mustToJson }}
database = {{ $binding.database | mustToJson }}
internal_schema = "WALSHADOW_RUN_{{ $trial.runId | upper }}_INTERNAL"
schema_mapping.public = "WALSHADOW_RUN_{{ $trial.runId | upper }}_PUBLIC"
landing_tables = "transient"
ack_after = "apply"
primary_role_only = true

[tenant.{{ $id }}.snowflake.auth]
method = "jwt"
account = {{ $trial.account | mustToJson }}
private_key_file = "/run/secrets/walshadow/{{ $id }}.p8"

[tenant.{{ $id }}.snowflake.state]
directory = "/var/lib/walshadow/snowflake/{{ $id }}"
max_bytes = {{ include "walshadow.uint" (list $trial.stateMaxBytes "trial.stateMaxBytes") }}

[tenant.{{ $id }}.snowflake.stage]
bucket = {{ $trial.stage.bucket | mustToJson }}
region = {{ $trial.stage.region | mustToJson }}
name = {{ $binding.stageName | mustToJson }}
prefix = "{{ $trial.stage.prefix }}/{{ $tenant.dbname }}"
run_prefix = "trial_{{ $trial.runId | lower }}"
{{- range $tenant.tables }}

[tenant.{{ $id }}.table.{{ .schema | mustToJson }}.{{ .name | mustToJson }}]
replicate = true
{{- end }}
{{- end }}
