{{- define "api.labels" -}}
app.kubernetes.io/name: walshadow-tenant-api
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end }}

{{- define "api.keys" -}}
{{- $fields := splitList " " (index . 1) -}}
{{- range $name := keys (index . 0) -}}
{{- if not (has $name $fields) -}}
{{- fail "Unknown configuration field. Supply only the shared output and approved inventory. Never include credentials" -}}
{{- end -}}
{{- end -}}
{{- end }}

{{- define "api.prepare" -}}
{{- $shared := mustFromJson .Values.shared -}}
{{- $inventory := mustFromJson .Values.inventory -}}
{{- if or (regexMatch "-----BEGIN [A-Z ]*PRIVATE KEY-----" (printf "%s %s" .Values.inventory .Values.shared)) (not (regexMatch "^https://[^@?#[:space:]]+$" $inventory.prometheus_url)) -}}
{{- fail "Use a credential-free HTTPS Prometheus URL and only public configuration" -}}
{{- end -}}
{{- include "api.keys" (list $shared "environment tenant_key_arn stage clusters snowflake") -}}
{{- include "api.keys" (list $shared.stage "bucket root_prefix region kms_key_arn") -}}
{{- include "api.keys" (list $shared.snowflake "organization account network_policy provisioner_role provisioner_secret_name storage_integration warehouses") -}}
{{- include "api.keys" (list $inventory "environment prometheus_url clusters tiers callers") -}}
{{- range $tier := $inventory.tiers -}}
{{- include "api.keys" (list $tier "ack_after max_bytes") -}}
{{- end -}}
{{- range $grant := $inventory.callers -}}
{{- include "api.keys" (list $grant "actions tenants tiers") -}}
{{- end -}}
{{- $env := $shared.environment -}}
{{- if or (not (has $env (list "staging" "production"))) (ne $env $inventory.environment) (ne .Release.Namespace (printf "walshadow-tenant-api-%s" $env)) -}}
{{- fail "Use the walshadow-tenant-api-<environment> namespace and matching shared and inventory environments" -}}
{{- end -}}
{{- if not (deepEqual (keys $shared.clusters | sortAlpha) (keys $inventory.clusters | sortAlpha)) -}}
{{- fail "Map every approved cluster to exactly one shared release" -}}
{{- end -}}
{{- if not (deepEqual (keys $shared.snowflake.warehouses | sortAlpha) (keys $inventory.tiers | sortAlpha)) -}}
{{- fail "Map every tier to one shared warehouse" -}}
{{- end -}}
{{- $key := "^arn:aws:kms:[a-z0-9-]+:[0-9]{12}:key/([a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}|mrk-[a-f0-9]{32})$" -}}
{{- range $arn := list $shared.stage.kms_key_arn $shared.tenant_key_arn -}}
{{- if or (not (kindIs "string" $arn)) (not (regexMatch $key $arn)) -}}
{{- fail "Supply stage.kms_key_arn and tenant_key_arn as KMS key ARNs" -}}
{{- end -}}
{{- end -}}
{{- $account := index (splitList ":" $shared.stage.kms_key_arn) 4 -}}
{{- $kms := printf "arn:aws:kms:%s:%s:key/" $shared.stage.region $account -}}
{{- if or (eq $shared.tenant_key_arn $shared.stage.kms_key_arn) (not (hasPrefix $kms $shared.tenant_key_arn)) (not (hasPrefix $kms $shared.stage.kms_key_arn)) -}}
{{- fail "Use distinct tenant and stage keys from the same account and region" -}}
{{- end -}}
{{- $iam := printf "arn:aws:iam::%s:role/" $account -}}
{{- if or (eq .Values.roleArn .Values.secretReaderRoleArn) (not (hasPrefix $iam .Values.roleArn)) (not (hasPrefix $iam .Values.secretReaderRoleArn)) -}}
{{- fail "Use distinct API and External Secrets roles from the KMS account" -}}
{{- end -}}
{{- $refs := list $shared.snowflake.provisioner_secret_name -}}
{{- $targets := dict -}}
{{- range $id, $source := $inventory.clusters -}}
{{- include "api.keys" (list $source "host port admin_database registry_schema pg_major registry_secret_name preflight_secret_name external_secret capacity tenant_limit max_tables clients") -}}
{{- if and (hasKey $source "registry_schema") (or (hasPrefix "pg_" $source.registry_schema) (not (regexMatch "^[a-z_][a-z0-9_]{0,62}$" $source.registry_schema))) -}}
{{- fail "Use a registry_schema matching the daemon chart's tenantRegistry.schema" -}}
{{- end -}}
{{- if not (hasSuffix "-keys" $source.external_secret) -}}
{{- fail "Set external_secret to the daemon chart's <fullname>-keys ExternalSecret" -}}
{{- end -}}
{{- range $client := $source.clients -}}
{{- include "api.keys" (list $client "tenant secondary_public_key") -}}
{{- end -}}
{{- $refs = append (append $refs $source.registry_secret_name) $source.preflight_secret_name -}}
{{- $release := index $shared.clusters $id -}}
{{- include "api.keys" (list $release "namespace release prefix") -}}
{{- $scope := printf "walshadow/%s/%s/api/" $env $release.release -}}
{{- if or (not (hasPrefix $scope $source.registry_secret_name)) (not (hasPrefix $scope $source.preflight_secret_name)) -}}
{{- fail "Use this release's API credentials for registry writes and preflight" -}}
{{- end -}}
{{- $target := printf "%s/%s" $release.namespace $source.external_secret -}}
{{- if hasKey $targets $target -}}
{{- fail "Use a distinct ExternalSecret for each release" -}}
{{- end -}}
{{- $_ := set $targets $target true -}}
{{- if or (eq $release.namespace $.Release.Namespace) (ne $release.prefix (printf "%s/%s" $shared.stage.root_prefix $release.release)) -}}
{{- fail "Use a separate API namespace and the shared release prefix" -}}
{{- end -}}
{{- end -}}
{{- if ne (len $refs) (len (uniq $refs)) -}}
{{- fail "Give each API credential a separate secret" -}}
{{- end -}}
{{- range $ref := $refs -}}
{{- if or (not (hasPrefix (printf "walshadow/%s/" $env) $ref)) (contains "/tenant/" $ref) (contains "/source/" $ref) (not (regexMatch "^[-a-zA-Z0-9_]+(/[-a-zA-Z0-9_]+)+$" $ref)) -}}
{{- fail "Only reference this environment's provisioner, registry and preflight credentials" -}}
{{- end -}}
{{- end -}}
{{- end }}
