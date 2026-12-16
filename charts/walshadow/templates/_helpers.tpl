{{/* Chart name, truncated to the 63-character label limit */}}
{{- define "walshadow.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Full name. The StatefulSet's pod is <fullname>-0 and its volume claim
data-<fullname>-0, so keep it short.
*/}}
{{- define "walshadow.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 52 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 52 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 52 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{- define "walshadow.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "walshadow.selectorLabels" -}}
app.kubernetes.io/name: {{ include "walshadow.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "walshadow.labels" -}}
helm.sh/chart: {{ include "walshadow.chart" . }}
{{ include "walshadow.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "walshadow.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "walshadow.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- required "serviceAccount.name is required when serviceAccount.create is false" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{- define "walshadow.image" -}}
{{- $repo := required "image.repository is required" .Values.image.repository }}
{{- $tag := required "image.tag is required: its PostgreSQL major must equal the source's" .Values.image.tag }}
{{- printf "%s:%s" $repo $tag }}{{ with .Values.image.digest }}@{{ . }}{{ end }}
{{- end }}

{{/* Paths inside the container. Fixed so docs and runbooks can name them. */}}
{{- define "walshadow.configPath" -}}/etc/walshadow/walshadow.toml{{- end }}
{{- define "walshadow.fragmentDir" -}}/etc/walshadow/walshadow.d{{- end }}
{{- define "walshadow.dataDir" -}}/var/lib/walshadow{{- end }}
{{- define "walshadow.controlSocket" -}}/run/walshadow/control.sock{{- end }}

{{/*
A whole number from values, as plain digits:
  include "walshadow.uint" (list .Values.daemon.xactBufferMax "daemon.xactBufferMax")
YAML numbers arrive as float64, which prints large values as 1.073741824e+09,
and int64 quietly turns a string it can't parse, such as "1Gi", into 0.
*/}}
{{- define "walshadow.uint" -}}
{{- $v := index . 0 -}}
{{- $name := index . 1 -}}
{{- if kindIs "string" $v -}}
{{- if not (regexMatch "^[0-9]+$" $v) -}}
{{- fail (printf "%s: %q is not a whole number (units such as Gi aren't accepted)" $name $v) -}}
{{- end -}}
{{- $v -}}
{{- else if or (kindIs "float64" $v) (kindIs "int64" $v) (kindIs "int" $v) -}}
{{- if or (lt (float64 $v) 0.0) (ne (float64 $v) (float64 (int64 $v))) -}}
{{- fail (printf "%s: %v is not a whole number" $name $v) -}}
{{- end -}}
{{- int64 $v -}}
{{- else -}}
{{- fail (printf "%s: %v is not a whole number" $name $v) -}}
{{- end -}}
{{- end }}

{{- define "walshadow.dataClaimSpec" -}}
accessModes:
  {{- toYaml .Values.persistence.accessModes | nindent 2 }}
{{- with .Values.persistence.storageClassName }}
storageClassName: {{ . | quote }}
{{- end }}
resources:
  requests:
    storage: {{ .Values.persistence.size | quote }}
{{- end }}

{{/*
Fail early on values walshadow would refuse at startup, so a bad value fails
the helm upgrade instead of crash-looping the pod.
*/}}
{{- define "walshadow.validate" -}}
{{- if and .Values.reloader.enabled (or .Values.trial.enabled (eq (int .Values.reloader.port) (int .Values.metrics.port))) }}
{{- fail "the reloader requires a long-running release and its own metrics port" }}
{{- end }}
{{- $ext := .Values.secrets.external | default dict }}
{{- if and (hasKey .Values.secrets "external") (not (kindIs "bool" $ext.enabled)) }}
{{- fail "secrets.external.enabled must be a boolean" }}
{{- end }}
{{- if .Values.trial.enabled }}
{{- if ne (int (default 1 .Values.tenantRegistry.copyConcurrency)) 1 }}
{{- fail "a trial requires tenantRegistry.copyConcurrency = 1" }}
{{- end }}
{{- if .Release.IsUpgrade }}
{{- fail "install a trial as a fresh Helm release, never as an upgrade" }}
{{- end }}
{{- $transferKiB := mulf .Values.trial.deadlineSeconds .Values.trial.bootstrapMaxRateKiB }}
{{- if ge (mulf 1024 .Values.trial.estimatedBackupMiB) $transferKiB }}
{{- fail "trial.estimatedBackupMiB exhausts the trial window at the configured rate. Use a smaller test source." }}
{{- end }}
{{- if or (not .Values.source) .Values.tenants (not .Values.trial.tenants) (ne .Values.tenantRegistry.mode "config") }}
{{- fail "a trial requires source and trial.tenants, with tenantRegistry.mode config" }}
{{- end }}
{{- if not (or .Values.source.replicaUser .Values.source.replicaHost) }}
{{- fail "a trial requires source.replicaUser or source.replicaHost to offload bulk reads" }}
{{- end }}
{{- if not .Values.secrets.sources }}
{{- fail "a trial requires projected .p8 and .user files for each tenant in secrets.sources" }}
{{- end }}
{{- if or .Values.envFrom .Values.env }}
{{- fail "a trial reads credentials only from mounted files and the service account" }}
{{- end }}
{{- if gt (len .Values.trial.tenants) (int .Values.tenantRegistry.capacity) }}
{{- fail "trial tenants exceed tenantRegistry.capacity" }}
{{- end }}
{{- $verified := .Values.trial.verifiedDestinations }}
{{- if ne (len $verified) (len .Values.trial.tenants) }}
{{- fail "trial.verifiedDestinations must have one verified test binding per trial tenant" }}
{{- end }}
{{- $destinations := dict }}
{{- range $id, $tenant := .Values.trial.tenants }}
{{- $name := replace "-" "_" $tenant.dbname | upper }}
{{- if or (regexMatch "(^|_)(PROD|PRODUCTION)($|_)" $name) (regexMatch "(^|[-_])(prod|production)($|[-_])" $id) }}
{{- fail "production names are forbidden in a trial" }}
{{- end }}
{{- if hasKey $destinations $name }}
{{- fail "each trial tenant must have a distinct source and Snowflake database after normalization" }}
{{- end }}
{{- $_ := set $destinations $name true }}
{{- $binding := required (printf "missing verified test destination for tenant %s" $id) (index $verified $id) }}
{{- $db := printf "WALSHADOW_%s_DB" $name }}
{{- $role := printf "WALSHADOW_%s_ACCESS" $name }}
{{- $stage := printf "%s.WALSHADOW_INTERNAL.WALSHADOW_STAGE" $db }}
{{- $url := printf "s3://%s/%s/%s/" $.Values.trial.stage.bucket $.Values.trial.stage.prefix $tenant.dbname }}
{{- if or (ne $binding.dbname $tenant.dbname) (ne $binding.database $db) (ne $binding.role $role) (ne $binding.stageName $stage) (ne $binding.stageUrl $url) }}
{{- fail (printf "tenant %s does not match its verified test source, database, role or stage" $id) }}
{{- end }}
{{- end }}
{{- if or .Values.extraFragments .Values.liveConfig .Values.daemon.extraArgs (not (has .Values.daemon.bootstrapMode (list "" "direct"))) }}
{{- fail "a trial requires direct bootstrap without extra arguments, live config or extra fragments" }}
{{- end }}
{{- else if .Values.trial.tenants }}
{{- fail "trial.tenants requires trial.enabled" }}
{{- end }}
{{- range .Values.daemon.extraArgs }}
{{- if hasPrefix "--temporary-slot" . }}
{{- fail "set trial.enabled for a temporary slot, the StatefulSet would restart it" }}
{{- end }}
{{- end }}
{{- if .Values.source }}
{{- if or .Values.config (not .Values.tenantRegistry.maxLagBytes) }}
{{- fail "source requires tenantRegistry.maxLagBytes and no raw config" }}
{{- end }}
{{- if not (or $ext.enabled .Values.secrets.sourceSecretName) }}
{{- fail "source requires secrets.sourceSecretName or secrets.external.enabled" }}
{{- end }}
{{- if not (regexMatch (printf "(^|-)pg%d$" (int .Values.source.pgMajor)) .Values.image.tag) }}
{{- fail "image.tag must end in pgN matching source.pgMajor" }}
{{- end }}
{{- if and (eq .Values.tenantRegistry.mode "sql") .Values.tenants }}
{{- fail "tenantRegistry.mode sql cannot be combined with static tenants" }}
{{- end }}
{{- if gt (len .Values.tenants) (int .Values.tenantRegistry.capacity) }}
{{- fail "static tenants exceed tenantRegistry.capacity" }}
{{- end }}
{{- if and .Values.networkPolicy.enabled (ne (int (default 5432 .Values.source.port)) (int .Values.networkPolicy.sourcePort)) }}
{{- fail "networkPolicy.sourcePort must match source.port" }}
{{- end }}
{{- end }}
{{- if and $ext.enabled (or .Values.secrets.sources .Values.secrets.sourceSecretName) }}
{{- fail "secrets.external replaces both secrets.sources and secrets.sourceSecretName" }}
{{- end }}
{{- if and .Values.networkPolicy.enabled (not (and .Values.networkPolicy.sourceCIDRs .Values.networkPolicy.httpsCIDRs)) }}
{{- fail "networkPolicy requires explicit sourceCIDRs and httpsCIDRs" }}
{{- end }}
{{- range $id, $spec := .Values.tenants }}
{{- if not (regexMatch "^[a-z0-9_-]{1,63}$" $id) }}
{{- fail (printf "tenants: id %q must be 1-63 characters of [a-z0-9_-]" $id) }}
{{- end }}
{{- if eq $id "default" }}
{{- fail "tenants: id \"default\" is reserved for the implicit single-database tenant" }}
{{- end }}
{{- /* [tenant.<id>] or [tenant.<id>.…], so key "ac" can't pass on [tenant.acme]. */}}
{{- if not (regexMatch (printf "(?m)^[ \\t]*\\[[ \\t]*tenant\\.%s[ \\t]*[.\\]]" $id) $spec) }}
{{- fail (printf "tenants.%s: the fragment must declare [tenant.%s]" $id $id) }}
{{- end }}
{{- end }}
{{- range $name, $_ := .Values.extraFragments }}
{{- if not (regexMatch "^[A-Za-z0-9_-][A-Za-z0-9_.-]*\\.toml$" $name) }}
{{- fail (printf "extraFragments: %q must be a plain file name ending in .toml" $name) }}
{{- end }}
{{- /* walshadow.toml is the root config's key; walshadow writes the rest. */}}
{{- if or (has $name (list "walshadow.toml" "40-live.toml" "50-api.toml" "70-registry.toml")) (hasPrefix "60-tenant-" $name) }}
{{- fail (printf "extraFragments: %q is a name the chart or walshadow already uses; for a tenant use tenants, otherwise pick another name" $name) }}
{{- end }}
{{- end }}
{{- with .Values.daemon.bootstrapMode }}
{{- if not (has . (list "off" "direct" "object_store")) }}
{{- fail (printf "daemon.bootstrapMode: %q is not off, direct or object_store" .) }}
{{- end }}
{{- end }}
{{- end }}
