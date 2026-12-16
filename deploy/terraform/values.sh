#!/usr/bin/env bash
set -euo pipefail
umask 077

check=false
if [[ ${1:-} == --check ]]; then
  check=true
  shift
fi
if [[ $# != 2 || ! $1 =~ ^(staging|production)$ || -z $2 ]]; then
  echo 'usage: terraform output -json shared | ./values.sh [--check] <staging|production> <generated-directory>' >&2
  exit 2
fi

target=$2/$1
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
mkdir -p "$tmp/values/helm"

jq -es --arg env "$1" '
  def fields($names): keys == ($names | split(" ") | sort);
  def text: type == "string" and length > 0;
  def string_map: type == "object" and length > 0 and all(.[]; text);
  if length == 1 and (.[0] |
    fields("environment helm_values tenant_api") and .environment == $env and
    (.helm_values | length > 0) and
    (.helm_values | keys) == ([.tenant_api.clusters[].release] | sort) and
    all(.helm_values | to_entries[];
      (.key | test("^[a-z0-9][a-z0-9-]{0,49}\\z")) and
      (.value | fields("automountServiceAccountToken secrets serviceAccount") and .automountServiceAccountToken == false) and
      (.value.secrets | fields("external")) and
      (.value.secrets.external | fields("enabled environment region roleArn") and
        .enabled == true and .environment == $env and (.region | text) and (.roleArn | text)) and
      (.value.serviceAccount | fields("annotations create name") and .create == true and (.name | text)) and
      (.value.serviceAccount.annotations | fields("eks.amazonaws.com/role-arn") and string_map)) and
    (.tenant_api |
      fields("environment clusters stage snowflake tenant_key_arn") and .environment == $env and
      (.tenant_key_arn | text) and .tenant_key_arn != .stage.kms_key_arn and
      (.stage | fields("bucket root_prefix region kms_key_arn") and string_map) and
      (.clusters | type == "object" and all(.[]; fields("namespace prefix release") and string_map)) and
      (.snowflake |
        fields("account organization network_policy provisioner_role provisioner_secret_name storage_integration warehouses") and
        (del(.warehouses) | string_map) and (.warehouses | string_map) and
        (.provisioner_secret_name | startswith("walshadow/" + $env + "/")))))
  then .[0] else error("expected the named shared output for " + $env) end
' > "$tmp/shared.json"

jq -S '.tenant_api' "$tmp/shared.json" > "$tmp/values/tenant-api.json"
jq -r '.helm_values | keys[]' "$tmp/shared.json" | while read -r release; do
  jq -S --arg release "$release" '.helm_values[$release]' "$tmp/shared.json" > "$tmp/values/helm/$release.json"
done

if ! "$check"; then
  mkdir -p "$target/helm"
  if [[ -f $target/tenant-api.json ]]; then
    jq -rs --arg env "$1" '
      if length == 1 and .[0].environment == $env and (.[0].clusters | type == "object")
      then .[0].clusters[].release | select(test("^[a-z0-9][a-z0-9-]{0,49}\\z") or error("invalid prior release"))
      else error("invalid prior environment inventory") end
    ' "$target/tenant-api.json" > "$tmp/previous"
    while read -r release; do
      if [[ ! -f $tmp/values/helm/$release.json ]]; then
        rm -f -- "$target/helm/$release.json"
      fi
    done < "$tmp/previous"
  fi
  mv -f -- "$tmp/values/helm/"*.json "$target/helm/"
  mv -f -- "$tmp/values/tenant-api.json" "$target/"
  rm -f -- "$target/.unconfigured"
else
  diff -qr -- "$target" "$tmp/values"
fi
