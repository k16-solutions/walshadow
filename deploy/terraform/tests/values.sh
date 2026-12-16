#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
terraform test -filter=tests/shared.tftest.hcl -json -verbose |
  jq -ec 'select(.type == "test_plan" and (.["@testrun"] == "staging" or .["@testrun"] == "production")) |
          .test_plan.output_changes.shared.after' > "$tmp/outputs.jsonl"

target=$tmp/generated
mkdir -p "$target"/{staging,production}
touch "$target"/{staging,production}/.unconfigured
WALSHADOW_SHARED_STAGING='' WALSHADOW_SHARED_PRODUCTION='' ./check-values.sh "$target"
for environment in production staging; do
  jq -es --arg env "$environment" 'map(select(.environment == $env)) | .[0]' "$tmp/outputs.jsonl" > "$tmp/$environment.json"
  (umask 022; ./values.sh "$environment" "$target" < "$tmp/$environment.json")
  test -z "$(find "$target/$environment" -type f ! -perm 600 -print)"
  ./values.sh --check "$environment" "$target" < "$tmp/$environment.json"
done
jq -e '.serviceAccount.annotations["eks.amazonaws.com/role-arn"] == "arn:aws:iam::222222222222:role/ws-production-prod-east"' \
  "$target/production/helm/prod-east.json" > /dev/null
stage=$target/staging
jq -e '.snowflake.provisioner_secret_name == "walshadow/staging/provisioner" and
       .clusters.east.prefix == "staged/parquet/alpha"' "$stage/tenant-api.json" > /dev/null

expect_failure() {
  if "$@" > /dev/null 2>&1; then
    echo "Unexpected success: $*" >&2
    exit 1
  fi
}

WALSHADOW_SHARED_STAGING=$(<"$tmp/staging.json")
WALSHADOW_SHARED_PRODUCTION=$(<"$tmp/production.json")
export WALSHADOW_SHARED_STAGING WALSHADOW_SHARED_PRODUCTION
./check-values.sh tests/values
WALSHADOW_SHARED_STAGING=$WALSHADOW_SHARED_PRODUCTION expect_failure ./check-values.sh tests/values
WALSHADOW_SHARED_PRODUCTION='' expect_failure ./check-values.sh tests/values

committed=$tmp/committed
cp -R tests/values "$committed"
cp tests/values/staging/helm/beta.json "$committed/staging/helm/alpha.json"
expect_failure ./check-values.sh "$committed"
cp tests/values/staging/helm/alpha.json "$committed/staging/helm/"
cp tests/values/staging/tenant-api.json "$committed/production/tenant-api.json"
expect_failure ./check-values.sh "$committed"
rm "$committed/production/tenant-api.json"
ln -s "$PWD/tests/values/production/tenant-api.json" "$committed/production/tenant-api.json"
expect_failure ./check-values.sh "$committed"
rm -r "$committed/production"
WALSHADOW_SHARED_PRODUCTION='' expect_failure ./check-values.sh "$committed"
mkdir "$committed/production"
touch "$committed/production/.unconfigured"
WALSHADOW_SHARED_PRODUCTION='' ./check-values.sh "$committed"
expect_failure ./check-values.sh "$committed"

chart=../../charts/walshadow
helm template legacy "$chart" -f "$chart/ci/snowflake-tenants-values.yaml" --set-json 'secrets.external=null' >/dev/null
for release in alpha beta; do
  render=(helm template "$release" "$chart" --namespace walshadow
    -f "$chart/ci/snowflake-tenants-values.yaml" -f "$stage/helm/$release.json")
  expect_failure "${render[@]}"
  render+=(--set-json 'secrets.sources=[]' --set-string 'secrets.sourceSecretName=')
  "${render[@]}" | python3 tests/secrets.py "$release"
  "${render[@]}" --set fullnameOverride=custom | python3 tests/secrets.py "$release" custom
  "${render[@]}" --set nameOverride=custom | python3 tests/secrets.py "$release" "$release-custom"
  for invalid in environment=dev region=invalid roleArn=invalid; do
    expect_failure "${render[@]}" --set-string "secrets.external.$invalid"
  done
done

expect_failure ./values.sh production "$target" < "$tmp/staging.json"
jq '.helm_values.alpha.secrets.external.enabled = false' "$tmp/staging.json" | expect_failure ./values.sh staging "$target"
jq '.helm_values.alpha.secrets.external.roleArn = {token: "invalid"}' "$tmp/staging.json" | expect_failure ./values.sh staging "$target"
jq '.tenant_api.stage.bucket = {password: "invalid"}' "$tmp/staging.json" | expect_failure ./values.sh staging "$target"
jq '.tenant_api.snowflake.password = "invalid"' "$tmp/staging.json" | expect_failure ./values.sh staging "$target"
jq '.helm_values["../escape"] = .helm_values.alpha | del(.helm_values.alpha) |
    .tenant_api.clusters.east.release = "../escape"' "$tmp/staging.json" | expect_failure ./values.sh staging "$target"
./values.sh --check staging "$target" < "$tmp/staging.json"
mv "$stage/helm/alpha.json" "$tmp/alpha.json"
expect_failure ./values.sh --check staging "$target" < "$tmp/staging.json"
mv "$tmp/alpha.json" "$stage/helm/"
cp "$stage/helm/alpha.json" "$stage/helm/stale.json"
expect_failure ./values.sh --check staging "$target" < "$tmp/staging.json"
rm "$stage/helm/stale.json"
jq 'del(.tenant_api.clusters.west, .helm_values.beta)' "$tmp/staging.json" > "$tmp/reduced.json"
./values.sh staging "$target" < "$tmp/reduced.json"
./values.sh --check staging "$target" < "$tmp/reduced.json"
test ! -e "$stage/helm/beta.json"
./values.sh --check production "$target" < "$tmp/production.json"
cp "$stage/helm/alpha.json" "$stage/helm/unmanaged.json"
./values.sh staging "$target" < "$tmp/staging.json"
cmp "$stage/helm/alpha.json" "$stage/helm/unmanaged.json"
rm "$stage/helm/unmanaged.json"
jq '.clusters.west.release = "../untouched"' "$stage/tenant-api.json" > "$tmp/invalid.json"
mv "$tmp/invalid.json" "$stage/tenant-api.json"
touch "$stage/untouched.json"
expect_failure ./values.sh staging "$target" < "$tmp/reduced.json"
test -f "$stage/untouched.json"
test -f "$stage/helm/beta.json"
printf '{}\n' > "$stage/tenant-api.json"
expect_failure ./values.sh --check staging "$target" < "$tmp/staging.json"
echo 'Shared values, Helm identities and drift checks passed.'
