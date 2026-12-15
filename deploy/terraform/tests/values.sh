#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
terraform test -filter=tests/shared.tftest.hcl -json -verbose |
  jq -ec 'select(.type == "test_plan" and (.["@testrun"] == "staging" or .["@testrun"] == "production")) |
          .test_plan.output_changes.shared.after' > "$tmp/outputs.jsonl"

target=$tmp/generated
for environment in production staging; do
  jq -es --arg env "$environment" 'map(select(.environment == $env)) | .[0]' "$tmp/outputs.jsonl" > "$tmp/$environment.json"
  ./values.sh "$environment" "$target" < "$tmp/$environment.json"
  ./values.sh --check "$environment" "$target" < "$tmp/$environment.json"
done
jq -e '.serviceAccount.annotations["eks.amazonaws.com/role-arn"] == "arn:aws:iam::222222222222:role/ws-production-prod-east"' \
  "$target/production/helm/prod-east.json" > /dev/null
stage=$target/staging
jq -e '.snowflake.provisioner_secret_name == "walshadow/staging/provisioner" and
       .clusters.east.prefix == "staged/parquet/alpha"' "$stage/tenant-api.json" > /dev/null

for release in alpha beta; do
  helm template "$release" ../../charts/walshadow --namespace walshadow \
    -f ../../charts/walshadow/ci/snowflake-tenants-values.yaml \
    -f "$stage/helm/$release.json" --show-only templates/serviceaccount.yaml > "$tmp/sa.yaml"
  grep -Fq "name: $release-daemon" "$tmp/sa.yaml"
  grep -Fq "eks.amazonaws.com/role-arn: arn:aws:iam::111111111111:role/ws-staging-$release" "$tmp/sa.yaml"
  grep -Fq 'automountServiceAccountToken: false' "$tmp/sa.yaml"
done

expect_failure() {
  if "$@" > /dev/null 2>&1; then
    echo "Unexpected success: $*" >&2
    exit 1
  fi
}

expect_failure ./values.sh production "$target" < "$tmp/staging.json"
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
