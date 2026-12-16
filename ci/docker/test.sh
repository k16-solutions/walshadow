#!/usr/bin/env bash
set -euo pipefail

temp=$(mktemp -d)
trap 'rm -rf "$temp"' EXIT

reject() {
  if "$@" >"$temp/out" 2>"$temp/err"; then
    echo "Expected failure from $*" >&2
    exit 1
  fi
}

export IMAGE_REGISTRY=123456789012.dkr.ecr.us-east-2.amazonaws.com
export IMAGE_REPOSITORY=images/walshadow
export IMAGE_PUBLISH_ROLE_ARN=arn:aws:iam::123456789012:role/ci/walshadow
export IMAGE="$IMAGE_REGISTRY/$IMAGE_REPOSITORY"
export GITHUB_OUTPUT=$temp/target
ci/docker/target.sh >"$temp/masks"
diff -u - "$temp/masks" <<EOF
::add-mask::123456789012
::add-mask::us-east-2
::add-mask::walshadow
EOF
diff -u - "$GITHUB_OUTPUT" <<EOF
account=123456789012
region=us-east-2
EOF
for name in IMAGE_REGISTRY IMAGE_REPOSITORY IMAGE_PUBLISH_ROLE_ARN; do
  reject env "$name=" ci/docker/target.sh
done
reject env IMAGE_REGISTRY="$IMAGE_REGISTRY.example.org" ci/docker/target.sh
reject env IMAGE_REPOSITORY=walshadow:latest ci/docker/target.sh
reject env IMAGE_PUBLISH_ROLE_ARN=arn:aws:iam::999999999999:role/ci ci/docker/target.sh

for arch in amd64 arm64; do
  layout=$temp/pg17-$arch
  blobs=$layout/blobs/sha256
  mkdir -p "$blobs"
  echo '{"manifests":[{"digest":"sha256:index"}]}' > "$layout/index.json"
  cat > "$blobs/index" <<EOF
{"manifests":[
  {"digest":"sha256:$arch","platform":{"os":"linux","architecture":"$arch"}},
  {"digest":"sha256:att-$arch","annotations":{
    "vnd.docker.reference.type":"attestation-manifest","vnd.docker.reference.digest":"sha256:$arch"}}
]}
EOF
  echo '{"layers":[]}' > "$blobs/att-$arch"
  for type in https://spdx.dev/Document https://slsa.dev/provenance/v1; do
    reject ci/docker/check-image.sh "$layout" "$arch"
    layer=${type##*/}-$arch
    jq --arg type "$type" --arg layer "$layer" '
      .layers += [{"annotations":{"in-toto.io/predicate-type":$type},"digest":("sha256:" + $layer)}]
    ' "$blobs/att-$arch" > "$temp/att"
    mv "$temp/att" "$blobs/att-$arch"
    jq -n --arg type "$type" --arg arch "$arch" '
      {predicateType:$type,subject:[{digest:{sha256:$arch}}],predicate:{test:true}}
    ' > "$blobs/$layer"
  done
  reject ci/docker/check-image.sh "$layout" wrong-arch
  sed -i 's/"sha256": "[^"]*"/"sha256": "wrong"/' "$blobs/$layer"
  reject ci/docker/check-image.sh "$layout" "$arch"
  sed -i "s/wrong/$arch/" "$blobs/$layer"
  ci/docker/check-image.sh "$layout" "$arch"
done

export GITHUB_SERVER_URL=https://github.com
export GITHUB_REF=refs/heads/main
export GITHUB_WORKFLOW_REF=example/walshadow/.github/workflows/docker.yml@refs/heads/main
export GITHUB_SHA=0123456789abcdef0123456789abcdef01234567
export GITHUB_STEP_SUMMARY=$temp/summary
touch "$GITHUB_STEP_SUMMARY"
check_public_output() {
  if grep -Fq -e "$IMAGE_REGISTRY" -e "$IMAGE_REPOSITORY" -e "123456789012" "$temp/out" "$temp/err" "$GITHUB_STEP_SUMMARY"; then
    echo "Keep the private ECR target out of job logs and summaries" >&2
    exit 1
  fi
}
export TAGS=$'pg17\nsha-0123456-pg17'
export trace=$temp/trace
aws() {
  echo "123456789012" >&2
  [[ $* == "ecr get-login-password" ]]
}
docker() {
  echo "$IMAGE_REGISTRY"
  [[ $* == "login --username AWS --password-stdin $IMAGE_REGISTRY" ]]
}
oras() {
  if [[ $1 == manifest ]]; then
    jq -e '
      select([.manifests[].digest] == ["sha256:amd64","sha256:arm64","sha256:att-amd64","sha256:att-arm64"])
      | {digest:"sha256:combined"}
    ' index.json
  else
    echo "$IMAGE"
    echo "oras $*" >> "$trace"
  fi
}
cosign() {
  echo "$IMAGE" >&2
  echo "cosign $*" >> "$trace"
  [[ $1 != "${fail:-}" ]]
}
export -f aws docker oras cosign

for arch in amd64 arm64; do
  cp -R "$temp/pg17-$arch" "$temp/tenant-api-$arch"
  cp -R "$temp/pg17-$arch" "$temp/pg19-$arch"
done
reject env TAGS=tenant-api ci/docker/publish.sh "$temp" 17
reject ci/docker/publish.sh "$temp" tenant-api
reject env TAGS=$'tenant-api\nsha-0123456-tenant-api' ci/docker/publish.sh "$temp" unknown
reject env TAGS=sha-0123456-pg17 ci/docker/publish.sh "$temp" 17
reject env GITHUB_REF=refs/tags/v1.2.3 ci/docker/publish.sh "$temp" 17
reject env GITHUB_REF=refs/tags/v1.2.3 TAGS=sha-0123456-pg17 ci/docker/publish.sh "$temp" 17
reject env GITHUB_REF=refs/tags/v1.2.3 TAGS=1.2.3-pg18 ci/docker/publish.sh "$temp" 17
reject env GITHUB_REF=refs/heads/feature ci/docker/publish.sh "$temp" 17
test ! -e "$trace"
for fail in sign verify; do
  reject env fail="$fail" ci/docker/publish.sh "$temp" 17
  check_public_output
  grep -q "^cosign $fail " "$trace"
  if grep -q '^oras tag ' "$trace"; then
    echo "Published after failed $fail" >&2
    exit 1
  fi
done
rm "$trace"
ci/docker/publish.sh "$temp" 17 >"$temp/out" 2>"$temp/err"
check_public_output
grep -Fxq 'Verified and published sha256:combined as pg17 sha-0123456-pg17' "$GITHUB_STEP_SUMMARY"
ref=$IMAGE@sha256:combined
diff -u - "$trace" <<EOF
oras cp --from-oci-layout pg17-amd64@sha256:combined $IMAGE
cosign sign --yes --oidc-provider github-actions -a walshadow.variant=pg17 -a walshadow.tag=sha-0123456-pg17 $ref
cosign verify --certificate-identity $GITHUB_SERVER_URL/$GITHUB_WORKFLOW_REF --certificate-oidc-issuer https://token.actions.githubusercontent.com --certificate-github-workflow-sha $GITHUB_SHA -a walshadow.variant=pg17 -a walshadow.tag=sha-0123456-pg17 $ref
oras tag $ref pg17 sha-0123456-pg17
EOF
for version in 1.2.3 0.1.7-k16.1 1.2.3-rc.4 1.2.3+build.7 1.2.3-rc.4+build.7; do
  export GITHUB_REF="refs/tags/v$version"
  export GITHUB_WORKFLOW_REF="example/walshadow/.github/workflows/docker.yml@$GITHUB_REF"
  export TAGS="${version%%+*}-pg17"
  rm "$trace"
  ci/docker/publish.sh "$temp" 17 >"$temp/out" 2>"$temp/err"
  check_public_output
  test "$(grep -Fc -- "-a walshadow.variant=pg17 -a walshadow.tag=$TAGS $ref" "$trace")" = 2
  diff -u - <(grep '^oras tag ' "$trace") <<< "oras tag $ref $TAGS"
done

export GITHUB_REF=refs/heads/main
export GITHUB_WORKFLOW_REF="example/walshadow/.github/workflows/docker.yml@$GITHUB_REF"
export TAGS=$'pg19\nsha-0123456-pg19'
rm "$trace"
ci/docker/publish.sh "$temp" 19 >"$temp/out" 2>"$temp/err"
check_public_output
grep -Fxq "oras cp --from-oci-layout pg19-amd64@sha256:combined $IMAGE" "$trace"
test "$(grep -Fc -- "-a walshadow.variant=pg19 -a walshadow.tag=sha-0123456-pg19 $ref" "$trace")" = 2
diff -u - <(grep '^oras tag ' "$trace") <<< "oras tag $ref pg19 sha-0123456-pg19"
export TAGS=$'tenant-api\nsha-0123456-tenant-api'
rm "$trace"
ci/docker/publish.sh "$temp" tenant-api >"$temp/out" 2>"$temp/err"
check_public_output
grep -Fxq "oras cp --from-oci-layout tenant-api-amd64@sha256:combined $IMAGE" "$trace"
test "$(grep -Fc -- "-a walshadow.variant=tenant-api -a walshadow.tag=sha-0123456-tenant-api $ref" "$trace")" = 2
diff -u - <(grep '^oras tag ' "$trace") <<< "oras tag $ref tenant-api sha-0123456-tenant-api"
export GITHUB_REF=refs/tags/v1.2.3
export GITHUB_WORKFLOW_REF="example/walshadow/.github/workflows/docker.yml@$GITHUB_REF"
export TAGS=1.2.3-tenant-api
rm "$trace"
ci/docker/publish.sh "$temp" tenant-api >"$temp/out" 2>"$temp/err"
check_public_output
test "$(grep -Fc -- "-a walshadow.variant=tenant-api -a walshadow.tag=$TAGS $ref" "$trace")" = 2
diff -u - <(grep '^oras tag ' "$trace") <<< "oras tag $ref $TAGS"
