#!/usr/bin/env bash
set -euo pipefail

cd "$1"
case $2 in
  16|17|18|19) variant=pg$2 ;;
  tenant-api) variant=tenant-api ;;
  *) echo "Expected PostgreSQL major or tenant-api" >&2; exit 1 ;;
esac
amd64=$variant-amd64
arm64=$variant-arm64
case ${GITHUB_REF:?} in
  refs/heads/main) tags=("$variant" "sha-${GITHUB_SHA:0:7}-$variant") ;;
  refs/tags/v[0-9]*)
    version=${GITHUB_REF#refs/tags/v}
    tags=("${version%%+*}-$variant")
    ;;
  *) echo "Expected main or a version tag" >&2; exit 1 ;;
esac
if [[ ${TAGS:?} != "$(printf '%s\n' "${tags[@]}")" ]]; then
  echo "Image tags do not match the Git ref and image variant" >&2
  exit 1
fi

jq -s '
  .[0].manifests = ([.[].manifests[0]] + [.[].manifests[1]]) | .[0]
' "$amd64/amd64.json" "$arm64/arm64.json" > index.json
cp -R "$arm64/blobs" "$amd64/"
digest=$(oras manifest push --oci-layout --descriptor "$amd64" index.json | jq -er '.digest')
ref="${IMAGE:?}@$digest"

echo "Log in to ECR"
{ aws ecr get-login-password | docker login --username AWS --password-stdin "${IMAGE%%/*}"; } >/dev/null 2>&1
echo "Push the scanned index"
oras cp --from-oci-layout "$amd64@$digest" "$IMAGE" >/dev/null 2>&1
echo "Sign the index"
annotations=(-a "walshadow.variant=$variant" -a "walshadow.tag=${tags[-1]}")
cosign sign --yes --oidc-provider github-actions "${annotations[@]}" "$ref" >/dev/null 2>&1
echo "Verify the signature"
cosign verify --certificate-identity "$GITHUB_SERVER_URL/$GITHUB_WORKFLOW_REF" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  --certificate-github-workflow-sha "$GITHUB_SHA" "${annotations[@]}" "$ref" >/dev/null 2>&1
echo "Tag the verified index"
oras tag "$ref" "${tags[@]}" >/dev/null 2>&1
echo "Verified and published $digest as ${tags[*]}" >> "$GITHUB_STEP_SUMMARY"
