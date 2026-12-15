#!/usr/bin/env bash
set -euo pipefail

cd "$1"
amd64=pg$2-amd64
arm64=pg$2-arm64
mapfile -t tags <<< "${TAGS:?}"
if [[ ${#tags[@]} != 2 ]]; then
  echo "Expected a commit tag and a pg$2 or semver tag" >&2
  exit 1
fi

jq -s '
  .[0].manifests = ([.[].manifests[0]] + [.[].manifests[1]]) | .[0]
' "$amd64/amd64.json" "$arm64/arm64.json" > index.json
cp -R "$arm64/blobs" "$amd64/"
digest=$(oras manifest push --oci-layout --descriptor "$amd64" index.json | jq -er '.digest')
ref="${IMAGE:?}@$digest"

aws ecr get-login-password | docker login --username AWS --password-stdin "${IMAGE%%/*}"
oras cp --from-oci-layout "$amd64@$digest" "$IMAGE"
cosign sign --yes --oidc-provider github-actions "$ref"
cosign verify --certificate-identity "$GITHUB_SERVER_URL/$GITHUB_WORKFLOW_REF" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  --certificate-github-workflow-sha "$GITHUB_SHA" "$ref"
oras tag "$ref" "${tags[@]}"
echo "Verified and published $ref as ${tags[*]}" >> "$GITHUB_STEP_SUMMARY"
