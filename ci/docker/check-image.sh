#!/usr/bin/env bash
set -euo pipefail

cd "$1"
arch=$2
index=$(jq -er '.manifests | select(length == 1) | .[0].digest' index.json)

# BuildKit docs/attestations/attestation-storage.md puts attestations after runnable manifests.
jq -e --arg arch "$arch" '
  select(.manifests | length == 2 and
    .[0].platform.os == "linux" and .[0].platform.architecture == $arch and
    .[1].annotations["vnd.docker.reference.type"] == "attestation-manifest" and
    .[1].annotations["vnd.docker.reference.digest"] == .[0].digest)
' "blobs/sha256/${index#sha256:}" > "$arch.json" || {
  echo "Expected one linux/$arch image with its BuildKit attestations" >&2
  exit 1
}

image=$(jq -er '.manifests[0].digest' "$arch.json")
attestations=$(jq -er '.manifests[1].digest' "$arch.json")
for type in https://spdx.dev/Document https://slsa.dev/provenance/v1; do
  if ! layer=$(jq -er --arg type "$type" '
      .layers[] | select(.annotations["in-toto.io/predicate-type"] == $type) | .digest
    ' "blobs/sha256/${attestations#sha256:}") ||
    ! jq -e --arg type "$type" --arg digest "${image#sha256:}" '
      .predicateType == $type and (.predicate | length > 0) and
      any(.subject[]; .digest.sha256 == $digest)
    ' "blobs/sha256/${layer#sha256:}" >/dev/null; then
    echo "Expected $type attestation for $image" >&2
    exit 1
  fi
done
