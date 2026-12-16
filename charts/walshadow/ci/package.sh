#!/usr/bin/env bash
set -euo pipefail

stage=$(mktemp -d)
trap 'rm -rf -- "$stage"' EXIT
cp -R "$(dirname "$0")/.." "$stage/walshadow"
if (( $# == 2 )) || [[ -e monitoring || -L monitoring ]]; then
  bundle=monitoring
  if (( $# == 2 )); then
    bundle=$1
    shift
  fi
  mkdir -p "$stage/walshadow/monitoring/dashboards"
  cp "$bundle/rules.yaml" "$bundle/postgres-exporter.yaml" "$stage/walshadow/monitoring/"
  cp "$bundle"/dashboards/*.json "$stage/walshadow/monitoring/dashboards/"
fi
helm package "$stage/walshadow" --destination "$1"
