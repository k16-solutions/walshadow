#!/usr/bin/env bash
set -euo pipefail

bundle=$1
stage=$(mktemp -d)
trap 'rm -rf -- "$stage"' EXIT
cp -R "$(dirname "$0")/.." "$stage/walshadow"
mkdir -p "$stage/walshadow/monitoring/dashboards"
cp "$bundle/rules.yaml" "$bundle/postgres-exporter.yaml" "$stage/walshadow/monitoring/"
cp "$bundle"/dashboards/*.json "$stage/walshadow/monitoring/dashboards/"
helm package "$stage/walshadow" --destination "$2"
