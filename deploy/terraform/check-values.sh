#!/usr/bin/env bash
set -euo pipefail

expected=$(mktemp -d)
trap 'rm -rf -- "$expected"' EXIT

for environment in staging production; do
  variable=WALSHADOW_SHARED_$(printf '%s' "$environment" | tr '[:lower:]' '[:upper:]')
  if [[ -z ${!variable:-} ]]; then
    echo "$variable is unset, expecting $1/$environment/.unconfigured"
    mkdir "$expected/$environment"
    touch "$expected/$environment/.unconfigured"
  else
    "$(dirname "$0")/values.sh" "$environment" "$expected" <<< "${!variable}"
  fi
done

diff -qr --no-dereference -- "$1" "$expected"
