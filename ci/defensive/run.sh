#!/usr/bin/env bash
set -euo pipefail

temp=$(mktemp -d)
trap 'rm -rf "$temp"' EXIT

curl -q -fsSL --retry 3 -o "$temp/semgrep.whl" \
  https://files.pythonhosted.org/packages/0b/79/02f1fcff3b474a5f46d3502f51c894bf4f1d99e401061474b0bf4cb723f0/semgrep-1.189.0-cp310.cp311.cp312.cp313.cp314.cp315.py310.py311.py312.py313.py314.py315-none-manylinux_2_34_x86_64.whl
echo "9e811f0c93b0ca03a3c7400aa9ba9626ff665ca077172070a0d0f97c45f88739  $temp/semgrep.whl" | sha256sum -c -
unzip -q "$temp/semgrep.whl" '*/semgrep/bin/*' -d "$temp"
ln -s "$temp"/*.data/purelib/semgrep/bin/semgrep-core "$temp/osemgrep"
export PATH="$temp:$PATH"
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-"$PWD/target"}

python3 ci/defensive/test.py
python3 ci/defensive/check.py "$1"
