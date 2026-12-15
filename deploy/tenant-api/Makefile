SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
.PHONY: check fast test chart contract coverage tools docs

PYTHON ?= python3
DAEMON_CHART ?= ../../charts/walshadow
CRD_SCHEMAS ?= https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json
HELM_ARGS := -n walshadow-tenant-api-staging -f fixtures/release.yaml --set-file shared=fixtures/tenant-api.json --set-file inventory=fixtures/inventory.json
export WALSHADOW_REQUIRE_TOOLS := 1

check: fast test chart docs

docs:
	RUSTDOCFLAGS='-D warnings' cargo doc --locked --no-deps --bins

fast:
	cargo fmt --all -- --check
	cargo clippy --workspace --all-targets --locked -- -D warnings

tools:
	walshadow-stream validate --help | grep -q 'validate --config'
	walshadow-preflight --help >/dev/null
	for tool in initdb pg_ctl psql docker openssl curl; do command -v "$$tool"; done

test: tools
	cargo nextest run --workspace --all-targets --locked

coverage: tools
	cargo llvm-cov nextest --workspace --all-targets --locked --no-report --no-fail-fast
	cargo llvm-cov report --show-missing-lines --fail-under-lines 100

chart:
	helm lint --strict chart $(HELM_ARGS)
	helm template tenant-api chart $(HELM_ARGS) | kubeconform -kubernetes-version 1.32.0 -strict -summary -schema-location default -schema-location '$(CRD_SCHEMAS)'
	$(PYTHON) tests/chart.py -v
	$(PYTHON) -m openapi_spec_validator openapi.yaml

contract:
	DAEMON_CHART="$(DAEMON_CHART)" $(PYTHON) tests/daemon_chart.py -v
