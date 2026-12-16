#!/usr/bin/env bash
# Bring a replication "setup" up or down on EC2.
#
# A setup shares a source Postgres and a bench runner with one streamer:
#   walshadow   ClickHouse (default), Snowflake or both (matched)
#   peerdb      self-hosted PeerDB / ClickPipes to ClickHouse
#   pg          PG to PG physical streaming standby
#
# Provisioning is terraform (terraform/); the desired node set persists in
# terraform/setup.auto.tfvars, so `terraform -chdir=terraform plan` always
# reflects the current setup. This script only sequences: pre-destroy hooks
# (profile copy-off, engine cleanup) → terraform apply → the streamer's
# deploy.sh. Apply is interactive — review the plan, especially on swaps.
#
# The bench driver runs on its own in-VPC node, brought up with every setup.
# `bench run` does the whole pass there and copies results back.
#
# Usage:
#   ./stack.sh provision walshadow snowflake|matched    apply before Snowflake stage setup
#   ./stack.sh up <setup> [clickhouse|snowflake|matched]    apply and deploy
#   ./stack.sh down             tear down current streamer (shared base kept)
#   ./stack.sh down --all       tear down everything (terraform destroy)
#   ./stack.sh bench run <name> [flags]   run the suite on the runner → bench/results/<name>
#   ./stack.sh bench fetch <name>         re-copy a run's results off the runner
#   ./stack.sh bench up|down    add/remove the bench-runner box on its own
#   ./stack.sh status           list running project instances
set -euo pipefail
cd "$(dirname "$0")"
LOG_TAG=stack
# shellcheck source-path=SCRIPTDIR
source ./lib.sh
case "${1:-} ${2:-}" in
  "bench plot" | "bench fetch") ;;
  "bench run" | "bench initial-load" | "bench bootstrap")
    # shellcheck source-path=SCRIPTDIR
    if [ "${BENCH_REUSE_STACK:-0}" != 1 ]; then source ./aws-env.sh; fi
    ;;
  *)
    # shellcheck source-path=SCRIPTDIR
    source ./aws-env.sh
    ;;
esac

TF_DIR=terraform
TFVARS="$TF_DIR/setup.auto.tfvars"

# Setup name → streamer node directory. Add new setups here + in nodes.tf.
streamer_dir() {
  case "$1" in
    walshadow) echo ec2-walshadow ;;
    peerdb)    echo ec2-peerdb ;;
    pg)        echo ec2-pg-standby ;;
    *)         echo "" ;;
  esac
}

# Print the leading comment block (after the shebang, up to the first non-comment line).
usage() { awk 'NR==1{next} /^#/{sub(/^# ?/,""); print; next} {exit}' "$0"; }

tf() {
  [ -d "$TF_DIR/.terraform" ] || terraform -chdir="$TF_DIR" init >&2
  terraform -chdir="$TF_DIR" "$@"
}

# Read a var back from setup.auto.tfvars; $2 = default when absent.
tfvar() {
  local v
  v="$(grep -E "^$1 " "$TFVARS" 2>/dev/null | cut -d= -f2- | tr -d ' "')" || true
  echo "${v:-$2}"
}

apply_setup() {
  local streamer="$1" ch="$2" runner="$3" sf="$4"
  if [ "$sf" != true ]; then
    local state_size resources=""
    state_size="$(tf state pull | wc -c)"
    if [ "$state_size" -gt 0 ]; then resources="$(tf state list)"; fi
    if grep -Fxq 'aws_s3_bucket.stage[0]' <<< "$resources" || [ "$(tfvar snowflake false)" = true ]; then
      echo "Use down --all to remove the disposable Snowflake stage before changing setups" >&2
      exit 1
    fi
  fi
  tf apply -var "streamer=$streamer" -var "clickhouse=$ch" -var "bench_runner=$runner" -var "snowflake=$sf"
  printf 'streamer     = "%s"\nclickhouse   = %s\nbench_runner = %s\nsnowflake    = %s\n' \
    "$streamer" "$ch" "$runner" "$sf" > "$TFVARS.tmp"
  mv "$TFVARS.tmp" "$TFVARS"
}

# Before the current streamer node is destroyed: copy any on-CPU profiles off
# the box, then run its pre_down.sh hook (engine-specific source cleanup).
pre_down() {
  local dir
  dir="$(streamer_dir "$(tfvar streamer none)")"
  if [ -n "$dir" ] && [ -f "$dir/state.env" ]; then
    with_node "$dir" copy_remote_profiles
    if [ -x "$dir/pre_down.sh" ]; then ( cd "$dir" && ./pre_down.sh ); fi
  fi
}

up() {
  local setup="$1" mode="${2:-}" dir ch=true sf=false
  dir="$(streamer_dir "$setup")"
  case "$setup:$mode" in
    walshadow: | walshadow:clickhouse | peerdb:) ;;
    walshadow:snowflake) ch=false; sf=true ;;
    walshadow:matched) sf=true ;;
    pg:) ch=false ;;
    *) usage >&2; exit 1 ;;
  esac
  if [ "$cmd" = provision ] && [ "$sf" != true ]; then usage >&2; exit 1; fi
  if [ "$cmd" = up ] && [ "$sf" = true ]; then
    : "${BENCH_SNOWFLAKE_DIR:?Provision first, then supply the private benchmark directory}"
  fi
  if [ "$(tfvar streamer none)" != "$setup" ]; then pre_down; fi
  log "bringing up '$setup' (streamer: $dir)"
  apply_setup "$setup" "$ch" true "$sf"
  if [ "$cmd" = provision ]; then
    tf output -raw snowflake_stage_url
    echo
    return
  fi
  # Base source-PG post-boot setup (runtime-config overlay + replicate-all seed);
  # idempotent, runs before the streamer's deploy so the daemon seeds from it.
  if [ -x ec2-source-pg/deploy.sh ]; then ( cd ec2-source-pg && BENCH_PGBENCH="$sf" ./deploy.sh ); fi
  if [ -x "$dir/deploy.sh" ]; then ( cd "$dir" && ./deploy.sh ); fi
  ( cd ec2-bench && ./deploy.sh )
  if [ "$sf" = true ]; then
    echo "After the first copies, run ./stack.sh bench run <name> --dest snowflake --snowflake-table DATABASE.demo.users"
  else
    echo "✅ '$setup' up — benchmark it with: ./stack.sh bench run <name>"
  fi
}

down() {
  local all=false a
  for a in "$@"; do [ "$a" = "--all" ] && all=true; done
  pre_down
  if [ "$all" = true ]; then
    tf destroy
    rm -f "$TFVARS"
    echo "✅ everything down"
  else
    apply_setup none "$(tfvar clickhouse true)" "$(tfvar bench_runner true)" false
    echo "✅ streamer down; shared base left running (pass --all to remove it too)"
  fi
}

bench() {
  local verb="${1:-}"
  shift || true
  case "$verb" in
    up)
      apply_setup "$(tfvar streamer none)" "$(tfvar clickhouse true)" true "$(tfvar snowflake false)"
      ( cd ec2-bench && ./deploy.sh )
      ;;
    down)
      apply_setup "$(tfvar streamer none)" "$(tfvar clickhouse true)" false "$(tfvar snowflake false)"
      ;;
    run)   bench_run suite "$@" ;;
    initial-load) bench_run initial-load "$@" ;;
    bootstrap) bench_run bootstrap "$@" ;;
    fetch) bench_fetch "${1:-}" ;;
    plot)
      cargo run --release --manifest-path ../Cargo.toml --bin walshadow-bench-plot -- "$@"
      ;;
    *) usage; exit 1 ;;
  esac
}

# Local landing zone for fetched results (bench/results), matching
# walshadow-ec2-bench's own --results-dir default.
results_root() { echo "$(cd .. && pwd)/results"; }

# Drive one bench invocation on the runner (called through with_node, so SSH is
# already pointed at it), landing provenance beside the results the bench wrote.
# $1 = local results dir, $2 = run name, rest = the bench argv.
run_suite() {
  local out="$1" name="$2"
  shift 2
  log "suite '$name' on the runner ($PUBLIC_IP), against the VPC-internal endpoints"
  "${SCP[@]}" "$out/provenance.txt" "ubuntu@$PUBLIC_IP:/opt/bench/$name-provenance.txt"
  remote_sh "$name" "$@" <<'EOS'
name="$1"
shift
"$@" </dev/null
rc=$?
cp "/opt/bench/$name-provenance.txt" "/opt/bench/results/$name/provenance.txt"
exit $rc
EOS
}

# Run the standard suite on the in-VPC runner, then copy the results back.
# $1 = run name, rest are extra walshadow-ec2-bench flags (--run-secs, --dest, …).
bench_run() {
  local shape="$1" name="${2:-}" rc=0 out
  local -a remote_argv
  shift
  shift || true
  [ -n "$name" ] || { echo "usage: ./stack.sh bench run <name> [bench flags]" >&2; exit 1; }
  [[ "$name" =~ ^[a-zA-Z0-9_-][a-zA-Z0-9_.-]*$ ]] || { echo "invalid run name" >&2; exit 1; }
  [ -e "$(results_root)/$name" ] && { echo "$(results_root)/$name exists — choose another name" >&2; exit 1; }
  [ "$(tfvar streamer none)" != none ] || { echo "no streamer up — ./stack.sh up <setup> first" >&2; exit 1; }

  local dest=clickhouse flag prev=""
  for flag in "$@"; do
    if [ "$prev" = --dest ]; then dest="$flag"; fi
    case "$flag" in
      --dest=*) dest="${flag#*=}" ;;
    esac
    prev="$flag"
  done
  if [ "$dest" = snowflake ]; then
    if [ "$(tfvar snowflake false)" != true ] || [ "$shape" != suite ]; then
      echo "Snowflake requires bench run on a Snowflake or matched setup" >&2
      exit 1
    fi
    set -- "$@" --snowflake-config /run/secrets/walshadow/config.toml
  elif [ "$(tfvar snowflake false)" = true ] && [ "$(tfvar clickhouse true)" = false ]; then
    echo "Use --dest snowflake --snowflake-table DATABASE.demo.users" >&2
    exit 1
  fi

  if [ "${BENCH_REUSE_STACK:-0}" != 1 ]; then
    apply_setup "$(tfvar streamer none)" "$(tfvar clickhouse true)" true "$(tfvar snowflake false)"
    ( cd ec2-bench && ./deploy.sh )
  fi
  out="$(results_root)/$name"
  mkdir -p "$out"
  write_provenance "$name" "$out" "$dest" || return
  if [ "$shape" = suite ]; then
    remote_argv=(walshadow-ec2-bench --suite "$name" "$@")
  else
    remote_argv=(walshadow-ec2-bench --run-name "$name" --bench "$shape" "$@")
  fi

  # The suite tees each shape into its own file on the box as it goes, so a
  # dropped SSH session loses the tail, not the results already written; `bench
  # fetch <name>` collects whatever landed.
  with_node ec2-bench run_suite "$out" "$name" "${remote_argv[@]}" || rc=$?
  bench_fetch "$name" || true
  [ "$rc" -eq 0 ] || { echo "suite failed (exit $rc)" >&2; exit "$rc"; }
}

# Pull one run's results off the runner (called through with_node).
# $1 = run name, $2 = local parent dir.
fetch_results() {
  "${SCP[@]}" -r "ubuntu@$PUBLIC_IP:/opt/bench/results/$1" "$2/" \
    || { echo "nothing to copy for '$1'" >&2; return 1; }
}

# Copy /opt/bench/results/<name> off the runner into bench/results/<name>, with
# a provenance file recording what produced it.
bench_fetch() {
  local name="${1:-}" out
  [ -n "$name" ] || { echo "usage: ./stack.sh bench fetch <name>" >&2; exit 1; }
  out="$(results_root)/$name"
  mkdir -p "$(dirname "$out")"
  with_node ec2-bench fetch_results "$name" "$(dirname "$out")"
  if [ ! -f "$out/provenance.txt" ]; then
    echo "warning: run has no start-time provenance" >&2
  fi
  echo "✅ results → $out"
}

# Provenance lines gathered on a node (both called through with_node).
driver_provenance() {
  remote_sh <<'EOS'
printf 'driver_image: '
cat /opt/bench/driver-image.txt
EOS
}

streamer_provenance() {
  local daemon=walshadow port=9484
  if [ "$1" = snowflake ] && [ "${BENCH_MATCHED:-false}" = true ]; then
    daemon=walshadow-snowflake
    port=9485
  fi
  echo "daemon:        $daemon"
  echo "metrics_port:  $port"
  remote_sh "$daemon" "$1" <<'EOS'
set -eu
sudo docker inspect "$1" --format 'daemon_image: {{.Image}}'
sudo docker inspect "$1" --format 'daemon_revision: {{index .Config.Labels "org.opencontainers.image.revision"}}'
sudo docker exec "$1" postgres -V
if [ "$2" = clickhouse ]; then sudo sha256sum /opt/walshadow/ch-config.toml; fi
EOS
}

# What a reader needs to compare this run against another: which setup, on what
# hardware, from which tree.
write_provenance() {
  local name="$1" out="$2" root head
  root="$(cd ../.. && pwd)"
  if head="$(git -C "$root" rev-parse --short HEAD 2>/dev/null)"; then
    git -C "$root" diff --quiet HEAD 2>/dev/null || head="$head-dirty"
  else
    head=unknown
  fi
  {
    echo "run:           $name"
    echo "started:       $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "setup:         $(tfvar streamer none)"
    echo "destination:   $3"
    echo "instance_type: $(tf output -raw instance_type 2>/dev/null || echo unknown)"
    echo "az:            $(tf output -raw az 2>/dev/null || echo unknown)"
    echo "driver:        in-VPC bench runner (ec2-bench)"
    echo "repo:          $head"
    with_node ec2-bench driver_provenance
    if [ "$(tfvar streamer none)" = walshadow ]; then
      with_node ec2-walshadow streamer_provenance "$3" || return
    fi
  } > "$out/provenance.txt"
  if [ -n "${BENCH_EXPECTED_REVISION:-}" ]; then
    local actual
    actual="$(awk '/^daemon_revision:/ {print $2}' "$out/provenance.txt")"
    if [ "$actual" != "$BENCH_EXPECTED_REVISION" ]; then
      echo "daemon revision mismatch: expected $BENCH_EXPECTED_REVISION, got $actual" >&2
      return 1
    fi
  fi
}

status() {
  # backticks in --query are JMESPath literals, not shell
  # shellcheck disable=SC2016
  aws ec2 describe-instances \
    --filters "Name=tag:Name,Values=walshadow-*" \
              "Name=instance-state-name,Values=pending,running,stopping,stopped" \
    --query 'Reservations[].Instances[].{Name:Tags[?Key==`Name`]|[0].Value,Id:InstanceId,Type:InstanceType,AZ:Placement.AvailabilityZone,PublicIP:PublicIpAddress,State:State.Name}' \
    --output table
}

cmd="${1:-}"; shift || true
case "$cmd" in
  up | provision) [ $# -ge 1 ] && [ $# -le 2 ] || { usage; exit 1; }; up "$@" ;;
  down)   down "$@" ;;
  bench)  bench "$@" ;;
  status) status ;;
  *)      usage; exit 1 ;;
esac
