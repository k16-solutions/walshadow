#!/usr/bin/env bash

provision_benchmark() {
  local cmd="$1" setup="$2" mode="$3" ch=true sf=false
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
  log "bringing up '$setup'"
  apply_setup "$setup" "$ch" true "$sf"
  if [ "$cmd" = provision ]; then
    tf output -raw snowflake_stage_url
    echo
    exit 0
  fi
  export BENCH_PGBENCH="$sf"
}

snowflake_guard_stage() {
  if [ "$1" != true ]; then
    local state_size resources=""
    state_size="$(tf state pull | wc -c)"
    if [ "$state_size" -gt 0 ]; then resources="$(tf state list)"; fi
    if grep -Fxq 'aws_s3_bucket.stage[0]' <<< "$resources" || [ "$(tfvar snowflake false)" = true ]; then
      echo "Use down --all to remove the disposable Snowflake stage before changing setups" >&2
      exit 1
    fi
  fi
}

heartbeat_writer_start() {
  remote_sh heartbeat <<'EOS'
set -eu
image=$(sudo docker inspect --format '{{.Image}}' source)
sudo docker rm -fv bench-heartbeat >/dev/null 2>&1 || true
sudo docker run -d --name bench-heartbeat \
  --network container:source --user postgres "$image" \
  sh -ec 'printf "%s\n" "$1" "\watch 1" | psql -q -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -U bench_heartbeat postgres' \
  sh 'UPDATE ONLY public.walshadow_heartbeat SET ts = clock_timestamp() WHERE id = 1' >/dev/null
EOS
}

heartbeat_writer_stop() {
  remote_sh heartbeat <<'EOS'
set -eu
sudo docker rm -fv bench-heartbeat >/dev/null 2>&1 || true
EOS
}

snowflake_heartbeat_active=false

snowflake_start_heartbeat() {
  snowflake_heartbeat_active=true
  trap snowflake_stop_heartbeat EXIT
  trap 'exit 130' INT
  trap 'exit 143' TERM
  with_node ec2-source-pg heartbeat_writer_start
}

snowflake_stop_heartbeat() {
  [ "$snowflake_heartbeat_active" = true ] || return 0
  snowflake_heartbeat_active=false
  with_node ec2-source-pg heartbeat_writer_stop || true
}

snowflake_run_hint() {
  if [ "$BENCH_PGBENCH" = true ]; then
    echo "After the first copies, run ./stack.sh bench run <name> --dest snowflake --snowflake-table DATABASE.demo.users"
  else
    echo "✅ '$1' up — benchmark it with: ./stack.sh bench run <name>"
  fi
}

snowflake_heartbeat_table() {
  local view="" flag prev=""
  for flag in "$@"; do
    if [ "$prev" = --snowflake-table ]; then view="$flag"; fi
    case "$flag" in
      --snowflake-table=*) view="${flag#*=}" ;;
    esac
    prev="$flag"
  done
  if [[ ! "$view" =~ ^[A-Z_][A-Z0-9_]*\.[^.]+\.[^.]+$ ]]; then
    echo "Use --snowflake-table DATABASE.demo.users for the benchmark fixture" >&2
    exit 1
  fi
  echo "${view%%.*}.public.walshadow_heartbeat"
}

bench_destination() {
  local shape="$1"
  shift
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
  elif [ "$(tfvar snowflake false)" = true ] && [ "$(tfvar clickhouse true)" = false ]; then
    echo "Use --dest snowflake --snowflake-table DATABASE.demo.users" >&2
    exit 1
  fi
  echo "$dest"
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

send_snowflake() {
  export BENCH_STAGE_BUCKET BENCH_STAGE_PREFIX REGION
  python3 ../snowflake.py "$1" "$2" "$REMOTE_IMAGE" "${SSH[@]}"
}

snowflake_seed_pgbench() {
  local seeded
  if [ "${BENCH_PGBENCH:-false}" = true ]; then
    seeded="$("${SSH[@]}" "${PSQL[*]} -Atc \"SELECT to_regclass('public.pgbench_accounts') IS NOT NULL\"")" || return
    if [ "$seeded" = f ]; then
      "${SSH[@]}" 'sudo docker exec source pgbench -i -I tGvp -s 1 -U postgres postgres' >&2 || return
    fi
    "${SSH[@]}" "${PSQL[*]}" >&2 <<'SQL' || return
BEGIN;
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'bench_heartbeat') THEN
    CREATE ROLE bench_heartbeat LOGIN;
  END IF;
END $$;
CREATE TABLE IF NOT EXISTS public.walshadow_heartbeat (
  id smallint PRIMARY KEY CHECK (id = 1),
  ts timestamptz NOT NULL
);
INSERT INTO public.walshadow_heartbeat VALUES (1, clock_timestamp())
ON CONFLICT (id) DO UPDATE SET ts = EXCLUDED.ts;
REVOKE ALL ON public.walshadow_heartbeat FROM PUBLIC, bench_heartbeat;
GRANT USAGE ON SCHEMA public TO bench_heartbeat;
GRANT SELECT (id), UPDATE (ts) ON public.walshadow_heartbeat TO bench_heartbeat;
COMMIT;
SQL
    echo false
  else
    echo true
  fi
}

snowflake_observer_mount() {
  [ -n "${BENCH_STAGE_BUCKET:-}" ] || return 0
  local uid
  uid="$("${SSH[@]}" 'id -u')" || return
  send_snowflake observer "$uid" >&2 || return
  echo "-v /opt/walshadow-snowflake:/run/secrets/walshadow:ro"
}

clickhouse_enabled() {
  [ -z "${BENCH_STAGE_BUCKET:-}" ] || [ "$BENCH_MATCHED" = true ]
}

snowflake_daemon_config() {
  [ -n "${BENCH_STAGE_BUCKET:-}" ] || return 0
  if ! clickhouse_enabled && [ "${FORCE_METRICS:-0}" = 1 ]; then
    echo "The bundled Grafana dashboards require ClickHouse" >&2
    exit 1
  fi
  local daemon_uid
  daemon_uid="$("${SSH[@]}" "sudo docker run --rm --entrypoint id '$REMOTE_IMAGE' -u")"
  send_snowflake daemon "$daemon_uid"
}

start_benchmark_daemons() {
  local clickhouse=false
  if clickhouse_enabled; then clickhouse=true; fi
  remote_sh "$REMOTE_IMAGE" "$SRC_PRIV" "$XACT_BUFFER_MAX" "$DATA_VOLUME" "$TRACE_SAMPLE_RATIO" \
    "$clickhouse" "${BENCH_STAGE_BUCKET:+enabled}" <<'EOS'
set -eu
image="$1" src_host="$2" xact_buffer_max="$3" data_volume="$4" trace_sample_ratio="$5"
clickhouse="$6" snowflake="$7"

start_daemon() {
  local name="$1" volume="$2" port="$3"
  shift 3
  sudo docker run -d --name "$name" --restart unless-stopped \
    --network walshadow-net \
    -e RUST_LOG='warn,walshadow=info' \
    -e WALSHADOW_SOURCE_HOST="$src_host" \
    -e WALSHADOW_SOURCE_PORT=5432 \
    -e WALSHADOW_SOURCE_SSLMODE=disable \
    -e WALSHADOW_XACT_BUFFER_MAX="$xact_buffer_max" \
    -e OTEL_EXPORTER_OTLP_ENDPOINT='http://jaeger:4317' \
    -v "$volume":/var/lib/walshadow \
    -p "$port":9484 "$@" \
    "$image" --trace-sample-ratio "$trace_sample_ratio" >/dev/null
  echo "$name started on port $port"
}

sudo docker rm -f walshadow walshadow-snowflake >/dev/null 2>&1 || true
if [ "$clickhouse" = true ]; then
  start_daemon walshadow "$data_volume" 9484 \
    -v /opt/walshadow/ch-config.toml:/etc/walshadow/ch-config.toml:ro
fi
if [ "$snowflake" = enabled ]; then
  name=walshadow port=9484
  if [ "$clickhouse" = true ]; then name=walshadow-snowflake port=9485; fi
  start_daemon "$name" "$data_volume-snowflake" "$port" \
    -v /opt/walshadow-snowflake:/run/secrets/walshadow:ro \
    -v /opt/walshadow-snowflake/config.toml:/etc/walshadow/ch-config.toml:ro
fi
EOS
  if [ "${BENCH_MATCHED:-false}" = true ]; then
    echo "Snowflake metrics:  curl http://$PUBLIC_IP:9485/metrics"
  fi
}
