#!/bin/sh
# Every checkout shares one target volume. Cargo judges path sources fresh by
# mtime, so another checkout's artifacts can pass as current. Commands from
# one checkout share the target; another checkout waits for them to finish,
# then empties it. Emptying on each switch also drops what an older toolchain
# or lockfile left behind
set -eu
# Git ignores target/, so each worktree or clone keeps its own id there
mkdir -p /src/target
(set -C; cat /proc/sys/kernel/random/uuid >/src/target/dev-owner) 2>/dev/null || true
owner="$(cat /src/target/dev-owner) ($(rustc -V))"
# Lock and owner sit beside the target so `cargo clean` can remove it whole
cd "$CARGO_TARGET_DIR/.."
exec 9>>.lock
while :; do
	flock -s 9
	[ "$(cat .owner 2>/dev/null)" = "$owner" ] && break
	flock -u 9
	if ! flock -n -x 9; then
		echo "waiting for another checkout's commands to finish" >&2
		flock -x 9
	fi
	if [ "$(cat .owner 2>/dev/null)" != "$owner" ]; then
		rm -rf "$CARGO_TARGET_DIR"
		echo "$owner" >.owner
	fi
	flock -u 9
done
cd /src
exec "$@"
