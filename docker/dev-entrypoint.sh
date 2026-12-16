#!/bin/sh
# Every worktree shares one target volume. Cargo judges path sources fresh by
# mtime, so another worktree's artifacts can pass as current. Commands from
# one worktree share the target; another worktree waits for them to finish,
# then empties it. Emptying on each switch also drops what an older toolchain
# or lockfile left behind
set -eu
cd "$CARGO_TARGET_DIR"
# A worktree's .git is a file naming its own git dir
owner="$(sed 's/^gitdir: //' /src/.git 2>/dev/null || echo 'main checkout') ($(rustc -V))"
exec 9>>.lock
while :; do
	flock -s 9
	[ "$(cat .owner 2>/dev/null)" = "$owner" ] && break
	flock -u 9
	if ! flock -n -x 9; then
		echo "waiting for commands from $(cat .owner 2>/dev/null) to finish" >&2
		flock -x 9
	fi
	if [ "$(cat .owner 2>/dev/null)" != "$owner" ]; then
		find . -mindepth 1 -maxdepth 1 ! -name .lock -exec rm -rf {} +
		echo "$owner" >.owner
	fi
	flock -u 9
done
cd /src
exec "$@"
