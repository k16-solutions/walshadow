import io
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import tarfile
import tomllib


def read_private(path):
    if path.is_symlink() or not path.is_file() or path.stat().st_mode & 0o077:
        sys.exit("Use regular owner-only files in BENCH_SNOWFLAKE_DIR")
    return path.read_bytes()


def send(actor, uid, image, ssh):
    root = Path(os.environ["BENCH_SNOWFLAKE_DIR"]).resolve(strict=True)
    if root.is_relative_to(Path(__file__).resolve().parents[2]):
        sys.exit("Keep BENCH_SNOWFLAKE_DIR outside the checkout")
    settings = tomllib.loads(read_private(root / "bench.toml").decode())
    keys = {name: read_private(root / f"{name}.p8").strip() for name in ("daemon", "observer")}
    if not all(keys.values()) or keys["daemon"] == keys["observer"]:
        sys.exit("Supply separate daemon and observer key pairs")
    if actor not in keys or uid <= 0:
        sys.exit("Use the non-root daemon or observer UID")
    for field in ("user", "role"):
        if settings["daemon"][field].upper() == settings["observer"][field].upper():
            sys.exit("Use separate Snowflake users and roles")

    account = settings["account"]
    database = settings["database"]
    warehouse = settings["warehouse"]
    user = settings[actor]["user"]
    role = settings[actor]["role"]
    if not re.fullmatch("[a-zA-Z0-9-]+", account) or not all(
        re.fullmatch("[A-Z_][A-Z0-9_]*", name) for name in (database, warehouse, user, role)
    ):
        sys.exit("Use an org-account name and uppercase Snowflake identifiers")
    stage = {key: os.environ[key] for key in ("BENCH_STAGE_BUCKET", "BENCH_STAGE_PREFIX", "REGION")}
    if not all(re.fullmatch("[a-z0-9/-]+", value) for value in stage.values()):
        sys.exit("Check the stage in Terraform state")
    config = f"""[destination]
kind = "snowflake"

[stream]
replicate_all = false

[snowflake_policy]
credential_dir = "/run/secrets/walshadow"

[snowflake]
account_url = "https://{account.lower()}.snowflakecomputing.com/"
database = "{database}"
warehouse = "{warehouse}"
user = "{user}"
role = "{role}"
internal_schema = "WALSHADOW_INTERNAL"
merge_interval_ms = 1000

[snowflake.auth]
method = "jwt"
account = "{account.upper()}"
private_key_file = "/run/secrets/walshadow/key.p8"

[snowflake.state]
directory = "/var/lib/walshadow/snowflake"
max_bytes = 10737418240

[snowflake.stage]
name = "{database}.WALSHADOW_INTERNAL.WALSHADOW_STAGE"
bucket = "{stage['BENCH_STAGE_BUCKET']}"
prefix = "{stage['BENCH_STAGE_PREFIX']}"
region = "{stage['REGION']}"
"""
    for table in (
        "demo.users", "public.pgbench_accounts", "public.pgbench_branches",
        "public.pgbench_tellers", "public.walshadow_heartbeat",
    ):
        config += f'\n[table.{table}]\nreplicate = true\ninitial_load = "copy"\n'

    archive = io.BytesIO()
    with tarfile.open(fileobj=archive, mode="w") as tar:
        for name, data in (("config.toml", config.encode()), ("key.p8", keys[actor] + b"\n")):
            info = tarfile.TarInfo(name)
            info.uid = uid
            info.mode = 0o400
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    validate = ""
    if actor == "daemon":
        validate = (
            'sudo docker run --rm --network none --entrypoint walshadow-stream '
            '-v "$staged:/run/secrets/walshadow:ro" '
            f'{shlex.quote(image)} validate --config /run/secrets/walshadow/config.toml'
        )
    command = f"""set -eu
target=/opt/walshadow-snowflake
staged=$(sudo mktemp -d "$target.XXXXXXXX")
trap 'sudo rm -rf "$staged"' EXIT
sudo tar --numeric-owner -C "$staged" -xf -
sudo chown {uid} "$staged"
{validate}
if [ -d "$target" ]; then sudo mv -T "$target" "$staged.old"; fi
if ! sudo mv -T "$staged" "$target"; then
    if [ -d "$staged.old" ]; then sudo mv -T "$staged.old" "$target"; fi
    exit 1
fi
sudo rm -rf "$staged.old"
"""
    return subprocess.run([*ssh, command], input=archive.getvalue()).returncode


if __name__ == "__main__":
    try:
        sys.exit(send(sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4:]))
    except (OSError, KeyError, TypeError, ValueError, AttributeError):
        sys.exit("Check BENCH_SNOWFLAKE_DIR, bench.toml, both key files and node state")
