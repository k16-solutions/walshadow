import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile
import tomllib
import unittest


STUB = r"""#!/usr/bin/env bash
set -euo pipefail
tool=$(basename "$0")
printf '%s %s\n' "$tool" "$*" >> "$BOX/calls"
case "$tool" in
  aws)
    if [ "$1" = sts ]; then echo 111111111111; fi ;;
  terraform)
    case "$2" in
      state)
        case "$3" in
          pull) if [ -f "$BOX/state" ]; then echo '{}'; fi ;;
          list)
            if [ -f "$BOX/stage" ]; then echo 'aws_s3_bucket.stage[0]'; elif [ $# -gt 3 ]; then exit 1; fi
            echo 'aws_instance.node["source-pg"]' ;;
        esac ;;
      apply)
        touch "$BOX/state"
        if [[ "$*" = *snowflake=true* ]]; then touch "$BOX/stage"; fi
        [ -z "${FAIL_APPLY:-}" ] || exit 2
        for n in source-pg walshadow bench clickhouse; do
          file="ec2-$n/state.env"
          if [[ "$n" = clickhouse && "$*" = *clickhouse=false* ]]; then continue; fi
          echo "PEM=key.pem
PUBLIC_IP=$n
PRIVATE_IP=10.0.0.10
SOURCE_PRIVATE_IP=10.0.0.9
REGION=us-west-2" > "$file"
          if [[ "$*" = *snowflake=true* && "$n" =~ ^(walshadow|bench)$ ]]; then
            matched=false
            if [[ "$*" = *clickhouse=true* ]]; then matched=true; fi
            echo "BENCH_STAGE_BUCKET=walshadow-bench-example
BENCH_STAGE_PREFIX=walshadow/bench
BENCH_MATCHED=$matched" >> "$file"
          fi
        done ;;
      output) echo fixture ;;
    esac ;;
  docker)
    if [[ "$*" = *"validate --config"* && -n "${FAIL_VALIDATE:-}" ]]; then exit 5; fi ;;
  scp) ;;
  sudo)
    case "$1" in
      docker) docker "${@:2}" ;;
      chown) ;;
      tar) tar --no-same-owner "${@:3}" ;;
      mktemp | mv | rm) "$@" ;;
      install) cp "$4" "$BOX/wrapper" ;;
      sha256sum) echo config-hash ;;
      *) exit 96 ;;
    esac ;;
  ssh)
    command="${!#}"
    case "$command" in
      "gunzip | sudo docker load") cat >/dev/null; echo "Loaded image: walshadow:local" ;;
      *"sudo tar --numeric-owner"*)
        node="${@: -2:1}"
        target="$BOX/$node"
        if [[ "$node" = ubuntu@bench && -n "${FAIL_OBSERVER:-}" ]]; then exit 1; fi
        mkdir -p "$target"
        cat > "$target.tar"
        if [ -n "${CUT_TRANSFER:-}" ]; then truncate -s 650 "$target.tar"; fi
        bash -c "${command//\/opt\/walshadow-snowflake/$target/creds}" < "$target.tar" ;;
      *"id -u") echo 1000 ;;
      *"--entrypoint id "*) echo 70 ;;
      *"--entrypoint postgres "*) echo 'postgres (PostgreSQL) 17.8' ;;
      *"SHOW server_version_num"*) echo 170008 ;;
      *"to_regclass"*) echo "${SEEDED:-f}" ;;
      *"pgbench -i"*) [ -z "${FAIL_SEED:-}" ] ;;
      *"-v replicate_history="*) cat > "$BOX/overlay.sql" ;;
      "bash -s -- ") echo driver_image ;;
      "bash -s -- "*"walshadow-ec2-bench "*)
        if [ -n "${FAIL_SUITE:-}" ]; then exit 7; fi
        bash "$BOX/wrapper" "${command#*walshadow-ec2-bench }" ;;
      "bash -s -- "*) bash -c "$command" ;;
      *) cat >/dev/null ;;
    esac ;;
  *) exit 97 ;;
esac
"""


class Stack(unittest.TestCase):
    def setUp(self):
        box = tempfile.TemporaryDirectory()
        self.addCleanup(box.cleanup)
        self.box = Path(box.name)
        self.ec2 = self.box / "repo/bench/ec2"
        source = Path(__file__).resolve().parent
        for file in [*source.glob("*.sh"), *source.glob("ec2-*/deploy.sh"), source / "snowflake.py"]:
            dest = self.ec2 / file.relative_to(source)
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(file, dest)
        (self.ec2 / "terraform").mkdir()
        (self.ec2 / "ec2-clickhouse").mkdir()
        (self.ec2 / "aws.local.env").write_text("BENCH_AWS_ACCOUNT=111111111111\nBENCH_AWS_PROFILE=fixture\n")
        (self.ec2 / "../../sql").mkdir()
        (self.ec2 / "../../sql/runtime_config_install.sql").touch()
        for command in ("aws", "terraform", "docker", "ssh", "scp", "sudo"):
            path = self.box / command
            path.write_text(STUB)
            path.chmod(0o700)
        self.private = self.box / "private"
        self.private.mkdir(mode=0o700)
        (self.private / "bench.toml").write_text("""
account = "ORG-TEST"
database = "BENCH"
warehouse = "SMALL"
[daemon]
user = "WRITER"
role = "WRITE_TEST"
[observer]
user = "READER"
role = "READ_TEST"
""")
        for name in ("daemon", "observer"):
            (self.private / f"{name}.p8").write_text(f"{name}-secret-canary\n")
        for path in self.private.iterdir():
            path.chmod(0o600)
        self.vars = self.ec2 / "terraform/setup.auto.tfvars"

    def stack(self, *args, success=True, **options):
        env = dict(
            HOME=str(self.box),
            BOX=str(self.box),
            PATH=f"{self.box}:/usr/bin:/bin",
            BENCH_SNOWFLAKE_DIR=str(self.private),
            GIT_CEILING_DIRECTORIES=str(self.box),
        )
        env.update(options)
        result = subprocess.run(
            ["./stack.sh", *args], cwd=self.ec2, env=env, text=True,
            stdin=subprocess.DEVNULL, capture_output=True, timeout=15,
        )
        calls = (self.box / "calls").read_text()
        output = result.stdout + result.stderr + calls
        for marker in ("secret-canary", "ORG-TEST", "READ_TEST", "WRITE_TEST"):
            self.assertNotIn(marker, output)
        self.assertEqual(result.returncode == 0, success, output)
        return calls

    def check_credentials(self, node, uid, user, actor):
        with tarfile.open(self.box / f"ubuntu@{node}.tar") as archive:
            self.assertEqual(archive.getnames(), ["config.toml", "key.p8"])
            for item in archive:
                self.assertEqual((item.uid, item.mode), (uid, 0o400))
            self.assertEqual(archive.extractfile("key.p8").read(), (self.private / f"{actor}.p8").read_bytes())
            config = tomllib.load(archive.extractfile("config.toml"))
        self.assertEqual(config["destination"]["kind"], "snowflake")
        self.assertNotIn("source", config)
        self.assertFalse(config["stream"]["replicate_all"])
        self.assertEqual(set(config["table"]["public"]), {
            "pgbench_accounts", "pgbench_branches", "pgbench_tellers", "walshadow_heartbeat",
        })
        self.assertEqual(config["table"]["demo"]["users"]["initial_load"], "copy")
        sf = config["snowflake"]
        self.assertEqual(sf["user"], user)
        self.assertEqual(sf["auth"]["private_key_file"], "/run/secrets/walshadow/key.p8")
        self.assertEqual(sf["stage"], dict(bucket="walshadow-bench-example", prefix="walshadow/bench",
                                          region="us-west-2", name="BENCH.WALSHADOW_INTERNAL.WALSHADOW_STAGE"))

    def test_snowflake(self):
        calls = self.stack("provision", "walshadow", "snowflake")
        self.assertNotIn("ssh ", calls)
        self.assertIn("clickhouse=false -var bench_runner=true -var snowflake=true", calls)
        calls = self.stack("up", "walshadow", "snowflake")
        self.assertNotIn("ec2-clickhouse/state.env", calls)
        self.assertIn("pgbench -i -I tGvp", calls)
        self.assertIn("--name walshadow ", calls)
        self.assertIn("-p 9484:9484", calls)
        self.assertNotIn("ch-config.toml:/etc", calls)
        self.check_credentials("walshadow", 70, "WRITER", "daemon")
        self.check_credentials("bench", 1000, "READER", "observer")
        self.stack("bench", "down")
        calls = self.stack("bench", "up")
        self.assertIn("clickhouse=false -var bench_runner=false -var snowflake=true", calls)
        self.assertIn("snowflake    = true", self.vars.read_text())
        self.stack("bench", "run", "missing", success=False)
        self.stack("down", success=False)
        self.stack("up", "walshadow", success=False)
        calls = self.stack("down", "--all")
        self.assertFalse(self.vars.exists())
        self.assertIn("terraform -chdir=terraform destroy", calls)

    def test_matched(self):
        calls = self.stack("up", "walshadow", "matched", SEEDED="t")
        self.assertNotIn("pgbench -i", calls)
        self.assertIn("-v replicate_history=false", calls)
        overlay = (self.box / "overlay.sql").read_text()
        self.assertIn(":replicate_history OR n.nspname <> 'public' OR c.relname <> 'pgbench_history'", overlay)
        self.assertIn("replicate    = EXCLUDED.replicate", overlay)
        for name, volume, port in (("walshadow", "data", 9484), ("walshadow-snowflake", "data-snowflake", 9485)):
            run, = [line for line in calls.splitlines() if line.startswith(f"docker run -d --name {name} ")]
            self.assertIn("WALSHADOW_SOURCE_HOST=10.0.0.9", run)
            self.assertIn(f"-v walshadow-{volume}:/var/lib/walshadow", run)
            self.assertIn(f"-p {port}:9484", run)
            self.assertEqual("/run/secrets/walshadow:ro" in run, port == 9485)
        self.assertNotIn("--name bench-heartbeat", calls)
        before_sf = len(calls)
        calls = self.stack("bench", "run", "probe", "--dest=snowflake", "--snowflake-table", "BENCH.demo.users")
        sf_calls = calls[before_sf:]
        self.assertIn("--snowflake-config /run/secrets/walshadow/config.toml", sf_calls)
        self.assertIn("--snowflake-heartbeat-table BENCH.public.walshadow_heartbeat", sf_calls)
        self.assertIn("--name bench-heartbeat --network container:source", sf_calls)
        self.assertNotIn("--name bench-heartbeat --restart", sf_calls)
        self.assertIn(r"\watch 1", sf_calls)
        self.assertIn("-h 127.0.0.1 -U bench_heartbeat postgres", sf_calls)
        self.assertIn("UPDATE ONLY public.walshadow_heartbeat SET ts = clock_timestamp() WHERE id = 1", sf_calls)
        start_pos = sf_calls.index("docker run -d --name bench-heartbeat")
        bench_pos = sf_calls.index("walshadow-ec2-bench --suite probe")
        stop_pos = sf_calls.rindex("docker rm -fv bench-heartbeat")
        self.assertLess(start_pos, bench_pos)
        self.assertLess(bench_pos, stop_pos)
        self.assertIn("docker inspect walshadow-snowflake", calls)
        self.assertIn("9485", (self.ec2 / "../results/probe/provenance.txt").read_text())
        self.assertNotIn("ch-config.toml", (self.ec2 / "../results/probe/provenance.txt").read_text())
        self.assertIn("clickhouse=true -var bench_runner=true -var snowflake=true", calls)

        before_ch = len(calls)
        calls = self.stack("bench", "run", "ch", "--dest", "clickhouse", BENCH_REUSE_STACK="1")
        self.assertNotIn("bench-heartbeat", calls[before_ch:])
        provenance = (self.ec2 / "../results/ch/provenance.txt").read_text()
        self.assertIn("daemon:        walshadow\n", provenance)
        self.assertIn("metrics_port:  9484", provenance)
        self.assertIn("config-hash", provenance)

    def test_heartbeat_follows_the_selected_database_before_apply(self):
        calls = self.stack("up", "walshadow", "snowflake")
        self.assertNotIn("--name bench-heartbeat", calls)
        applies = calls.count("terraform -chdir=terraform apply")
        for flags in [[], ["--snowflake-table", "demo.users"]]:
            calls = self.stack("bench", "run", "invalid", "--dest", "snowflake", *flags, success=False)
            self.assertEqual(calls.count("terraform -chdir=terraform apply"), applies)
        calls = self.stack("bench", "run", "valid", "--dest", "snowflake", "--snowflake-table=BENCH.demo.users")
        self.assertIn("--snowflake-heartbeat-table BENCH.public.walshadow_heartbeat", calls)
        before_fail = len(calls)
        calls = self.stack(
            "bench", "run", "broken", "--dest", "snowflake", "--snowflake-table=BENCH.demo.users",
            BENCH_REUSE_STACK="1", FAIL_SUITE="1", success=False,
        )
        fail_calls = calls[before_fail:]
        self.assertLess(
            fail_calls.index("docker run -d --name bench-heartbeat"),
            fail_calls.rindex("docker rm -fv bench-heartbeat"),
        )

    def test_default_clickhouse(self):
        calls = self.stack("up", "walshadow", BENCH_SNOWFLAKE_DIR="")
        self.assertIn("clickhouse=true -var bench_runner=true -var snowflake=false", calls)
        self.assertIn("-v replicate_history=true", calls)
        self.assertNotIn("--name bench-heartbeat ", calls)
        self.assertIn("-v /opt/walshadow/ch-config.toml:/etc/walshadow/ch-config.toml:ro", calls)
        self.assertNotIn("sudo tar --numeric-owner", calls)
        self.assertNotIn("/run/secrets/walshadow", (self.box / "wrapper").read_text())
        self.stack("bench", "run", "wrong", "--dest", "snowflake", success=False)
        self.stack("down")

    def test_partial_first_apply_protects_stage(self):
        self.stack("provision", "walshadow", "snowflake", FAIL_APPLY="1", success=False)
        self.assertFalse(self.vars.exists())
        self.stack("down", success=False)
        calls = self.stack("up", "walshadow", success=False)
        self.assertEqual(calls.count("terraform -chdir=terraform apply"), 1)
        self.stack("down", "--all")

    def test_failed_apply_preserves_selection(self):
        self.stack("provision", "walshadow", "snowflake")
        before = self.vars.read_bytes()
        self.stack("up", "walshadow", "matched", FAIL_APPLY="1", success=False)
        self.assertEqual(self.vars.read_bytes(), before)
        self.stack("up", "peerdb", "snowflake", success=False)

    def test_private_inputs(self):
        key = self.private / "daemon.p8"
        key.chmod(0o644)
        self.stack("up", "walshadow", "snowflake", success=False)
        key.chmod(0o600)
        shutil.copyfile(self.private / "observer.p8", key)
        calls = self.stack("up", "walshadow", "snowflake", success=False)
        self.assertNotIn("sudo tar --numeric-owner", calls)
        self.assertNotIn("docker run -d", calls)

    def test_image_load_message_is_not_part_of_the_tag(self):
        self.stack("up", "walshadow", FORCE="1")
        wrapper = (self.box / "wrapper").read_text()
        self.assertNotIn("Loaded image:", wrapper)
        self.assertIn("walshadow-bench:local", wrapper)

    def test_preserves_working_pair_on_failed_redeployment(self):
        self.stack("up", "walshadow", "snowflake")
        path = self.box / "ubuntu@walshadow/creds"
        original = {file.name: file.read_bytes() for file in path.iterdir()}
        self.assertEqual(set(original), {"config.toml", "key.p8"})
        (self.private / "daemon.p8").write_text("changed-secret-canary\n")
        for failure in ("FAIL_VALIDATE", "CUT_TRANSFER"):
            self.stack("up", "walshadow", "snowflake", success=False, **{failure: "1"})
            self.assertEqual({file.name: file.read_bytes() for file in path.iterdir()}, original)
            self.assertEqual(list(path.parent.iterdir()), [path])
        self.stack("up", "walshadow", "snowflake")
        self.assertEqual((path / "key.p8").read_bytes(), (self.private / "daemon.p8").read_bytes())

    def test_failed_seed_stops_before_replication(self):
        calls = self.stack("up", "walshadow", "matched", FAIL_SEED="1", success=False)
        self.assertNotIn("replicate_history=", calls)
        self.assertNotIn("docker run -d", calls)

    def test_failed_observer_transfer_stops_wrapper_install(self):
        self.stack("up", "walshadow", "snowflake", FAIL_OBSERVER="1", success=False)
        self.assertFalse((self.box / "wrapper").exists())

    def test_rejected_config_stops_before_restart(self):
        calls = self.stack("up", "walshadow", "matched", FAIL_VALIDATE="1", success=False)
        self.assertIn("validate --config", calls)
        self.assertNotIn("docker rm -f walshadow", calls)


if __name__ == "__main__":
    unittest.main()
