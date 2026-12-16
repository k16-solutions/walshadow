import os
import secrets
import select
import socket
import subprocess
import sys
import tempfile
import time
import tomllib
import unittest
from pathlib import Path
from unittest.mock import patch

from prometheus_client import CollectorRegistry, generate_latest

from monitoring import exporter
from snowflake import connector
from tools.heartbeat import writer

ROOT = Path(__file__).resolve().parent
ROLE = "walshadow_heartbeat_writer"


class WriterSettings(unittest.TestCase):
    def setUp(self):
        self.config = tomllib.loads((ROOT / "example.toml").read_text())
        self.policy = ROOT / "authorization.example.toml"

    def test_interval_is_configurable_without_allowing_faster_writes(self):
        self.config.pop("interval_seconds", None)
        self.assertEqual(writer.Writer(self.policy, self.config).interval, 15)
        self.config["interval_seconds"] = 120
        self.assertEqual(writer.Writer(self.policy, self.config).interval, 120)
        for delay in (0, 14, -1, True, 1.5, "60", 10**20):
            with self.subTest(delay=delay), self.assertRaises(ValueError):
                writer.Writer(self.policy, self.config | {"interval_seconds": delay})

    def test_only_committed_rows_succeed_and_sessions_are_reused(self):
        client = writer.Writer(self.policy, self.config)
        with (
            patch.object(subprocess, "Popen") as popen,
            patch.object(select, "select", return_value=([1], [], [])),
            patch.object(
                os,
                "read",
                side_effect=[
                    b"1\n",
                    b"committed\n",
                    b"committed\n",
                    b"1\n",
                    b"",
                    b"1\ncommitted\n",
                ],
            ),
            patch("builtins.print") as output,
        ):
            self.assertTrue(client.write("acme"))
            self.assertFalse(client.write("acme"))
            output.assert_called_with("tenant=acme heartbeat=missing_row", flush=True)
            self.assertFalse(client.write("acme"))
            output.assert_called_with("tenant=acme heartbeat=write_failed", flush=True)
            popen.assert_called_once()
            popen.return_value.kill.assert_called_once()
            self.assertTrue(client.write("acme"))
            self.assertEqual(popen.call_count, 2)
            client.close()
            self.assertEqual(popen.return_value.kill.call_count, 2)
            self.assertFalse(client.sessions)


class Heartbeat(unittest.TestCase):
    @classmethod
    def sql(cls, database, statement, *, check=True):
        return subprocess.run(
            ["psql", "-XwqAt", "-v", "ON_ERROR_STOP=1", "-d", database],
            env=cls.env,
            input=statement,
            capture_output=True,
            text=True,
            check=check,
            timeout=5,
        )

    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        cls.work = Path(tmp.name)
        pg = cls.work / "pg"
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        cls.env = {
            "PATH": os.environ["PATH"],
            "HOME": tmp.name,
            "PGHOST": tmp.name,
            "PGPORT": str(port),
            "PGUSER": "postgres",
            "PGCTLTIMEOUT": "10",
        }
        subprocess.run(
            [
                "initdb",
                "-D",
                pg,
                "-U",
                "postgres",
                "--locale=C",
                "--encoding=UTF8",
                "--no-sync",
                "--auth-local=trust",
                "--auth-host=scram-sha-256",
            ],
            env=cls.env,
            stdout=subprocess.DEVNULL,
            check=True,
        )
        (pg / "pg_hba.conf").write_text(
            "local all postgres trust\n"
            f"hostssl noauth {ROLE} 127.0.0.1/32 trust\n"
            f"hostssl all {ROLE} 127.0.0.1/32 scram-sha-256\n"
        )
        cert = pg / "server.crt"
        subprocess.run(
            [
                "openssl",
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-noenc",
                "-days",
                "1",
                "-subj",
                "/CN=127.0.0.1",
                "-addext",
                "subjectAltName=IP:127.0.0.1",
                "-keyout",
                pg / "server.key",
                "-out",
                cert,
            ],
            env=cls.env,
            capture_output=True,
            check=True,
        )
        (pg / "server.key").chmod(0o600)
        ctl = ["pg_ctl", "-D", pg, "-w"]
        subprocess.run(
            [
                *ctl,
                "-l",
                cls.work / "pg.log",
                "-o",
                f"-k {tmp.name} -p {port} -c listen_addresses=127.0.0.1 -c ssl=on -c jit=off -c fsync=off",
                "start",
            ],
            env=cls.env,
            check=True,
        )
        cls.addClassCleanup(
            subprocess.run, [*ctl, "-m", "immediate", "stop"], env=cls.env, check=True
        )
        cls.sql("postgres", (ROOT / "role.sql").read_text())
        password = secrets.token_hex(32)
        cls.sql(
            "postgres",
            f"ALTER ROLE {ROLE} PASSWORD '{password}'; CREATE ROLE walshadow_repl;",
        )
        password_file = cls.work / "pgpass"
        password_file.write_text(f"127.0.0.1:{port}:*:{ROLE}:{password}\n")
        password_file.chmod(0o600)

        def fixture(name):
            return (
                (ROOT / name)
                .read_text()
                .replace("staging.example.invalid", "127.0.0.1")
                .replace("5432", str(port))
                .replace("/run/heartbeat/ca.pem", str(cert))
                .replace("/run/heartbeat/pgpass", str(password_file))
            )

        cls.config_path = cls.work / "staging.toml"
        cls.config_path.write_text(
            fixture("example.toml")
            + '\n[views.globex]\ndbname = "globex_db"\ndatabase = "WALSHADOW_TEST_GLOBEX"\nschema = "public"\nview = "walshadow_heartbeat"\n'
        )
        cls.config = tomllib.loads(cls.config_path.read_text())
        cls.authorization = cls.work / "authorization.toml"
        cls.authorization.write_text(
            fixture("authorization.example.toml") + 'globex = "globex_db"\n'
        )
        cls.databases = writer.targets(cls.config)
        for database in (*cls.databases.values(), "production", "noauth"):
            cls.sql("postgres", f"CREATE DATABASE {database};")
            cls.sql(
                database,
                "\\set replication_role walshadow_repl\n"
                + (ROOT / "install.sql").read_text(),
            )

    def command(self, action):
        return [
            sys.executable,
            ROOT / "writer.py",
            self.config_path,
            action,
            "--authorization",
            self.authorization,
        ]

    def timestamp(self, db):
        result = self.sql(
            db, 'SELECT extract(epoch FROM max("ts")) FROM public.walshadow_heartbeat;'
        )
        return float(result.stdout)

    def assert_rejected(self, *args):
        before = [self.timestamp(db) for db in self.databases.values()]
        result = subprocess.run(
            [sys.executable, ROOT / "writer.py", *args],
            env=self.env,
            check=False,
            capture_output=True,
            text=True,
            timeout=5,
        )
        self.assertEqual(result.returncode, 2, result.stdout)
        self.assertEqual(result.stdout, "")
        self.assertIn("writer.py: error:", result.stderr)
        self.assertNotIn("redacted", result.stderr)
        self.assertEqual([self.timestamp(db) for db in self.databases.values()], before)

    def test_staging_label_does_not_authorize_writes(self):
        self.assert_rejected(self.config_path, "once")
        self.assert_rejected(self.config_path, "run")
        self.assert_rejected(
            self.config_path, "once", "--authorization", self.config_path
        )
        invalid = self.work / "unapproved.toml"
        config = self.config_path.read_text()
        before = self.timestamp("production")
        for replacement in (
            config.replace("globex_db", "production"),
            config.replace('"staging"', '"demo"'),
            config.replace('"127.0.0.1"', '"127.0.0.2"'),
            config.replace(self.config["source"]["passfile"], "/redacted/pgpass"),
            config.replace(self.config["source"]["sslrootcert"], "/redacted/ca.pem"),
        ):
            with self.subTest():
                invalid.write_text(replacement)
                self.assert_rejected(
                    invalid, "once", "--authorization", self.authorization
                )
        self.assertEqual(self.timestamp("production"), before)
        with socket.socket() as endpoint:
            endpoint.bind(("127.0.0.1", 0))
            endpoint.listen()
            invalid.write_text(
                config.replace(self.env["PGPORT"], str(endpoint.getsockname()[1]))
            )
            self.assert_rejected(invalid, "run", "--authorization", self.authorization)
            self.assertFalse(select.select([endpoint], [], [], 0)[0])

    def test_malformed_and_unreadable_config_do_not_disclose_values(self):
        invalid = self.work / "redacted.toml"
        self.assert_rejected(invalid, "once", "--authorization", self.authorization)
        invalid.write_text("redacted = [")
        self.assert_rejected(invalid, "tables")

    def test_operator_file_must_be_independent_complete_and_protected(self):
        policy = self.work / "operator.toml"
        self.assert_rejected(self.config_path, "once", "--authorization", policy)
        text = self.authorization.read_text()
        for contents in (
            "redacted = [",
            text.replace(ROLE, "postgres"),
            text.replace('globex = "globex_db"', ""),
            text.replace("globex_db", "acme").replace(
                'acme = "acme"', 'acme = "globex_db"'
            ),
            text.replace(self.env["PGPORT"], self.env["PGPORT"] + ".0"),
        ):
            with self.subTest():
                policy.write_text(contents)
                self.assert_rejected(
                    self.config_path, "once", "--authorization", policy
                )
        policy.write_text(text)
        policy.chmod(0o666)
        self.assert_rejected(self.config_path, "once", "--authorization", policy)

    def test_privileged_login_cannot_update(self):
        before = self.timestamp("acme")
        client = writer.Writer(self.authorization, self.config)
        for grant, revoke in (
            (f"ALTER ROLE {ROLE} SUPERUSER", f"ALTER ROLE {ROLE} NOSUPERUSER"),
            (f"GRANT walshadow_repl TO {ROLE}", f"REVOKE walshadow_repl FROM {ROLE}"),
            (
                f"GRANT CREATE ON SCHEMA public TO {ROLE}",
                f"REVOKE CREATE ON SCHEMA public FROM {ROLE}",
            ),
            (
                f"GRANT SELECT (ts) ON public.walshadow_heartbeat TO {ROLE}",
                f"REVOKE SELECT (ts) ON public.walshadow_heartbeat FROM {ROLE}",
            ),
            (
                f"GRANT INSERT (id, ts) ON public.walshadow_heartbeat TO {ROLE}",
                f"REVOKE INSERT (id, ts) ON public.walshadow_heartbeat FROM {ROLE}",
            ),
            (
                f"GRANT REFERENCES (id) ON public.walshadow_heartbeat TO {ROLE}",
                f"REVOKE REFERENCES (id) ON public.walshadow_heartbeat FROM {ROLE}",
            ),
        ):
            with self.subTest(grant=grant):
                self.sql("acme", grant)
                try:
                    self.assertFalse(client.write("acme"))
                    self.assertEqual(self.timestamp("acme"), before)
                finally:
                    self.sql("acme", revoke)

    def test_reused_session_rechecks_privileges_and_reconnects(self):
        client = writer.Writer(self.authorization, self.config)
        self.addCleanup(client.close)
        self.assertTrue(client.write("acme"))
        first = client.sessions["acme"]
        self.assertTrue(client.write("acme"))
        self.assertIs(first, client.sessions["acme"])
        before = self.timestamp("acme")
        self.sql("acme", f"GRANT CREATE ON SCHEMA public TO {ROLE}")
        try:
            self.assertFalse(client.write("acme"))
            self.assertEqual(self.timestamp("acme"), before)
            self.assertIsNotNone(first.poll())
        finally:
            self.sql("acme", f"REVOKE CREATE ON SCHEMA public FROM {ROLE}")
        self.assertTrue(client.write("acme"))
        self.assertIsNot(first, client.sessions["acme"])

    def test_redirected_session_cannot_update_another_database(self):
        before = self.timestamp("production")
        client = writer.Writer(self.authorization, self.config)
        popen = subprocess.Popen

        def redirect(command, *, env, **options):
            return popen(command, env=env | {"PGDATABASE": "production"}, **options)

        with patch.object(subprocess, "Popen", redirect):
            self.assertFalse(client.write("acme"))
        self.assertEqual(self.timestamp("production"), before)

    def test_trust_authentication_cannot_bypass_passfile(self):
        policy = self.work / "noauth.toml"
        policy.write_text(self.authorization.read_text().replace("globex_db", "noauth"))
        config = tomllib.loads(
            self.config_path.read_text().replace("globex_db", "noauth")
        )
        client = writer.Writer(policy, config)
        before = self.timestamp("noauth")
        self.assertFalse(client.write("globex"))
        self.assertEqual(self.timestamp("noauth"), before)

    def test_timeout_reports_only_tenant_and_status(self):
        client = writer.Writer(self.authorization, self.config)
        with (
            patch.object(subprocess, "Popen") as popen,
            patch.object(select, "select", return_value=([], [], [])) as wait,
            patch("builtins.print") as output,
        ):
            self.assertFalse(client.write("globex"))
        self.assertTrue(0 < wait.call_args.args[-1] <= 5)
        popen.return_value.kill.assert_called_once()
        self.assertEqual(client.sessions, {})
        output.assert_called_once_with("tenant=globex heartbeat=timeout", flush=True)

    def test_maximum_identifiers_keep_their_case(self):
        database = "Db" * 127 + "x"
        schema = 'Case."' + "x" * 249
        valid = self.work / "valid.toml"
        valid.write_text(
            self.config_path.read_text()
            .replace("WALSHADOW_TEST_ACME", database)
            .replace('schema = "public"', f"schema = '{schema}'")
        )
        probe = exporter.Exporter(tomllib.loads(valid.read_text()))
        self.assertEqual(
            probe.views[0],
            ("acme", f'"{database}"."Case.""{"x" * 249}"."walshadow_heartbeat"'),
        )
        subprocess.run(
            [sys.executable, ROOT / "writer.py", valid, "tables"],
            env=self.env,
            capture_output=True,
            check=True,
        )

    def test_invalid_exporter_config_cannot_generate_tables(self):
        config = self.config_path.read_text()
        invalid = self.work / "invalid.toml"
        for original, replacement in (
            ("WALSHADOW_TEST_GLOBEX", "walshadow_test_acme"),
            ("WALSHADOW_TEST_GLOBEX", "D" * 256),
            ('schema = "public"', f'schema = "{"s" * 256}"'),
            ('schema = "public"', r'schema = "redacted\u0000"'),
            ('connection_name = "walshadow_heartbeat"', ""),
            ('role = "WALSHADOW_HEARTBEAT_READER"', 'role = "  "'),
            ('warehouse = "WALSHADOW_MONITOR_XS"', "warehouse = 1"),
            ("WALSHADOW_MONITOR_XS", r"redacted\u0000"),
            ("[source]", "[account]\ntenants = ['acme']\n[source]"),
        ):
            with self.subTest(original=original, replacement=replacement):
                self.assertIn(original, config)
                invalid.write_text(config.replace(original, replacement))
                self.assert_rejected(invalid, "tables")
                self.assert_rejected(
                    invalid, "once", "--authorization", self.authorization
                )

    def test_cadence_and_exporter(self):
        timestamps = {tenant: [] for tenant in self.databases}
        with subprocess.Popen(
            self.command("run"), stdout=subprocess.PIPE, text=True, env=self.env
        ) as proc:
            try:
                for tenant, db in list(self.databases.items()) * 2:
                    self.assertTrue(select.select([proc.stdout], [], [], 10)[0])
                    self.assertEqual(
                        proc.stdout.readline(), f"tenant={tenant} heartbeat=ok\n"
                    )
                    timestamps[tenant].append(self.timestamp(db))
            finally:
                proc.terminate()
                proc.wait(timeout=6)
        self.assertEqual(proc.returncode, 0)
        for first, second in timestamps.values():
            self.assertAlmostEqual(second - first, 15, delta=1)
        probe = exporter.Exporter(self.config)
        registry = CollectorRegistry()
        registry.register(probe)
        observed = [(tenant, values[-1]) for tenant, values in timestamps.items()]
        with patch.object(connector, "connect") as connect:
            cursor = connect.return_value.cursor.return_value
            cursor.execute.return_value.fetchall.return_value = observed
            for elapsed in (0, 60):
                probe.refresh()
                cursor.execute.assert_called_with(
                    " UNION ALL ".join([exporter.HEARTBEAT] * 2),
                    [
                        "acme",
                        '"WALSHADOW_TEST_ACME"."public"."walshadow_heartbeat"',
                        "globex",
                        '"WALSHADOW_TEST_GLOBEX"."public"."walshadow_heartbeat"',
                    ],
                )
                now = observed[-1][1] + elapsed
                with patch.object(exporter.time, "time", return_value=now):
                    data = generate_latest(registry)
                    for tenant, ts in observed:
                        self.assertEqual(
                            registry.get_sample_value(
                                "heartbeat_freshness_seconds", {"tenant": tenant}
                            ),
                            now - ts,
                        )
                        self.assertEqual(
                            registry.get_sample_value(
                                "heartbeat_probe_success", {"tenant": tenant}
                            ),
                            1,
                        )
                subprocess.run(["promtool", "check", "metrics"], input=data, check=True)

    def test_grants(self):
        self.assertEqual(
            self.sql(
                "acme",
                "SET ROLE walshadow_repl; SELECT count(*) FROM public.walshadow_heartbeat;",
            ).stdout,
            "1\n",
        )
        for statement in (
            "SELECT ts FROM public.walshadow_heartbeat",
            "DELETE FROM public.walshadow_heartbeat",
            "UPDATE public.walshadow_heartbeat SET id = 1",
            "INSERT INTO public.walshadow_heartbeat VALUES (2, now())",
            "CREATE TABLE public.unrelated (id integer)",
        ):
            with self.subTest(statement=statement):
                result = self.sql("acme", f"SET ROLE {ROLE}; {statement};", check=False)
                self.assertIn("permission denied", result.stderr)

    def test_missing_row_and_lock_do_not_stop_other_tenants(self):
        with subprocess.Popen(
            ["psql", "-XwqAt", "-d", "acme"],
            env=self.env,
            text=True,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
        ) as locker:
            try:
                locker.stdin.write(
                    "BEGIN; SELECT id FROM public.walshadow_heartbeat FOR UPDATE;\n"
                )
                locker.stdin.flush()
                self.assertTrue(select.select([locker.stdout], [], [], 3)[0])
                self.assertEqual(locker.stdout.readline(), "1\n")
                start = time.monotonic()
                self.assert_partial_failure("write_failed")
                self.assertLess(time.monotonic() - start, 2)
            finally:
                locker.communicate("ROLLBACK;\n", timeout=3)
        self.sql("acme", "DELETE FROM public.walshadow_heartbeat;")
        try:
            self.assert_partial_failure("missing_row")
        finally:
            self.sql(
                "acme", "INSERT INTO public.walshadow_heartbeat VALUES (1, now());"
            )

    def assert_partial_failure(self, reason):
        before = self.timestamp("globex_db")
        result = subprocess.run(
            self.command("once"),
            env=self.env,
            check=False,
            timeout=6,
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stderr, "")
        self.assertCountEqual(
            result.stdout.splitlines(),
            [f"tenant=acme heartbeat={reason}", "tenant=globex heartbeat=ok"],
        )
        self.assertGreater(self.timestamp("globex_db"), before)

    def test_tls_and_credentials_are_required(self):
        before = self.timestamp("acme")
        for field in ("sslrootcert", "passfile"):
            with self.subTest(field=field):
                source = self.config["source"] | {field: str(self.work / "missing")}
                policy = self.work / "missing-file.toml"
                policy.write_text(
                    self.authorization.read_text().replace(
                        self.config["source"][field], source[field]
                    )
                )
                client = writer.Writer(policy, self.config | {"source": source})
                self.assertFalse(client.write("acme"))
        self.assertEqual(self.timestamp("acme"), before)

    def test_invalid_source_and_duplicate_database_do_not_write(self):
        config = self.config_path.read_text()
        for replacement in (
            config.replace('"staging"', '"production"'),
            config.replace('dbname = "globex_db"', 'dbname = "acme"'),
            config.replace('"WALSHADOW_TEST_GLOBEX"', '"WALSHADOW_TEST_ACME"'),
            config.replace('"127.0.0.1"', '"127.0.0.1,second-host"'),
            config.replace("[source]", '[source]\nuser = "postgres"'),
            config.replace(self.env["PGPORT"], "65536"),
            config.replace(self.config["source"]["passfile"], "relative"),
            config.replace(self.config["source"]["sslrootcert"], r"/redacted\u0000"),
            config.replace('dbname = "globex_db"', ""),
            config.replace('view = "walshadow_heartbeat"', 'view = "other"'),
            config.replace('dbname = "globex_db"', 'dbname = "secret=redacted"'),
            config.replace("[views.globex]", "[views.default]"),
        ):
            with self.subTest():
                invalid = self.work / "invalid.toml"
                invalid.write_text(replacement)
                self.assert_rejected(
                    invalid, "once", "--authorization", self.authorization
                )

    def test_explicit_table_selection(self):
        fragment = subprocess.check_output(
            [
                sys.executable,
                "-I",
                "-S",
                ROOT / "writer.py",
                self.config_path,
                "tables",
            ],
            env=self.env,
            text=True,
            cwd=self.work,
        )
        tables = tomllib.loads(fragment)["tenant"]
        self.assertEqual(tables.keys(), self.databases.keys())
        for spec in tables.values():
            self.assertEqual(
                spec["table"]["public"],
                {"walshadow_heartbeat": {"replicate": True, "initial_load": "copy"}},
            )
        config = self.work / "walshadow.toml"
        config.write_text(
            '[source]\nhost="127.0.0.1"\nuser="walshadow_repl"\ndbname="postgres"\nsslmode="verify-full"\n[tenants]\n'
        )
        fragments = config.with_suffix(".d")
        fragments.mkdir()
        for tenant, view in self.config["views"].items():
            (fragments / f"60-tenant-{tenant}.toml").write_text(
                f"""
[tenant.{tenant}]
dbname = "{view["dbname"]}"
[tenant.{tenant}.stream]
replicate_all = false
[tenant.{tenant}.destination]
kind = "snowflake"
[tenant.{tenant}.snowflake]
account_url = "https://acme-test.snowflakecomputing.com"
user = "REPLICATOR"
role = "REPLICATION"
warehouse = "WALSHADOW_TEST_WH"
database = "{view["database"]}"
[tenant.{tenant}.snowflake.auth]
method = "oauth"
token_file = "{self.work}/unused"
[tenant.{tenant}.snowflake.state]
directory = "{self.work}/{tenant}"
max_bytes = 10737418240
[tenant.{tenant}.snowflake.stage]
bucket = "test-replication"
prefix = "{tenant}"
region = "us-east-1"
name = "{view["database"]}.WALSHADOW_INTERNAL.LOAD_STAGE"
"""
            )
        (fragments / "80-heartbeats.toml").write_text(fragment)
        subprocess.run(
            ["walshadow-stream", "validate", "--config", config],
            env=self.env,
            check=True,
            timeout=5,
        )
