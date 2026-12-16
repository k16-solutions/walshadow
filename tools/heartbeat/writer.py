import argparse
import itertools
import math
import os
import re
import select
import signal
import stat
import subprocess
import sys
import time
import tomllib
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from threading import TIMEOUT_MAX, Event

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from monitoring.exporter import validate_config

DEFAULT_INTERVAL = 15
WRITE_TIMEOUT = 5
LOGIN = "walshadow_heartbeat_writer"
UPDATE = rf"""
BEGIN;
SELECT 1 AS authorized
FROM pg_catalog.pg_roles AS r
WHERE rolname = '{LOGIN}' AND current_user = rolname AND session_user = rolname
  AND pg_catalog.current_database() = :'expected_db'
  AND rolcanlogin AND NOT rolinherit AND NOT rolsuper AND NOT rolcreatedb
  AND NOT rolcreaterole AND NOT rolreplication AND NOT rolbypassrls
  AND NOT EXISTS (SELECT FROM pg_catalog.pg_auth_members WHERE member = r.oid)
  AND NOT pg_catalog.has_database_privilege(pg_catalog.current_database(), 'CREATE')
  AND NOT pg_catalog.has_schema_privilege('public', 'CREATE')
  AND NOT pg_catalog.has_table_privilege('public.walshadow_heartbeat',
      'SELECT, UPDATE, DELETE, TRUNCATE, TRIGGER')
  AND NOT pg_catalog.has_any_column_privilege('public.walshadow_heartbeat', 'INSERT, REFERENCES')
  AND NOT pg_catalog.has_column_privilege('public.walshadow_heartbeat', 'ts', 'SELECT')
  AND NOT pg_catalog.has_column_privilege('public.walshadow_heartbeat', 'id', 'UPDATE')
\gset
UPDATE ONLY public.walshadow_heartbeat
SET ts = pg_catalog.clock_timestamp()
WHERE id = 1 RETURNING id;
COMMIT;
SELECT 'committed';
"""


def targets(config):
    source = config["source"]
    if not isinstance(source, dict) or source.keys() != {
        "environment",
        "host",
        "port",
        "passfile",
        "sslrootcert",
    }:
        raise ValueError("Set only the source fields in example.toml")
    if source["environment"] not in ("demo", "staging"):
        raise ValueError("Use an authorized demo or staging source only")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9.-]*", source["host"]):
        raise ValueError("Set a single PostgreSQL hostname")
    if type(source["port"]) is not int or not 1 <= source["port"] <= 65535:
        raise ValueError("Set a valid PostgreSQL port")
    if not all(
        "\0" not in source[key] and Path(source[key]).is_absolute()
        for key in ("passfile", "sslrootcert")
    ):
        raise ValueError("Use absolute paths for passfile and sslrootcert")
    views = config["views"]
    tenants, _ = validate_config(config)
    databases = {}
    destinations = set()
    for tenant in tenants:
        view = views[tenant]
        if tenant == "default":
            raise ValueError("Use a non-reserved Walshadow tenant id")
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,63}", view["dbname"]):
            raise ValueError("Set a source database name for each tenant")
        if view["view"] != "walshadow_heartbeat" or not re.fullmatch(
            r"[a-zA-Z0-9_]+", view["database"]
        ):
            raise ValueError("Configure the replicated walshadow_heartbeat view")
        databases[tenant] = view["dbname"]
        destinations.add(view["database"].upper())
    if len(set(databases.values())) != len(views) or len(destinations) != len(views):
        raise ValueError("Give each tenant distinct source and destination databases")
    return databases


class Writer:
    def __init__(self, path, config):
        self.databases = targets(config)
        self.interval = config.get("interval_seconds", DEFAULT_INTERVAL)
        if (
            type(self.interval) is not int
            or not DEFAULT_INTERVAL <= self.interval <= TIMEOUT_MAX
        ):
            raise ValueError(
                "Set interval_seconds to an integer of at least 15 seconds"
            )
        self.sessions = {}
        if path is None or not path.is_absolute():
            raise ValueError(
                "Supply --authorization with an absolute operator file path"
            )
        with path.open("rb") as f:
            info = os.fstat(f.fileno())
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_uid not in (0, os.geteuid())
                or info.st_mode & 0o022
            ):
                raise ValueError("Protect the operator authorization file")
            policy = tomllib.load(f)
        expected = {
            "user": LOGIN,
            "source": config["source"],
            "databases": self.databases,
        }
        if policy != expected or type(policy["source"]["port"]) is not int:
            raise ValueError(
                "Source or tenant databases not authorized for heartbeat writes"
            )
        source = policy["source"]
        self.env = {
            "PATH": os.environ["PATH"],
            "PGHOST": source["host"],
            "PGPORT": str(source["port"]),
            "PGUSER": LOGIN,
            "PGPASSFILE": source["passfile"],
            "PGSSLMODE": "verify-full",
            "PGSSLROOTCERT": source["sslrootcert"],
            "PGGSSENCMODE": "disable",
            "PGSSLCERTMODE": "disable",
            "PGREQUIREAUTH": "scram-sha-256",
            "PGCHANNELBINDING": "require",
            "PGCONNECT_TIMEOUT": "2",
            "PGAPPNAME": "walshadow-heartbeat",
            "PGOPTIONS": "-c statement_timeout=2000 -c lock_timeout=500 -c search_path=pg_catalog",
        }

    def close(self):
        while self.sessions:
            _, client = self.sessions.popitem()
            with client:
                client.kill()

    def write(self, tenant):
        database = self.databases[tenant]
        client = self.sessions.pop(tenant, None)
        deadline = time.monotonic() + WRITE_TIMEOUT
        try:
            if client is None:
                client = subprocess.Popen(
                    [
                        "psql",
                        "-XwqAt",
                        "-v",
                        "ON_ERROR_STOP=1",
                        "-v",
                        f"expected_db={database}",
                    ],
                    env=self.env | {"PGDATABASE": database},
                    bufsize=0,
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.DEVNULL,
                )
            client.stdin.write(UPDATE.encode())
            reply = bytearray()
            while not reply.endswith(b"committed\n"):
                remaining = deadline - time.monotonic()
                if (
                    remaining <= 0
                    or not select.select([client.stdout], [], [], remaining)[0]
                ):
                    raise TimeoutError
                chunk = os.read(client.stdout.fileno(), 64)
                if not chunk or len(reply) + len(chunk) > len(b"1\ncommitted\n"):
                    raise OSError
                reply.extend(chunk)
            if reply not in (b"1\ncommitted\n", b"committed\n"):
                raise OSError
            status = "ok" if reply.startswith(b"1\n") else "missing_row"
            self.sessions[tenant] = client
        except TimeoutError:
            status = "timeout"
        except OSError:
            status = "write_failed"
        finally:
            if client is not None and tenant not in self.sessions:
                with client:
                    client.kill()
        print(f"tenant={tenant} heartbeat={status}", flush=True)
        return status == "ok"


def main():
    parser = argparse.ArgumentParser(
        description="Write source heartbeats in authorized demo or staging databases.",
        epilog=(
            "Apply role.sql once per source, provision its login separately, then "
            "apply install.sql with psql -v replication_role=NAME in each tenant. "
            "Install tables output as a Walshadow config fragment. Use the same TOML "
            "with monitoring/exporter.py for read-only Snowflake probes."
        ),
    )
    parser.add_argument("config", type=Path)
    parser.add_argument(
        "--authorization",
        type=Path,
        help="For once and run, supply a separately provisioned operator file, see authorization.example.toml",
    )
    parser.add_argument(
        "action",
        choices=("tables", "once", "run"),
        help="Print replication rules, write once, or update each row every interval_seconds (default 15)",
    )
    args = parser.parse_args()
    try:
        with args.config.open("rb") as f:
            config = tomllib.load(f)
    except (OSError, ValueError):
        parser.error("Unable to read heartbeat TOML, see example.toml")
    try:
        if args.action == "tables":
            for tenant in targets(config):
                print(f"[tenant.{tenant}.table.public.walshadow_heartbeat]")
                print('replicate = true\ninitial_load = "copy"')
            return 0
        writer = Writer(args.authorization, config)
    except (OSError, tomllib.TOMLDecodeError, UnicodeDecodeError):
        parser.error("Unable to read operator authorization TOML")
    except (KeyError, TypeError):
        parser.error(
            "Invalid or missing heartbeat configuration field, see example.toml"
        )
    except ValueError as error:
        parser.error(str(error))
    stop = Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    delay = writer.interval / len(writer.databases)
    with (
        closing(writer),
        ThreadPoolExecutor(max_workers=math.ceil(WRITE_TIMEOUT / delay) + 1) as pool,
    ):
        if args.action == "once":
            jobs = [pool.submit(writer.write, tenant) for tenant in writer.databases]
            return int(not all(job.result() for job in jobs))
        deadline = time.monotonic()
        tenants = itertools.cycle(writer.databases)
        pending = {}
        while not stop.is_set():
            tenant = next(tenants)
            if tenant not in pending or pending[tenant].done():
                pending[tenant] = pool.submit(writer.write, tenant)
            deadline = max(deadline + delay, time.monotonic())
            stop.wait(deadline - time.monotonic())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
