import re
import subprocess
import sys
import tomllib
from datetime import UTC, date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory


def audit_exceptions(entries, today):
    args = []
    for entry in entries:
        if not isinstance(entry, dict) or set(entry) != {"id", "reason"}:
            raise ValueError("Use { id, reason } for each deny.toml advisory exception")
        advisory = entry["id"]
        if not re.fullmatch(r"RUSTSEC-[0-9]{4}-[0-9]{4}", advisory):
            raise ValueError(f"Invalid RustSec advisory ID {advisory!r}")
        reason = entry["reason"]
        match = re.fullmatch(r"(.+) \(expires ([0-9]{4}-[0-9]{2}-[0-9]{2})\)", reason)
        if not match or not match[1].strip():
            raise ValueError(f"Give {advisory} a reason ending in (expires YYYY-MM-DD)")
        if date.fromisoformat(match[2]) <= today:
            raise ValueError(f"Remove expired exception for {advisory} ({match[2]})")
        print(f"Ignoring {advisory} under deny.toml policy. {reason}", flush=True)
        args.extend(["--ignore", advisory])
    return args


if __name__ == "__main__":
    with Path("deny.toml").open("rb") as config:
        entries = tomllib.load(config)["advisories"].get("ignore", [])
    exceptions = audit_exceptions(entries, datetime.now(UTC).date())
    lockfile = Path(sys.argv[1] if len(sys.argv) > 1 else "Cargo.lock").resolve(strict=True)
    with TemporaryDirectory() as directory:
        result = subprocess.run(
            ["cargo", "audit", "--file", lockfile, "--deny", "warnings", *exceptions],
            cwd=directory,
        )
    raise SystemExit(result.returncode)
