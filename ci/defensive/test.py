import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent


def check(base, head, expected, error=""):
    run = subprocess.run(
        [sys.executable, HERE / "check.py", base], cwd=head,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    actual = re.findall(r"^(src/[^:]+):(\d+):\d+: (\S+): .+$", run.stdout, re.MULTILINE)
    if (
        run.returncode != int(bool(expected or error))
        or sorted(actual) != sorted(expected)
        or error not in run.stdout
    ):
        print(run.stdout, end="")
        raise SystemExit(f"Expected {error or expected}, got {actual} with exit {run.returncode}")
    outcome = error or f"{len(actual)} fixture diagnostics"
    print(f"Verified {outcome} and exit {run.returncode}", flush=True)


with tempfile.TemporaryDirectory() as temp:
    base = Path(temp) / "base"
    head = Path(temp) / "head"
    src = base / "src"
    (src / "decode").mkdir(parents=True)
    (src / "emit").mkdir()
    (src / "snowflake").mkdir()
    (base / "Cargo.toml").write_text(
        '[workspace]\n[package]\nname = "walshadow"\nversion = "0.0.0"\nedition = "2024"\n'
    )
    (src / "lib.rs").write_text("pub mod decode; pub mod emit; pub mod ch; pub mod snowflake;\n")
    subprocess.run(["cargo", "generate-lockfile", "--offline"], cwd=base, check=True)
    old = "pub fn old(x: Option<u8>) -> u8 { x.unwrap() }\n"
    (src / "decode/mod.rs").write_text(old)
    (src / "ch.rs").write_text("pub type Number = u8;\npub fn narrow(x: Number) -> u8 { x as u8 }\n")
    (src / "emit/mod.rs").write_text("")
    (src / "snowflake/mod.rs").write_text("")
    shutil.copytree(base, head)
    src = head / "src"
    (src / "decode/mod.rs").write_text("\n" + old + "pub fn safe(x: &[u8]) -> Option<&u8> { x.first() }\n")
    shutil.copy(HERE / "pass.rs", src / "policy.rs")
    check(base, head, [])

    shutil.copy(HERE / "fail.rs", src / "policy.rs")
    check(base, head, [
        ("src/policy.rs", str(n + 1), line.split()[-1])
        for n, line in enumerate((HERE / "fail.rs").read_text().splitlines(), 1)
        if line.strip().startswith("// ruleid:")
    ])

    (src / "policy.rs").write_text("fn broken( {{{{")
    check(base, head, [], error="src/policy.rs: Syntax error")
    (src / "policy.rs").unlink()
    (src / "decode/mod.rs").write_text(
        "pub fn new(x: Option<u8>) -> u8 { x.unwrap() }\n"
        "pub fn read(x: &[u8], i: usize) -> u8 { x[i] }\n"
    )
    (src / "ch.rs").write_text("pub type Number = u64;\npub fn narrow(x: Number) -> u8 { x as u8 }\n")
    (src / "emit/mod.rs").write_text('pub fn fail() { panic!("invalid") }\n')
    (src / "snowflake/mod.rs").write_text('pub fn force(x: Option<u8>) -> u8 { x.expect("value") }\n')
    check(base, head, [
        ("src/decode/mod.rs", "1", "clippy::unwrap_used"),
        ("src/decode/mod.rs", "2", "clippy::indexing_slicing"),
        ("src/ch.rs", "2", "clippy::cast_possible_truncation"),
        ("src/emit/mod.rs", "1", "clippy::panic"),
        ("src/snowflake/mod.rs", "1", "clippy::expect_used"),
    ])
