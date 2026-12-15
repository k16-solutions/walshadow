import json
import os
import subprocess
import sys
from collections import Counter
from difflib import SequenceMatcher
from functools import cache
from pathlib import Path
from typing import NamedTuple

RULES = Path(__file__).with_name("rules.yml").resolve()
LINTS = (
    "clippy::unwrap_used",
    "clippy::expect_used",
    "clippy::panic",
    "clippy::indexing_slicing",
    "clippy::cast_possible_truncation",
)


class Finding(NamedTuple):
    path: Path
    line: int
    column: int
    end: int
    end_column: int
    rule: str
    message: str


def clippy(root):
    command = [
        "cargo", "clippy", "--quiet", "--locked", "-p", "walshadow",
        "--lib", "--bins", "--message-format=json", "--",
        *(f"--force-warn={lint}" for lint in LINTS),
    ]
    result = subprocess.run(
        command, cwd=root, stdout=subprocess.PIPE, text=True,
        env={**os.environ, "CLIPPY_CONF_DIR": str(root)},
    )
    finished = False
    for line in result.stdout.splitlines():
        event = json.loads(line)
        if event["reason"] == "build-finished":
            finished = event["success"]
        if event["reason"] != "compiler-message":
            continue
        diagnostic = event["message"]
        if diagnostic["level"] == "error":
            print(diagnostic["rendered"], file=sys.stderr)
        rule = (diagnostic["code"] or {}).get("code")
        if rule not in LINTS:
            continue
        for span in diagnostic["spans"]:
            if not span["is_primary"]:
                continue
            path = Path(os.path.normpath(span["file_name"]))
            if path.parts[0] != "src":
                continue
            modules = {*path.parts[1:-1], path.stem}
            if modules.intersection({"decode", "emit", "ch", "emitter_config", "snowflake"}):
                yield Finding(
                    path, span["line_start"], span["column_start"],
                    span["line_end"], span["column_end"], rule, diagnostic["message"],
                )
    result.check_returncode()
    if not finished:
        raise SystemExit(f"Incomplete Clippy run in {root}")


def semgrep(root):
    command = [
        "osemgrep", "scan", "--experimental", "--metrics=off", "--disable-version-check",
        "--disable-nosem", "--no-git-ignore", "--no-rewrite-rule-ids", "--max-target-bytes=0",
        "--optimizations=none", "--quiet", "--strict", "--error", "--json", "--jobs=2",
        "--config", RULES, "src",
    ]
    result = subprocess.run(command, cwd=root, stdout=subprocess.PIPE, text=True)
    if not result.stdout:
        result.check_returncode()
    report = json.loads(result.stdout)
    if report["errors"] or result.returncode != int(bool(report["results"])):
        for error in report["errors"]:
            print(f"{error.get('path', RULES)}: {error['type']}", file=sys.stderr)
        raise SystemExit(f"Semgrep scan failed (exit {result.returncode})")
    expected = {p.relative_to(root) for p in (root / "src").rglob("*.rs")}
    skipped = expected.difference(map(Path, report["paths"]["scanned"]))
    if not expected or skipped:
        raise SystemExit(f"Incomplete Semgrep scan of src: {sorted(skipped)}")
    for hit in report["results"]:
        yield Finding(
            Path(hit["path"]), hit["start"]["line"], hit["start"]["col"],
            hit["end"]["line"], hit["end"]["col"], hit["check_id"], hit["extra"]["message"],
        )


def scan(root):
    results = [*clippy(root), *semgrep(root)]
    counts = Counter(hit.rule for hit in results)
    print(root, ", ".join(f"{key}={counts[key]}" for key in sorted(counts)), flush=True)
    return results


def introduced(base, head):
    previous = Counter(scan(base))

    @cache
    def unchanged(path):
        if not (base / path).is_file():
            return []
        old = (base / path).read_bytes().splitlines()
        new = (head / path).read_bytes().splitlines()
        return SequenceMatcher(None, old, new, autojunk=False).get_matching_blocks()

    for hit in scan(head):
        for old, new, length in unchanged(hit.path):
            if new < hit.line and hit.end <= new + length:
                shift = old - new
                before = hit._replace(line=hit.line + shift, end=hit.end + shift)
                if previous[before]:
                    previous[before] -= 1
                    break
        else:
            yield hit


if __name__ == "__main__":
    failures = sorted(introduced(Path(sys.argv[1]).resolve(), Path.cwd()))
    for hit in failures:
        print(f"{hit.path}:{hit.line}:{hit.column}: {hit.rule}: {hit.message}")
    print(f"{len(failures)} new defensive lint findings")
    sys.exit(int(bool(failures)))
