#!/usr/bin/env python3
"""Fail when a skill's vendored wheel does not match a wheel built from its source.

Usage: check_wheel_matches_source.py [--offline] <skill dir>

Builds the skill's wheel from source with `uv build --wheel` into a temporary folder and
compares it with vendor/wheels/<name>-<version>-*.whl file by file: the same member
names and the same bytes. Zip timestamps are ignored, so the check needs no
reproducible build. Pass --offline inside the air gap, where uv must not download the
build backend.
"""

from __future__ import annotations

import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path


def _members(wheel: Path) -> dict[str, bytes]:
    with zipfile.ZipFile(wheel) as zf:
        return {i.filename: zf.read(i) for i in zf.infolist() if not i.is_dir()}


def main(argv: list[str]) -> int:
    args = argv[1:]
    offline = "--offline" in args
    args = [a for a in args if a != "--offline"]
    if len(args) != 1:
        print(__doc__, file=sys.stderr)
        return 2
    skill = Path(args[0]).resolve()
    with tempfile.TemporaryDirectory() as tmp:
        build = subprocess.run(
            ["uv", "build", "--wheel", *(["--offline"] if offline else []), "--out-dir", tmp, str(skill)],
            capture_output=True,
            text=True,
        )
        if build.returncode != 0:
            print(build.stdout + build.stderr, file=sys.stderr)
            return 1
        built = sorted(Path(tmp).glob("*.whl"))
        if len(built) != 1:
            print(f"error: expected one built wheel, got {built}", file=sys.stderr)
            return 1
        vendored = skill / "vendor" / "wheels" / built[0].name
        if not vendored.is_file():
            print(f"error: {vendored} is missing; vendor the wheel built from source.", file=sys.stderr)
            return 1
        new, old = _members(built[0]), _members(vendored)
    problems = [f"only in the source build: {n}" for n in sorted(new.keys() - old.keys())]
    problems += [f"only in the vendored wheel: {n}" for n in sorted(old.keys() - new.keys())]
    problems += [f"content differs: {n}" for n in sorted(new.keys() & old.keys()) if new[n] != old[n]]
    if problems:
        print(f"error: {vendored.name} does not match its source:", file=sys.stderr)
        for p in problems:
            print(f"  - {p}", file=sys.stderr)
        print("Rebuild it with `uv build --wheel` and update vendor/wheels/SHA256SUMS.", file=sys.stderr)
        return 1
    print(f"ok: {vendored.name} matches its source ({len(new)} files)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
