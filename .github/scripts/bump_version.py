#!/usr/bin/env python3
"""Check or bump the shared SemVer 2.0.0 version (X.Y.Z or X.Y.Z-rc.N) across both skills.

Python package files and wheels use PEP 440 (X.Y.ZrcN); the README badge escapes '-'.

Usage:
  python3 .github/scripts/bump_version.py --check
  python3 .github/scripts/bump_version.py --self-test
  python3 .github/scripts/bump_version.py <major|minor|patch|VERSION> [--dry-run] [--no-wheel]
"""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path
from typing import NamedTuple

REPO_ROOT = Path(__file__).resolve().parents[2]
VERSION_FILE = REPO_ROOT / "VERSION"
README_FILE = REPO_ROOT / "README.md"
SKILLS = (
    ("informatica-to-dbt", "inf2dbt"),
    ("odi-to-dbt", "odi2dbt"),
)
_SEMVER_RE = re.compile(
    r"^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)"
    r"(?:-((?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*)"
    r"(?:\.(?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*))*))?"
    r"(?:\+([0-9a-zA-Z-]+(?:\.[0-9a-zA-Z-]+)*))?$"
)


class SemVer(NamedTuple):
    major: int
    minor: int
    patch: int
    prerelease: str | None = None
    build: str | None = None

    @classmethod
    def parse(cls, raw: str) -> SemVer:
        match = _SEMVER_RE.match(raw.strip())
        if not match:
            raise ValueError(f"Invalid SemVer 2.0.0 string: {raw!r}")
        return cls(
            int(match.group(1)),
            int(match.group(2)),
            int(match.group(3)),
            match.group(4),
            match.group(5),
        )

    def bump(self, part: str) -> SemVer:
        if part == "major":
            return SemVer(self.major + 1, 0, 0)
        if part == "minor":
            return SemVer(self.major, self.minor + 1, 0)
        if part == "patch":
            return SemVer(self.major, self.minor, self.patch + 1)
        raise ValueError(f"Unknown bump part: {part!r}")

    def format(self) -> str:
        base = f"{self.major}.{self.minor}.{self.patch}"
        if self.prerelease:
            base = f"{base}-{self.prerelease}"
        if self.build:
            base = f"{base}+{self.build}"
        return base


_RC_PRERELEASE_RE = re.compile(r"^rc\.([1-9]\d*)$")


def python_version(semver_string: str) -> str:
    ver = SemVer.parse(semver_string)
    if ver.build is not None:
        raise ValueError(f"Build metadata is not supported in Python versions: {ver.format()!r}")
    base = f"{ver.major}.{ver.minor}.{ver.patch}"
    if ver.prerelease is None:
        return base
    match = _RC_PRERELEASE_RE.fullmatch(ver.prerelease)
    if not match:
        raise ValueError(
            f"Unsupported prerelease {ver.prerelease!r} in {ver.format()!r}; "
            "only rc.N (positive integer, no leading zeros) is supported"
        )
    return f"{base}rc{match.group(1)}"


def resolve_target(current: str, spec: str) -> str:
    cur = SemVer.parse(current)
    if spec in ("major", "minor", "patch"):
        return cur.bump(spec).format()
    return SemVer.parse(spec).format()


def _replace_project_version(text: str, new_version: str) -> tuple[str, str]:
    lines = text.splitlines(keepends=True)
    in_project = False
    found: str | None = None
    for idx, line in enumerate(lines):
        stripped = line.strip()
        if stripped.startswith("["):
            in_project = stripped == "[project]"
            continue
        if in_project:
            match = re.match(r'^(version\s*=\s*")([^"]+)(".*)$', line.rstrip("\r\n"))
            if match:
                found = match.group(2)
                eol = "\r\n" if line.endswith("\r\n") else "\n"
                lines[idx] = f"{match.group(1)}{new_version}{match.group(3)}{eol}"
                break
    if found is None:
        raise ValueError("Missing version = '...' under [project]")
    return "".join(lines), found


def _replace_dunder_version(text: str, new_version: str) -> tuple[str, str]:
    match = re.search(r'^(__version__\s*=\s*")([^"]+)(")$', text, re.MULTILINE)
    if not match:
        raise ValueError("Missing __version__ = '...'")
    updated = (
        text[: match.start()]
        + f"{match.group(1)}{new_version}{match.group(3)}"
        + text[match.end() :]
    )
    return updated, match.group(2)


def _replace_uv_lock_version(text: str, pkg: str, new_version: str) -> tuple[str, str]:
    pattern = re.compile(
        rf'(\[\[package\]\]\nname = "{re.escape(pkg)}"\nversion = ")([^"]+)(")',
        re.MULTILINE,
    )
    match = pattern.search(text)
    if not match:
        raise ValueError(f"Missing [[package]] entry for {pkg!r} in uv.lock")
    updated = (
        text[: match.start()]
        + f"{match.group(1)}{new_version}{match.group(3)}"
        + text[match.end() :]
    )
    return updated, match.group(2)


def _replace_readme_badge(text: str, new_version: str) -> tuple[str, str]:
    pattern = re.compile(r"(img\.shields\.io/badge/version-)((?:[^-\s)]|--)+)(-blue)")
    match = pattern.search(text)
    if not match:
        raise ValueError("Missing version badge in README.md")
    # Shields.io escapes a literal dash inside a badge segment as two dashes.
    escaped = new_version.replace("-", "--")
    updated = (
        text[: match.start()] + f"{match.group(1)}{escaped}{match.group(3)}" + text[match.end() :]
    )
    return updated, match.group(2).replace("--", "-")


def check_consistency() -> list[str]:
    problems: list[str] = []
    if not VERSION_FILE.is_file():
        return ["VERSION file is missing at repository root"]
    root_ver = VERSION_FILE.read_text(encoding="utf-8").strip()
    try:
        py_ver = python_version(root_ver)
    except ValueError as exc:
        return [str(exc)]

    for skill, pkg in SKILLS:
        skill_dir = REPO_ROOT / ".agents" / "skills" / skill
        _, pyproj_ver = _replace_project_version(
            (skill_dir / "pyproject.toml").read_text(encoding="utf-8"), py_ver
        )
        if pyproj_ver != py_ver:
            problems.append(
                f"{skill}/pyproject.toml has {pyproj_ver}, expected {py_ver} (VERSION {root_ver})"
            )

        _, init_ver = _replace_dunder_version(
            (skill_dir / "src" / pkg / "__init__.py").read_text(encoding="utf-8"), py_ver
        )
        if init_ver != py_ver:
            problems.append(
                f"{skill}/src/{pkg}/__init__.py has {init_ver}, "
                f"expected {py_ver} (VERSION {root_ver})"
            )

        _, lock_ver = _replace_uv_lock_version(
            (skill_dir / "uv.lock").read_text(encoding="utf-8"), pkg, py_ver
        )
        if lock_ver != py_ver:
            problems.append(
                f"{skill}/uv.lock has {lock_ver}, expected {py_ver} (VERSION {root_ver})"
            )

        wheels = sorted((skill_dir / "vendor" / "wheels").glob(f"{pkg}-*.whl"))
        expected_wheel = f"{pkg}-{py_ver}-py3-none-any.whl"
        names = [w.name for w in wheels]
        if names != [expected_wheel]:
            problems.append(
                f"{skill}/vendor/wheels has {names or 'no app wheel'}, expected [{expected_wheel}]"
            )
    if README_FILE.is_file():
        _, badge_ver = _replace_readme_badge(README_FILE.read_text(encoding="utf-8"), root_ver)
        if badge_ver != root_ver:
            problems.append(f"README.md version badge has {badge_ver}, VERSION has {root_ver}")
    return problems


def apply_bump(target_spec: str, *, dry_run: bool, rebuild_wheel: bool) -> int:
    current = VERSION_FILE.read_text(encoding="utf-8").strip()
    try:
        new_version = resolve_target(current, target_spec)
        new_py_version = python_version(new_version)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    if new_version == current:
        print(f"Version is already {current}", file=sys.stderr)
        return 1

    writes: list[tuple[Path, str, str]] = [(VERSION_FILE, f"{new_version}\n", new_version)]
    if README_FILE.is_file():
        new_readme, _ = _replace_readme_badge(README_FILE.read_text(encoding="utf-8"), new_version)
        writes.append((README_FILE, new_readme, new_version))
    for skill, pkg in SKILLS:
        skill_dir = REPO_ROOT / ".agents" / "skills" / skill
        pyproject = skill_dir / "pyproject.toml"
        new_pyproj, _ = _replace_project_version(
            pyproject.read_text(encoding="utf-8"), new_py_version
        )
        writes.append((pyproject, new_pyproj, new_py_version))

        init_py = skill_dir / "src" / pkg / "__init__.py"
        new_init, _ = _replace_dunder_version(init_py.read_text(encoding="utf-8"), new_py_version)
        writes.append((init_py, new_init, new_py_version))

        uv_lock = skill_dir / "uv.lock"
        new_lock, _ = _replace_uv_lock_version(
            uv_lock.read_text(encoding="utf-8"), pkg, new_py_version
        )
        writes.append((uv_lock, new_lock, new_py_version))

    for path, content, written in writes:
        rel = path.relative_to(REPO_ROOT)
        if dry_run:
            print(f"[dry-run] would update {rel}: {current} -> {written}")
        else:
            path.write_text(content, encoding="utf-8")
            print(f"updated {rel}: {current} -> {written}")

    if not dry_run and rebuild_wheel:
        subprocess.run(["make", "wheel"], cwd=REPO_ROOT, check=True)

    if not dry_run:
        problems = check_consistency() if rebuild_wheel else []
        if problems:
            for problem in problems:
                print(f"error: {problem}", file=sys.stderr)
            return 1
        print(
            f"Next steps: merge v{new_version} to main, "
            "then run the Release workflow (gh workflow run release.yml --ref main)"
        )
    return 0


def _self_test() -> int:
    assert resolve_target("0.1.0", "patch") == "0.1.1"
    assert resolve_target("0.1.0", "minor") == "0.2.0"
    assert resolve_target("0.1.0", "major") == "1.0.0"
    assert resolve_target("0.1.0", "1.2.3-rc.1") == "1.2.3-rc.1"
    assert python_version("0.1.0") == "0.1.0"
    assert python_version("0.2.0-rc.1") == "0.2.0rc1"
    assert python_version("0.2.0-rc.10") == "0.2.0rc10"
    for bad in ("v0.1.0", "01.0.0", "1.2", "1.2.3.4", ""):
        try:
            SemVer.parse(bad)
        except ValueError:
            continue
        raise AssertionError(f"Expected ValueError for {bad!r}")
    for bad in ("0.2.0-beta.1", "0.2.0-rc", "0.2.0-rc.0", "0.2.0-rc.01", "1.0.0+build"):
        try:
            python_version(bad)
        except ValueError:
            continue
        raise AssertionError(f"Expected ValueError from python_version for {bad!r}")
    badge = "[![Version](https://img.shields.io/badge/version-0.1.0-blue)](VERSION)"
    updated, old = _replace_readme_badge(badge, "0.2.0")
    assert old == "0.1.0" and "badge/version-0.2.0-blue" in updated
    updated, old = _replace_readme_badge(updated, "0.2.0-rc.1")
    assert old == "0.2.0" and "badge/version-0.2.0--rc.1-blue" in updated
    updated, old = _replace_readme_badge(updated, "0.2.0")
    assert old == "0.2.0-rc.1" and "badge/version-0.2.0-blue" in updated
    print("bump_version self-test: passed")
    return 0


def main(argv: list[str]) -> int:
    args = argv[1:]
    if args == ["--self-test"]:
        return _self_test()
    if args == ["--check"]:
        problems = check_consistency()
        for problem in problems:
            print(f"error: {problem}", file=sys.stderr)
        if problems:
            return 1
        print(f"version consistent: {VERSION_FILE.read_text(encoding='utf-8').strip()}")
        return 0
    dry_run = "--dry-run" in args
    no_wheel = "--no-wheel" in args
    positional = [a for a in args if a not in ("--dry-run", "--no-wheel")]
    if len(positional) != 1 or positional[0].startswith("-"):
        print(__doc__.strip(), file=sys.stderr)
        return 2
    return apply_bump(positional[0], dry_run=dry_run, rebuild_wheel=not no_wheel)


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
