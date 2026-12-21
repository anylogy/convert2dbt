#!/usr/bin/env python3
"""Refresh pinned runtime and uv.lock dependencies across both skills together.

Usage:
  python3 .github/scripts/refresh_runtime.py [name==version ...]
  python3 .github/scripts/refresh_runtime.py --self-test

Without package arguments, regenerate requirements-runtime.lock.txt in both skills from
requirements-runtime.in and uv.lock (the same as running lock_runtime_requirements.sh).
With exact name==version arguments, update only those packages and keep every other pin.
This command needs PyPI access on a connected Linux x86_64 host; never run it air-gapped.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SKILLS = ("informatica-to-dbt", "odi-to-dbt")
TRACKED_FILES = (
    "requirements-runtime.in",
    "requirements-runtime.lock.txt",
    "uv.lock",
    "vendor/dbt_packages/SHA256SUMS",
    "vendor/SBOM.cdx.json",
    "vendor/THIRD_PARTY_LICENSES.md",
)

_NAME_PART = r"[A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?"
_VER_PART = (
    r"(?:[0-9]+!)?[0-9]+(?:\.[0-9]+)*"
    r"(?:(?:a|b|rc)[0-9]+)?"
    r"(?:\.post[0-9]+)?"
    r"(?:\.dev[0-9]+)?"
    r"(?:\+[A-Za-z0-9]+(?:\.[A-Za-z0-9]+)*)?"
)
_NAME_RE = re.compile(rf"^{_NAME_PART}$")
_VERSION_RE = re.compile(rf"^{_VER_PART}$")
_IN_PIN_RE = re.compile(rf"^({_NAME_PART})(\s*==\s*)([^\s;#\\]+)(.*)$")
_IN_ANY_SPEC_RE = re.compile(rf"^({_NAME_PART})(?:\s*\[[^\]]*\])?\s*(?:==|~=|===|[<>!=]=?)")
_LOCK_PIN_RE = re.compile(rf"^({_NAME_PART})==([^\s;\\]+)")


class RefreshError(Exception):
    """Fail-closed error raised during validation, execution, or verification."""


def normalize_name(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def parse_specs(raw_specs: list[str]) -> dict[str, str]:
    specs: dict[str, str] = {}
    for raw in raw_specs:
        parts = raw.split("==")
        if len(parts) != 2:
            raise RefreshError(f"invalid package spec {raw!r}: expected exact name==version")
        name, version = parts
        if not _NAME_RE.fullmatch(name) or not _VERSION_RE.fullmatch(version):
            raise RefreshError(f"invalid package spec {raw!r}: expected exact name==version")
        norm = normalize_name(name)
        if norm in specs:
            raise RefreshError(f"duplicate package '{norm}' in PKG")
        specs[norm] = version
    return specs


def _add_pin(pins: dict[str, list[str]], name: str, version: str) -> None:
    norm = normalize_name(name)
    versions = pins.setdefault(norm, [])
    if version not in versions:
        versions.append(version)
        versions.sort()


def parse_requirements_in(path: Path) -> dict[str, list[str]]:
    pins: dict[str, list[str]] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        stripped = raw.strip()
        if not stripped or stripped.startswith("#") or stripped.startswith("-"):
            continue
        match = _IN_PIN_RE.match(stripped)
        if match:
            _add_pin(pins, match.group(1), match.group(3))
            continue
        other = _IN_ANY_SPEC_RE.match(stripped)
        if other:
            _add_pin(pins, other.group(1), "<non-exact>")
    return pins


def parse_requirements_lock(path: Path) -> dict[str, list[str]]:
    pins: dict[str, list[str]] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        match = _LOCK_PIN_RE.match(raw)
        if match:
            _add_pin(pins, match.group(1), match.group(2))
    return pins


def parse_uv_lock(path: Path) -> dict[str, list[str]]:
    data = tomllib.loads(path.read_text(encoding="utf-8"))
    pins: dict[str, list[str]] = {}
    for pkg in data.get("package", []):
        if isinstance(pkg, dict) and "name" in pkg and "version" in pkg:
            _add_pin(pins, str(pkg["name"]), str(pkg["version"]))
    return pins


def rewrite_requirements_in(path: Path, specs: dict[str, str]) -> bool:
    original = path.read_text(encoding="utf-8")
    out: list[str] = []
    changed = False
    for line in original.splitlines(keepends=True):
        eol = "\r\n" if line.endswith("\r\n") else ("\n" if line.endswith("\n") else "")
        body = line[: len(line) - len(eol)] if eol else line
        match = _IN_PIN_RE.match(body)
        if match:
            name, op, old_ver, rest = match.groups()
            norm = normalize_name(name)
            if norm in specs and specs[norm] != old_ver:
                out.append(f"{name}{op}{specs[norm]}{rest}{eol}")
                changed = True
                continue
        else:
            other = _IN_ANY_SPEC_RE.match(body.strip())
            if other and normalize_name(other.group(1)) in specs:
                raise RefreshError(
                    f"{path}: '{other.group(1)}' is not an exact '==' pin"
                )
        out.append(line)
    if changed:
        path.write_text("".join(out), encoding="utf-8")
    return changed


@dataclass(frozen=True)
class _SkillPins:
    req_in: dict[str, list[str]]
    req_lock: dict[str, list[str]]
    uv_lock: dict[str, list[str]]


def _read_skill_pins(skill_dir: Path) -> _SkillPins:
    return _SkillPins(
        req_in=parse_requirements_in(skill_dir / "requirements-runtime.in"),
        req_lock=parse_requirements_lock(skill_dir / "requirements-runtime.lock.txt"),
        uv_lock=parse_uv_lock(skill_dir / "uv.lock"),
    )


class _Backup:
    """Snapshot tracked files and vendor/wheels (excluding vendor/wheels/runtime)."""

    def __init__(self, skills_dir: Path, backup_root: Path) -> None:
        self._skills_dir = skills_dir
        self._backup_root = backup_root
        self._files: dict[Path, Path | None] = {}
        self._wheels_existed: dict[str, bool] = {}
        self._wheel_dirs: dict[str, set[Path]] = {s: set() for s in SKILLS}
        self._wheel_files: dict[str, dict[Path, Path]] = {s: {} for s in SKILLS}

    def capture(self) -> None:
        for skill in SKILLS:
            skill_dir = self._skills_dir / skill
            for rel in TRACKED_FILES:
                src = skill_dir / rel
                if src.is_file():
                    dst = self._backup_root / skill / "files" / rel
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(src, dst)
                    self._files[src] = dst
                else:
                    self._files[src] = None

            wheels_dir = skill_dir / "vendor" / "wheels"
            self._wheels_existed[skill] = wheels_dir.is_dir()
            saved_dirs: set[Path] = set()
            saved_files: dict[Path, Path] = {}
            if wheels_dir.is_dir():
                for root_str, dirs, files in os.walk(
                    wheels_dir, topdown=True, followlinks=False
                ):
                    root = Path(root_str)
                    if root == wheels_dir:
                        dirs[:] = [d for d in dirs if d != "runtime"]
                    for d in dirs:
                        saved_dirs.add((root / d).relative_to(wheels_dir))
                    for name in files:
                        src = root / name
                        if src.is_symlink():
                            raise RefreshError(f"refusing to back up symlink: {src}")
                        rel_path = src.relative_to(wheels_dir)
                        dst = self._backup_root / skill / "wheels" / rel_path
                        dst.parent.mkdir(parents=True, exist_ok=True)
                        shutil.copy2(src, dst)
                        saved_files[rel_path] = dst
            self._wheel_dirs[skill] = saved_dirs
            self._wheel_files[skill] = saved_files

    def restore(self) -> None:
        for src, dst in self._files.items():
            if dst is None:
                if src.exists() or src.is_symlink():
                    src.unlink()
            elif not src.is_file() or src.read_bytes() != dst.read_bytes():
                src.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(dst, src)

        for skill in SKILLS:
            if skill not in self._wheels_existed:
                continue
            wheels_dir = self._skills_dir / skill / "vendor" / "wheels"
            saved_dirs = self._wheel_dirs[skill]
            saved_files = self._wheel_files[skill]
            if wheels_dir.is_dir():
                for root_str, dirs, files in os.walk(
                    wheels_dir, topdown=True, followlinks=False
                ):
                    root = Path(root_str)
                    if root == wheels_dir:
                        dirs[:] = [d for d in dirs if d != "runtime"]
                    for name in files:
                        cur = root / name
                        if cur.relative_to(wheels_dir) not in saved_files:
                            cur.unlink()
                for root_str, dirs, _ in os.walk(
                    wheels_dir, topdown=False, followlinks=False
                ):
                    root = Path(root_str)
                    for d in dirs:
                        cur = root / d
                        rel_dir = cur.relative_to(wheels_dir)
                        if rel_dir == Path("runtime") or rel_dir.parts[0] == "runtime":
                            continue
                        if rel_dir not in saved_dirs:
                            shutil.rmtree(cur, ignore_errors=False)

            if not self._wheels_existed[skill]:
                if wheels_dir.is_dir() and not any(wheels_dir.iterdir()):
                    wheels_dir.rmdir()
                continue

            wheels_dir.mkdir(parents=True, exist_ok=True)
            for rel_dir in sorted(saved_dirs):
                (wheels_dir / rel_dir).mkdir(parents=True, exist_ok=True)
            for rel_path, dst in saved_files.items():
                cur = wheels_dir / rel_path
                if not cur.is_file() or cur.read_bytes() != dst.read_bytes():
                    cur.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(dst, cur)


def _resolve_uv(explicit: str | None) -> str:
    candidate = (
        explicit
        or os.environ.get("UV_BIN")
        or shutil.which("uv")
        or str(Path.home() / ".local" / "bin" / "uv")
    )
    if not os.path.isfile(candidate) or not os.access(candidate, os.X_OK):
        raise RefreshError(f"uv not found or not executable: {candidate} (set UV_BIN)")
    return candidate


def _run(cmd: list[str], *, cwd: Path, env: dict[str, str], label: str) -> None:
    proc = subprocess.run(cmd, cwd=cwd, env=env, text=True, capture_output=True, check=False)
    if proc.returncode == 0:
        return
    combined = (proc.stderr.strip() or proc.stdout.strip()).splitlines()
    tail = "\n".join(combined[-20:])
    raise RefreshError(f"{label} failed (rc={proc.returncode})" + (f":\n{tail}" if tail else ""))


def _fmt_versions(versions: list[str] | None) -> str:
    return ",".join(versions) if versions else "<none>"


def _diff_pin_maps(
    label: str, before: dict[str, list[str]], after: dict[str, list[str]]
) -> list[str]:
    lines: list[str] = []
    for name in sorted(set(before) | set(after)):
        old = before.get(name)
        new = after.get(name)
        if old != new:
            lines.append(f"{label}: {name}: {_fmt_versions(old)} -> {_fmt_versions(new)}")
    return lines


def _verify_requested(
    specs: dict[str, str],
    before: dict[str, _SkillPins],
    after: dict[str, _SkillPins],
) -> list[str]:
    problems: list[str] = []
    for name, want in specs.items():
        found_after = False
        for skill in SKILLS:
            checks = (
                ("requirements-runtime.in", before[skill].req_in, after[skill].req_in),
                (
                    "requirements-runtime.lock.txt",
                    before[skill].req_lock,
                    after[skill].req_lock,
                ),
                ("uv.lock", before[skill].uv_lock, after[skill].uv_lock),
            )
            for rel, old_map, new_map in checks:
                old_vers = old_map.get(name)
                new_vers = new_map.get(name)
                if new_vers is not None:
                    found_after = True
                if old_vers is None and new_vers is None:
                    continue
                if new_vers != [want]:
                    problems.append(
                        f"{skill}/{rel}: expected {name}=={want}, "
                        f"got {_fmt_versions(new_vers)}"
                    )
        if not found_after:
            problems.append(f"{name}=={want} is absent from all locks after refresh")
    return problems


def _print_changes(before: dict[str, _SkillPins], after: dict[str, _SkillPins]) -> None:
    lines: list[str] = []
    s0, s1 = SKILLS
    for attr, rel in (
        ("req_in", "requirements-runtime.in"),
        ("req_lock", "requirements-runtime.lock.txt"),
    ):
        b0, b1 = getattr(before[s0], attr), getattr(before[s1], attr)
        a0, a1 = getattr(after[s0], attr), getattr(after[s1], attr)
        if b0 == b1 and a0 == a1:
            lines.extend(_diff_pin_maps(rel, b0, a0))
        else:
            lines.extend(_diff_pin_maps(f"{s0}/{rel}", b0, a0))
            lines.extend(_diff_pin_maps(f"{s1}/{rel}", b1, a1))
    for skill in SKILLS:
        lines.extend(
            _diff_pin_maps(f"{skill}/uv.lock", before[skill].uv_lock, after[skill].uv_lock)
        )
    if lines:
        for line in lines:
            print(line)
    else:
        print("no pin changes")


def refresh_runtime(
    raw_specs: list[str],
    *,
    repo_root: Path = REPO_ROOT,
    uv_bin: str | None = None,
    check_shared_script: Path | None = None,
) -> int:
    try:
        specs = parse_specs(raw_specs)
        skills_dir = repo_root / ".agents" / "skills"
        shared_check = check_shared_script or (
            repo_root / ".github" / "scripts" / "check_shared_files.py"
        )
        if not shared_check.is_file():
            raise RefreshError(f"missing {shared_check}")
        for skill in SKILLS:
            skill_dir = skills_dir / skill
            for rel in ("requirements-runtime.in", "requirements-runtime.lock.txt", "uv.lock"):
                if not (skill_dir / rel).is_file():
                    raise RefreshError(f"missing {skill_dir / rel}")

        before = {skill: _read_skill_pins(skills_dir / skill) for skill in SKILLS}
        for name in specs:
            present = any(
                name in before[s].req_in
                or name in before[s].req_lock
                or name in before[s].uv_lock
                for s in SKILLS
            )
            if not present:
                raise RefreshError(
                    f"package '{name}' not found in requirements-runtime.in, "
                    "requirements-runtime.lock.txt, or either uv.lock"
                )
        uv_exe = _resolve_uv(uv_bin)
    except RefreshError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    env = {**os.environ, "UV_BIN": uv_exe}
    # Set every switch, so exported values cannot skip part of the rebuild.
    wheel_env = {**env, "INCLUDE_RUNTIME": "0", "INCLUDE_DEV": "1", "RUNTIME_ONLY": "0"}
    upgrade_specs = [f"{name}=={ver}" for name, ver in specs.items()]

    with tempfile.TemporaryDirectory(prefix="refresh-runtime-") as tmp:
        backup = _Backup(skills_dir, Path(tmp))
        try:
            backup.capture()
            uv_lock_before = {
                skill: (skills_dir / skill / "uv.lock").read_bytes() for skill in SKILLS
            }

            if specs:
                for skill in SKILLS:
                    rewrite_requirements_in(
                        skills_dir / skill / "requirements-runtime.in", specs
                    )

                for skill in SKILLS:
                    skill_dir = skills_dir / skill
                    uv_specs = [
                        f"{name}=={ver}"
                        for name, ver in specs.items()
                        if name in before[skill].uv_lock
                    ]
                    if uv_specs:
                        cmd = [uv_exe, "lock"]
                        for spec in uv_specs:
                            cmd.extend(["--upgrade-package", spec])
                        _run(cmd, cwd=skill_dir, env=env, label=f"{skill}: uv lock")

            for skill in SKILLS:
                skill_dir = skills_dir / skill
                lock_sh = skill_dir / "scripts" / "lock_runtime_requirements.sh"
                _run(
                    ["bash", str(lock_sh), *upgrade_specs],
                    cwd=skill_dir,
                    env=env,
                    label=f"{skill}: lock_runtime_requirements.sh",
                )

            for skill in SKILLS:
                skill_dir = skills_dir / skill
                if (skill_dir / "uv.lock").read_bytes() != uv_lock_before[skill]:
                    _run(
                        ["bash", str(skill_dir / "scripts" / "build_offline_wheelhouse.sh")],
                        cwd=skill_dir,
                        env=wheel_env,
                        label=f"{skill}: build_offline_wheelhouse.sh",
                    )

            for skill in SKILLS:
                skill_dir = skills_dir / skill
                _run(
                    [sys.executable, str(skill_dir / "scripts" / "gen_sbom.py")],
                    cwd=skill_dir,
                    env=env,
                    label=f"{skill}: gen_sbom.py",
                )

            _run(
                [sys.executable, str(shared_check)],
                cwd=repo_root,
                env=env,
                label="check_shared_files.py",
            )
            after = {skill: _read_skill_pins(skills_dir / skill) for skill in SKILLS}
            problems = _verify_requested(specs, before, after)
            if problems:
                raise RefreshError("verification failed:\n" + "\n".join(problems))
        except BaseException as exc:
            backup.restore()
            if isinstance(exc, RefreshError):
                print(f"error: {exc}", file=sys.stderr)
                return 1
            if isinstance(exc, KeyboardInterrupt):
                print("error: interrupted; restored modified files", file=sys.stderr)
                return 130
            raise

    _print_changes(before, after)
    return 0


# --- Hermetic self-test ---

_FAKE_UV = """#!/usr/bin/env python3
import json, os, re, sys, tomllib
from pathlib import Path

cfg_path = os.environ["FAKE_UV_CONFIG"]
cfg = json.loads(Path(cfg_path).read_text(encoding="utf-8"))
log_path = Path(cfg["log"])
cwd = Path.cwd()
args = sys.argv[1:]

with log_path.open("a", encoding="utf-8") as fh:
    fh.write(json.dumps({"cmd": "uv", "cwd": str(cwd), "args": args}) + "\\n")

def norm(name):
    return re.sub(r"[-_.]+", "-", name).lower()

def parse_lock(text):
    pins = {}
    for line in text.splitlines():
        m = re.match(r"^([A-Za-z0-9._-]+)==([^\\s;\\\\]+)", line)
        if m:
            pins[norm(m.group(1))] = m.group(2)
    return pins

def write_lock(path, pins):
    lines = ["# header"]
    for name in sorted(pins):
        lines.append(f"{name}=={pins[name]} \\\\")
        lines.append(f"    --hash=sha256:{'a' * 64}")
    path.write_text("\\n".join(lines) + "\\n", encoding="utf-8")

def parse_upgrades(argv):
    out = {}
    i = 0
    while i < len(argv):
        if argv[i] == "--upgrade-package":
            n, v = argv[i + 1].split("==", 1)
            out[norm(n)] = v
            i += 2
        else:
            i += 1
    return out

if args and args[0] == "lock":
    upgrades = parse_upgrades(args[1:])
    lock_path = cwd / "uv.lock"
    data = tomllib.loads(lock_path.read_text(encoding="utf-8"))
    lines = ["version = 1", ""]
    for pkg in data.get("package", []):
        pnorm = norm(pkg["name"])
        ver = pkg["version"]
        if pnorm in upgrades:
            override = cfg.get("uv_lock_override", {}).get(pnorm)
            ver = override if override is not None else upgrades[pnorm]
        lines.extend(["[[package]]", f'name = "{pkg["name"]}"', f'version = "{ver}"', ""])
    lock_path.write_text("\\n".join(lines), encoding="utf-8")
elif args and args[0] == "export":
    data = tomllib.loads((cwd / "uv.lock").read_text(encoding="utf-8"))
    for pkg in data.get("package", []):
        print(f'{pkg["name"]}=={pkg["version"]}')
elif args[:2] == ["pip", "compile"]:
    out_file = Path(args[args.index("--output-file") + 1])
    seeded = out_file.exists()
    upgrades = parse_upgrades(args[2:])
    with log_path.open("a", encoding="utf-8") as fh:
        event = {"cmd": "compile_seed", "seeded": seeded, "upgrades": upgrades}
        fh.write(json.dumps(event) + "\\n")
    base = parse_lock(out_file.read_text(encoding="utf-8")) if seeded else {}
    in_pins = parse_lock((cwd / "requirements-runtime.in").read_text(encoding="utf-8"))
    c_pins = parse_lock((cwd / "uv-lock-constraints.txt").read_text(encoding="utf-8"))
    if not seeded:
        base = dict(cfg.get("fresh_base", {}))
    for k, v in in_pins.items():
        base[k] = v
    for k, v in upgrades.items():
        if k in cfg.get("drop_in_compile", []):
            base.pop(k, None)
            continue
        if k in cfg.get("compile_override", {}):
            base[k] = cfg["compile_override"][k]
        elif k in base or k in in_pins or k in c_pins:
            base[k] = v
    for k, v in c_pins.items():
        if k in base:
            base[k] = v
    toggle_file = Path(cfg["toggle"])
    call_idx = int(toggle_file.read_text()) if toggle_file.exists() else 0
    toggle_file.write_text(str(call_idx + 1))
    if cfg.get("disagree_lock") and call_idx == 1:
        base["flask"] = "9.9.9"
    write_lock(out_file, base)
else:
    sys.stderr.write(f"unexpected fake uv args: {args}\\n")
    sys.exit(2)
"""

_FAKE_BUILD = """#!/usr/bin/env bash
set -euo pipefail
exec python3 - <<'PY'
import json, os, sys
from pathlib import Path

cfg = json.loads(Path(os.environ["FAKE_UV_CONFIG"]).read_text(encoding="utf-8"))
skill_dir = Path.cwd()
log_path = Path(cfg["log"])
with log_path.open("a", encoding="utf-8") as fh:
    fh.write(json.dumps({
        "cmd": "build",
        "skill": skill_dir.name,
        "include_runtime": os.environ.get("INCLUDE_RUNTIME"),
    }) + "\\n")
if os.environ.get("INCLUDE_RUNTIME") != "0":
    sys.stderr.write("expected INCLUDE_RUNTIME=0\\n")
    sys.exit(2)
wheels = skill_dir / "vendor" / "wheels"
old = wheels / "urllib3-2.5.0-py3-none-any.whl"
if old.exists():
    old.unlink()
(wheels / "urllib3-2.6.1-py3-none-any.whl").write_bytes(b"new-wheel")
(wheels / "requirements.lock.txt").write_text("urllib3==2.6.1\\n", encoding="utf-8")
(wheels / "SHA256SUMS").write_text("rebuilt\\n", encoding="utf-8")
dbt_sums = skill_dir / "vendor" / "dbt_packages" / "SHA256SUMS"
dbt_sums.write_text("rebuilt-dbt\\n", encoding="utf-8")
if cfg.get("fail_build"):
    sys.stderr.write("simulated wheelhouse failure\\n")
    sys.exit(1)
PY
"""

_FAKE_SBOM = """#!/usr/bin/env python3
import json, os
from pathlib import Path

cfg = json.loads(Path(os.environ["FAKE_UV_CONFIG"]).read_text(encoding="utf-8"))
skill_dir = Path.cwd()
with Path(cfg["log"]).open("a", encoding="utf-8") as fh:
    fh.write(json.dumps({"cmd": "sbom", "skill": skill_dir.name}) + "\\n")
(skill_dir / "vendor" / "SBOM.cdx.json").write_text('{"updated": true}\\n', encoding="utf-8")
(skill_dir / "vendor" / "THIRD_PARTY_LICENSES.md").write_text("updated\\n", encoding="utf-8")
"""


def _load_shared_list() -> tuple[tuple[str, ...], dict[str, str]]:
    path = REPO_ROOT / ".github" / "scripts" / "check_shared_files.py"
    ns: dict[str, object] = {"__file__": str(path)}
    exec(compile(path.read_text(encoding="utf-8"), str(path), "exec"), ns)
    return ns["SHARED"], ns["PACKAGES"]  # type: ignore[return-value]


def _make_fixture(
    root: Path,
    *,
    odi_has_urllib3: bool = True,
    req_in_extra: str = "",
) -> tuple[Path, Path, Path, Path]:
    shared_files, packages = _load_shared_list()
    repo = root / "repo"
    (repo / ".github" / "scripts").mkdir(parents=True)
    shutil.copy2(
        REPO_ROOT / ".github" / "scripts" / "check_shared_files.py",
        repo / ".github" / "scripts" / "check_shared_files.py",
    )
    real_lock_sh = REPO_ROOT / ".agents" / "skills" / SKILLS[0] / "scripts" / (
        "lock_runtime_requirements.sh"
    )
    req_in = (
        "# top comment\n"
        "\n"
        "dbt-core==1.12.8  # inline comment\n"
        "oracledb==26.2.0\n"
        f"{req_in_extra}"
    )
    req_lock = (
        "# header\n"
        "dbt-core==1.12.8 \\\n"
        f"    --hash=sha256:{'1' * 64}\n"
        "flask==3.1.2 \\\n"
        f"    --hash=sha256:{'2' * 64}\n"
        "oracledb==26.2.0 \\\n"
        f"    --hash=sha256:{'3' * 64}\n"
        "urllib3==2.5.0 \\\n"
        f"    --hash=sha256:{'4' * 64}\n"
    )
    for skill in SKILLS:
        sdir = repo / ".agents" / "skills" / skill
        for rel in shared_files:
            dest = sdir / rel.format(pkg=packages[skill])
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(b"shared\n")
        (sdir / "requirements-runtime.in").write_text(req_in, encoding="utf-8")
        (sdir / "requirements-runtime.lock.txt").write_text(req_lock, encoding="utf-8")
        shutil.copy2(real_lock_sh, sdir / "scripts" / "lock_runtime_requirements.sh")
        (sdir / "vendor" / "wheels" / "PYTHON_VERSION").write_text("3.12\n", encoding="utf-8")
        (sdir / "vendor" / "wheels" / "urllib3-2.5.0-py3-none-any.whl").write_bytes(b"old-wheel")
        (sdir / "vendor" / "wheels" / "requirements.lock.txt").write_text(
            "urllib3==2.5.0\n", encoding="utf-8"
        )
        (sdir / "vendor" / "wheels" / "SHA256SUMS").write_text("orig\n", encoding="utf-8")
        rt_dir = sdir / "vendor" / "wheels" / "runtime"
        rt_dir.mkdir(parents=True)
        (rt_dir / "keep.whl").write_bytes(b"keep-runtime")
        dbt_dir = sdir / "vendor" / "dbt_packages"
        dbt_dir.mkdir(parents=True)
        (dbt_dir / "SHA256SUMS").write_text("orig-dbt\n", encoding="utf-8")
        (sdir / "vendor" / "SBOM.cdx.json").write_text('{"orig": true}\n', encoding="utf-8")
        (sdir / "vendor" / "THIRD_PARTY_LICENSES.md").write_text("orig\n", encoding="utf-8")
        (sdir / "NOTES.txt").write_text("user-work\n", encoding="utf-8")

        uv_pkgs = [("pydantic", "2.14.4")]
        if skill == SKILLS[0] or odi_has_urllib3:
            uv_pkgs.append(("urllib3", "2.5.0"))
        uv_lines = ["version = 1", ""]
        for name, ver in uv_pkgs:
            uv_lines.extend(["[[package]]", f'name = "{name}"', f'version = "{ver}"', ""])
        (sdir / "uv.lock").write_text("\n".join(uv_lines), encoding="utf-8")

        build_sh = sdir / "scripts" / "build_offline_wheelhouse.sh"
        build_sh.write_text(_FAKE_BUILD, encoding="utf-8")
        build_sh.chmod(0o755)
        gen_sbom = sdir / "scripts" / "gen_sbom.py"
        gen_sbom.write_text(_FAKE_SBOM, encoding="utf-8")
        gen_sbom.chmod(0o755)

    fake_uv = root / "fake-uv"
    fake_uv.write_text(_FAKE_UV, encoding="utf-8")
    fake_uv.chmod(0o755)
    log_path = root / "events.jsonl"
    cfg_path = root / "cfg.json"
    toggle_path = root / "toggle.txt"
    cfg = {
        "log": str(log_path),
        "toggle": str(toggle_path),
        "fresh_base": {
            "dbt-core": "1.12.8",
            "flask": "3.1.2",
            "oracledb": "26.2.0",
            "urllib3": "2.5.0",
        },
    }
    cfg_path.write_text(json.dumps(cfg), encoding="utf-8")
    return repo, fake_uv, cfg_path, log_path


def _read_events(log_path: Path) -> list[dict[str, object]]:
    if not log_path.exists():
        return []
    return [json.loads(line) for line in log_path.read_text(encoding="utf-8").splitlines() if line]


def _snapshot_tree(repo: Path) -> dict[str, bytes]:
    return {
        str(p.relative_to(repo)): p.read_bytes()
        for p in sorted(repo.rglob("*"))
        if p.is_file()
    }


def _run_with_env(
    repo: Path,
    fake_uv: Path,
    cfg_path: Path,
    specs: list[str],
) -> tuple[int, str, str]:
    import contextlib
    import io

    old_cfg = os.environ.get("FAKE_UV_CONFIG")
    os.environ["FAKE_UV_CONFIG"] = str(cfg_path)
    out, err = io.StringIO(), io.StringIO()
    try:
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = refresh_runtime(specs, repo_root=repo, uv_bin=str(fake_uv))
    finally:
        if old_cfg is None:
            os.environ.pop("FAKE_UV_CONFIG", None)
        else:
            os.environ["FAKE_UV_CONFIG"] = old_cfg
    return rc, out.getvalue(), err.getvalue()


def _self_test() -> int:
    # 1. Spec parsing and PEP 503 normalization.
    assert parse_specs(["Flask==3.1.3", "my_pkg.name==1.2.3rc1"]) == {
        "flask": "3.1.3",
        "my-pkg-name": "1.2.3rc1",
    }
    for bad in (
        ["flask>=3.1.3"],
        ["flask~=3.1.0"],
        ["flask===3.1.3"],
        ["flask==3.1.*"],
        ["flask[async]==3.1.3"],
        ["flask == 3.1.3"],
        ["flask==3.1.3; python_version>='3.12'"],
        ["flask"],
        ["--upgrade"],
        [""],
        ["Flask==3.1.3", "flask==3.1.4"],
        ["foo_bar==1.0", "foo-bar==1.0"],
    ):
        try:
            parse_specs(bad)
        except RefreshError:
            continue
        raise AssertionError(f"expected RefreshError for {bad!r}")

    with tempfile.TemporaryDirectory(prefix="refresh-rt-test-") as raw_tmp:
        root = Path(raw_tmp)

        # 2. Unknown package and invalid spec fail before any file changes.
        repo, fake_uv, cfg_path, log_path = _make_fixture(root / "unknown")
        snap = _snapshot_tree(repo)
        rc, _, err = _run_with_env(repo, fake_uv, cfg_path, ["nonexistent==1.0.0"])
        assert rc != 0 and "not found" in err, err
        assert _snapshot_tree(repo) == snap
        rc, _, err = _run_with_env(repo, fake_uv, cfg_path, ["flask>=3.1.3"])
        assert rc != 0 and "invalid package spec" in err, err
        assert _snapshot_tree(repo) == snap

        # 3. Direct pin in requirements-runtime.in preserves comments and order.
        repo, fake_uv, cfg_path, log_path = _make_fixture(root / "direct")
        rc, out, err = _run_with_env(repo, fake_uv, cfg_path, ["DBT_Core==1.12.9"])
        assert rc == 0, err
        assert "dbt-core: 1.12.8 -> 1.12.9" in out, out
        for skill in SKILLS:
            text = (
                repo / ".agents" / "skills" / skill / "requirements-runtime.in"
            ).read_text(encoding="utf-8")
            assert text == (
                "# top comment\n\n"
                "dbt-core==1.12.9  # inline comment\n"
                "oracledb==26.2.0\n"
            ), text
        events = _read_events(log_path)
        assert not any(e["cmd"] == "build" for e in events)
        assert sum(1 for e in events if e["cmd"] == "sbom") == 2
        seeds = [e for e in events if e["cmd"] == "compile_seed"]
        assert len(seeds) == 2 and all(e["seeded"] is True for e in seeds)

        # 4. Transitive pin updates only that package and seeds the existing lock.
        repo, fake_uv, cfg_path, log_path = _make_fixture(root / "transitive")
        rc, out, err = _run_with_env(repo, fake_uv, cfg_path, ["Flask==3.1.3"])
        assert rc == 0, err
        assert "flask: 3.1.2 -> 3.1.3" in out, out
        lock_text = (
            repo / ".agents" / "skills" / SKILLS[0] / "requirements-runtime.lock.txt"
        ).read_text(encoding="utf-8")
        assert "flask==3.1.3" in lock_text and "oracledb==26.2.0" in lock_text
        events = _read_events(log_path)
        assert not any(e["cmd"] == "build" for e in events)
        assert not any(e["cmd"] == "uv" and e["args"][0] == "lock" for e in events)
        seeds = [e for e in events if e["cmd"] == "compile_seed"]
        assert all(e["seeded"] is True and e["upgrades"] == {"flask": "3.1.3"} for e in seeds)

        # 5. No arguments regenerates without seeding or --upgrade-package.
        repo, fake_uv, cfg_path, log_path = _make_fixture(root / "full_regen")
        rc, out, err = _run_with_env(repo, fake_uv, cfg_path, [])
        assert rc == 0, err
        assert "no pin changes" in out, out
        events = _read_events(log_path)
        seeds = [e for e in events if e["cmd"] == "compile_seed"]
        assert len(seeds) == 2 and all(e["seeded"] is False and e["upgrades"] == {} for e in seeds)
        assert not any(e["cmd"] == "build" for e in events)

        # 6. uv.lock package updates only the skill(s) containing it and rebuilds wheels.
        repo, fake_uv, cfg_path, log_path = _make_fixture(root / "uv_pkg", odi_has_urllib3=False)
        rc, out, err = _run_with_env(repo, fake_uv, cfg_path, ["urllib3==2.6.1"])
        assert rc == 0, err
        assert "requirements-runtime.lock.txt: urllib3: 2.5.0 -> 2.6.1" in out, out
        assert "informatica-to-dbt/uv.lock: urllib3: 2.5.0 -> 2.6.1" in out, out
        events = _read_events(log_path)
        builds = [e for e in events if e["cmd"] == "build"]
        assert builds == [
            {"cmd": "build", "skill": "informatica-to-dbt", "include_runtime": "0"}
        ], builds
        assert sum(1 for e in events if e["cmd"] == "sbom") == 2

        # 7. Requested version that did not land (lock, uv.lock, or dropped) fails and restores.
        for case, patch in (
            ("compile_override", {"compile_override": {"flask": "3.1.2"}}),
            ("uv_lock_override", {"uv_lock_override": {"urllib3": "2.5.0"}}),
            ("drop_in_compile", {"drop_in_compile": ["flask"]}),
        ):
            repo, fake_uv, cfg_path, _ = _make_fixture(root / case)
            cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
            cfg.update(patch)
            cfg_path.write_text(json.dumps(cfg), encoding="utf-8")
            snap = _snapshot_tree(repo)
            spec = "urllib3==2.6.1" if case == "uv_lock_override" else "flask==3.1.3"
            rc, _, err = _run_with_env(repo, fake_uv, cfg_path, [spec])
            assert rc != 0 and "verification failed" in err, (case, err)
            assert _snapshot_tree(repo) == snap, case

        # 8. Skills that disagree fail check_shared_files.py and restore everything.
        repo, fake_uv, cfg_path, _ = _make_fixture(root / "disagree")
        cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
        cfg["disagree_lock"] = True
        cfg_path.write_text(json.dumps(cfg), encoding="utf-8")
        snap = _snapshot_tree(repo)
        rc, _, err = _run_with_env(repo, fake_uv, cfg_path, ["flask==3.1.3"])
        assert rc != 0 and "check_shared_files.py" in err, err
        assert _snapshot_tree(repo) == snap

        # 9. Build failure restores vendor/wheels (without touching user work or runtime/).
        repo, fake_uv, cfg_path, _ = _make_fixture(root / "restore")
        cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
        cfg["fail_build"] = True
        cfg_path.write_text(json.dumps(cfg), encoding="utf-8")
        snap = _snapshot_tree(repo)
        rt_mtimes = {
            s: (
                repo / ".agents" / "skills" / s / "vendor" / "wheels" / "runtime" / "keep.whl"
            ).stat().st_mtime_ns
            for s in SKILLS
        }
        rc, _, err = _run_with_env(
            repo, fake_uv, cfg_path, ["dbt-core==1.12.9", "urllib3==2.6.1"]
        )
        assert rc != 0 and "build_offline_wheelhouse.sh" in err, err
        assert _snapshot_tree(repo) == snap
        for skill in SKILLS:
            sdir = repo / ".agents" / "skills" / skill
            assert (sdir / "NOTES.txt").read_text(encoding="utf-8") == "user-work\n"
            keep = sdir / "vendor" / "wheels" / "runtime" / "keep.whl"
            assert keep.read_bytes() == b"keep-runtime"
            assert keep.stat().st_mtime_ns == rt_mtimes[skill]

        # 10. Direct lock_runtime_requirements.sh rejects non-exact spec.
        bad_sh = subprocess.run(
            [
                "bash",
                str(repo / ".agents" / "skills" / SKILLS[0] / "scripts" / (
                    "lock_runtime_requirements.sh"
                )),
                "flask>=3.1.3",
            ],
            env={**os.environ, "UV_BIN": str(fake_uv)},
            text=True,
            capture_output=True,
            check=False,
        )
        assert bad_sh.returncode != 0 and "expected name==version" in bad_sh.stderr

    print("refresh_runtime self-test: passed")
    return 0


def main(argv: list[str]) -> int:
    args = argv[1:]
    if args == ["--self-test"]:
        return _self_test()
    return refresh_runtime(args)


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
