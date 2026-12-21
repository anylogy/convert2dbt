from __future__ import annotations

import base64
import hashlib
import os
import re
import shutil
import subprocess
import sys
import tomllib
import zipfile
from pathlib import Path

import pytest

SKILL_ROOT = Path(__file__).resolve().parents[2]
REPO_ROOT = SKILL_ROOT.parents[2]
VENDOR_WHEELS = SKILL_ROOT / "vendor" / "wheels"
RUNTIME_IN = SKILL_ROOT / "requirements-runtime.in"
RUNTIME_LOCK = SKILL_ROOT / "requirements-runtime.lock.txt"
RUNTIME_PACKAGES = (
    "apache-airflow",
    "apache-airflow-providers-standard",
    "astronomer-cosmos",
    "dbt-core",
    "dbt-duckdb",
    "dbt-oracle",
    "oracledb",
)

_DEP_SPEC_RE = re.compile(r"^([A-Za-z0-9_.-]+)\s*(.+)$")
_COMPAT_SPEC_RE = re.compile(r"^~=(\d+)\.(\d+)\.\d+$")
_BOUNDED_SPEC_RE = re.compile(r"^>=(\d+)\.(\d+)\.\d+\s*,\s*<(\d+)\.(\d+)(?:\.0)?$")
_FORBIDDEN_PATH_RE = re.compile(r"(?:/home/|/Users/|[A-Za-z]:\\|--directory\s+/|--output-file\s+/)")


def _normalize_name(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def _write_sha256sums(directory: Path, filenames: list[str]) -> None:
    lines: list[str] = []
    for name in sorted(filenames):
        digest = hashlib.sha256((directory / name).read_bytes()).hexdigest()
        lines.append(f"{digest}  {name}")
    (directory / "SHA256SUMS").write_text("\n".join(lines) + "\n", encoding="utf-8")


def _build_preflight_sandbox(tmp_path: Path) -> Path:
    sandbox = tmp_path / "skill"
    scripts_dir = sandbox / "scripts"
    wheels_dir = sandbox / "vendor" / "wheels"
    scripts_dir.mkdir(parents=True)
    wheels_dir.mkdir(parents=True)
    shutil.copy2(
        SKILL_ROOT / "scripts" / "check_airgap_ready.sh",
        scripts_dir / "check_airgap_ready.sh",
    )
    (wheels_dir / "PYTHON_VERSION").write_text("3.12\n", encoding="utf-8")
    (wheels_dir / "dummy-1.0.0-py3-none-any.whl").write_bytes(b"dummy wheel bytes")
    _write_sha256sums(wheels_dir, ["PYTHON_VERSION", "dummy-1.0.0-py3-none-any.whl"])
    return sandbox


def _run_bash(
    script: Path, *args: str, env: dict[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", str(script), *args],
        capture_output=True,
        text=True,
        check=False,
        env=env,
    )


def _lock_entries(path: Path) -> dict[str, tuple[str, int]]:
    entries: dict[str, tuple[str, int]] = {}
    current = ""
    for line in path.read_text(encoding="utf-8").splitlines():
        pin = re.match(r"^([A-Za-z0-9_.-]+)==([^\s;\\]+)", line)
        if pin:
            current = _normalize_name(pin.group(1))
            entries[current] = (pin.group(2), 0)
        elif "--hash=sha256:" in line and current:
            version, hashes = entries[current]
            entries[current] = (version, hashes + 1)
    return entries


def test_pyproject_pins_python_312_and_tight_dependency_bounds() -> None:
    pyproject = tomllib.loads((SKILL_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    lock = tomllib.loads((SKILL_ROOT / "uv.lock").read_text(encoding="utf-8"))

    py_ver = (VENDOR_WHEELS / "PYTHON_VERSION").read_text(encoding="utf-8").strip()
    assert py_ver == "3.12"
    assert pyproject["project"]["requires-python"] == ">=3.12,<3.13"

    locked_versions = {
        _normalize_name(pkg["name"]): pkg["version"] for pkg in lock.get("package", [])
    }

    declared = [
        *pyproject["project"].get("dependencies", []),
        *pyproject.get("dependency-groups", {}).get("dev", []),
    ]
    assert declared, "Expected declared runtime and dev dependencies"

    for spec in declared:
        m = _DEP_SPEC_RE.match(spec.strip())
        assert m, f"Unparseable dependency specifier: {spec}"
        pkg_name = _normalize_name(m.group(1))
        constraint = m.group(2).strip()
        assert pkg_name in locked_versions, f"{pkg_name} missing from uv.lock"
        locked_parts = locked_versions[pkg_name].split(".")
        locked_major, locked_minor = int(locked_parts[0]), int(locked_parts[1])

        compat = _COMPAT_SPEC_RE.match(constraint)
        bounded = _BOUNDED_SPEC_RE.match(constraint)
        assert compat or bounded, (
            f"{spec} must use compatible-release (~=X.Y.Z) or minor bounds (>=X.Y.Z,<X.Y+1)"
        )
        if compat:
            assert (int(compat.group(1)), int(compat.group(2))) == (locked_major, locked_minor), (
                f"{spec} does not match locked version {locked_versions[pkg_name]}"
            )
        elif bounded:
            lo = (int(bounded.group(1)), int(bounded.group(2)))
            hi = (int(bounded.group(3)), int(bounded.group(4)))
            assert lo == (locked_major, locked_minor)
            assert hi == (locked_major, locked_minor + 1)


def test_lockfile_headers_contain_no_absolute_home_paths() -> None:
    lockfiles = [*sorted(VENDOR_WHEELS.rglob("requirements*.lock.txt")), RUNTIME_LOCK]
    assert lockfiles, f"No requirements*.lock.txt found under {VENDOR_WHEELS}"

    hits: list[str] = []
    for path in lockfiles:
        rel = path.relative_to(SKILL_ROOT)
        for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
            match = _FORBIDDEN_PATH_RE.search(line)
            if match:
                hits.append(f"{rel}:{lineno}: matched {match.group(0)!r} in {line!r}")
    assert hits == [], "\n".join(hits)


def test_no_stray_gitignore_in_vendor_wheels() -> None:
    assert not (VENDOR_WHEELS / ".gitignore").exists()
    stray = sorted(p.relative_to(SKILL_ROOT) for p in VENDOR_WHEELS.rglob(".gitignore"))
    assert stray == [], f"Stray .gitignore file(s) under vendor/wheels: {stray}"


def test_check_airgap_ready_rejects_unlisted_wheel_in_top_level(tmp_path: Path) -> None:
    sandbox = _build_preflight_sandbox(tmp_path)
    (sandbox / "vendor" / "wheels" / "rogue-1.0.0-py3-none-any.whl").write_bytes(b"rogue")

    proc = _run_bash(sandbox / "scripts" / "check_airgap_ready.sh")
    output = proc.stdout + proc.stderr
    assert proc.returncode != 0
    assert "unlisted wheel(s)" in output.lower()
    assert "rogue-1.0.0-py3-none-any.whl" in output


@pytest.mark.parametrize("subfolder", [None, "dev", "runtime"])
def test_check_airgap_ready_rejects_missing_sha256sums(
    tmp_path: Path, subfolder: str | None
) -> None:
    sandbox = _build_preflight_sandbox(tmp_path)
    wheels_dir = sandbox / "vendor" / "wheels"
    if subfolder is None:
        (wheels_dir / "SHA256SUMS").unlink()
        expected_label = "vendor/wheels/SHA256SUMS"
    else:
        sub = wheels_dir / subfolder
        sub.mkdir()
        (sub / "extra-1.0.0-py3-none-any.whl").write_bytes(b"extra")
        expected_label = f"vendor/wheels/{subfolder}/SHA256SUMS"

    proc = _run_bash(sandbox / "scripts" / "check_airgap_ready.sh")
    output = proc.stdout + proc.stderr
    assert proc.returncode != 0
    assert f"missing {expected_label}" in output


@pytest.mark.parametrize("subfolder", ["dev", "runtime"])
def test_check_airgap_ready_rejects_unlisted_wheel_in_subfolder(
    tmp_path: Path, subfolder: str
) -> None:
    sandbox = _build_preflight_sandbox(tmp_path)
    sub = sandbox / "vendor" / "wheels" / subfolder
    sub.mkdir()
    (sub / "listed-1.0.0-py3-none-any.whl").write_bytes(b"listed")
    _write_sha256sums(sub, ["listed-1.0.0-py3-none-any.whl"])
    (sub / "rogue-1.0.0-py3-none-any.whl").write_bytes(b"rogue")

    proc = _run_bash(sandbox / "scripts" / "check_airgap_ready.sh")
    output = proc.stdout + proc.stderr
    assert proc.returncode != 0
    assert "unlisted wheel(s)" in output.lower()
    assert "rogue-1.0.0-py3-none-any.whl" in output


def test_check_airgap_ready_rejects_stray_gitignore_and_nested_wheels(tmp_path: Path) -> None:
    sandbox_git = _build_preflight_sandbox(tmp_path / "case_gitignore")
    (sandbox_git / "vendor" / "wheels" / ".gitignore").write_text("*\n", encoding="utf-8")
    proc_git = _run_bash(sandbox_git / "scripts" / "check_airgap_ready.sh")
    assert proc_git.returncode != 0
    assert ".gitignore" in (proc_git.stdout + proc_git.stderr)

    sandbox_nested = _build_preflight_sandbox(tmp_path / "case_nested")
    runtime_dir = sandbox_nested / "vendor" / "wheels" / "runtime"
    runtime_dir.mkdir()
    (runtime_dir / "listed-1.0.0-py3-none-any.whl").write_bytes(b"listed")
    _write_sha256sums(runtime_dir, ["listed-1.0.0-py3-none-any.whl"])
    nested_dir = runtime_dir / "hidden"
    nested_dir.mkdir()
    (nested_dir / "sneaky-1.0.0-py3-none-any.whl").write_bytes(b"sneaky")
    proc_nested = _run_bash(sandbox_nested / "scripts" / "check_airgap_ready.sh")
    assert proc_nested.returncode != 0
    assert "nested" in (proc_nested.stdout + proc_nested.stderr).lower()


def test_check_airgap_ready_passes_step1_with_valid_runtime_subfolder(tmp_path: Path) -> None:
    sandbox = _build_preflight_sandbox(tmp_path)
    runtime_dir = sandbox / "vendor" / "wheels" / "runtime"
    runtime_dir.mkdir()
    (runtime_dir / "tool-1.0.0-py3-none-any.whl").write_bytes(b"tool")
    _write_sha256sums(runtime_dir, ["tool-1.0.0-py3-none-any.whl"])

    proc = _run_bash(sandbox / "scripts" / "check_airgap_ready.sh")
    assert "OK: vendor/wheels/SHA256SUMS verified" in proc.stdout
    assert "OK: vendor/wheels/runtime/SHA256SUMS verified" in proc.stdout
    assert "=== [2/5]" in proc.stdout


def test_install_offline_rejects_ambiguous_or_wrong_version_app_wheel(tmp_path: Path) -> None:
    pyproject = tomllib.loads((SKILL_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    pkg_name = pyproject["project"]["name"]
    pkg_ver = pyproject["project"]["version"]

    def _make_install_sandbox(case_dir: Path, wheel_names: list[str]) -> Path:
        scripts_dir = case_dir / "scripts"
        wheels_dir = case_dir / "vendor" / "wheels"
        scripts_dir.mkdir(parents=True)
        wheels_dir.mkdir(parents=True)
        shutil.copy2(SKILL_ROOT / "pyproject.toml", case_dir / "pyproject.toml")
        shutil.copy2(
            SKILL_ROOT / "scripts" / "install_offline.sh", scripts_dir / "install_offline.sh"
        )
        (wheels_dir / "PYTHON_VERSION").write_text("3.12\n", encoding="utf-8")
        (wheels_dir / "requirements.lock.txt").write_text("", encoding="utf-8")
        for whl in wheel_names:
            (wheels_dir / whl).write_bytes(b"wheel")
        _write_sha256sums(wheels_dir, ["PYTHON_VERSION", "requirements.lock.txt", *wheel_names])
        return case_dir

    dup_sandbox = _make_install_sandbox(
        tmp_path / "dup",
        [f"{pkg_name}-{pkg_ver}-py3-none-any.whl", f"{pkg_name}-9.9.9-py3-none-any.whl"],
    )
    proc_dup = _run_bash(
        dup_sandbox / "scripts" / "install_offline.sh",
        str(dup_sandbox / "vendor" / "wheels"),
        str(dup_sandbox / ".venv"),
    )
    assert proc_dup.returncode != 0
    assert "expected exactly one" in proc_dup.stderr.lower()

    wrong_sandbox = _make_install_sandbox(
        tmp_path / "wrong_ver",
        [f"{pkg_name}-0.0.1-py3-none-any.whl"],
    )
    proc_wrong = _run_bash(
        wrong_sandbox / "scripts" / "install_offline.sh",
        str(wrong_sandbox / "vendor" / "wheels"),
        str(wrong_sandbox / ".venv"),
    )
    assert proc_wrong.returncode != 0
    assert "does not match pyproject.toml version" in proc_wrong.stderr


def test_airgap_deployment_doc_documents_check_live_llm() -> None:
    doc = (SKILL_ROOT / "references" / "airgap-deployment.md").read_text(encoding="utf-8")
    assert "CHECK_LIVE_LLM=1" in doc


def test_runtime_lock_pins_the_runtime_stack_with_hashes() -> None:
    pins = {}
    for line in RUNTIME_IN.read_text(encoding="utf-8").splitlines():
        if line.strip() and not line.startswith("#"):
            name, version = line.split("==")
            pins[_normalize_name(name)] = version.strip()
    assert sorted(pins) == sorted(RUNTIME_PACKAGES)

    entries = _lock_entries(RUNTIME_LOCK)
    for name, version in pins.items():
        assert entries.get(name, ("missing", 0))[0] == version, f"{name}=={version} not locked"
    unhashed = sorted(name for name, (_, hashes) in entries.items() if hashes == 0)
    assert unhashed == [], f"runtime lock entries without --hash: {unhashed}"


def test_runtime_lock_agrees_with_uv_lock() -> None:
    lock = tomllib.loads((SKILL_ROOT / "uv.lock").read_text(encoding="utf-8"))
    locked = {_normalize_name(pkg["name"]): pkg["version"] for pkg in lock.get("package", [])}
    drift = {
        name: (version, locked[name])
        for name, (version, _) in _lock_entries(RUNTIME_LOCK).items()
        if name in locked and locked[name] != version
    }
    assert drift == {}, (
        f"runtime lock vs uv.lock: {drift}; run scripts/lock_runtime_requirements.sh"
    )


def test_ci_installs_the_runtime_stack_only_through_the_lock() -> None:
    ci = (REPO_ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    pins = re.findall(rf"\b({'|'.join(map(re.escape, RUNTIME_PACKAGES))})==", ci)
    assert pins == [], f"ci.yml pins {pins}; pin them in requirements-runtime.in only"
    assert "uv tool install" not in ci
    assert ci.count("RUNTIME_ONLY=1 scripts/build_offline_wheelhouse.sh") == 3
    assert ci.count("RUNTIME_ONLY=1 scripts/install_offline.sh") == 3
    assert "INSTALL_RUNTIME=1" in ci


def _wheel(directory: Path, name: str, version: str, *, script: str | None = None) -> Path:
    dist = f"{name}-{version}.dist-info"
    files = {
        f"{name}.py": b"VALUE = 1\n",
        f"{dist}/METADATA": f"Metadata-Version: 2.1\nName: {name}\nVersion: {version}\n".encode(),
        f"{dist}/WHEEL": (
            b"Wheel-Version: 1.0\nGenerator: test\nRoot-Is-Purelib: true\nTag: py3-none-any\n"
        ),
    }
    if script:
        files[f"{dist}/entry_points.txt"] = f"[console_scripts]\n{script} = {name}:VALUE\n".encode()
    record = []
    for path, data in files.items():
        digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()
        record.append(f"{path},sha256={digest},{len(data)}")
    record.append(f"{dist}/RECORD,,")
    files[f"{dist}/RECORD"] = ("\n".join(record) + "\n").encode()
    wheel = directory / f"{name}-{version}-py3-none-any.whl"
    with zipfile.ZipFile(wheel, "w") as zf:
        for path, data in files.items():
            zf.writestr(path, data)
    return wheel


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _runtime_sandbox(tmp_path: Path) -> tuple[Path, Path]:
    skill = tmp_path / "skill"
    wheels = skill / "vendor" / "wheels"
    runtime = wheels / "runtime"
    (skill / "scripts").mkdir(parents=True)
    runtime.mkdir(parents=True)
    shutil.copy2(SKILL_ROOT / "scripts" / "install_offline.sh", skill / "scripts")
    py_version = f"{sys.version_info.major}.{sys.version_info.minor}"
    (wheels / "PYTHON_VERSION").write_text(f"{py_version}\n", encoding="utf-8")
    (wheels / "requirements.lock.txt").write_text("", encoding="utf-8")
    _write_sha256sums(wheels, ["PYTHON_VERSION", "requirements.lock.txt"])

    pypi_wheel = _wheel(runtime, "rt_tool", "1.0", script="dbt")
    built_wheel = _wheel(runtime, "rt_built", "2.0")
    lock = (
        f"rt-tool==1.0 \\\n    --hash=sha256:{_sha256(pypi_wheel)}\n"
        f"rt-built==2.0 \\\n    --hash=sha256:{'0' * 64}\n"
    )
    (skill / "requirements-runtime.lock.txt").write_text(lock, encoding="utf-8")
    (runtime / "requirements-runtime.lock.txt").write_text(lock, encoding="utf-8")
    (runtime / "built-from-sdist.txt").write_text(f"{built_wheel.name}\n", encoding="utf-8")
    _write_sha256sums(
        runtime,
        [
            pypi_wheel.name,
            built_wheel.name,
            "requirements-runtime.lock.txt",
            "built-from-sdist.txt",
        ],
    )
    return skill, runtime


def _install_env() -> dict[str, str]:
    env = dict(os.environ)
    uv = os.environ.get("UV") or shutil.which("uv")
    env["UV_BIN"] = uv or "/nonexistent/uv"
    return env


def _fake_venv(tmp_path: Path) -> Path:
    venv = tmp_path / "venv"
    (venv / "bin").mkdir(parents=True)
    (venv / "bin" / "python").symlink_to(sys.executable)
    return venv


def test_install_offline_runtime_only_installs_the_locked_stack(tmp_path: Path) -> None:
    skill, _ = _runtime_sandbox(tmp_path)
    venv = tmp_path / "venv"
    env = _install_env()
    venv_cmd = [sys.executable, "-m", "venv", str(venv)]
    if env["UV_BIN"] != "/nonexistent/uv":
        venv_cmd.insert(3, "--without-pip")
    subprocess.run(venv_cmd, check=True, capture_output=True)

    proc = _run_bash(
        skill / "scripts" / "install_offline.sh",
        str(skill / "vendor" / "wheels"),
        str(venv),
        env={**env, "RUNTIME_ONLY": "1"},
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert (venv / "bin" / "dbt").exists()
    probe = subprocess.run(
        [str(venv / "bin" / "python"), "-c", "import rt_built, rt_tool"], capture_output=True
    )
    assert probe.returncode == 0, probe.stderr


@pytest.mark.parametrize(
    ("tamper", "expected"),
    [
        ("missing_runtime_dir", "is missing; build it on a connected host"),
        ("other_pins", "was built from other pins"),
        ("unpinned_built_wheel", "is not pinned as rt-built==2.0"),
        ("unlisted_wheel", "not listed in its SHA256SUMS"),
    ],
)
def test_install_offline_runtime_fails_closed(tmp_path: Path, tamper: str, expected: str) -> None:
    skill, runtime = _runtime_sandbox(tmp_path)
    if tamper == "missing_runtime_dir":
        shutil.rmtree(runtime)
    elif tamper == "other_pins":
        lock = skill / "requirements-runtime.lock.txt"
        lock.write_text(lock.read_text(encoding="utf-8") + "extra==1.0\n", encoding="utf-8")
    elif tamper == "unpinned_built_wheel":
        for lock in (
            skill / "requirements-runtime.lock.txt",
            runtime / "requirements-runtime.lock.txt",
        ):
            lock.write_text(
                lock.read_text().replace("rt-built==2.0", "rt-built==3.0"), encoding="utf-8"
            )
        _write_sha256sums(
            runtime,
            [p.name for p in runtime.iterdir() if p.name != "SHA256SUMS"],
        )
    elif tamper == "unlisted_wheel":
        _wheel(runtime, "rogue", "1.0")

    proc = _run_bash(
        skill / "scripts" / "install_offline.sh",
        str(skill / "vendor" / "wheels"),
        str(_fake_venv(tmp_path)),
        env={**_install_env(), "RUNTIME_ONLY": "1"},
    )
    assert proc.returncode != 0
    assert expected in proc.stderr, proc.stdout + proc.stderr


_SDIST_BACKEND = """
import base64, hashlib, os, zipfile

NAME, VERSION = "rt_built", "2.0"
DIST = f"{NAME}-{VERSION}.dist-info"
META = {
    "METADATA": f"Metadata-Version: 2.1\\nName: {NAME}\\nVersion: {VERSION}\\n".encode(),
    "WHEEL": b"Wheel-Version: 1.0\\nGenerator: test\\nRoot-Is-Purelib: true\\nTag: py3-none-any\\n",
}


def get_requires_for_build_wheel(config_settings=None):
    return []


def prepare_metadata_for_build_wheel(metadata_directory, config_settings=None):
    os.makedirs(os.path.join(metadata_directory, DIST))
    for name, data in META.items():
        with open(os.path.join(metadata_directory, DIST, name), "wb") as fh:
            fh.write(data)
    return DIST


def build_wheel(wheel_directory, config_settings=None, metadata_directory=None):
    files = {f"{NAME}.py": b"VALUE = 2\\n", **{f"{DIST}/{k}": v for k, v in META.items()}}
    record = []
    for path, data in files.items():
        digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()
        record.append(f"{path},sha256={digest},{len(data)}")
    files[f"{DIST}/RECORD"] = ("\\n".join(record) + f"\\n{DIST}/RECORD,,\\n").encode()
    wheel = f"{NAME}-{VERSION}-py3-none-any.whl"
    with zipfile.ZipFile(os.path.join(wheel_directory, wheel), "w") as zf:
        for path, data in files.items():
            zf.writestr(path, data)
    return wheel
"""


def _python_with_pip() -> str | None:
    dirs = os.environ.get("PATH", "").split(os.pathsep)
    candidates = [
        sys.executable,
        *(str(Path(d) / "python3") for d in dirs if d),
        "/usr/bin/python3",
    ]
    for cand in candidates:
        if (
            Path(cand).is_file()
            and not subprocess.run([cand, "-m", "pip", "--version"], capture_output=True).returncode
        ):
            return cand
    return None


def _sdist(directory: Path) -> Path:
    import tarfile

    src = directory / "src" / "rt_built-2.0"
    src.mkdir(parents=True)
    (src / "backend.py").write_text(_SDIST_BACKEND, encoding="utf-8")
    (src / "pyproject.toml").write_text(
        '[build-system]\nrequires = []\nbuild-backend = "backend"\nbackend-path = ["."]\n',
        encoding="utf-8",
    )
    sdist = directory / "rt_built-2.0.tar.gz"
    with tarfile.open(sdist, "w:gz") as tf:
        tf.add(src, arcname=src.name)
    shutil.rmtree(directory / "src")
    return sdist


def test_build_then_install_runtime_wheelhouse_offline(tmp_path: Path) -> None:
    build_python = _python_with_pip()
    if build_python is None:
        pytest.skip("build_offline_wheelhouse.sh needs a Python with pip (the build host has one)")
    index = tmp_path / "index"
    index.mkdir()
    pypi_wheel = _wheel(index, "rt_tool", "1.0", script="dbt")
    sdist = _sdist(index)
    _wheel(index, "rt_tool", "9.9")

    skill, runtime = _runtime_sandbox(tmp_path)
    shutil.rmtree(runtime)
    shutil.copy2(SKILL_ROOT / "scripts" / "build_offline_wheelhouse.sh", skill / "scripts")
    (skill / "requirements-runtime.lock.txt").write_text(
        f"rt-tool==1.0 \\\n    --hash=sha256:{_sha256(pypi_wheel)}\n"
        f"rt-built==2.0 \\\n    --hash=sha256:{_sha256(sdist)}\n",
        encoding="utf-8",
    )
    dead_proxy = "http://127.0.0.1:9"
    build_env = {
        **_install_env(),
        "RUNTIME_ONLY": "1",
        "BUILD_PYTHON": build_python,
        "PYTHON_VERSION": f"{sys.version_info.major}.{sys.version_info.minor}",
        "PIP_NO_INDEX": "1",
        "PIP_FIND_LINKS": str(index),
        "PIP_CONFIG_FILE": os.devnull,
        "PIP_DISABLE_PIP_VERSION_CHECK": "1",
        "HTTPS_PROXY": dead_proxy,
        "HTTP_PROXY": dead_proxy,
    }
    build = _run_bash(skill / "scripts" / "build_offline_wheelhouse.sh", env=build_env)
    assert build.returncode == 0, build.stdout + build.stderr
    assert sorted(p.name for p in runtime.iterdir()) == [
        "SHA256SUMS",
        "built-from-sdist.txt",
        "requirements-runtime.lock.txt",
        "rt_built-2.0-py3-none-any.whl",
        "rt_tool-1.0-py3-none-any.whl",
    ]
    assert (runtime / "built-from-sdist.txt").read_text() == "rt_built-2.0-py3-none-any.whl\n"

    venv = tmp_path / "venv"
    env = _install_env()
    venv_cmd = [sys.executable, "-m", "venv", str(venv)]
    if env["UV_BIN"] != "/nonexistent/uv":
        venv_cmd.insert(3, "--without-pip")
    subprocess.run(venv_cmd, check=True, capture_output=True)
    install = _run_bash(
        skill / "scripts" / "install_offline.sh",
        str(skill / "vendor" / "wheels"),
        str(venv),
        env={**env, "RUNTIME_ONLY": "1"},
    )
    assert install.returncode == 0, install.stdout + install.stderr
    probe = subprocess.run(
        [str(venv / "bin" / "python"), "-c", "import rt_built, rt_tool; print(rt_built.VALUE)"],
        capture_output=True,
        text=True,
    )
    assert probe.stdout.strip() == "2", probe.stderr


@pytest.mark.parametrize(
    ("wheel", "fits"),
    [
        ("python_nvd3-0.16.0-py3-none-any.whl", True),
        ("x-1.0-py2.py3-none-any.whl", True),
        ("x-1.0-cp312-cp312-manylinux_2_28_x86_64.whl", True),
        ("x-1.0-cp39-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64.whl", True),
        ("x-1.0-cp314-cp314-manylinux_2_28_x86_64.whl", False),
        ("x-1.0-cp313-abi3-manylinux_2_28_x86_64.whl", False),
        ("x-1.0-py3-none-linux_x86_64.whl", False),
        ("x-1.0-py3-none-macosx_11_0_arm64.whl", False),
    ],
)
def test_build_rejects_a_wheel_built_from_sdist_that_does_not_fit_the_site(
    wheel: str, fits: bool
) -> None:
    script = SKILL_ROOT / "scripts" / "build_offline_wheelhouse.sh"
    proc = subprocess.run(
        [
            "bash",
            "-c",
            f'source <(sed -n "/^wheel_fits_target()/,/^}}/p" "{script}")'
            ' && wheel_fits_target "$1"',
            "_",
            wheel,
        ],
        env={**os.environ, "PYTHON_VERSION": "3.12"},
        capture_output=True,
        text=True,
    )
    assert (proc.returncode == 0) is fits, proc.stderr


def _preflight_sandbox(tmp_path: Path, *, dbt: str | None, oracledb: bool) -> tuple[Path, Path]:
    sandbox = _build_preflight_sandbox(tmp_path)
    shutil.copy2(RUNTIME_LOCK, sandbox / "requirements-runtime.lock.txt")
    packages = sandbox / "vendor" / "dbt_packages"
    for pkg in ("dbt_utils", "audit_helper", "audit_helper_ext"):
        (packages / pkg).mkdir(parents=True)
        (packages / pkg / "dbt_project.yml").write_text(f"name: {pkg}\n", encoding="utf-8")
    _write_sha256sums(
        packages,
        [f"{pkg}/dbt_project.yml" for pkg in ("dbt_utils", "audit_helper", "audit_helper_ext")],
    )
    venv_bin = tmp_path / "venv" / "bin"
    venv_bin.mkdir(parents=True)
    (venv_bin / "python").write_text(
        "#!/bin/sh\n" + ("echo 26.2.0\n" if oracledb else "exit 1\n"), encoding="utf-8"
    )
    if dbt is not None:
        (venv_bin / "dbt").write_text(
            "#!/bin/sh\n"
            f'echo "proxy=$HTTPS_PROXY" > "{tmp_path}/dbt-env.txt"\n'
            f"printf '%s\\n' '{dbt}'\n",
            encoding="utf-8",
        )
    for exe in venv_bin.iterdir():
        exe.chmod(0o755)
    return sandbox, venv_bin


def _preflight_env(tmp_path: Path) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if k != "DBT_EXECUTABLE"}
    env["PATH"] = "/usr/bin:/bin"
    env["HOME"] = str(tmp_path)
    return env


_DBT_OK = "Core:\n  - installed: 1.12.8\n\nPlugins:\n  - duckdb: 1.11.1\n  - oracle: 1.12.0\n"


@pytest.mark.parametrize(
    ("dbt", "oracledb", "expected"),
    [
        (None, True, "FAIL: dbt not found"),
        ("Core:\n  - installed: 1.7.19\n", True, "dbt-core v1 (>= 1.8) is required"),
        (_DBT_OK.replace("  - oracle: 1.12.0\n", ""), True, "has no dbt-oracle adapter"),
        (_DBT_OK.replace("  - duckdb: 1.11.1\n", ""), True, "has no dbt-duckdb adapter"),
        (_DBT_OK, False, "python-oracledb is not installed"),
    ],
)
def test_check_airgap_ready_fails_without_the_runtime_stack(
    tmp_path: Path, dbt: str | None, oracledb: bool, expected: str
) -> None:
    sandbox, venv_bin = _preflight_sandbox(tmp_path, dbt=dbt, oracledb=oracledb)
    proc = _run_bash(
        sandbox / "scripts" / "check_airgap_ready.sh", str(venv_bin), env=_preflight_env(tmp_path)
    )
    assert proc.returncode != 0
    assert expected in proc.stderr, proc.stdout + proc.stderr
    assert "=== [4/5]" not in proc.stdout


def test_check_airgap_ready_accepts_the_pinned_runtime_stack_offline(tmp_path: Path) -> None:
    sandbox, venv_bin = _preflight_sandbox(tmp_path, dbt=_DBT_OK, oracledb=True)
    proc = _run_bash(
        sandbox / "scripts" / "check_airgap_ready.sh", str(venv_bin), env=_preflight_env(tmp_path)
    )
    for pin in ("dbt-core 1.12.8", "dbt-duckdb 1.11.1", "dbt-oracle 1.12.0", "oracledb 26.2.0"):
        assert f"OK: {pin}." in proc.stdout, proc.stdout + proc.stderr
    assert "=== [4/5]" in proc.stdout
    # `dbt --version` asks pypi.org for the latest release; the preflight blocks that egress.
    assert (tmp_path / "dbt-env.txt").read_text(encoding="utf-8").strip() == (
        "proxy=http://127.0.0.1:9"
    )
