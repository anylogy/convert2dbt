#!/usr/bin/env python3
"""Build and verify the offline release package for convert2dbt.

Stdlib only (Python 3.12+).

Usage:
  python3 .github/scripts/build_release_package.py build --out DIR [--ref HEAD]
  python3 .github/scripts/build_release_package.py verify --dir DIR
  python3 .github/scripts/build_release_package.py --self-test
"""

from __future__ import annotations

import argparse
import hashlib
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import zipfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SKILLS = ("informatica-to-dbt", "odi-to-dbt")
MAX_ASSET_BYTES = 2 * 1024 * 1024 * 1024
_VERSION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9.+-]*$")
_ARCHIVE_RE = re.compile(r"^convert2dbt-([A-Za-z0-9][A-Za-z0-9.+-]*)\.tar\.gz$")
_SHA256_LINE_RE = re.compile(r"^([0-9a-f]{64}) [ *](.+)$")
_FIXED_MODE = 0o644


class PackageError(Exception):
    """Expected packaging or verification error reported without a traceback."""


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _run_git(repo_root: Path, args: list[str], *, capture_bytes: bool = True) -> bytes:
    try:
        proc = subprocess.run(
            ["git", *args],
            cwd=repo_root,
            check=False,
            stdout=subprocess.PIPE if capture_bytes else subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )
    except FileNotFoundError as exc:
        raise PackageError("git executable not found") from exc
    if proc.returncode != 0:
        detail = proc.stderr.decode("utf-8", errors="replace").strip()
        cmd_str = " ".join(["git", *args])
        raise PackageError(f"{cmd_str} failed: {detail or f'exit {proc.returncode}'}")
    return proc.stdout if capture_bytes else b""


def _validate_version(raw: str) -> str:
    version = raw.strip()
    if not version or ".." in version or not _VERSION_RE.fullmatch(version):
        raise PackageError(f"invalid VERSION value: {raw!r}")
    return version


def _parse_sha256sums(sums_path: Path) -> dict[str, str]:
    try:
        lines = sums_path.read_text(encoding="utf-8").splitlines()
    except OSError as exc:
        raise PackageError(f"cannot read {sums_path}: {exc}") from exc
    entries: dict[str, str] = {}
    for lineno, line in enumerate(lines, start=1):
        if not line:
            raise PackageError(f"{sums_path}:{lineno}: empty line in SHA256SUMS")
        match = _SHA256_LINE_RE.fullmatch(line)
        if not match:
            raise PackageError(f"{sums_path}:{lineno}: malformed SHA256SUMS line")
        digest, name = match.group(1), match.group(2)
        if name in (".", "..") or "/" in name or "\\" in name or name == "SHA256SUMS":
            raise PackageError(f"{sums_path}:{lineno}: invalid filename {name!r}")
        if name in entries:
            raise PackageError(f"{sums_path}:{lineno}: duplicate entry {name!r}")
        entries[name] = digest
    if not entries:
        raise PackageError(f"{sums_path}: SHA256SUMS is empty")
    return entries


def _check_directory_matches_sums(
    target_dir: Path,
    *,
    label: str,
    require_wheels: bool = False,
) -> list[str]:
    if not target_dir.is_dir():
        raise PackageError(f"{label}: directory not found: {target_dir}")
    sums_path = target_dir / "SHA256SUMS"
    if not sums_path.is_file() or sums_path.is_symlink():
        raise PackageError(f"{label}: missing SHA256SUMS in {target_dir}")
    sums = _parse_sha256sums(sums_path)

    actual_files: set[str] = set()
    for entry in sorted(target_dir.iterdir(), key=lambda p: p.name):
        if entry.name == "SHA256SUMS":
            continue
        if entry.is_symlink() or not entry.is_file():
            raise PackageError(f"{label}: unexpected non-file entry {entry.name!r}")
        actual_files.add(entry.name)

    listed_files = set(sums)
    unlisted = sorted(actual_files - listed_files)
    if unlisted:
        raise PackageError(f"{label}: unlisted file(s): {', '.join(unlisted)}")
    missing = sorted(listed_files - actual_files)
    if missing:
        raise PackageError(f"{label}: missing file(s) listed in SHA256SUMS: {', '.join(missing)}")
    if require_wheels and not any(name.endswith(".whl") for name in listed_files):
        raise PackageError(f"{label}: no .whl files listed in SHA256SUMS")

    for name in sorted(listed_files):
        file_path = target_dir / name
        expected = sums[name]
        actual = _sha256_file(file_path)
        if actual != expected:
            raise PackageError(
                f"{label}: SHA-256 mismatch for {name} (expected {expected}, got {actual})"
            )
    return sorted(actual_files | {"SHA256SUMS"})


def _expected_package_files(version: str) -> set[str]:
    files = {f"convert2dbt-{version}.tar.gz", "SHA256SUMS"}
    for skill in SKILLS:
        files.add(f"convert2dbt-{version}-{skill}-runtime-wheelhouse.tar")
        files.add(f"{skill}-SBOM.cdx.json")
        files.add(f"{skill}-THIRD_PARTY_LICENSES.md")
        files.add(f"{skill}-runtime-SBOM.cdx.json")
        files.add(f"{skill}-runtime-THIRD_PARTY_LICENSES.md")
    return files


def _check_asset_sizes(out_dir: Path) -> None:
    for entry in sorted(out_dir.iterdir(), key=lambda p: p.name):
        if entry.is_file() and not entry.is_symlink():
            size = entry.stat().st_size
            if size >= MAX_ASSET_BYTES:
                raise PackageError(
                    f"{entry.name}: size {size} bytes meets or exceeds 2 GiB release asset limit"
                )


def _write_wheelhouse_tar(
    *,
    tar_path: Path,
    runtime_dir: Path,
    names: list[str],
    member_prefix: str,
    mtime: int,
) -> None:
    with tarfile.open(tar_path, mode="w", format=tarfile.GNU_FORMAT) as tf:
        for name in sorted(names):
            src = runtime_dir / name
            info = tarfile.TarInfo(name=f"{member_prefix}{name}")
            info.type = tarfile.REGTYPE
            info.size = src.stat().st_size
            info.mode = _FIXED_MODE
            info.uid = 0
            info.gid = 0
            info.uname = ""
            info.gname = ""
            info.mtime = mtime
            with src.open("rb") as fh:
                tf.addfile(info, fh)


def _write_sha256sums(out_dir: Path) -> None:
    lines: list[str] = []
    for entry in sorted(out_dir.iterdir(), key=lambda p: p.name):
        if entry.name == "SHA256SUMS":
            continue
        if entry.is_symlink() or not entry.is_file():
            raise PackageError(f"unexpected non-file entry in output dir: {entry.name!r}")
        digest = _sha256_file(entry)
        lines.append(f"{digest}  {entry.name}\n")
    (out_dir / "SHA256SUMS").write_text("".join(lines), encoding="utf-8")


def _run_gen_sbom_runtime(skill_dir: Path, out_dir: Path) -> None:
    script = skill_dir / "scripts" / "gen_sbom.py"
    if not script.is_file():
        raise PackageError(f"missing SBOM generator script: {script}")
    proc = subprocess.run(
        [sys.executable, str(script), "--runtime", "--out-dir", str(out_dir)],
        cwd=skill_dir,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.stderr:
        sys.stderr.write(proc.stderr)
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip()
        raise PackageError(
            f"gen_sbom.py --runtime failed for {skill_dir.name}: {detail or proc.returncode}"
        )


def build_package(*, out_dir: Path, ref: str = "HEAD", repo_root: Path = REPO_ROOT) -> str:
    if out_dir.exists():
        if not out_dir.is_dir():
            raise PackageError(f"output path exists and is not a directory: {out_dir}")
        if any(out_dir.iterdir()):
            raise PackageError(f"output directory is not empty: {out_dir}")

    version = _validate_version(
        _run_git(repo_root, ["show", f"{ref}:VERSION"]).decode("utf-8", errors="replace")
    )
    commit_time_raw = _run_git(
        repo_root, ["show", "-s", "--format=%ct", ref]
    ).decode("utf-8").strip()
    try:
        commit_time = int(commit_time_raw)
    except ValueError as exc:
        raise PackageError(f"cannot parse commit time for {ref!r}: {commit_time_raw!r}") from exc

    runtime_inputs: dict[str, tuple[Path, list[str]]] = {}
    committed_sboms: list[tuple[str, bytes]] = []
    for skill in SKILLS:
        skill_dir = repo_root / ".agents" / "skills" / skill
        runtime_dir = skill_dir / "vendor" / "wheels" / "runtime"
        runtime_files = _check_directory_matches_sums(
            runtime_dir,
            label=f"{skill} runtime wheelhouse",
            require_wheels=True,
        )
        runtime_lock = runtime_dir / "requirements-runtime.lock.txt"
        if not runtime_lock.is_file():
            raise PackageError(
                f"{skill} runtime wheelhouse: missing requirements-runtime.lock.txt"
            )
        expected_lock = _run_git(
            repo_root, ["show", f"{ref}:.agents/skills/{skill}/requirements-runtime.lock.txt"]
        )
        if runtime_lock.read_bytes() != expected_lock:
            raise PackageError(
                f"{skill} runtime wheelhouse: requirements-runtime.lock.txt differs from {ref}"
            )
        runtime_inputs[skill] = (runtime_dir, runtime_files)

        for suffix in ("SBOM.cdx.json", "THIRD_PARTY_LICENSES.md"):
            content = _run_git(
                repo_root, ["show", f"{ref}:.agents/skills/{skill}/vendor/{suffix}"]
            )
            committed_sboms.append((f"{skill}-{suffix}", content))

    out_dir.mkdir(parents=True, exist_ok=True)
    archive_path = out_dir / f"convert2dbt-{version}.tar.gz"
    _run_git(
        repo_root,
        [
            "archive",
            "--format=tar.gz",
            f"--prefix=convert2dbt-{version}/",
            f"--output={archive_path}",
            ref,
        ],
        capture_bytes=False,
    )

    for skill in SKILLS:
        runtime_dir, runtime_files = runtime_inputs[skill]
        tar_path = out_dir / f"convert2dbt-{version}-{skill}-runtime-wheelhouse.tar"
        _write_wheelhouse_tar(
            tar_path=tar_path,
            runtime_dir=runtime_dir,
            names=runtime_files,
            member_prefix=f"convert2dbt-{version}/.agents/skills/{skill}/vendor/wheels/runtime/",
            mtime=commit_time,
        )

    for out_name, content in committed_sboms:
        (out_dir / out_name).write_bytes(content)

    for skill in SKILLS:
        _run_gen_sbom_runtime(repo_root / ".agents" / "skills" / skill, out_dir)

    _check_asset_sizes(out_dir)
    _write_sha256sums(out_dir)
    _check_asset_sizes(out_dir)

    actual = {p.name for p in out_dir.iterdir()}
    expected = _expected_package_files(version)
    if actual != expected:
        extra = sorted(actual - expected)
        missing = sorted(expected - actual)
        raise PackageError(
            f"unexpected output file set (missing={missing}, extra={extra})"
        )
    return version


def verify_package(*, package_dir: Path) -> str:
    if not package_dir.is_dir():
        raise PackageError(f"package directory not found: {package_dir}")
    _check_directory_matches_sums(package_dir, label=str(package_dir), require_wheels=False)

    actual = {p.name for p in package_dir.iterdir()}
    archives = sorted(name for name in actual if _ARCHIVE_RE.fullmatch(name))
    if len(archives) != 1:
        raise PackageError(
            f"expected exactly one convert2dbt-<version>.tar.gz, found {archives or 'none'}"
        )
    match = _ARCHIVE_RE.fullmatch(archives[0])
    assert match is not None
    version = _validate_version(match.group(1))
    expected = _expected_package_files(version)
    missing = sorted(expected - actual)
    extra = sorted(actual - expected)
    if missing or extra:
        raise PackageError(
            f"package file set mismatch for v{version} (missing={missing}, extra={extra})"
        )
    _check_asset_sizes(package_dir)
    return version


def _make_fake_wheel(wheel_dir: Path, name: str, version: str, metadata: str) -> Path:
    dist_info = f"{name.replace('-', '_')}-{version}.dist-info"
    whl_path = wheel_dir / f"{name.replace('-', '_')}-{version}-py3-none-any.whl"
    with zipfile.ZipFile(whl_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(f"{dist_info}/METADATA", metadata)
        zf.writestr(f"{dist_info}/WHEEL", "Wheel-Version: 1.0\nRoot-Is-Purelib: true\n")
        zf.writestr(f"{dist_info}/RECORD", "")
    return whl_path


def _write_dir_sha256sums(directory: Path) -> None:
    lines: list[str] = []
    for p in sorted(directory.iterdir(), key=lambda x: x.name):
        if p.name != "SHA256SUMS" and p.is_file():
            lines.append(f"{_sha256_file(p)}  {p.name}\n")
    (directory / "SHA256SUMS").write_text("".join(lines), encoding="utf-8")


def _expect_failure(label: str, fn: object) -> None:
    assert callable(fn)
    try:
        fn()
    except PackageError:
        return
    raise AssertionError(f"expected PackageError for: {label}")


def _init_fake_repo(repo: Path, gen_sbom_src: Path, version: str = "0.1.0") -> int:
    (repo / "VERSION").write_text(f"{version}\n", encoding="utf-8")
    (repo / ".gitattributes").write_text(
        "/tests/ export-ignore\n"
        ".agents/skills/*/tests/ export-ignore\n"
        ".agents/skills/*/evals/ export-ignore\n",
        encoding="utf-8",
    )
    (repo / "tests").mkdir()
    (repo / "tests" / "skip.txt").write_text("skip\n", encoding="utf-8")

    for skill in SKILLS:
        pkg = "inf2dbt" if skill == "informatica-to-dbt" else "odi2dbt"
        skill_dir = repo / ".agents" / "skills" / skill
        (skill_dir / "scripts").mkdir(parents=True)
        (skill_dir / "tests").mkdir(parents=True)
        (skill_dir / "tests" / "skip.py").write_text("pass\n", encoding="utf-8")
        (skill_dir / "evals").mkdir(parents=True)
        (skill_dir / "evals" / "skip.yml").write_text("a: 1\n", encoding="utf-8")
        (skill_dir / "vendor" / "wheels").mkdir(parents=True)
        shutil.copyfile(gen_sbom_src, skill_dir / "scripts" / "gen_sbom.py")
        (skill_dir / "pyproject.toml").write_text(
            f'[project]\nname = "{pkg}"\nversion = "{version}"\n'
            'description = "fake"\nlicense = "MIT"\n',
            encoding="utf-8",
        )
        (skill_dir / "requirements-runtime.lock.txt").write_text(
            "demo-pkg==1.0.0\n",
            encoding="utf-8",
        )
        (skill_dir / "vendor" / "wheels" / "PYTHON_VERSION").write_text("3.12\n", encoding="utf-8")
        _make_fake_wheel(
            skill_dir / "vendor" / "wheels",
            pkg,
            version,
            f"Metadata-Version: 2.1\nName: {pkg}\nVersion: {version}\nLicense: MIT\n",
        )
        _write_dir_sha256sums(skill_dir / "vendor" / "wheels")
        (skill_dir / "vendor" / "SBOM.cdx.json").write_text(
            '{"bomFormat": "CycloneDX"}\n', encoding="utf-8"
        )
        (skill_dir / "vendor" / "THIRD_PARTY_LICENSES.md").write_text(
            "# Licenses\n", encoding="utf-8"
        )

    git_env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "Test",
        "GIT_AUTHOR_EMAIL": "test@example.com",
        "GIT_AUTHOR_DATE": "2026-01-02T03:04:05Z",
        "GIT_COMMITTER_NAME": "Test",
        "GIT_COMMITTER_EMAIL": "test@example.com",
        "GIT_COMMITTER_DATE": "2026-01-02T03:04:05Z",
    }
    for cmd in (
        ["git", "init", "-b", "main"],
        ["git", "add", "."],
        ["git", "commit", "-m", "init"],
    ):
        subprocess.run(cmd, cwd=repo, env=git_env, check=True, capture_output=True)

    for skill in SKILLS:
        rt_dir = repo / ".agents" / "skills" / skill / "vendor" / "wheels" / "runtime"
        rt_dir.mkdir(parents=True)
        shutil.copyfile(
            repo / ".agents" / "skills" / skill / "requirements-runtime.lock.txt",
            rt_dir / "requirements-runtime.lock.txt",
        )
        (rt_dir / "built-from-sdist.txt").write_text("", encoding="utf-8")
        _make_fake_wheel(
            rt_dir,
            "demo-pkg",
            "1.0.0",
            "Metadata-Version: 2.1\nName: demo-pkg\nVersion: 1.0.0\nLicense: MIT\n",
        )
        _write_dir_sha256sums(rt_dir)

    return int(_run_git(repo, ["show", "-s", "--format=%ct", "HEAD"]).decode("utf-8").strip())


def _self_test() -> int:
    gen_sbom_src = REPO_ROOT / ".agents" / "skills" / "odi-to-dbt" / "scripts" / "gen_sbom.py"
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        repo = root / "repo"
        repo.mkdir()
        commit_time = _init_fake_repo(repo, gen_sbom_src)

        out1 = root / "out1"
        out2 = root / "out2"
        ver = build_package(out_dir=out1, ref="HEAD", repo_root=repo)
        assert ver == "0.1.0"
        assert verify_package(package_dir=out1) == "0.1.0"

        # Code archive honors .gitattributes export-ignore.
        with tarfile.open(out1 / "convert2dbt-0.1.0.tar.gz", "r:gz") as tf:
            names = tf.getnames()
        assert not any(
            n.startswith("convert2dbt-0.1.0/tests/") or "/tests/" in n or "/evals/" in n
            for n in names
        ), names

        # Wheelhouse tar member paths and deterministic metadata.
        for skill in SKILLS:
            tar_name = f"convert2dbt-0.1.0-{skill}-runtime-wheelhouse.tar"
            with tarfile.open(out1 / tar_name, "r:") as tf:
                members = tf.getmembers()
            prefix = f"convert2dbt-0.1.0/.agents/skills/{skill}/vendor/wheels/runtime/"
            assert [m.name for m in members] == sorted(m.name for m in members)
            for m in members:
                assert m.name.startswith(prefix), m.name
                assert m.uid == 0 and m.gid == 0
                assert m.uname == "" and m.gname == ""
                assert m.mode == _FIXED_MODE
                assert m.mtime == commit_time

        # Runtime SBOM lists the fake wheel.
        for skill in SKILLS:
            sbom_text = (out1 / f"{skill}-runtime-SBOM.cdx.json").read_text(encoding="utf-8")
            assert "demo-pkg" in sbom_text

        # Deterministic wheelhouse tar across two builds even after file mtime changes.
        for skill in SKILLS:
            rt_dir = repo / ".agents" / "skills" / skill / "vendor" / "wheels" / "runtime"
            for entry in rt_dir.iterdir():
                os.utime(entry, (commit_time + 3600, commit_time + 3600))
        build_package(out_dir=out2, ref="HEAD", repo_root=repo)
        for skill in SKILLS:
            tar_name = f"convert2dbt-0.1.0-{skill}-runtime-wheelhouse.tar"
            assert (out1 / tar_name).read_bytes() == (out2 / tar_name).read_bytes()

        # Non-empty output dir fails build.
        _expect_failure(
            "non-empty out dir",
            lambda: build_package(out_dir=out1, ref="HEAD", repo_root=repo),
        )

        # Tampered output fails verify.
        tampered = root / "tampered"
        shutil.copytree(out1, tampered)
        target = tampered / "odi-to-dbt-SBOM.cdx.json"
        target.write_bytes(target.read_bytes() + b" ")
        _expect_failure("tampered output", lambda: verify_package(package_dir=tampered))

        # Extra file fails verify.
        extra = root / "extra"
        shutil.copytree(out1, extra)
        (extra / "unexpected.txt").write_text("x\n", encoding="utf-8")
        _expect_failure("extra file", lambda: verify_package(package_dir=extra))

        # Missing file listed in SHA256SUMS fails verify.
        missing = root / "missing"
        shutil.copytree(out1, missing)
        (missing / "odi-to-dbt-SBOM.cdx.json").unlink()
        _expect_failure("missing file", lambda: verify_package(package_dir=missing))

        # Missing file removed from both dir and SHA256SUMS fails verify.
        dropped = root / "dropped"
        shutil.copytree(out1, dropped)
        (dropped / "odi-to-dbt-SBOM.cdx.json").unlink()
        _write_dir_sha256sums(dropped)
        _expect_failure("incomplete package set", lambda: verify_package(package_dir=dropped))

        # Corrupted runtime wheel fails build.
        odi_rt = repo / ".agents" / "skills" / "odi-to-dbt" / "vendor" / "wheels" / "runtime"
        whl = odi_rt / "demo_pkg-1.0.0-py3-none-any.whl"
        saved_whl = whl.read_bytes()
        whl.write_bytes(saved_whl + b"corrupt")
        _expect_failure(
            "corrupted wheel",
            lambda: build_package(out_dir=root / "bad_corrupt", ref="HEAD", repo_root=repo),
        )
        whl.write_bytes(saved_whl)

        # Unlisted file in runtime dir fails build.
        stray = odi_rt / "extra.txt"
        stray.write_text("stray\n", encoding="utf-8")
        _expect_failure(
            "unlisted file",
            lambda: build_package(out_dir=root / "bad_unlisted", ref="HEAD", repo_root=repo),
        )
        stray.unlink()

        # Different requirements-runtime.lock.txt fails build.
        rt_lock = odi_rt / "requirements-runtime.lock.txt"
        saved_lock = rt_lock.read_bytes()
        rt_lock.write_text("demo-pkg==2.0.0\n", encoding="utf-8")
        _write_dir_sha256sums(odi_rt)
        _expect_failure(
            "different lock",
            lambda: build_package(out_dir=root / "bad_lock", ref="HEAD", repo_root=repo),
        )
        rt_lock.write_bytes(saved_lock)
        _write_dir_sha256sums(odi_rt)

        # Missing runtime SHA256SUMS fails build.
        sums = odi_rt / "SHA256SUMS"
        saved_sums = sums.read_bytes()
        sums.unlink()
        _expect_failure(
            "missing runtime SHA256SUMS",
            lambda: build_package(out_dir=root / "bad_nosums", ref="HEAD", repo_root=repo),
        )
        sums.write_bytes(saved_sums)

        # Test CLI error handling produces exit 1 with no traceback.
        proc = subprocess.run(
            [sys.executable, str(Path(__file__).resolve()), "verify", "--dir", str(extra)],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 1, proc.returncode
        assert "Traceback" not in proc.stderr, proc.stderr
        assert proc.stderr.startswith("error: "), proc.stderr

    print("build_release_package self-test: passed")
    return 0


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="build_release_package.py",
        description="Build and verify the convert2dbt offline release package.",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    p_build = sub.add_parser("build", help="Build the offline release package into --out.")
    p_build.add_argument(
        "--out",
        required=True,
        type=Path,
        help="Output directory (must be empty).",
    )
    p_build.add_argument("--ref", default="HEAD", help="Git ref to archive (default: HEAD).")
    p_verify = sub.add_parser("verify", help="Verify an offline release package directory.")
    p_verify.add_argument("--dir", required=True, type=Path, help="Package directory to verify.")
    return parser


def main(argv: list[str]) -> int:
    if argv == ["--self-test"]:
        return _self_test()
    parser = _build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else 2
    try:
        if args.command == "build":
            version = build_package(out_dir=args.out.resolve(), ref=args.ref)
            print(f"built offline release package for v{version} in {args.out}")
        elif args.command == "verify":
            version = verify_package(package_dir=args.dir.resolve())
            print(f"verified offline release package for v{version} in {args.dir}")
        else:
            raise PackageError(f"unknown command: {args.command}")
    except PackageError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
