from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path

SKILL_ROOT = Path(__file__).resolve().parents[2]
GEN_SCRIPT = SKILL_ROOT / "scripts" / "gen_sbom.py"
SBOM_PATH = SKILL_ROOT / "vendor" / "SBOM.cdx.json"
LICENSES_PATH = SKILL_ROOT / "vendor" / "THIRD_PARTY_LICENSES.md"

_FORBIDDEN_LICENSE_TOKENS = ("GPL", "LGPL", "AGPL", "SSPL", "PROPRIETARY", "NOASSERTION")


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _make_wheel(wheel_dir: Path, name: str, version: str, metadata: str) -> Path:
    dist_info = f"{name.replace('-', '_')}-{version}.dist-info"
    whl_path = wheel_dir / f"{name.replace('-', '_')}-{version}-py3-none-any.whl"
    with zipfile.ZipFile(whl_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(f"{dist_info}/METADATA", metadata)
        zf.writestr(f"{dist_info}/WHEEL", "Wheel-Version: 1.0\nRoot-Is-Purelib: true\n")
        zf.writestr(f"{dist_info}/RECORD", "")
    return whl_path


def _write_sums(directory: Path) -> None:
    lines = [
        f"{_sha256_file(p)}  {p.name}\n"
        for p in sorted(directory.iterdir(), key=lambda x: x.name)
        if p.is_file() and p.name != "SHA256SUMS"
    ]
    (directory / "SHA256SUMS").write_text("".join(lines), encoding="utf-8")


def _copy_skill_fixture(tmp_path: Path) -> Path:
    skill_copy = tmp_path / SKILL_ROOT.name
    (skill_copy / "scripts").mkdir(parents=True)
    shutil.copyfile(SKILL_ROOT / "pyproject.toml", skill_copy / "pyproject.toml")
    shutil.copyfile(GEN_SCRIPT, skill_copy / "scripts" / "gen_sbom.py")
    (skill_copy / "vendor" / "wheels").mkdir(parents=True)
    shutil.copyfile(
        SKILL_ROOT / "vendor" / "wheels" / "PYTHON_VERSION",
        skill_copy / "vendor" / "wheels" / "PYTHON_VERSION",
    )
    return skill_copy


def _run_gen_sbom(skill_dir: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(skill_dir / "scripts" / "gen_sbom.py"), *args],
        capture_output=True,
        text=True,
        check=False,
    )


def test_sbom_and_license_manifest_are_up_to_date() -> None:
    proc = subprocess.run(
        [sys.executable, str(GEN_SCRIPT), "--check"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr


def test_sbom_is_valid_cyclonedx_1_5_with_permissive_licenses() -> None:
    doc = json.loads(SBOM_PATH.read_text(encoding="utf-8"))
    assert doc["bomFormat"] == "CycloneDX"
    assert doc["specVersion"] == "1.5"
    assert doc["metadata"]["component"]["licenses"] == [
        {"expression": "LicenseRef-Anylogy-FSL-1.1-ALv2-Personal"}
    ]

    components = doc["components"]
    assert len(components) >= 20
    by_name = {c["name"]: c for c in components}
    for dbt_pkg in ("audit_helper", "audit_helper_ext", "dbt_utils"):
        assert dbt_pkg in by_name
        assert by_name[dbt_pkg]["licenses"] == [{"license": {"id": "Apache-2.0"}}]

    for comp in components:
        assert comp["hashes"] and len(comp["hashes"][0]["content"]) == 64
        lics = comp["licenses"]
        assert lics, f"Component {comp['name']} missing license"
        lic_str = lics[0].get("expression") or lics[0].get("license", {}).get("id", "")
        assert lic_str, f"Component {comp['name']} has empty SPDX license"
        for bad in _FORBIDDEN_LICENSE_TOKENS:
            assert bad not in lic_str.upper(), f"Forbidden license {lic_str} on {comp['name']}"

    md_text = LICENSES_PATH.read_text(encoding="utf-8")
    assert "## License Summary" in md_text
    assert "## Runtime Python Wheels" in md_text
    assert "## Vendored dbt Packages" in md_text


def test_runtime_sbom_license_handling(tmp_path: Path) -> None:
    skill_copy = _copy_skill_fixture(tmp_path)
    runtime_dir = skill_copy / "vendor" / "wheels" / "runtime"
    runtime_dir.mkdir(parents=True)
    _make_wheel(
        runtime_dir,
        "known-mit",
        "1.0.0",
        "Metadata-Version: 2.1\nName: known-mit\nVersion: 1.0.0\nLicense: MIT\n",
    )
    _make_wheel(
        runtime_dir,
        "known-expr",
        "1.2.0",
        "Metadata-Version: 2.4\nName: known-expr\nVersion: 1.2.0\n"
        "License-Expression: MIT OR Apache-2.0\n",
    )
    _make_wheel(
        runtime_dir,
        "non-spdx-bsd",
        "2.0.0",
        "Metadata-Version: 2.1\nName: non-spdx-bsd\nVersion: 2.0.0\n"
        "License: BSD\nClassifier: License :: OSI Approved :: BSD License\n",
    )
    _make_wheel(
        runtime_dir,
        "non-spdx-apache",
        "3.0.0",
        "Metadata-Version: 2.1\nName: non-spdx-apache\nVersion: 3.0.0\nLicense: Apache 2.0\n",
    )
    _make_wheel(
        runtime_dir,
        "mystery-pkg",
        "0.1.0",
        "Metadata-Version: 2.1\nName: mystery-pkg\nVersion: 0.1.0\nLicense: UNKNOWN\n",
    )
    _write_sums(runtime_dir)

    out_dir = tmp_path / "out"
    proc = _run_gen_sbom(skill_copy, "--runtime", "--out-dir", str(out_dir))
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "mystery-pkg" in proc.stderr
    assert "warning:" in proc.stderr.lower()

    sbom_path = out_dir / f"{SKILL_ROOT.name}-runtime-SBOM.cdx.json"
    md_path = out_dir / f"{SKILL_ROOT.name}-runtime-THIRD_PARTY_LICENSES.md"
    doc = json.loads(sbom_path.read_text(encoding="utf-8"))
    by_name = {c["name"]: c for c in doc["components"]}

    assert by_name["known-mit"]["licenses"] == [{"license": {"id": "MIT"}}]
    assert by_name["known-expr"]["licenses"] == [{"expression": "MIT OR Apache-2.0"}]
    assert by_name["non-spdx-bsd"]["licenses"] == [{"license": {"name": "BSD"}}]
    assert by_name["non-spdx-apache"]["licenses"] == [{"license": {"name": "Apache 2.0"}}]

    mystery = by_name["mystery-pkg"]
    assert "licenses" not in mystery
    assert {"name": "2dbt:license", "value": "undetermined"} in mystery["properties"]

    md_text = md_path.read_text(encoding="utf-8")
    assert "| `undetermined` | 1 |" in md_text
    assert "| `mystery-pkg` | `0.1.0` | `undetermined` |" in md_text
    assert "| `non-spdx-bsd` | `2.0.0` | `BSD` |" in md_text
    assert "| `non-spdx-apache` | `3.0.0` | `Apache 2.0` |" in md_text


def test_runtime_sbom_reads_non_ascii_license_metadata(tmp_path: Path) -> None:
    skill_copy = _copy_skill_fixture(tmp_path)
    runtime_dir = skill_copy / "vendor" / "wheels" / "runtime"
    runtime_dir.mkdir(parents=True)
    _make_wheel(
        runtime_dir,
        "accented-license",
        "1.0.0",
        "Metadata-Version: 2.1\nName: accented-license\nVersion: 1.0.0\n"
        "License: Copyright J\u00f6rg, all uses allowed\n",
    )
    _write_sums(runtime_dir)

    out_dir = tmp_path / "out"
    proc = _run_gen_sbom(skill_copy, "--runtime", "--out-dir", str(out_dir))
    assert proc.returncode == 0, proc.stdout + proc.stderr
    sbom = json.loads(
        (out_dir / f"{SKILL_ROOT.name}-runtime-SBOM.cdx.json").read_text(encoding="utf-8")
    )
    (component,) = sbom["components"]
    assert component["licenses"] == [
        {"license": {"name": "Copyright J\u00f6rg, all uses allowed"}}
    ]


def test_runtime_sbom_fails_on_checksum_mismatch(tmp_path: Path) -> None:
    skill_copy = _copy_skill_fixture(tmp_path)
    runtime_dir = skill_copy / "vendor" / "wheels" / "runtime"
    runtime_dir.mkdir(parents=True)
    whl = _make_wheel(
        runtime_dir,
        "demo-pkg",
        "1.0.0",
        "Metadata-Version: 2.1\nName: demo-pkg\nVersion: 1.0.0\nLicense: MIT\n",
    )
    _write_sums(runtime_dir)
    whl.write_bytes(whl.read_bytes() + b"tampered")

    proc = _run_gen_sbom(skill_copy, "--runtime", "--out-dir", str(tmp_path / "out"))
    assert proc.returncode == 1
    assert "Traceback" not in proc.stderr
    assert "SHA-256 mismatch" in proc.stderr


def test_runtime_sbom_fails_when_runtime_dir_missing_or_empty(tmp_path: Path) -> None:
    skill_copy = _copy_skill_fixture(tmp_path)
    out_dir = tmp_path / "out"

    missing = _run_gen_sbom(skill_copy, "--runtime", "--out-dir", str(out_dir))
    assert missing.returncode == 1
    assert "Traceback" not in missing.stderr
    assert "does not exist" in missing.stderr

    runtime_dir = skill_copy / "vendor" / "wheels" / "runtime"
    runtime_dir.mkdir(parents=True)
    (runtime_dir / "SHA256SUMS").write_text("", encoding="utf-8")
    empty = _run_gen_sbom(skill_copy, "--runtime", "--out-dir", str(out_dir))
    assert empty.returncode == 1
    assert "Traceback" not in empty.stderr
    assert "no wheels" in empty.stderr


def test_default_sbom_unaffected_by_present_runtime_dir(tmp_path: Path) -> None:
    skill_copy = tmp_path / SKILL_ROOT.name
    shutil.copytree(SKILL_ROOT / "vendor", skill_copy / "vendor")
    (skill_copy / "scripts").mkdir(parents=True)
    shutil.copyfile(SKILL_ROOT / "pyproject.toml", skill_copy / "pyproject.toml")
    shutil.copyfile(GEN_SCRIPT, skill_copy / "scripts" / "gen_sbom.py")

    before_sbom = (skill_copy / "vendor" / "SBOM.cdx.json").read_bytes()
    before_md = (skill_copy / "vendor" / "THIRD_PARTY_LICENSES.md").read_bytes()

    runtime_dir = skill_copy / "vendor" / "wheels" / "runtime"
    runtime_dir.mkdir(parents=True, exist_ok=True)
    _make_wheel(
        runtime_dir,
        "extra-runtime-pkg",
        "9.9.9",
        "Metadata-Version: 2.1\nName: extra-runtime-pkg\nVersion: 9.9.9\nLicense: MIT\n",
    )
    _write_sums(runtime_dir)

    check_proc = _run_gen_sbom(skill_copy, "--check")
    assert check_proc.returncode == 0, check_proc.stdout + check_proc.stderr

    run_proc = _run_gen_sbom(skill_copy)
    assert run_proc.returncode == 0, run_proc.stdout + run_proc.stderr
    assert (skill_copy / "vendor" / "SBOM.cdx.json").read_bytes() == before_sbom
    assert (skill_copy / "vendor" / "THIRD_PARTY_LICENSES.md").read_bytes() == before_md
