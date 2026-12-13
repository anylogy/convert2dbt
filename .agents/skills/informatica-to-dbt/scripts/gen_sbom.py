#!/usr/bin/env python3
"""Generate CycloneDX 1.5 SBOM and third-party license manifest for a skill wheelhouse.

Shared across informatica-to-dbt and odi-to-dbt: keep the copies in step.
Uses Python stdlib only so it runs offline inside air-gapped environments.

Usage: python3 scripts/gen_sbom.py [--check]
--check exits 1 when vendor/SBOM.cdx.json or vendor/THIRD_PARTY_LICENSES.md is missing or stale.
"""

from __future__ import annotations

import email
import hashlib
import json
import re
import sys
import tomllib
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

SKILL_DIR = Path(__file__).resolve().parents[1]
VENDOR_DIR = SKILL_DIR / "vendor"
SBOM_PATH = VENDOR_DIR / "SBOM.cdx.json"
LICENSES_PATH = VENDOR_DIR / "THIRD_PARTY_LICENSES.md"

_SPDX_OPERATORS_RE = re.compile(r"\b(?:AND|OR|WITH)\b")
_SPDX_SIMPLE_RE = re.compile(r"^[A-Za-z0-9.+-]+(?:\s+(?:AND|OR|WITH)\s+[A-Za-z0-9.+-]+)*$")
_DBT_VERSION_RE = re.compile(r"""^\s*version\s*:\s*['"]?([^'"#\s]+)['"]?""", re.MULTILINE)


@dataclass(frozen=True)
class ComponentEntry:
    group: str
    name: str
    version: str
    license_spdx: str
    sha256: str
    purl: str
    artifact: str
    scope: str
    file_count: int | None = None

    @property
    def bom_ref(self) -> str:
        return self.purl


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _parse_sha256sums(path: Path) -> dict[str, str]:
    entries: dict[str, str] = {}
    for lineno, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        line = raw.strip()
        if not line:
            continue
        parts = line.split(None, 1)
        if len(parts) != 2:
            raise ValueError(f"{path}:{lineno}: malformed SHA256SUMS line")
        digest, fname = parts[0].lower(), parts[1].lstrip("*")
        if not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise ValueError(f"{path}:{lineno}: invalid SHA-256 digest '{digest}'")
        entries[fname] = digest
    return entries


def _license_from_text(text: str) -> str | None:
    low = text.lower()
    if "apache license" in low and "version 2.0" in low:
        return "Apache-2.0"
    if "permission is hereby granted, free of charge" in low and "substantial portions" in low:
        return "MIT"
    if "redistribution and use in source and binary forms" in low:
        if "neither the name" in low or "specific prior written permission" in low:
            return "BSD-3-Clause"
        return "BSD-2-Clause"
    if "python software foundation license" in low:
        return "PSF-2.0"
    return None


def _resolve_wheel_license(zf: zipfile.ZipFile, msg: email.message.Message) -> str:
    expr = (msg.get("License-Expression") or "").strip()
    if expr and expr.upper() != "UNKNOWN":
        return expr

    lic_header = (msg.get("License") or "").strip()
    if lic_header and "\n" not in lic_header and _SPDX_SIMPLE_RE.fullmatch(lic_header):
        if lic_header.upper() != "UNKNOWN":
            return lic_header

    # Inspect embedded license files inside .dist-info before falling back to broad classifiers
    # (for example Jinja2 declares only the broad "BSD License" classifier while its LICENSE.txt
    # is specifically BSD-3-Clause).
    lic_files = sorted(
        n
        for n in zf.namelist()
        if ".dist-info/" in n and not n.endswith("/") and "licen" in Path(n).name.lower()
    )
    for name in lic_files:
        detected = _license_from_text(zf.read(name).decode("utf-8", errors="replace"))
        if detected:
            return detected

    if lic_header:
        detected = _license_from_text(lic_header)
        if detected:
            return detected

    classifiers = [
        c.strip() for c in (msg.get_all("Classifier") or []) if c.startswith("License ::")
    ]
    found: list[str] = []
    for cl in classifiers:
        if "MIT License" in cl:
            found.append("MIT")
        elif "Apache Software License" in cl:
            found.append("Apache-2.0")
        elif "BSD License" in cl:
            found.append("BSD-3-Clause")
        elif "Python Software Foundation License" in cl:
            found.append("PSF-2.0")
    unique = list(dict.fromkeys(found))
    if len(unique) == 1:
        return unique[0]
    if len(unique) > 1:
        return " OR ".join(unique)

    pkg_name = msg.get("Name", "<unknown>")
    raise ValueError(f"Could not determine SPDX license for wheel '{pkg_name}'")


def _normalize_pypi_name(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def _collect_wheel_dir(wheel_dir: Path, *, group: str, scope: str) -> list[ComponentEntry]:
    sums_path = wheel_dir / "SHA256SUMS"
    if not sums_path.is_file():
        return []
    sums = _parse_sha256sums(sums_path)
    actual_wheels = {p.name for p in wheel_dir.glob("*.whl")}
    listed_wheels = {name for name in sums if name.endswith(".whl")}
    unlisted = sorted(actual_wheels - listed_wheels)
    if unlisted:
        raise ValueError(f"{wheel_dir}: wheel(s) missing from SHA256SUMS: {unlisted}")

    components: list[ComponentEntry] = []
    for fname in sorted(listed_wheels):
        whl_path = wheel_dir / fname
        if not whl_path.is_file():
            raise ValueError(f"{sums_path}: listed wheel '{fname}' does not exist")
        actual_hash = _sha256_file(whl_path)
        expected_hash = sums[fname]
        if actual_hash != expected_hash:
            raise ValueError(
                f"{whl_path}: SHA-256 mismatch (expected {expected_hash}, got {actual_hash})"
            )
        with zipfile.ZipFile(whl_path) as zf:
            meta_name = next(
                (n for n in zf.namelist() if n.endswith(".dist-info/METADATA")), None
            )
            if meta_name is None:
                raise ValueError(f"{whl_path}: missing .dist-info/METADATA")
            msg = email.message_from_bytes(zf.read(meta_name))
            pkg_name = (msg.get("Name") or "").strip()
            pkg_ver = (msg.get("Version") or "").strip()
            if not pkg_name or not pkg_ver:
                raise ValueError(f"{whl_path}: missing Name or Version in METADATA")
            lic = _resolve_wheel_license(zf, msg)
        norm = _normalize_pypi_name(pkg_name)
        rel_artifact = whl_path.relative_to(VENDOR_DIR).as_posix()
        components.append(
            ComponentEntry(
                group=group,
                name=pkg_name,
                version=pkg_ver,
                license_spdx=lic,
                sha256=expected_hash,
                purl=f"pkg:pypi/{norm}@{pkg_ver}",
                artifact=rel_artifact,
                scope=scope,
            )
        )
    return components


def _collect_dbt_packages(dbt_dir: Path) -> list[ComponentEntry]:
    sums_path = dbt_dir / "SHA256SUMS"
    if not sums_path.is_file():
        return []
    sums = _parse_sha256sums(sums_path)
    by_pkg: dict[str, list[tuple[str, str]]] = {}
    for rel_str, digest in sorted(sums.items()):
        rel_path = Path(rel_str)
        full = dbt_dir / rel_path
        if not full.is_file():
            raise ValueError(f"{sums_path}: listed file '{rel_str}' does not exist")
        actual = _sha256_file(full)
        if actual != digest:
            raise ValueError(f"{full}: SHA-256 mismatch (expected {digest}, got {actual})")
        if len(rel_path.parts) < 2:
            continue
        pkg_name = rel_path.parts[0]
        by_pkg.setdefault(pkg_name, []).append((rel_str, digest))

    components: list[ComponentEntry] = []
    for pkg_name in sorted(by_pkg):
        pkg_dir = dbt_dir / pkg_name
        proj_path = pkg_dir / "dbt_project.yml"
        version = "vendored"
        if proj_path.is_file():
            m = _DBT_VERSION_RE.search(proj_path.read_text(encoding="utf-8"))
            if m:
                version = m.group(1)
        lic_path = next(
            (p for p in sorted(pkg_dir.iterdir()) if p.is_file() and "licen" in p.name.lower()),
            None,
        )
        if lic_path is None:
            raise ValueError(f"{pkg_dir}: missing LICENSE file")
        lic = _license_from_text(lic_path.read_text(encoding="utf-8", errors="replace"))
        if not lic:
            raise ValueError(f"{lic_path}: could not determine SPDX license")
        manifest_text = "\n".join(f"{digest}  {rel}" for rel, digest in by_pkg[pkg_name]) + "\n"
        pkg_digest = hashlib.sha256(manifest_text.encode("utf-8")).hexdigest()
        components.append(
            ComponentEntry(
                group="dbt_package",
                name=pkg_name,
                version=version,
                license_spdx=lic,
                sha256=pkg_digest,
                purl=f"pkg:generic/dbt-package/{pkg_name}@{version}",
                artifact=f"dbt_packages/{pkg_name}",
                scope="required",
                file_count=len(by_pkg[pkg_name]),
            )
        )
    return components


def _cdx_licenses(spdx: str) -> list[dict[str, Any]]:
    if _SPDX_OPERATORS_RE.search(spdx) or spdx.startswith("LicenseRef-"):
        return [{"expression": spdx}]
    return [{"license": {"id": spdx}}]


def _load_root_metadata() -> tuple[str, str, str, str]:
    data = tomllib.loads((SKILL_DIR / "pyproject.toml").read_text(encoding="utf-8"))
    proj = data["project"]
    name = str(proj["name"])
    version = str(proj["version"])
    lic = proj.get("license", "")
    if isinstance(lic, dict):
        lic = str(lic.get("text", "") or lic.get("id", ""))
    lic = str(lic).strip()
    if not lic:
        raise ValueError(f"{SKILL_DIR / 'pyproject.toml'}: missing project.license")
    desc = str(proj.get("description", ""))
    return name, version, lic, desc


def render_outputs() -> tuple[str, str]:
    root_name, root_version, root_license, root_desc = _load_root_metadata()
    py_ver_path = VENDOR_DIR / "wheels" / "PYTHON_VERSION"
    py_ver = py_ver_path.read_text(encoding="utf-8").strip() if py_ver_path.is_file() else ""

    runtime_wheels = _collect_wheel_dir(VENDOR_DIR / "wheels", group="runtime", scope="required")
    dev_wheels = _collect_wheel_dir(VENDOR_DIR / "wheels" / "dev", group="dev", scope="optional")
    dbt_pkgs = _collect_dbt_packages(VENDOR_DIR / "dbt_packages")
    all_components = [
        *sorted(runtime_wheels, key=lambda c: (c.name.lower(), c.version)),
        *sorted(dev_wheels, key=lambda c: (c.name.lower(), c.version)),
        *sorted(dbt_pkgs, key=lambda c: (c.name.lower(), c.version)),
    ]

    root_ref = f"pkg:pypi/{_normalize_pypi_name(root_name)}@{root_version}#skill"
    cdx_components: list[dict[str, Any]] = []
    for c in all_components:
        props = [
            {"name": "2dbt:group", "value": c.group},
            {"name": "2dbt:artifact", "value": c.artifact},
        ]
        if c.file_count is not None:
            props.append({"name": "2dbt:file_count", "value": str(c.file_count)})
        cdx_components.append(
            {
                "type": "library",
                "bom-ref": c.bom_ref,
                "name": c.name,
                "version": c.version,
                "scope": c.scope,
                "purl": c.purl,
                "hashes": [{"alg": "SHA-256", "content": c.sha256}],
                "licenses": _cdx_licenses(c.license_spdx),
                "properties": props,
            }
        )

    sbom_doc: dict[str, Any] = {
        "bomFormat": "CycloneDX",
        "specVersion": "1.5",
        "version": 1,
        "metadata": {
            "component": {
                "type": "application",
                "bom-ref": root_ref,
                "name": SKILL_DIR.name,
                "version": root_version,
                "description": root_desc,
                "licenses": _cdx_licenses(root_license),
                "properties": [
                    {"name": "2dbt:package", "value": root_name},
                    *(
                        [{"name": "2dbt:python_version", "value": py_ver}]
                        if py_ver
                        else []
                    ),
                ],
            }
        },
        "components": cdx_components,
        "dependencies": [
            {
                "ref": root_ref,
                "dependsOn": [c.bom_ref for c in all_components if c.scope == "required"],
            }
        ],
    }
    sbom_json = json.dumps(sbom_doc, indent=2) + "\n"

    lic_counts: dict[str, int] = {}
    for c in all_components:
        lic_counts[c.license_spdx] = lic_counts.get(c.license_spdx, 0) + 1

    md_lines = [
        "<!-- Auto-generated by scripts/gen_sbom.py from vendor SHA256SUMS and wheel metadata. "
        "Do not edit. -->",
        "",
        f"# Third-Party Licenses and Bundled Packages (`{SKILL_DIR.name}`)",
        "",
        f"Skill package `{root_name}=={root_version}` is licensed under `{root_license}`.",
        "This manifest is generated from verified `SHA256SUMS`, wheel `METADATA`, "
        "and vendored dbt package `LICENSE` files.",
        "",
        "## License Summary",
        "",
        "| License (SPDX) | Components |",
        "| :--- | :---: |",
    ]
    for spdx, count in sorted(lic_counts.items()):
        md_lines.append(f"| `{spdx}` | {count} |")

    def _append_wheel_table(title: str, items: list[ComponentEntry]) -> None:
        if not items:
            return
        md_lines.extend(
            [
                "",
                f"## {title}",
                "",
                "| Package | Version | License (SPDX) | Wheel | SHA-256 |",
                "| :--- | :--- | :--- | :--- | :--- |",
            ]
        )
        for c in sorted(items, key=lambda x: (x.name.lower(), x.version)):
            whl_name = Path(c.artifact).name
            md_lines.append(
                f"| `{c.name}` | `{c.version}` | `{c.license_spdx}` | `{whl_name}` | `{c.sha256}` |"
            )

    _append_wheel_table("Runtime Python Wheels (`vendor/wheels/`)", runtime_wheels)
    _append_wheel_table("Dev Python Wheels (`vendor/wheels/dev/`)", dev_wheels)

    if dbt_pkgs:
        md_lines.extend(
            [
                "",
                "## Vendored dbt Packages (`vendor/dbt_packages/`)",
                "",
                "| Package | Version | License (SPDX) | Files | Manifest SHA-256 |",
                "| :--- | :--- | :--- | :---: | :--- |",
            ]
        )
        for c in sorted(dbt_pkgs, key=lambda x: x.name.lower()):
            md_lines.append(
                f"| `{c.name}` | `{c.version}` | `{c.license_spdx}` | "
                f"{c.file_count or 0} | `{c.sha256}` |"
            )

    md_lines.append("")
    return sbom_json, "\n".join(md_lines)


def main(argv: list[str]) -> int:
    sbom_json, licenses_md = render_outputs()
    if "--check" in argv:
        stale: list[Path] = []
        if not SBOM_PATH.is_file() or SBOM_PATH.read_text(encoding="utf-8") != sbom_json:
            stale.append(SBOM_PATH)
        if (
            not LICENSES_PATH.is_file()
            or LICENSES_PATH.read_text(encoding="utf-8") != licenses_md
        ):
            stale.append(LICENSES_PATH)
        if stale:
            for p in stale:
                print(f"{p} is stale; run scripts/gen_sbom.py", file=sys.stderr)
            return 1
        return 0

    SBOM_PATH.write_text(sbom_json, encoding="utf-8")
    LICENSES_PATH.write_text(licenses_md, encoding="utf-8")
    print(f"wrote {SBOM_PATH}")
    print(f"wrote {LICENSES_PATH}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
