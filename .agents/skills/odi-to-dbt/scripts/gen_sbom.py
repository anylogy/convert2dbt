#!/usr/bin/env python3
"""Generate CycloneDX 1.5 SBOM and third-party license manifest for a skill wheelhouse.

Shared across informatica-to-dbt and odi-to-dbt: keep the copies in step.
Uses Python stdlib only so it runs offline inside air-gapped environments.

Usage:
  python3 scripts/gen_sbom.py [--check]
  python3 scripts/gen_sbom.py --runtime --out-dir DIR

--check exits 1 when vendor/SBOM.cdx.json or vendor/THIRD_PARTY_LICENSES.md is missing or stale.
--runtime reads vendor/wheels/runtime/ and writes <skill>-runtime-SBOM.cdx.json and
<skill>-runtime-THIRD_PARTY_LICENSES.md into DIR.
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
_SPDX_LICENSEREF_RE = re.compile(
    r"^(?:DocumentRef-[A-Za-z0-9.+-]+:)?LicenseRef-[A-Za-z0-9.+-]+$"
)
_SPDX_TOKEN_RE = re.compile(r"\(|\)|[^\s()]+")
_KNOWN_SPDX_IDS = frozenset(
    {
        "0BSD",
        "AFL-2.1",
        "AFL-3.0",
        "AGPL-3.0-only",
        "AGPL-3.0-or-later",
        "Apache-1.0",
        "Apache-1.1",
        "Apache-2.0",
        "Artistic-2.0",
        "Beerware",
        "BlueOak-1.0.0",
        "BSD-1-Clause",
        "BSD-2-Clause",
        "BSD-2-Clause-Patent",
        "BSD-2-Clause-Views",
        "BSD-3-Clause",
        "BSD-3-Clause-Attribution",
        "BSD-3-Clause-Clear",
        "BSD-4-Clause",
        "BSD-Source-Code",
        "BSL-1.0",
        "bzip2-1.0.6",
        "CC-BY-3.0",
        "CC-BY-4.0",
        "CC0-1.0",
        "CDDL-1.0",
        "CDLA-Permissive-2.0",
        "CDLA-Sharing-1.0",
        "CNRI-Python",
        "CPAL-1.0",
        "CPL-1.0",
        "Curl",
        "EPL-1.0",
        "EPL-2.0",
        "EUPL-1.2",
        "Fair",
        "GPL-2.0+",
        "GPL-2.0-only",
        "GPL-2.0-or-later",
        "GPL-3.0+",
        "GPL-3.0-only",
        "GPL-3.0-or-later",
        "Historical",
        "HPND",
        "HPND-sell-variant",
        "IJG",
        "IPL-1.0",
        "ISC",
        "JSON",
        "LGPL-2.0-only",
        "LGPL-2.0-or-later",
        "LGPL-2.1+",
        "LGPL-2.1-only",
        "LGPL-2.1-or-later",
        "LGPL-3.0+",
        "LGPL-3.0-only",
        "LGPL-3.0-or-later",
        "libpng-2.0",
        "MirOS",
        "MIT",
        "MIT-0",
        "MIT-Advertising",
        "MIT-CMU",
        "MIT-Modern-Variant",
        "MPL-1.1",
        "MPL-2.0",
        "MS-PL",
        "MS-RL",
        "NCSA",
        "NTP",
        "ODbL-1.0",
        "OFL-1.1",
        "OpenSSL",
        "OSL-3.0",
        "PDDL-1.0",
        "PHP-3.01",
        "PostgreSQL",
        "PSF-2.0",
        "Python-2.0",
        "Python-2.0.1",
        "QPL-1.0",
        "Ruby",
        "SAX-PD",
        "Sleepycat",
        "SMLNJ",
        "TCL",
        "TIFF",
        "Unicode-3.0",
        "Unicode-DFS-2016",
        "Unlicense",
        "UPL-1.0",
        "Vim",
        "W3C",
        "WTFPL",
        "X11",
        "Xnet",
        "Zlib",
        "ZPL-2.1",
    }
)
_KNOWN_SPDX_EXCEPTIONS = frozenset(
    {
        "Autoconf-exception-2.0",
        "Autoconf-exception-3.0",
        "Bison-exception-2.2",
        "Classpath-exception-2.0",
        "Font-exception-2.0",
        "Freetype-exception-2.0",
        "GCC-exception-3.1",
        "Libtool-exception",
        "LLVM-exception",
        "OpenSSL-exception",
        "Qt-GPL-exception-1.0",
        "Qt-LGPL-exception-1.1",
        "Swift-exception",
        "Universal-FOSS-exception-1.0",
        "WxWindows-exception-3.1",
    }
)
_UNKNOWN_MARKERS = frozenset({"", "UNKNOWN", "NONE", "N/A"})
_DBT_VERSION_RE = re.compile(r"""^\s*version\s*:\s*['"]?([^'"#\s]+)['"]?""", re.MULTILINE)


@dataclass(frozen=True)
class LicenseOverride:
    name: str
    version: str
    license_spdx: str
    source: str


# Add an entry only after reading the license of that exact artifact; never guess.
_LICENSE_OVERRIDES: dict[str, LicenseOverride] = {
    "b2904c2a4228c3d44f409c8ae8e2370eb21a26f7ac2ec5446df141dde3452042": LicenseOverride(
        name="isoduration",
        version="20.11.0",
        license_spdx="ISC",
        source=(
            "isoduration-20.11.0.dist-info/LICENSE in the wheel "
            "(ISC text; classifier ISC License (ISCL))"
        ),
    ),
    "fb6ae2fd4e7c921a165808a552060e722767cfa526f99ca5156ed2ce45a5c723": LicenseOverride(
        name="pathspec",
        version="1.0.4",
        license_spdx="MPL-2.0",
        source=(
            "pathspec-1.0.4.dist-info/licenses/LICENSE in the wheel "
            "(Mozilla Public License Version 2.0)"
        ),
    ),
    "f2d059943d348e08955ac62dca81ed774fe2e36c3a8c9f974db08927aaa7022d": LicenseOverride(
        name="openlineage-sql",
        version="1.56.0",
        license_spdx="Apache-2.0",
        source=(
            "https://github.com/OpenLineage/OpenLineage/blob/"
            "e7640aec5049810e8595161dd590c88d57d1b810/LICENSE "
            "(tag 1.56.0; the wheel declares no license)"
        ),
    ),
}


@dataclass(frozen=True)
class ComponentEntry:
    group: str
    name: str
    version: str
    license_spdx: str | None
    sha256: str
    purl: str
    artifact: str
    scope: str
    license_is_spdx: bool = True
    file_count: int | None = None
    license_source: str | None = None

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


def _is_spdx_license_id(token: str) -> bool:
    return token in _KNOWN_SPDX_IDS or bool(_SPDX_LICENSEREF_RE.fullmatch(token))


def _is_spdx_expression(value: str) -> bool:
    tokens = _SPDX_TOKEN_RE.findall(value)
    if not tokens:
        return False
    expect_operand = True
    expect_exception = False
    depth = 0
    for tok in tokens:
        if expect_exception:
            if tok in _KNOWN_SPDX_EXCEPTIONS or _SPDX_LICENSEREF_RE.fullmatch(tok):
                expect_exception = False
                expect_operand = False
                continue
            return False
        if expect_operand:
            if tok == "(":
                depth += 1
            elif _is_spdx_license_id(tok):
                expect_operand = False
            else:
                return False
        else:
            if tok == ")":
                depth -= 1
                if depth < 0:
                    return False
            elif tok in ("AND", "OR"):
                expect_operand = True
            elif tok == "WITH":
                expect_exception = True
            else:
                return False
    return depth == 0 and not expect_operand and not expect_exception


def _resolve_wheel_license(
    zf: zipfile.ZipFile,
    msg: email.message.Message,
    *,
    allow_unknown: bool = False,
) -> tuple[str | None, bool]:
    expr = (msg.get("License-Expression") or "").strip()
    if expr and expr.upper() not in _UNKNOWN_MARKERS:
        if not allow_unknown:
            return expr, True
        return expr, _is_spdx_expression(expr)

    lic_header = (msg.get("License") or "").strip()
    if lic_header and "\n" not in lic_header:
        if allow_unknown:
            if lic_header.upper() not in _UNKNOWN_MARKERS and _is_spdx_expression(lic_header):
                return lic_header, True
        elif _SPDX_SIMPLE_RE.fullmatch(lic_header) and lic_header.upper() != "UNKNOWN":
            return lic_header, True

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
            return detected, True

    if lic_header:
        detected = _license_from_text(lic_header)
        if detected:
            return detected, True

    classifiers = [
        c.strip() for c in (msg.get_all("Classifier") or []) if c.startswith("License ::")
    ]
    found: list[str] = []
    for cl in classifiers:
        if "MIT License" in cl:
            found.append("MIT")
        elif "Apache Software License" in cl:
            found.append("Apache-2.0")
        elif "BSD License" in cl and not allow_unknown:
            found.append("BSD-3-Clause")
        elif "Python Software Foundation License" in cl:
            found.append("PSF-2.0")
    unique = list(dict.fromkeys(found))
    if len(unique) == 1:
        return unique[0], True
    if len(unique) > 1:
        # Several classifiers do not say whether the licenses are alternatives or all apply.
        if allow_unknown:
            return " / ".join(unique), False
        return " OR ".join(unique), True

    if allow_unknown:
        if (
            lic_header
            and "\n" not in lic_header
            and "\r" not in lic_header
            and len(lic_header) <= 120
            and lic_header.upper() not in _UNKNOWN_MARKERS
        ):
            return lic_header, False
        bsd_classifier = any("BSD License" in cl for cl in classifiers)
        if bsd_classifier:
            return "BSD License", False
        return None, False

    pkg_name = msg.get("Name", "<unknown>")
    raise ValueError(f"Could not determine SPDX license for wheel '{pkg_name}'")


def _normalize_pypi_name(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def _collect_wheel_dir(
    wheel_dir: Path,
    *,
    group: str,
    scope: str,
    required: bool = False,
    allow_unknown_license: bool = False,
) -> list[ComponentEntry]:
    if required and not wheel_dir.is_dir():
        raise ValueError(f"{wheel_dir}: directory does not exist")
    sums_path = wheel_dir / "SHA256SUMS"
    if not sums_path.is_file():
        if required:
            raise ValueError(f"{wheel_dir}: missing SHA256SUMS")
        return []
    sums = _parse_sha256sums(sums_path)
    actual_wheels = {p.name for p in wheel_dir.glob("*.whl")}
    listed_wheels = {name for name in sums if name.endswith(".whl")}
    unlisted = sorted(actual_wheels - listed_wheels)
    if unlisted:
        raise ValueError(f"{wheel_dir}: wheel(s) missing from SHA256SUMS: {unlisted}")
    if required and not listed_wheels:
        raise ValueError(f"{wheel_dir}: no wheels listed in SHA256SUMS")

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
            msg = email.message_from_string(zf.read(meta_name).decode("utf-8"))
            pkg_name = (msg.get("Name") or "").strip()
            pkg_ver = (msg.get("Version") or "").strip()
            if not pkg_name or not pkg_ver:
                raise ValueError(f"{whl_path}: missing Name or Version in METADATA")
            lic, is_spdx = _resolve_wheel_license(zf, msg, allow_unknown=allow_unknown_license)
        norm = _normalize_pypi_name(pkg_name)
        license_source: str | None = None
        if allow_unknown_license and lic is None:
            override = _LICENSE_OVERRIDES.get(expected_hash)
            if override is not None:
                if _normalize_pypi_name(override.name) != norm or override.version != pkg_ver:
                    raise ValueError(
                        f"{whl_path}: license override for {expected_hash} expects "
                        f"{override.name}=={override.version}, got {pkg_name}=={pkg_ver}"
                    )
                lic = override.license_spdx
                is_spdx = _is_spdx_expression(lic)
                license_source = override.source
        rel_artifact = whl_path.relative_to(VENDOR_DIR).as_posix()
        components.append(
            ComponentEntry(
                group=group,
                name=pkg_name,
                version=pkg_ver,
                license_spdx=lic,
                license_is_spdx=is_spdx,
                sha256=expected_hash,
                purl=f"pkg:pypi/{norm}@{pkg_ver}",
                artifact=rel_artifact,
                scope=scope,
                license_source=license_source,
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


def _cdx_licenses(value: str, *, is_spdx: bool = True) -> list[dict[str, Any]]:
    if not is_spdx:
        return [{"license": {"name": value}}]
    if (
        _SPDX_OPERATORS_RE.search(value)
        or value.startswith(("LicenseRef-", "DocumentRef-"))
        or "(" in value
    ):
        return [{"expression": value}]
    return [{"license": {"id": value}}]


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


def _render_sbom_and_markdown(
    *,
    wheel_sections: list[tuple[str, list[ComponentEntry]]],
    dbt_pkgs: list[ComponentEntry],
    root_ref_suffix: str,
    title_suffix: str,
    manifest_source_note: str,
) -> tuple[str, str, list[str]]:
    root_name, root_version, root_license, root_desc = _load_root_metadata()
    py_ver_path = VENDOR_DIR / "wheels" / "PYTHON_VERSION"
    py_ver = py_ver_path.read_text(encoding="utf-8").strip() if py_ver_path.is_file() else ""

    all_components: list[ComponentEntry] = []
    for _, items in wheel_sections:
        all_components.extend(sorted(items, key=lambda c: (c.name.lower(), c.version)))
    all_components.extend(sorted(dbt_pkgs, key=lambda c: (c.name.lower(), c.version)))

    undetermined_names = [c.name for c in all_components if c.license_spdx is None]
    root_ref = f"pkg:pypi/{_normalize_pypi_name(root_name)}@{root_version}#{root_ref_suffix}"
    cdx_components: list[dict[str, Any]] = []
    for c in all_components:
        props = [
            {"name": "2dbt:group", "value": c.group},
            {"name": "2dbt:artifact", "value": c.artifact},
        ]
        if c.file_count is not None:
            props.append({"name": "2dbt:file_count", "value": str(c.file_count)})
        if c.license_source:
            props.append({"name": "2dbt:license_source", "value": c.license_source})
        if c.license_spdx is None:
            props.append({"name": "2dbt:license", "value": "undetermined"})
        comp_doc: dict[str, Any] = {
            "type": "library",
            "bom-ref": c.bom_ref,
            "name": c.name,
            "version": c.version,
            "scope": c.scope,
            "purl": c.purl,
            "hashes": [{"alg": "SHA-256", "content": c.sha256}],
        }
        if c.license_spdx is not None:
            comp_doc["licenses"] = _cdx_licenses(c.license_spdx, is_spdx=c.license_is_spdx)
        comp_doc["properties"] = props
        cdx_components.append(comp_doc)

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
        label = c.license_spdx if c.license_spdx is not None else "undetermined"
        lic_counts[label] = lic_counts.get(label, 0) + 1

    md_lines = [
        "<!-- Auto-generated by scripts/gen_sbom.py from vendor SHA256SUMS and wheel metadata. "
        "Do not edit. -->",
        "",
        f"# Third-Party Licenses and Bundled Packages (`{SKILL_DIR.name}`{title_suffix})",
        "",
        f"Skill package `{root_name}=={root_version}` is licensed under `{root_license}`.",
        manifest_source_note,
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
            lic_label = c.license_spdx if c.license_spdx is not None else "undetermined"
            md_lines.append(
                f"| `{c.name}` | `{c.version}` | `{lic_label}` | `{whl_name}` | `{c.sha256}` |"
            )

    for title, items in wheel_sections:
        _append_wheel_table(title, items)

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
            lic_label = c.license_spdx if c.license_spdx is not None else "undetermined"
            md_lines.append(
                f"| `{c.name}` | `{c.version}` | `{lic_label}` | "
                f"{c.file_count or 0} | `{c.sha256}` |"
            )

    overridden = sorted(
        (c for c in all_components if c.license_source),
        key=lambda x: (x.name.lower(), x.version),
    )
    if overridden:
        md_lines.extend(
            [
                "",
                "## License Overrides",
                "",
                "| Package | Version | License (SPDX) | Source |",
                "| :--- | :--- | :--- | :--- |",
            ]
        )
        for c in overridden:
            lic_label = c.license_spdx if c.license_spdx is not None else "undetermined"
            source = (c.license_source or "").replace("|", "\\|")
            md_lines.append(f"| `{c.name}` | `{c.version}` | `{lic_label}` | {source} |")

    md_lines.append("")
    return sbom_json, "\n".join(md_lines), undetermined_names


def render_outputs() -> tuple[str, str]:
    runtime_wheels = _collect_wheel_dir(VENDOR_DIR / "wheels", group="runtime", scope="required")
    dev_wheels = _collect_wheel_dir(VENDOR_DIR / "wheels" / "dev", group="dev", scope="optional")
    dbt_pkgs = _collect_dbt_packages(VENDOR_DIR / "dbt_packages")
    sbom_json, licenses_md, _ = _render_sbom_and_markdown(
        wheel_sections=[
            ("Runtime Python Wheels (`vendor/wheels/`)", runtime_wheels),
            ("Dev Python Wheels (`vendor/wheels/dev/`)", dev_wheels),
        ],
        dbt_pkgs=dbt_pkgs,
        root_ref_suffix="skill",
        title_suffix="",
        manifest_source_note=(
            "This manifest is generated from verified `SHA256SUMS`, wheel `METADATA`, "
            "and vendored dbt package `LICENSE` files."
        ),
    )
    return sbom_json, licenses_md


def render_runtime_outputs() -> tuple[str, str, list[str]]:
    stack_wheels = _collect_wheel_dir(
        VENDOR_DIR / "wheels" / "runtime",
        group="runtime_stack",
        scope="required",
        required=True,
        allow_unknown_license=True,
    )
    return _render_sbom_and_markdown(
        wheel_sections=[
            ("Runtime Stack Python Wheels (`vendor/wheels/runtime/`)", stack_wheels),
        ],
        dbt_pkgs=[],
        root_ref_suffix="runtime",
        title_suffix=" - Runtime Stack",
        manifest_source_note=(
            "This manifest is generated from verified `vendor/wheels/runtime/SHA256SUMS` "
            "and wheel `METADATA` for the runtime stack pinned by `requirements-runtime.lock.txt`."
        ),
    )


def _parse_args(argv: list[str]) -> tuple[bool, bool, Path | None]:
    check = False
    runtime = False
    out_dir: Path | None = None
    idx = 0
    while idx < len(argv):
        arg = argv[idx]
        if arg == "--check":
            check = True
        elif arg == "--runtime":
            runtime = True
        elif arg == "--out-dir":
            if idx + 1 >= len(argv):
                raise ValueError("--out-dir requires a directory path")
            idx += 1
            out_dir = Path(argv[idx])
        elif arg.startswith("--out-dir="):
            value = arg.split("=", 1)[1]
            if not value:
                raise ValueError("--out-dir requires a directory path")
            out_dir = Path(value)
        else:
            raise ValueError(f"unknown argument: {arg}")
        idx += 1

    if runtime:
        if check:
            raise ValueError("--runtime cannot be combined with --check")
        if out_dir is None:
            raise ValueError("--runtime requires --out-dir DIR")
    elif out_dir is not None:
        raise ValueError("--out-dir can only be used with --runtime")
    return check, runtime, out_dir


def main(argv: list[str]) -> int:
    try:
        check, runtime, out_dir = _parse_args(argv)
        if runtime:
            assert out_dir is not None
            sbom_json, licenses_md, undetermined = render_runtime_outputs()
            out_dir.mkdir(parents=True, exist_ok=True)
            sbom_path = out_dir / f"{SKILL_DIR.name}-runtime-SBOM.cdx.json"
            licenses_path = out_dir / f"{SKILL_DIR.name}-runtime-THIRD_PARTY_LICENSES.md"
            sbom_path.write_text(sbom_json, encoding="utf-8")
            licenses_path.write_text(licenses_md, encoding="utf-8")
            if undetermined:
                names = ", ".join(undetermined)
                print(
                    f"warning: license undetermined for {len(undetermined)} "
                    f"runtime package(s): {names}; verify the license of the exact pinned "
                    "wheel and add an entry to _LICENSE_OVERRIDES in scripts/gen_sbom.py",
                    file=sys.stderr,
                )
            print(f"wrote {sbom_path}")
            print(f"wrote {licenses_path}")
            return 0

        sbom_json, licenses_md = render_outputs()
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    if check:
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
