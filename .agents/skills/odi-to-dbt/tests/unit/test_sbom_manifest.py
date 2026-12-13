from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

SKILL_ROOT = Path(__file__).resolve().parents[2]
GEN_SCRIPT = SKILL_ROOT / "scripts" / "gen_sbom.py"
SBOM_PATH = SKILL_ROOT / "vendor" / "SBOM.cdx.json"
LICENSES_PATH = SKILL_ROOT / "vendor" / "THIRD_PARTY_LICENSES.md"

_FORBIDDEN_LICENSE_TOKENS = ("GPL", "LGPL", "AGPL", "SSPL", "PROPRIETARY", "NOASSERTION")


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
