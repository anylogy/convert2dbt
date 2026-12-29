from __future__ import annotations

from pathlib import Path

import pytest

from odi2dbt.ingest.package_guard import validate_odi_document
from odi2dbt.ingest.xml_loader import OdiXmlLoadError, load_odi_xml


def test_iso8859_1_prolog_normalization_and_standalone_mapping(odi_fixtures_dir: Path) -> None:
    doc = load_odi_xml(odi_fixtures_dir / "odi_single_mapping_join.xml")
    assert doc.encoding == "ISO-8859-1"
    assert any(d.code == "ODI-ING-001" for d in doc.diagnostics)

    guard = validate_odi_document(doc)
    assert guard.accepted is True
    assert guard.export_kind == "STANDALONE_MAPPING"
    assert guard.diagnostics == []


def test_single_mapping_package_accepted(odi_fixtures_dir: Path) -> None:
    doc = load_odi_xml(odi_fixtures_dir / "odi_pkg_single_mapping.xml")
    guard = validate_odi_document(doc)
    assert guard.accepted is True
    assert guard.export_kind == "SINGLE_MAPPING_PACKAGE"
    assert guard.diagnostics == []


def test_reusable_mapping_accepted(odi_fixtures_dir: Path) -> None:
    doc = load_odi_xml(odi_fixtures_dir / "odi_reusable_mapping.xml")
    guard = validate_odi_document(doc)
    assert guard.accepted is True
    assert guard.export_kind == "REUSABLE_MAPPING"


def test_package_with_extra_mappings_is_accepted(odi_fixtures_dir: Path) -> None:
    doc = load_odi_xml(odi_fixtures_dir / "odi_pkg_multi_mapping.xml")
    guard = validate_odi_document(doc)
    assert guard.accepted is True
    assert guard.export_kind == "SINGLE_MAPPING_PACKAGE"
    assert guard.diagnostics == []


def test_package_with_several_mapping_steps_is_accepted(odi_fixtures_dir: Path) -> None:
    doc = load_odi_xml(odi_fixtures_dir / "odi_adwc_sample.xml")
    guard = validate_odi_document(doc)
    assert guard.accepted is True
    assert guard.export_kind == "MULTI_MAPPING_PACKAGE"
    assert guard.diagnostics == []


def test_multi_package_export_rejects_only_the_package_with_a_procedure(odi_fixtures_dir: Path) -> None:
    doc = load_odi_xml(odi_fixtures_dir / "odi_etl_offload_bdc.xml")
    guard = validate_odi_document(doc)
    assert guard.accepted is True
    assert guard.export_kind == "MULTI_PACKAGE"
    assert guard.rejected_package_ids == {"1"}
    assert [d.code for d in guard.diagnostics] == ["ODI-ING-016"]
    message = guard.diagnostics[0].message
    assert "'PRC Create Oracle Source Tables' has type 'T'" in message
    assert "Mappings left out with this package: MAP Load Customer Source Table" in message


def test_plain_export_rejected_with_odi_ing_006(odi_fixtures_dir: Path) -> None:
    doc = load_odi_xml(odi_fixtures_dir / "odi_plain_export_mapping.xml")
    guard = validate_odi_document(doc)
    assert guard.accepted is False
    assert [d.code for d in guard.diagnostics] == ["ODI-ING-006"]


def test_zero_mapping_package_rejected_with_odi_ing_005(tmp_path: Path) -> None:
    xml = tmp_path / "pkg_zero_mappings.xml"
    xml.write_text(
        """<?xml version="1.0" encoding="ISO-8859-1"?>
<SunopsisExport>
  <Object class="com.sunopsis.dwg.dbobj.SnpPackage">
    <Field name="IPackage">1</Field>
    <Field name="PackName">PKG_VARS_ONLY</Field>
  </Object>
  <Object class="com.sunopsis.dwg.dbobj.SnpStep">
    <Field name="IStep">10</Field>
    <Field name="IPackage">1</Field>
    <Field name="StepName">VAR_REFRESH</Field>
    <Field name="StepType">V</Field>
  </Object>
</SunopsisExport>
""",
        encoding="utf-8",
    )
    doc = load_odi_xml(xml)
    guard = validate_odi_document(doc)
    assert guard.accepted is False
    assert [d.code for d in guard.diagnostics] == ["ODI-ING-005"]
    assert "0 mapping steps" in guard.diagnostics[0].message


def test_xxe_external_entity_is_not_resolved(tmp_path: Path) -> None:
    secret = tmp_path / "secret.txt"
    secret.write_text("TOP_SECRET_VALUE", encoding="utf-8")
    xml = tmp_path / "xxe_probe.xml"
    xml.write_text(
        f"""<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE SunopsisExport [
  <!ENTITY xxe SYSTEM "file://{secret}">
]>
<SunopsisExport>
  <Object class="com.sunopsis.dwg.dbobj.SnpMapping">
    <Field name="IMapping">1</Field>
    <Field name="Name">&xxe;</Field>
  </Object>
</SunopsisExport>
""",
        encoding="utf-8",
    )
    with pytest.raises(OdiXmlLoadError, match="DOCTYPE"):
        load_odi_xml(xml)
