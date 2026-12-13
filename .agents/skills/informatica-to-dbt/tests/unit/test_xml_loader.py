from __future__ import annotations

from pathlib import Path

import pytest

from inf2dbt.ingest.xml_loader import (
    XmlLoadError,
    discover_xml_files,
    load_powermart_xml,
    normalize_text,
)
from inf2dbt.models.diagnostics import ErrorKind, ErrorSeverity


def test_load_windows_1252_fixture_without_utf8_failure(employees_xml_path: Path) -> None:
    loaded = load_powermart_xml(employees_xml_path)
    assert loaded.root.tag == "POWERMART"
    assert loaded.detected_encoding.lower() == "windows-1252"
    assert loaded.fallback_used is False
    assert loaded.diagnostics == []
    assert len(loaded.sha256) == 64


def test_load_xml_encoding_fallback_emits_inf_ing_001(tmp_path: Path) -> None:
    xml_bytes = (
        b'<?xml version="1.0" encoding="UTF-8"?>\n'
        b"<POWERMART><!-- ch\xe0r\xe1\xe7ter\x9a --><REPOSITORY NAME=\"R1\"/></POWERMART>"
    )
    bad_file = tmp_path / "misdeclared.xml"
    bad_file.write_bytes(xml_bytes)

    loaded = load_powermart_xml(bad_file)
    assert loaded.root.tag == "POWERMART"
    assert loaded.fallback_used is True
    assert loaded.detected_encoding == "cp1252"
    assert len(loaded.diagnostics) == 1
    diag = loaded.diagnostics[0]
    assert diag.code == "INF-ING-001"
    assert diag.kind == ErrorKind.INGESTION
    assert diag.severity == ErrorSeverity.WARNING


def test_load_xml_blocks_xxe_entities(tmp_path: Path) -> None:
    xxe_attr = (
        b'<?xml version="1.0" encoding="UTF-8"?>\n'
        b'<!DOCTYPE POWERMART [<!ENTITY secret SYSTEM "file:///etc/hostname">]>\n'
        b'<POWERMART><REPOSITORY NAME="&secret;"/></POWERMART>'
    )
    xxe_attr_file = tmp_path / "xxe_attr.xml"
    xxe_attr_file.write_bytes(xxe_attr)
    with pytest.raises(XmlLoadError):
        load_powermart_xml(xxe_attr_file)

    xxe_elem = (
        b'<?xml version="1.0" encoding="UTF-8"?>\n'
        b'<!DOCTYPE POWERMART [<!ENTITY secret SYSTEM "file:///etc/hostname">]>\n'
        b"<POWERMART><REPOSITORY>&secret;</REPOSITORY></POWERMART>"
    )
    xxe_elem_file = tmp_path / "xxe_elem.xml"
    xxe_elem_file.write_bytes(xxe_elem)
    loaded = load_powermart_xml(xxe_elem_file)
    repo = loaded.root.find("REPOSITORY")
    assert repo is not None
    assert (repo.text or "") == ""


def test_load_corrupt_xml_raises_xml_load_error(tmp_path: Path) -> None:
    broken = tmp_path / "broken.xml"
    broken.write_bytes(b"<POWERMART><UNCLOSED></POWERMART>")
    with pytest.raises(XmlLoadError):
        load_powermart_xml(broken)


def test_normalize_text_and_discover_xml_files(tmp_path: Path) -> None:
    assert normalize_text("a <> b\r\nand c <> 'd'\r") == "a <> b\nand c <> 'd'\n"
    assert normalize_text(None) == ""

    sub = tmp_path / "sub"
    sub.mkdir()
    f1 = tmp_path / "a.XML"
    f2 = sub / "b.xml"
    f3 = sub / "ignore.txt"
    for f in (f1, f2, f3):
        f.write_text("", encoding="utf-8")

    found = discover_xml_files([tmp_path])
    assert found == [f1.resolve(), f2.resolve()]
