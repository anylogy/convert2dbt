from __future__ import annotations

import subprocess
import tomllib
from pathlib import Path

import pytest

from inf2dbt.ingest.xml_loader import (
    DEFAULT_MAX_XML_BYTES,
    XmlLoadError,
    load_powermart_xml,
)
from inf2dbt.reconcile.query_builder import TableReconcileSpec
from inf2dbt.reconcile.reladiff_adapter import render_reladiff_config, run_reladiff


def _reconcile_spec(**overrides: object) -> TableReconcileSpec:
    data: dict[str, object] = {
        "model_name": "fct_orders",
        "source_table": "legacy.fct_orders",
        "target_table": "dbt.fct_orders",
        "join_columns": ["order_id"],
        "source_connection": "postgresql://svc@legacy.internal:5432/prod",
        "target_connection": "postgresql://svc@target.internal:5432/dw",
    }
    data.update(overrides)
    return TableReconcileSpec(**data)


def test_xml_loader_rejects_deeply_nested_xml_by_default_and_allows_opt_in(
    tmp_path: Path,
) -> None:
    depth = 300
    payload = b"<POWERMART>" + (b"<N>" * depth) + (b"</N>" * depth) + b"</POWERMART>"
    deep_xml = tmp_path / "deep.xml"
    deep_xml.write_bytes(payload)

    with pytest.raises(XmlLoadError):
        load_powermart_xml(deep_xml)

    loaded = load_powermart_xml(deep_xml, huge_tree=True)
    assert loaded.root.tag == "POWERMART"


def test_xml_loader_enforces_huge_tree_false_during_encoding_fallback(tmp_path: Path) -> None:
    depth = 300
    payload = (
        b'<?xml version="1.0" encoding="UTF-8"?>\n'
        b"<POWERMART><!-- ch\xe0r\x9a -->"
        + (b"<N>" * depth)
        + (b"</N>" * depth)
        + b"</POWERMART>"
    )
    deep_fallback = tmp_path / "deep_cp1252.xml"
    deep_fallback.write_bytes(payload)

    with pytest.raises(XmlLoadError):
        load_powermart_xml(deep_fallback)


def test_xml_loader_enforces_max_bytes_cap_before_reading(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    xml_file = tmp_path / "small.xml"
    payload = b"<POWERMART><REPOSITORY NAME='R1'/></POWERMART>"
    xml_file.write_bytes(payload)

    loaded = load_powermart_xml(xml_file, max_bytes=len(payload))
    assert loaded.root.tag == "POWERMART"

    def _fail_if_read(self: Path) -> bytes:
        raise AssertionError(f"read_bytes should not be called for oversized file {self}")

    monkeypatch.setattr(Path, "read_bytes", _fail_if_read)
    with pytest.raises(XmlLoadError, match="exceeds the cap"):
        load_powermart_xml(xml_file, max_bytes=len(payload) - 1)


def test_xml_loader_default_512mb_cap_rejects_oversized_sparse_file(tmp_path: Path) -> None:
    oversized = tmp_path / "oversized.xml"
    with oversized.open("wb") as handle:
        handle.truncate(DEFAULT_MAX_XML_BYTES + 1)

    with pytest.raises(XmlLoadError, match=str(DEFAULT_MAX_XML_BYTES)):
        load_powermart_xml(oversized)


@pytest.mark.parametrize("bad_limit", [0, -1, -1024])
def test_xml_loader_rejects_non_positive_max_bytes(tmp_path: Path, bad_limit: int) -> None:
    xml_file = tmp_path / "valid.xml"
    xml_file.write_bytes(b"<POWERMART/>")

    with pytest.raises(ValueError, match="positive"):
        load_powermart_xml(xml_file, max_bytes=bad_limit)


def test_reladiff_emits_where_when_source_and_target_filters_match() -> None:
    spec = _reconcile_spec(
        source_filter="load_dt = '2026-01-01'",
        target_filter="  load_dt = '2026-01-01'  ",
    )
    rendered = render_reladiff_config(spec)
    parsed = tomllib.loads(rendered)
    assert parsed["run"]["reconcile"]["where"] == "load_dt = '2026-01-01'"

    observed_where: list[str | None] = []

    def _runner(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        conf_path = Path(cmd[cmd.index("--conf") + 1])
        cfg = tomllib.loads(conf_path.read_text(encoding="utf-8"))
        observed_where.append(cfg["run"]["reconcile"].get("where"))
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    res = run_reladiff(spec, reladiff_executable="reladiff", runner=_runner)
    assert res.matched is True
    assert observed_where == ["load_dt = '2026-01-01'"]


@pytest.mark.parametrize(
    ("source_filter", "target_filter"),
    [
        (None, None),
        ("", ""),
        ("   ", None),
        (None, "   "),
    ],
)
def test_reladiff_omits_where_when_both_filters_are_unset(
    source_filter: str | None,
    target_filter: str | None,
) -> None:
    spec = _reconcile_spec(source_filter=source_filter, target_filter=target_filter)
    parsed = tomllib.loads(render_reladiff_config(spec))
    assert "where" not in parsed["run"]["reconcile"]


@pytest.mark.parametrize(
    ("source_filter", "target_filter"),
    [
        ("src_dt = '2026-01-01'", "tgt_dt = '2026-01-01'"),
        (None, "tgt_dt = '2026-01-01'"),
        ("src_dt = '2026-01-01'", None),
        ("src_dt = '2026-01-01'", "   "),
    ],
)
def test_reladiff_fails_closed_when_source_and_target_filters_differ(
    source_filter: str | None,
    target_filter: str | None,
) -> None:
    spec = _reconcile_spec(source_filter=source_filter, target_filter=target_filter)

    with pytest.raises(ValueError, match="single shared 'where' filter"):
        render_reladiff_config(spec)

    called = False

    def _never_called(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        nonlocal called
        called = True
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    with pytest.raises(ValueError, match="single shared 'where' filter"):
        run_reladiff(spec, reladiff_executable="reladiff", runner=_never_called)
    assert called is False


def test_reladiff_asymmetric_filter_error_does_not_echo_sensitive_literals() -> None:
    email = "alice.secret@corp.example"
    ssn = "123-45-6789"
    spec = _reconcile_spec(
        source_filter=f"email <> '{email}'",
        target_filter=f"ssn <> '{ssn}'",
    )

    with pytest.raises(ValueError) as exc_info:
        render_reladiff_config(spec)

    msg = str(exc_info.value)
    assert email not in msg
    assert ssn not in msg
