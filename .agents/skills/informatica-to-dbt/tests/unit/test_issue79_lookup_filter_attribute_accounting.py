from __future__ import annotations

import re
from pathlib import Path

import pytest
from cli_pipeline_harness import run_cli_pipeline
from test_issue40_session_settings import _build_session_xml, _run_pipeline

from inf2dbt.ingest import attribute_accounting as acc
from inf2dbt.ingest.session_overrides import (
    canonicalize_instance_key,
    canonicalize_node_tableattr_key,
)

REPO_ROOT = Path(__file__).resolve().parents[5]
FIXTURES = REPO_ROOT / "tests" / "fixtures" / "informatica"
SRC = Path(__file__).resolve().parents[2] / "src" / "inf2dbt"

_DAILY_LKP_FILTER = (
    '<TABLEATTRIBUTE NAME ="Lookup Source Filter" VALUE =""/>\n'
    '            <TABLEATTRIBUTE NAME ="Lookup caching enabled" VALUE ="YES"/>\n'
    '            <TABLEATTRIBUTE NAME ="Lookup policy on multiple match" VALUE ="Use Any Value"/>\n'
    '            <TABLEATTRIBUTE NAME ="Lookup condition" VALUE ="CURR_PP_FLAG = in_CURR_PP_FLAG"/>'
)


def _comptime_with_daily_lookup_filter(tmp_path: Path, value: str) -> Path:
    text = (FIXTURES / "hhs_comptime.xml").read_bytes().decode("latin-1")
    start = text.index('NAME ="m_COMPTIME_Load_COMP_TIME_DAILY_TBL"')
    idx = text.index(_DAILY_LKP_FILTER, start)
    patched = (
        text[:idx]
        + _DAILY_LKP_FILTER.replace('VALUE =""', f'VALUE ="{value}"', 1)
        + text[idx + len(_DAILY_LKP_FILTER) :]
    )
    out = tmp_path / "hhs_comptime.xml"
    out.write_bytes(patched.encode("latin-1"))
    return out


def _lookup_src_cte(sql: str, cte: str) -> str:
    m = re.search(rf"\b{cte} as \((.*?)\n\)", sql, re.S)
    assert m, sql
    return m.group(1)


def _errors(out: dict) -> list[str]:
    return [d.message for d in out["result"].diagnostics if d.severity.value == "ERROR"]


def test_lookup_source_filter_is_applied_cli_e2e_oracle(tmp_path: Path) -> None:
    xml = _comptime_with_daily_lookup_filter(tmp_path, "PAY_PERIOD.LV_YEAR &gt;= 2020")
    run = run_cli_pipeline(xml, tmp_path / "work", dialect="oracle")
    assert run.status("m_COMPTIME_Load_COMP_TIME_DAILY_TBL") == "CONVERTED", run.convert
    sql_files = list(run.dbt_dir.glob("models/marts/**/comp_time_daily_tbl.sql"))
    assert len(sql_files) == 1
    src_cte = _lookup_src_cte(sql_files[0].read_text(encoding="utf-8"), "lkp_pay_period__src")
    assert re.search(r"where\s+lv_year\s*>=\s*2020", src_cte, re.I), src_cte


def test_lookup_source_filter_that_cannot_be_transpiled_blocks_cli_e2e(tmp_path: Path) -> None:
    xml = _comptime_with_daily_lookup_filter(tmp_path, "LV_YEAR &gt;= ?in_CURR_PP_FLAG?")
    run = run_cli_pipeline(xml, tmp_path / "work", dialect="oracle")
    assert run.status("m_COMPTIME_Load_COMP_TIME_DAILY_TBL") != "CONVERTED"
    msgs = [d["message"] for d in run.diagnostics(code="INF-GEN-006", severity="ERROR")]
    assert any("Lookup Source Filter" in m for m in msgs), msgs


def _lookup_filter_session_ext(value: str) -> str:
    return f"""
          <SESSTRANSFORMATIONINST SINSTANCENAME="LKP_REF" TRANSFORMATIONNAME="LKP_REF"
                                  TRANSFORMATIONTYPE="Lookup Procedure">
            <ATTRIBUTE NAME="Lookup Source Filter" VALUE="{value}"/>
          </SESSTRANSFORMATIONINST>"""


def test_session_level_lookup_source_filter_override_is_applied(tmp_path: Path) -> None:
    out = _run_pipeline(
        tmp_path,
        _build_session_xml(
            lookup_table="REF_TAGS",
            extra_session_ext=_lookup_filter_session_ext("REF_TAGS.LKP_TAG &lt;&gt; 'X'"),
        ),
    )
    assert not _errors(out), _errors(out)
    src_cte = _lookup_src_cte(out["mart"].content, "lkp_ref__src")
    assert re.search(r"where\s+lkp_tag\s*<>\s*'X'", src_cte, re.I), src_cte


def test_lookup_source_filter_with_sql_override_blocks(tmp_path: Path) -> None:
    xml = _build_session_xml(
        lookup_table="REF_TAGS",
        extra_session_ext=_lookup_filter_session_ext("LKP_TAG = 'A'"),
    ).replace(
        '<TABLEATTRIBUTE NAME="Lookup table name" VALUE="REF_TAGS"/>',
        '<TABLEATTRIBUTE NAME="Lookup table name" VALUE="REF_TAGS"/>\n'
        '          <TABLEATTRIBUTE NAME="Lookup Sql Override" '
        'VALUE="SELECT ORDER_ID, LKP_TAG FROM REF_TAGS"/>',
    )
    out = _run_pipeline(tmp_path, xml)
    assert any("Lookup Source Filter" in m and "Sql Override" in m for m in _errors(out))


def test_lookup_source_filter_mapping_parameter_becomes_dbt_var(tmp_path: Path) -> None:
    out = _run_pipeline(
        tmp_path,
        _build_session_xml(
            lookup_table="REF_TAGS",
            extra_session_ext=_lookup_filter_session_ext("LKP_TAG = '$$TAG'"),
            extra_variables=[("$$TAG", "string", "YES", "A")],
        ),
    )
    assert not _errors(out), _errors(out)
    src_cte = _lookup_src_cte(out["mart"].content, "lkp_ref__src")
    assert "where" in src_cte and "var(" in src_cte and "$$" not in src_cte, src_cte


@pytest.mark.parametrize("node_type", sorted(acc.ACCOUNTED_NODE_TYPES))
def test_unknown_non_default_attribute_blocks_every_accounted_type(node_type: str) -> None:
    problems = acc.unaccounted_attributes(node_type, {"Brand New Option": "YES"})
    assert len(problems) == 1 and "Brand New Option" in problems[0]
    assert acc.unaccounted_attributes(node_type, {"Brand New Option": ""}) == []
    assert acc.unaccounted_attributes(node_type, {"Tracing Level": "Verbose Data"}) == []


@pytest.mark.parametrize(
    ("node_type", "attrs", "blocked"),
    [
        ("Aggregator", {"Transformation Scope": "All Input"}, False),
        ("Aggregator", {"Transformation Scope": "Transaction"}, True),
        ("Aggregator", {"Sorted Input": "YES"}, True),
        ("Joiner", {"Sorted Input": "YES"}, False),
        ("Joiner", {"Case Sensitive String Comparison": "NO"}, True),
        ("Lookup Procedure", {"Lookup cache persistent": "YES"}, True),
        ("Lookup Procedure", {"Source Type": "Source Qualifier"}, True),
        ("Lookup Procedure", {"Source Type": "Flat File"}, False),
        (
            "Lookup Procedure",
            {"Source Type": "Flat File", "Decimal Separator": ","},
            True,
        ),
        (
            "Lookup Procedure",
            {"Source Type": "Flat File", "Lookup source filetype": "Indirect"},
            True,
        ),
        (
            "Lookup Procedure",
            {"Source Type": "Flat File", "Case Sensitive String Comparison": "NO"},
            True,
        ),
        (
            "Lookup Procedure",
            {"Source Type": "Database", "Case Sensitive String Comparison": "NO"},
            False,
        ),
        ("Lookup Procedure", {"lookup CACHE persistent": "no"}, False),
        ("Lookup Procedure", {"Lookup Source Filter": "X > 1"}, False),
        ("Sorter", {"Case Sensitive": "NO", "Distinct": "NO"}, False),
        ("Sorter", {"Case Sensitive": "NO", "Distinct": "YES"}, True),
        ("Source Qualifier", {"Number Of Sorted Ports": "5"}, False),
        ("Rank", {"Case Sensitive String Comparison": "NO"}, False),
        ("Update Strategy", {"Forward Rejected Rows": "NO"}, False),
        ("Router", {"group_expression:G1": "X > 1", "template_name": ""}, False),
        ("Expression", {"connection:DB Connection": "$Source"}, False),
    ],
)
def test_attribute_rules(node_type: str, attrs: dict[str, str], blocked: bool) -> None:
    assert bool(acc.unaccounted_attributes(node_type, attrs)) is blocked


def test_unaccounted_types_are_not_checked() -> None:
    assert acc.unaccounted_attributes("Target Definition", {"Anything": "YES"}) == []


def test_every_rule_has_a_default_and_a_reason() -> None:
    for node_type, rules in acc.ATTRIBUTE_RULES.items():
        assert node_type in acc.ACCOUNTED_NODE_TYPES
        for rule in rules.values():
            assert rule.reason, (node_type, rule.name)
            if rule.safe_values is not None:
                assert acc.normalize_value(rule.default) in rule.safe_values, rule


def test_consumed_attributes_are_read_by_the_converter() -> None:
    code = "\n".join(
        p.read_text(encoding="utf-8").lower()
        for p in (
            SRC / "convert" / "deterministic.py",
            SRC / "ingest" / "session_overrides.py",
        )
    )
    for rules in acc.ATTRIBUTE_RULES.values():
        for rule in rules.values():
            if rule.consumed:
                assert f'"{rule.name.lower()}"' in code, rule.name


def test_semantic_attributes_survive_session_and_instance_overrides() -> None:
    for name in ("Lookup caching enabled", "Select Distinct", "Lookup Source Filter"):
        assert canonicalize_instance_key(name.upper()) == name
        assert canonicalize_node_tableattr_key(name.lower()) == name
    assert canonicalize_instance_key("Tracing Level") is None


def test_unknown_attribute_blocks_the_mapping_end_to_end(tmp_path: Path) -> None:
    xml = _build_session_xml(lookup_table="REF_TAGS").replace(
        '<TABLEATTRIBUTE NAME="Lookup table name" VALUE="REF_TAGS"/>',
        '<TABLEATTRIBUTE NAME="Lookup table name" VALUE="REF_TAGS"/>\n'
        '          <TABLEATTRIBUTE NAME="Lookup cache persistent" VALUE="YES"/>',
    )
    out = _run_pipeline(tmp_path, xml)
    errs = _errors(out)
    assert any("Lookup cache persistent" in m and "LKP_REF" in m for m in errs), errs


def test_session_level_unknown_transformation_attribute_blocks(tmp_path: Path) -> None:
    ext = """
          <SESSTRANSFORMATIONINST SINSTANCENAME="SQ_ORDERS" TRANSFORMATIONNAME="SQ_ORDERS"
                                  TRANSFORMATIONTYPE="Source Qualifier">
            <ATTRIBUTE NAME="Some Future Reader Option" VALUE="ON"/>
          </SESSTRANSFORMATIONINST>"""
    out = _run_pipeline(tmp_path, _build_session_xml(extra_session_ext=ext))
    assert any("Some Future Reader Option" in m for m in _errors(out)), _errors(out)


def test_session_level_semantic_attribute_override_is_honoured(tmp_path: Path) -> None:
    ext = """
          <SESSTRANSFORMATIONINST SINSTANCENAME="SQ_ORDERS" TRANSFORMATIONNAME="SQ_ORDERS"
                                  TRANSFORMATIONTYPE="Source Qualifier">
            <ATTRIBUTE NAME="Select Distinct" VALUE="YES"/>
          </SESSTRANSFORMATIONINST>"""
    out = _run_pipeline(tmp_path, _build_session_xml(extra_session_ext=ext))
    assert not _errors(out), _errors(out)
    assert "select distinct" in out["mart"].content
