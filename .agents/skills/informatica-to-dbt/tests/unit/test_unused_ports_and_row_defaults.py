"""Blockers that a model can do without: own-table truncates, ERROR() defaults, unused ports."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb
import pytest
from test_issue38_transformations import _c, _convert_mart, _p, _render_sql
from test_issue40_session_settings import _build_session_xml, _run_pipeline

from inf2dbt.convert.expr_translator import has_todo_marker
from inf2dbt.convert.mapplets import is_pure_passthrough_expression
from inf2dbt.models.diagnostics import ConversionResult, ErrorSeverity
from inf2dbt.models.ir import MappingIR, NodeIR, PortIR

ROWS = "('1', 10), ('2', null), ('3', 30), (null, 40)"


def _codes(res: ConversionResult, severity: ErrorSeverity | None = None) -> set[str]:
    return {d.code for d in res.diagnostics if severity is None or d.severity == severity}


def _node(name: str, kind: str, ports: list[PortIR], attrs: dict[str, str] | None = None) -> NodeIR:
    return NodeIR(
        instance_name=name,
        transformation_name=name,
        node_type=kind,
        ports=ports,
        attributes=attrs or {},
        associated_sources=["SRC"] if kind == "Source Qualifier" else [],
    )


def _chain(nodes: list[NodeIR], target_cols: list[str]) -> MappingIR:
    """SRC(K, AMT) -> SQ -> nodes... -> TGT, connecting every port two neighbours share."""
    cols = [_p("K"), _p("AMT", dt="decimal", scale=0)]
    last = {p.name: p for p in nodes[-1].ports}
    chain = [
        _node("SRC", "Source Definition", cols),
        _node("SQ", "Source Qualifier", cols),
        *nodes,
        _node(
            "TGT",
            "Target Definition",
            [_p(c, "INPUT", last[c].datatype, scale=0) for c in target_cols],
        ),
    ]
    connectors = []
    for a, b in zip(chain, chain[1:], strict=False):
        outs = {p.name for p in a.ports if "OUTPUT" in p.port_type}
        ins = [p.name for p in b.ports if "INPUT" in p.port_type]
        connectors += [_c(a.instance_name, n, b.instance_name, n) for n in ins if n in outs]
    return MappingIR(
        source_file="m_unused.xml",
        source_sha256="b" * 64,
        folder_name="HR",
        mapping_name="m_unused",
        nodes=chain,
        connectors=connectors,
    )


def _run(sql: str) -> list[tuple[Any, ...]]:
    con = duckdb.connect()
    con.execute(f"create table src as select * from (values {ROWS}) t(k, amt)")
    rows = con.execute(_render_sql(sql)).fetchall()
    con.close()
    return sorted(rows, key=str)


# --- Pre SQL that truncates the target itself


@pytest.mark.parametrize(
    "pre_sql",
    [
        "TRUNCATE TABLE FACT_ORDERS",
        "truncate table dwh.fact_orders;",
        " TRUNCATE TABLE FACT_ORDERS REUSE STORAGE ",
    ],
)
def test_own_table_truncate_is_a_full_refresh(tmp_path: Path, pre_sql: str) -> None:
    xml = _build_session_xml(
        session_attrs={"Treat source rows as": "Insert"},
        tgt_ext_attrs={
            "Insert": "YES",
            "Truncate target table option": "NO",
            "Pre SQL": pre_sql,
        },
    )
    out = _run_pipeline(tmp_path, xml)
    assert _codes(out["result"], ErrorSeverity.ERROR) == set()
    assert out["result"].status == "CONVERTED"
    assert "materialized='table'" in out["mart"].content
    note = next(d for d in out["result"].diagnostics if d.code == "INF-GEN-027")
    assert note.severity == ErrorSeverity.WARNING
    assert ("confirm that it is dwh" in note.message) == ("dwh" in pre_sql)


@pytest.mark.parametrize(
    "pre_sql",
    [
        "TRUNCATE TABLE FACT_ORDERS_STAGE",
        "TRUNCATE TABLE FACT_ORDERS; DELETE FROM AUDIT_LOG",
        "TRUNCATE TABLE $$SCHEMA.FACT_ORDERS",
        "TRUNCATE TABLE DB.DWH.FACT_ORDERS",
        'TRUNCATE TABLE "fact_orders"',
        "DELETE FROM FACT_ORDERS WHERE BATCH_ID = 0",
        "ALTER TABLE FACT_ORDERS TRUNCATE PARTITION P1",
    ],
)
def test_any_other_pre_sql_still_blocks(tmp_path: Path, pre_sql: str) -> None:
    xml = _build_session_xml(
        session_attrs={"Treat source rows as": "Insert"},
        tgt_ext_attrs={
            "Insert": "YES",
            "Truncate target table option": "NO",
            "Pre SQL": pre_sql.replace('"', "&quot;"),
        },
    )
    out = _run_pipeline(tmp_path, xml)
    assert out["result"].status == "PARTIAL"
    assert "INF-GEN-027" not in _codes(out["result"])
    assert has_todo_marker(out["mart"].content)


def test_own_table_truncate_keeps_a_post_sql_blocker(tmp_path: Path) -> None:
    xml = _build_session_xml(
        tgt_ext_attrs={"Pre SQL": "TRUNCATE TABLE FACT_ORDERS", "Post SQL": "CALL audit.done()"}
    )
    out = _run_pipeline(tmp_path, xml)
    assert out["result"].status == "PARTIAL"
    assert "TODO(inf2dbt): INF-GEN-006 Post SQL" in out["mart"].content


# --- ERROR() input defaults


def _amt(default: str, ptype: str = "INPUT/OUTPUT") -> PortIR:
    return _p("AMT", ptype, "decimal", scale=0, default_value=default)


@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
@pytest.mark.parametrize(
    ("kind", "attrs"),
    [
        ("Expression", {}),
        ("Filter", {"Filter Condition": "TRUE"}),
        ("Sorter", {}),
    ],
)
def test_error_input_default_skips_null_rows(
    kind: str, attrs: dict[str, str], dialect: str
) -> None:
    node = _node("T", kind, [_p("K"), _amt("ERROR('Transformation Error')")], attrs)
    res, sql = _convert_mart(_chain([node], ["K", "AMT"]), dialect=dialect)
    assert res.status == "CONVERTED"
    assert _codes(res, ErrorSeverity.WARNING) >= {"INF-GEN-028"}
    assert "where amt is not null" in sql
    if dialect == "duckdb":
        assert _run(sql) == [("1", 10), ("3", 30), (None, 40)]


def test_error_input_default_acts_on_an_input_that_nothing_reads() -> None:
    node = _node("T", "Expression", [_p("K"), _amt("ERROR('x')", "INPUT")])
    res, sql = _convert_mart(_chain([node], ["K"]))
    assert res.status == "CONVERTED"
    assert _run(sql) == [("1",), ("3",), (None,)]


@pytest.mark.parametrize("default", ["ERROR('x') || 'y'", "ABORT('x')", "ERROR(K)"])
def test_other_row_defaults_still_block(default: str) -> None:
    node = _node("T", "Expression", [_p("K"), _amt(default)])
    res, sql = _convert_mart(_chain([node], ["K", "AMT"]))
    assert res.status == "PARTIAL"
    assert has_todo_marker(sql)


def test_unconnected_input_with_error_default_still_blocks() -> None:
    ports = [_p("K"), _p("EXTRA", "INPUT", default_value="ERROR('x')")]
    res, _ = _convert_mart(_chain([_node("T", "Expression", ports)], ["K"]))
    assert res.status == "PARTIAL"


def test_mapplet_passthrough_check_sees_error_input_defaults() -> None:
    boilerplate = "ERROR('transformation error')"
    assert not is_pure_passthrough_expression(_node("T", "Expression", [_amt(boilerplate)]))
    output = _p("AMT", "OUTPUT", default_value=boilerplate)
    assert is_pure_passthrough_expression(_node("T", "Expression", [output]))


# --- ports that the model does not use


def _stateful(extra: list[PortIR] | None = None) -> NodeIR:
    return _node(
        "T",
        "Expression",
        [
            _p("K"),
            _p("AMT", dt="decimal", scale=0),
            _p("v_SEQ", "LOCAL VARIABLE", "decimal", scale=0, expression="v_SEQ + 1"),
            _p("SEQ", "OUTPUT", "decimal", scale=0, expression="v_SEQ"),
            *(extra or []),
        ],
    )


def _pass(kind: str, attrs: dict[str, str] | None = None, **seq: Any) -> NodeIR:
    ports = [_p("K"), _p("AMT", dt="decimal", scale=0), _p("SEQ", dt="decimal", scale=0, **seq)]
    return _node("P", kind, ports, attrs)


@pytest.mark.parametrize(
    "after", [[], [_pass("Filter", {"Filter Condition": "AMT > 15"})], [_pass("Sorter")]]
)
def test_unused_stateful_port_does_not_block(after: list[NodeIR]) -> None:
    res, sql = _convert_mart(_chain([_stateful(), *after], ["K", "AMT"]))
    assert res.status == "CONVERTED"
    assert _codes(res, ErrorSeverity.INFO) >= {"INF-GEN-029"}
    assert "Not used by this model, so not converted: SEQ" in sql
    want = [("1", 10), ("2", None), ("3", 30), (None, 40)]
    if after and after[0].node_type == "Filter":
        want = [("3", 30), (None, 40)]
    assert _run(sql) == want


@pytest.mark.parametrize(
    ("after", "target_cols"),
    [
        ([], ["K", "SEQ"]),
        ([_pass("Filter", {"Filter Condition": "SEQ > 1"})], ["K"]),
        ([_pass("Sorter", {"Distinct": "YES"})], ["K"]),
        ([_pass("Sorter", sort_key=True)], ["K"]),
        ([_pass("Rank")], ["K"]),
    ],
)
def test_used_stateful_port_still_blocks(after: list[NodeIR], target_cols: list[str]) -> None:
    res, _ = _convert_mart(_chain([_stateful(), *after], target_cols))
    assert res.status == "PARTIAL"
    # validate rejects a model by this marker, so the ERROR alone is not enough.
    assert any(has_todo_marker(f.content) for f in res.files if f.file_kind == "sql_model")
    assert "INF-GEN-029" not in _codes(res)


@pytest.mark.parametrize("expr", ["IIF(AMT < 0, ERROR('neg'), AMT)", "ABORT('stop')"])
def test_unused_port_with_a_side_effect_still_blocks(expr: str) -> None:
    ports = [_p("K"), _p("AMT", dt="decimal"), _p("CHK", "OUTPUT", "decimal", expression=expr)]
    res, _ = _convert_mart(_chain([_node("T", "Expression", ports)], ["K"]))
    assert res.status == "PARTIAL"


def test_a_variable_that_a_used_port_shares_still_blocks() -> None:
    used = _p("DOUBLED", "OUTPUT", "decimal", scale=0, expression="v_SEQ * 2")
    res, _ = _convert_mart(_chain([_stateful([used])], ["K", "DOUBLED"]))
    assert res.status == "PARTIAL"
