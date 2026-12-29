from __future__ import annotations

import datetime as dt

import duckdb
import jinja2
import pytest

from inf2dbt.convert.deterministic import DeterministicConversionEngine
from inf2dbt.convert.expr_translator import use_session_timezone
from inf2dbt.models.config import ProjectConfig
from inf2dbt.models.ir import ConnectorIR, MappingIR, MappingVariableIR, NodeIR, PortIR
from inf2dbt.propose.hierarchy_planner import plan_workflow_hierarchy


def _p(name: str, ptype: str = "INPUT/OUTPUT", dt: str = "string", **kw: object) -> PortIR:
    return PortIR(
        name=name,
        datatype=dt,
        port_type=ptype,
        precision=kw.pop("precision", 20),
        **kw,
    )


def _c(a: str, af: str, b: str, bf: str) -> ConnectorIR:
    return ConnectorIR(from_instance=a, from_field=af, to_instance=b, to_field=bf)


def _convert(
    mapping: MappingIR,
    *,
    dialect: str = "duckdb",
) -> tuple[object, str, list[str]]:
    prop = plan_workflow_hierarchy(None, [mapping], {}, workflow_name_fallback="wf_tf")
    res = DeterministicConversionEngine().convert(mapping, prop, dialect, ProjectConfig())
    mart = next(
        f
        for f in res.files
        if f.relative_path.parts[1] == "marts" and f.relative_path.suffix == ".sql"
    )
    gen006 = [d.message for d in res.diagnostics if d.code == "INF-GEN-006"]
    return res, mart.content, gen006


def _base_src_sq(
    ports: list[PortIR] | None = None,
    *,
    sq_attrs: dict[str, str] | None = None,
) -> tuple[NodeIR, NodeIR, list[ConnectorIR]]:
    ps = ports or [
        _p("CODE", "INPUT/OUTPUT", "string"),
        _p("NUM", "INPUT/OUTPUT", "integer"),
        _p("DT_STR", "INPUT/OUTPUT", "string"),
        _p("HIRE_DT", "INPUT/OUTPUT", "date/time"),
    ]
    src = NodeIR(
        instance_name="SRC",
        transformation_name="SRC",
        node_type="Source Definition",
        ports=[p.model_copy(update={"port_type": "OUTPUT"}) for p in ps],
    )
    sq = NodeIR(
        instance_name="SQ_SRC",
        transformation_name="SQ_SRC",
        node_type="Source Qualifier",
        associated_sources=["SRC"],
        attributes=sq_attrs or {},
        ports=[p.model_copy(update={"port_type": "INPUT/OUTPUT"}) for p in ps],
    )
    conns = [_c("SRC", p.name, "SQ_SRC", p.name) for p in ps]
    return src, sq, conns


def _filter_mapping(
    cond: str,
    *,
    variables: list[MappingVariableIR] | None = None,
) -> MappingIR:
    src, sq, conns = _base_src_sq()
    fil = NodeIR(
        instance_name="FIL",
        transformation_name="FIL",
        node_type="Filter",
        attributes={"Filter Condition": cond},
        ports=[
            _p("CODE", "INPUT/OUTPUT", "string"),
            _p("NUM", "INPUT/OUTPUT", "integer"),
            _p("DT_STR", "INPUT/OUTPUT", "string"),
            _p("HIRE_DT", "INPUT/OUTPUT", "date/time"),
        ],
    )
    tgt = NodeIR(
        instance_name="TGT",
        transformation_name="TGT",
        node_type="Target Definition",
        ports=[_p("NUM", "INPUT", "integer")],
    )
    return MappingIR(
        source_file="tf.xml",
        source_sha256="0" * 64,
        folder_name="F",
        mapping_name="m_fil",
        nodes=[src, sq, fil, tgt],
        connectors=[
            *conns,
            _c("SQ_SRC", "CODE", "FIL", "CODE"),
            _c("SQ_SRC", "NUM", "FIL", "NUM"),
            _c("SQ_SRC", "DT_STR", "FIL", "DT_STR"),
            _c("SQ_SRC", "HIRE_DT", "FIL", "HIRE_DT"),
            _c("FIL", "NUM", "TGT", "NUM"),
        ],
        variables=variables or [],
    )


def _expr_mapping(
    expr: str,
    *,
    out_dt: str = "integer",
    tgt_dt: str | None = None,
    variables: list[MappingVariableIR] | None = None,
) -> MappingIR:
    src, sq, conns = _base_src_sq()
    exp_node = NodeIR(
        instance_name="EXP1",
        transformation_name="EXP1",
        node_type="Expression",
        ports=[
            _p("CODE", "INPUT", "string"),
            _p("NUM", "INPUT", "integer"),
            _p("DT_STR", "INPUT", "string"),
            _p("HIRE_DT", "INPUT", "date/time"),
            _p("OUT_VAL", "OUTPUT", out_dt, expression=expr),
        ],
    )
    tgt = NodeIR(
        instance_name="TGT",
        transformation_name="TGT",
        node_type="Target Definition",
        ports=[_p("OUT_VAL", "INPUT", tgt_dt or out_dt)],
    )
    return MappingIR(
        source_file="tf.xml",
        source_sha256="0" * 64,
        folder_name="F",
        mapping_name="m_exp",
        nodes=[src, sq, exp_node, tgt],
        connectors=[
            *conns,
            _c("SQ_SRC", "CODE", "EXP1", "CODE"),
            _c("SQ_SRC", "NUM", "EXP1", "NUM"),
            _c("SQ_SRC", "DT_STR", "EXP1", "DT_STR"),
            _c("SQ_SRC", "HIRE_DT", "EXP1", "HIRE_DT"),
            _c("EXP1", "OUT_VAL", "TGT", "OUT_VAL"),
        ],
        variables=variables or [],
    )


@pytest.mark.parametrize(
    "cond",
    [
        "CODE = 1",
        "1 = CODE",
        "CODE != 0",
        "CODE > 0",
        "CODE >= 1",
        "CODE < 10",
        "CODE <= 5",
        "CODE IN (1, 2)",
        "IN(CODE, 1, 2)",
        "CODE NOT IN (1, 2)",
        "NUM IN ('1', '2')",
        "CODE BETWEEN 1 AND 5",
        "CODE NOT BETWEEN 1 AND 5",
        "NUM BETWEEN '1' AND '5'",
        "CODE = NUM",
        "TRIM(CODE) > NUM",
    ],
)
@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
def test_text_vs_numeric_comparison_in_filter_fails_closed(cond: str, dialect: str) -> None:
    res, sql, gen006 = _convert(_filter_mapping(cond), dialect=dialect)
    assert res.status == "PARTIAL"
    assert any("compares a string value with a numeric value" in m for m in gen006), gen006
    assert "TODO(inf2dbt): INF-GEN-006" in sql


@pytest.mark.parametrize(
    "cond",
    [
        "CODE = '1'",
        "CODE IN ('1', '2')",
        "CODE BETWEEN 'A' AND 'Z'",
        "NUM = 1",
        "NUM IN (1, 2)",
        "NUM BETWEEN 1 AND 5",
        "TO_INTEGER(CODE) = 1",
        "TO_DECIMAL(CODE) > 0",
        "TO_CHAR(NUM) = CODE",
        "LENGTH(CODE) = 5",
        "ISNULL(CODE)",
        "CODE != 'x' AND NUM > 0",
    ],
)
def test_valid_comparisons_in_filter_convert_cleanly(cond: str) -> None:
    res, sql, gen006 = _convert(_filter_mapping(cond))
    assert res.status == "CONVERTED", gen006
    assert "TODO(inf2dbt)" not in sql


def test_text_vs_numeric_comparison_in_router_joiner_lookup_and_sq_filter() -> None:
    src, sq, conns = _base_src_sq()
    rtr = NodeIR(
        instance_name="RTR",
        transformation_name="RTR",
        node_type="Router",
        attributes={"group_expression:G1": "CODE > 0"},
        ports=[
            _p("CODE", "INPUT", "string", group_name="INPUT"),
            _p("NUM", "INPUT", "integer", group_name="INPUT"),
            _p("NUM1", "OUTPUT", "integer", group_name="G1", ref_field="NUM"),
        ],
    )
    tgt = NodeIR(
        instance_name="TGT",
        transformation_name="TGT",
        node_type="Target Definition",
        ports=[_p("NUM", "INPUT", "integer")],
    )
    m_rtr = MappingIR(
        source_file="r.xml",
        source_sha256="0" * 64,
        folder_name="F",
        mapping_name="m_rtr",
        nodes=[src, sq, rtr, tgt],
        connectors=[
            *conns,
            _c("SQ_SRC", "CODE", "RTR", "CODE"),
            _c("SQ_SRC", "NUM", "RTR", "NUM"),
            _c("RTR", "NUM1", "TGT", "NUM"),
        ],
    )
    res, sql, gen006 = _convert(m_rtr)
    assert res.status == "PARTIAL"
    assert any("compares a string value with a numeric value" in m for m in gen006)
    assert "TODO(inf2dbt)" in sql

    src_m = NodeIR(
        instance_name="SRC_M",
        transformation_name="SRC_M",
        node_type="Source Definition",
        ports=[_p("M_CODE", "OUTPUT", "string")],
    )
    sq_m = NodeIR(
        instance_name="SQ_M",
        transformation_name="SQ_M",
        node_type="Source Qualifier",
        associated_sources=["SRC_M"],
        ports=[_p("M_CODE", "INPUT/OUTPUT", "string")],
    )
    src_d = NodeIR(
        instance_name="SRC_D",
        transformation_name="SRC_D",
        node_type="Source Definition",
        ports=[_p("D_ID", "OUTPUT", "integer")],
    )
    sq_d = NodeIR(
        instance_name="SQ_D",
        transformation_name="SQ_D",
        node_type="Source Qualifier",
        associated_sources=["SRC_D"],
        ports=[_p("D_ID", "INPUT/OUTPUT", "integer")],
    )
    jnr = NodeIR(
        instance_name="JNR",
        transformation_name="JNR",
        node_type="Joiner",
        attributes={"Join Type": "Normal Join", "Join Condition": "M_CODE = D_ID"},
        ports=[
            _p("M_CODE", "INPUT/OUTPUT", "string", raw_port_type="INPUT/OUTPUT/MASTER"),
            _p("D_ID", "INPUT/OUTPUT", "integer", raw_port_type="INPUT/OUTPUT"),
        ],
    )
    m_jnr = MappingIR(
        source_file="j.xml",
        source_sha256="0" * 64,
        folder_name="F",
        mapping_name="m_jnr",
        nodes=[src_m, sq_m, src_d, sq_d, jnr, tgt],
        connectors=[
            _c("SRC_M", "M_CODE", "SQ_M", "M_CODE"),
            _c("SRC_D", "D_ID", "SQ_D", "D_ID"),
            _c("SQ_M", "M_CODE", "JNR", "M_CODE"),
            _c("SQ_D", "D_ID", "JNR", "D_ID"),
            _c("JNR", "D_ID", "TGT", "NUM"),
        ],
    )
    res_j, sql_j, gen006_j = _convert(m_jnr)
    assert res_j.status == "PARTIAL"
    assert any("Joiner" in m and "compares a string value" in m for m in gen006_j), gen006_j
    assert "TODO(inf2dbt)" in sql_j

    lkp = NodeIR(
        instance_name="LKP",
        transformation_name="LKP",
        node_type="Lookup Procedure",
        attributes={
            "Lookup table name": "LKP_TBL",
            "Lookup condition": "LK_STR = in_NUM",
            "Lookup policy on multiple match": "Use Any Value",
            "Lookup caching enabled": "YES",
        },
        ports=[
            _p("in_NUM", "INPUT", "integer"),
            _p("LK_STR", "LOOKUP", "string"),
            _p("LV_NUM", "LOOKUP", "integer"),
        ],
    )
    m_lkp = MappingIR(
        source_file="l.xml",
        source_sha256="0" * 64,
        folder_name="F",
        mapping_name="m_lkp",
        nodes=[src, sq, lkp, tgt],
        connectors=[
            *conns,
            _c("SQ_SRC", "NUM", "LKP", "in_NUM"),
            _c("LKP", "LV_NUM", "TGT", "NUM"),
        ],
    )
    res_l, sql_l, gen006_l = _convert(m_lkp)
    assert res_l.status == "PARTIAL"
    assert any("Lookup" in m and "compares a string value" in m for m in gen006_l), gen006_l
    assert "TODO(inf2dbt)" in sql_l

    src_f, sq_f, conns_f = _base_src_sq(sq_attrs={"Source Filter": "CODE = 1"})
    m_sqf = MappingIR(
        source_file="sf.xml",
        source_sha256="0" * 64,
        folder_name="F",
        mapping_name="m_sqf",
        nodes=[src_f, sq_f, tgt],
        connectors=[*conns_f, _c("SQ_SRC", "NUM", "TGT", "NUM")],
    )
    res_s, sql_s, gen006_s = _convert(m_sqf)
    assert res_s.status == "PARTIAL"
    assert any("Source Qualifier" in m and "compares a string value" in m for m in gen006_s)
    assert "TODO(inf2dbt)" in sql_s


@pytest.mark.parametrize(
    "expr",
    [
        "IIF(CODE = 1, 'a', 'b')",
        "DECODE(CODE, 1, 'a', 'b')",
        "DECODE(TRUE, CODE > 0, 'a', 'b')",
        "CASE CODE WHEN 1 THEN 'a' ELSE 'b' END",
    ],
)
def test_text_vs_numeric_comparison_inside_expression_fails_closed(expr: str) -> None:
    res, sql, gen006 = _convert(_expr_mapping(expr, out_dt="string"))
    assert res.status == "PARTIAL"
    assert any("compares a string value with a numeric value" in m for m in gen006), gen006
    assert "TODO(inf2dbt)" in sql


def test_mapping_variable_mixed_comparison_fails_closed() -> None:
    vars_ir = [
        MappingVariableIR(name="$$NUM_PARAM", datatype="integer", is_param=True, default_value="5"),
        MappingVariableIR(name="$$STR_PARAM", datatype="string", is_param=True, default_value="x"),
    ]
    res1, _, g1 = _convert(_filter_mapping("CODE = $$NUM_PARAM", variables=vars_ir))
    assert res1.status == "PARTIAL"
    assert any("compares a string value with a numeric value" in m for m in g1), g1

    res2, _, g2 = _convert(_filter_mapping("NUM = $$STR_PARAM", variables=vars_ir))
    assert res2.status == "PARTIAL"
    assert any("compares a string value with a numeric value" in m for m in g2), g2


def test_expression_to_expression_text_into_numeric_handoff_fails_closed() -> None:
    src, sq, conns = _base_src_sq()
    exp1 = NodeIR(
        instance_name="EXP1",
        transformation_name="EXP1",
        node_type="Expression",
        ports=[
            _p("CODE", "INPUT", "string"),
            _p("OUT_CODE", "OUTPUT", "string", expression="TRIM(CODE)"),
        ],
    )
    exp2 = NodeIR(
        instance_name="EXP2",
        transformation_name="EXP2",
        node_type="Expression",
        ports=[
            _p("AS_NUM", "INPUT/OUTPUT", "integer", expression="AS_NUM"),
        ],
    )
    tgt = NodeIR(
        instance_name="TGT",
        transformation_name="TGT",
        node_type="Target Definition",
        ports=[_p("AS_NUM", "INPUT", "integer")],
    )
    m = MappingIR(
        source_file="hh.xml",
        source_sha256="0" * 64,
        folder_name="F",
        mapping_name="m_hh",
        nodes=[src, sq, exp1, exp2, tgt],
        connectors=[
            *conns,
            _c("SQ_SRC", "CODE", "EXP1", "CODE"),
            _c("EXP1", "OUT_CODE", "EXP2", "AS_NUM"),
            _c("EXP2", "AS_NUM", "TGT", "AS_NUM"),
        ],
    )
    res, sql, gen006 = _convert(m)
    assert res.status == "PARTIAL"
    assert any("AS_NUM" in m and "numeric" in m for m in gen006), gen006
    assert "TODO(inf2dbt)" in sql


def test_expression_input_port_and_local_variable_handoff_fail_closed() -> None:
    src, sq, conns = _base_src_sq()
    exp1 = NodeIR(
        instance_name="EXP1",
        transformation_name="EXP1",
        node_type="Expression",
        ports=[
            _p("CODE", "INPUT", "string"),
            _p("v_num", "LOCAL VARIABLE", "integer", expression="TRIM(CODE)"),
            _p("OUT_STR", "OUTPUT", "string", expression="TO_CHAR(v_num)"),
        ],
    )
    tgt = NodeIR(
        instance_name="TGT",
        transformation_name="TGT",
        node_type="Target Definition",
        ports=[_p("OUT_STR", "INPUT", "string")],
    )
    m = MappingIR(
        source_file="lv.xml",
        source_sha256="0" * 64,
        folder_name="F",
        mapping_name="m_lv",
        nodes=[src, sq, exp1, tgt],
        connectors=[
            *conns,
            _c("SQ_SRC", "CODE", "EXP1", "CODE"),
            _c("EXP1", "OUT_STR", "TGT", "OUT_STR"),
        ],
    )
    res, sql, gen006 = _convert(m)
    assert res.status == "PARTIAL"
    assert any("v_num" in m and "numeric" in m for m in gen006), gen006
    assert "TODO(inf2dbt)" in sql


def test_aggregator_and_union_text_into_numeric_fail_closed() -> None:
    src, sq, conns = _base_src_sq()
    agg = NodeIR(
        instance_name="AGG",
        transformation_name="AGG",
        node_type="Aggregator",
        ports=[
            _p("NUM", "INPUT/OUTPUT", "integer", expression_type="GROUPBY"),
            _p("CODE", "INPUT", "string"),
            _p("MAX_CODE", "OUTPUT", "integer", expression="MAX(CODE)"),
        ],
    )
    tgt = NodeIR(
        instance_name="TGT",
        transformation_name="TGT",
        node_type="Target Definition",
        ports=[_p("MAX_CODE", "INPUT", "integer")],
    )
    m_agg = MappingIR(
        source_file="agg.xml",
        source_sha256="0" * 64,
        folder_name="F",
        mapping_name="m_agg",
        nodes=[src, sq, agg, tgt],
        connectors=[
            *conns,
            _c("SQ_SRC", "NUM", "AGG", "NUM"),
            _c("SQ_SRC", "CODE", "AGG", "CODE"),
            _c("AGG", "MAX_CODE", "TGT", "MAX_CODE"),
        ],
    )
    res, sql, gen006 = _convert(m_agg)
    assert res.status == "PARTIAL"
    assert any("MAX_CODE" in m and "numeric" in m for m in gen006), gen006
    assert "TODO(inf2dbt)" in sql

    src_a = NodeIR(
        instance_name="SRC_A",
        transformation_name="SRC_A",
        node_type="Source Definition",
        ports=[_p("VAL", "OUTPUT", "integer")],
    )
    sq_a = NodeIR(
        instance_name="SQ_A",
        transformation_name="SQ_A",
        node_type="Source Qualifier",
        associated_sources=["SRC_A"],
        ports=[_p("VAL", "INPUT/OUTPUT", "integer")],
    )
    src_b = NodeIR(
        instance_name="SRC_B",
        transformation_name="SRC_B",
        node_type="Source Definition",
        ports=[_p("VAL", "OUTPUT", "string")],
    )
    sq_b = NodeIR(
        instance_name="SQ_B",
        transformation_name="SQ_B",
        node_type="Source Qualifier",
        associated_sources=["SRC_B"],
        ports=[_p("VAL", "INPUT/OUTPUT", "string")],
    )
    uni = NodeIR(
        instance_name="UNI",
        transformation_name="UNI",
        node_type="Union",
        ports=[_p("VAL", "INPUT/OUTPUT", "integer")],
    )
    tgt_u = NodeIR(
        instance_name="TGT_U",
        transformation_name="TGT_U",
        node_type="Target Definition",
        ports=[_p("VAL", "INPUT", "integer")],
    )
    m_uni = MappingIR(
        source_file="uni.xml",
        source_sha256="0" * 64,
        folder_name="F",
        mapping_name="m_uni",
        nodes=[src_a, sq_a, src_b, sq_b, uni, tgt_u],
        connectors=[
            _c("SRC_A", "VAL", "SQ_A", "VAL"),
            _c("SRC_B", "VAL", "SQ_B", "VAL"),
            _c("SQ_A", "VAL", "UNI", "VAL"),
            _c("SQ_B", "VAL", "UNI", "VAL"),
            _c("UNI", "VAL", "TGT_U", "VAL"),
        ],
    )
    res_u, sql_u, gen006_u = _convert(m_uni)
    assert res_u.status == "PARTIAL"
    assert any("VAL" in m and "numeric" in m for m in gen006_u), gen006_u
    assert "TODO(inf2dbt)" in sql_u


@pytest.mark.parametrize(
    "expr",
    [
        "CODE + 1",
        "-CODE",
        "NUM * (CODE - 1)",
        "GET_DATE_PART(DT_STR, 'YYYY')",
        "ADD_TO_DATE(DT_STR, 'DD', 1)",
    ],
)
def test_text_in_arithmetic_and_temporal_ops_fails_closed(expr: str) -> None:
    res, sql, gen006 = _convert(_expr_mapping(expr, out_dt="string"))
    assert res.status == "PARTIAL"
    assert gen006, expr
    assert "TODO(inf2dbt)" in sql


def test_joiner_run_id_condition_fails_closed_on_all_dialects() -> None:
    src_m = NodeIR(
        instance_name="SRC_M",
        transformation_name="SRC_M",
        node_type="Source Definition",
        ports=[_p("M_ID", "OUTPUT", "integer")],
    )
    sq_m = NodeIR(
        instance_name="SQ_M",
        transformation_name="SQ_M",
        node_type="Source Qualifier",
        associated_sources=["SRC_M"],
        ports=[_p("M_ID", "INPUT/OUTPUT", "integer")],
    )
    src_d = NodeIR(
        instance_name="SRC_D",
        transformation_name="SRC_D",
        node_type="Source Definition",
        ports=[_p("D_ID", "OUTPUT", "integer")],
    )
    sq_d = NodeIR(
        instance_name="SQ_D",
        transformation_name="SQ_D",
        node_type="Source Qualifier",
        associated_sources=["SRC_D"],
        ports=[_p("D_ID", "INPUT/OUTPUT", "integer")],
    )
    jnr = NodeIR(
        instance_name="JNR",
        transformation_name="JNR",
        node_type="Joiner",
        attributes={
            "Join Type": "Normal Join",
            "Join Condition": "M_ID = D_ID AND M_ID = $PMWorkflowRunId",
        },
        ports=[
            _p("M_ID", "INPUT/OUTPUT", "integer", raw_port_type="INPUT/OUTPUT/MASTER"),
            _p("D_ID", "INPUT/OUTPUT", "integer", raw_port_type="INPUT/OUTPUT"),
        ],
    )
    tgt = NodeIR(
        instance_name="TGT",
        transformation_name="TGT",
        node_type="Target Definition",
        ports=[_p("D_ID", "INPUT", "integer")],
    )
    m = MappingIR(
        source_file="jr.xml",
        source_sha256="0" * 64,
        folder_name="F",
        mapping_name="m_jr",
        nodes=[src_m, sq_m, src_d, sq_d, jnr, tgt],
        connectors=[
            _c("SRC_M", "M_ID", "SQ_M", "M_ID"),
            _c("SRC_D", "D_ID", "SQ_D", "D_ID"),
            _c("SQ_M", "M_ID", "JNR", "M_ID"),
            _c("SQ_D", "D_ID", "JNR", "D_ID"),
            _c("JNR", "D_ID", "TGT", "D_ID"),
        ],
    )
    for dialect in ("duckdb", "oracle"):
        res, sql, gen006 = _convert(m, dialect=dialect)
        assert res.status == "PARTIAL", dialect
        assert any("invocation_id" in msg for msg in gen006), (dialect, gen006)
        assert "TODO(inf2dbt)" in sql


@pytest.mark.parametrize(
    "expr",
    [
        "DT_STR",
        "'2024-01-15'",
        "SUBSTR(DT_STR, 1, 10)",
        "IIF(ISNULL(DT_STR), HIRE_DT, DT_STR)",
    ],
)
@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
def test_string_into_date_port_fails_closed(expr: str, dialect: str) -> None:
    res, sql, gen006 = _convert(_expr_mapping(expr, out_dt="date/time"), dialect=dialect)
    assert res.status == "PARTIAL"
    assert any("date/time" in m for m in gen006), gen006
    assert "TODO(inf2dbt)" in sql


def test_expression_to_expression_text_into_date_target_fails_closed() -> None:
    src, sq, conns = _base_src_sq()
    exp1 = NodeIR(
        instance_name="EXP1",
        transformation_name="EXP1",
        node_type="Expression",
        ports=[
            _p("DT_STR", "INPUT", "string"),
            _p("OUT_DT", "OUTPUT", "string", expression="TRIM(DT_STR)"),
        ],
    )
    tgt = NodeIR(
        instance_name="TGT",
        transformation_name="TGT",
        node_type="Target Definition",
        ports=[_p("OUT_DT", "INPUT", "date/time")],
    )
    m = MappingIR(
        source_file="dt.xml",
        source_sha256="0" * 64,
        folder_name="F",
        mapping_name="m_dt",
        nodes=[src, sq, exp1, tgt],
        connectors=[
            *conns,
            _c("SQ_SRC", "DT_STR", "EXP1", "DT_STR"),
            _c("EXP1", "OUT_DT", "TGT", "OUT_DT"),
        ],
    )
    res, sql, gen006 = _convert(m)
    assert res.status == "PARTIAL"
    assert any("date/time" in m for m in gen006), gen006
    assert "TODO(inf2dbt)" in sql


@pytest.mark.parametrize(
    "expr",
    [
        "TO_DATE(DT_STR, 'YYYY-MM-DD')",
        "TO_DATE(DT_STR)",
        "IIF(IS_DATE(DT_STR), TO_DATE(DT_STR, 'YYYY-MM-DD'), NULL)",
        "HIRE_DT",
        "SYSDATE",
        "SESSSTARTTIME",
        "ADD_TO_DATE(HIRE_DT, 'DD', 5)",
        "NULL",
    ],
)
@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
def test_explicit_date_conversions_do_not_false_positive(expr: str, dialect: str) -> None:
    with use_session_timezone("UTC"):
        res, sql, gen006 = _convert(_expr_mapping(expr, out_dt="date/time"), dialect=dialect)
    assert res.status == "CONVERTED", (dialect, expr, gen006)
    assert "TODO(inf2dbt)" not in sql


@pytest.mark.parametrize(
    "expr",
    [
        "TO_INTEGER(CODE)",
        "TO_DECIMAL(CODE, 2)",
        "IIF(IS_NUMBER(CODE), TO_INTEGER(CODE), 0)",
        "LENGTH(CODE) * 2",
        "DATE_DIFF(HIRE_DT, SYSDATE, 'DD')",
        "NULL",
    ],
)
@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
def test_explicit_numeric_conversions_do_not_false_positive(expr: str, dialect: str) -> None:
    res, sql, gen006 = _convert(_expr_mapping(expr, out_dt="integer"), dialect=dialect)
    assert res.status == "CONVERTED", (dialect, expr, gen006)
    assert "TODO(inf2dbt)" not in sql


@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
def test_run_id_propagated_across_expression_handoff_fails_closed(dialect: str) -> None:
    src, sq, conns = _base_src_sq()
    exp1 = NodeIR(
        instance_name="EXP1",
        transformation_name="EXP1",
        node_type="Expression",
        ports=[
            _p("NUM", "INPUT", "integer"),
            _p("V_RUN", "OUTPUT", "string", expression="$PMWorkflowRunId"),
        ],
    )
    fil = NodeIR(
        instance_name="FIL",
        transformation_name="FIL",
        node_type="Filter",
        attributes={"Filter Condition": "V_RUN = '123'"},
        ports=[_p("V_RUN", "INPUT/OUTPUT", "string")],
    )
    tgt = NodeIR(
        instance_name="TGT",
        transformation_name="TGT",
        node_type="Target Definition",
        ports=[_p("V_RUN", "INPUT", "string")],
    )
    m = MappingIR(
        source_file="rid.xml",
        source_sha256="0" * 64,
        folder_name="F",
        mapping_name="m_rid",
        nodes=[src, sq, exp1, fil, tgt],
        connectors=[
            *conns,
            _c("SQ_SRC", "NUM", "EXP1", "NUM"),
            _c("EXP1", "V_RUN", "FIL", "V_RUN"),
            _c("FIL", "V_RUN", "TGT", "V_RUN"),
        ],
    )
    res, sql, gen006 = _convert(m, dialect=dialect)
    assert res.status == "PARTIAL"
    assert any("invocation_id" in m for m in gen006), gen006
    assert "TODO(inf2dbt)" in sql


def test_executable_duckdb_explicit_conversions_produce_exact_rows() -> None:
    src, sq, conns = _base_src_sq()
    exp1 = NodeIR(
        instance_name="EXP1",
        transformation_name="EXP1",
        node_type="Expression",
        ports=[
            _p("CODE", "INPUT", "string"),
            _p("DT_STR", "INPUT", "string"),
            _p("OUT_NUM", "OUTPUT", "integer", expression="TO_INTEGER(CODE) + 1"),
            _p("OUT_DT", "OUTPUT", "date/time", expression="TO_DATE(DT_STR, 'YYYY-MM-DD')"),
        ],
    )
    tgt = NodeIR(
        instance_name="TGT",
        transformation_name="TGT",
        node_type="Target Definition",
        ports=[
            _p("OUT_NUM", "INPUT", "integer"),
            _p("OUT_DT", "INPUT", "date/time"),
        ],
    )
    m = MappingIR(
        source_file="exec.xml",
        source_sha256="0" * 64,
        folder_name="F",
        mapping_name="m_exec",
        nodes=[src, sq, exp1, tgt],
        connectors=[
            *conns,
            _c("SQ_SRC", "CODE", "EXP1", "CODE"),
            _c("SQ_SRC", "DT_STR", "EXP1", "DT_STR"),
            _c("EXP1", "OUT_NUM", "TGT", "OUT_NUM"),
            _c("EXP1", "OUT_DT", "TGT", "OUT_DT"),
        ],
    )
    res, sql, gen006 = _convert(m, dialect="duckdb")
    assert res.status == "CONVERTED", gen006
    con = duckdb.connect()
    con.execute(
        "create table src as select * from (values ('41', 1, '2024-06-15', "
        "timestamp '2024-01-01 00:00:00')) t(code, num, dt_str, hire_dt)"
    )
    rendered = jinja2.Environment(undefined=jinja2.StrictUndefined).from_string(sql).render(
        config=lambda **_k: "",
        ref=lambda name: "src",
        source=lambda _s, t: t,
        var=lambda k, d=None: d,
    )
    rows = con.execute(rendered).fetchall()
    assert rows == [(42, dt.datetime(2024, 6, 15, 0, 0, 0))]
