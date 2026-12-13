from __future__ import annotations

import datetime as dt

import duckdb
import jinja2
import pytest

from odi2dbt.convert.deterministic import DeterministicOdiEngine
from odi2dbt.convert.engine import ConversionResult
from odi2dbt.convert.expr_translator import TODO_MARKER
from odi2dbt.models.config import OverridesConfig, ProjectConfig
from odi2dbt.models.ir import (
    AttributeIR,
    ComponentIR,
    ConnectionIR,
    KnowledgeModuleIR,
    MappingIR,
)
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal

_SESS = '<%=odiRef.getSession("SESS_NO")%>'


def _a(
    name: str,
    dt_name: str | None = "VARCHAR2",
    length: int | None = 50,
    *,
    expression: str | None = None,
    direction: str = "OUTPUT",
    grp_func: str | None = None,
    input_expressions: dict | None = None,
) -> AttributeIR:
    return AttributeIR(
        attr_id=f"a_{name}",
        name=name,
        datatype=dt_name,
        length=length,
        direction=direction,
        expression=expression,
        grp_func=grp_func,
        input_expressions=input_expressions or {},
    )


def _src(name: str, *attrs: AttributeIR) -> ComponentIR:
    return ComponentIR(
        comp_id=f"c_{name}",
        name=name,
        comp_type="DATASTORE",
        role="SOURCE",
        model_name="RAW",
        table_name=name,
        attributes=list(attrs),
    )


def _tgt(name: str, *attrs: AttributeIR) -> ComponentIR:
    return ComponentIR(
        comp_id=f"c_{name}",
        name=name,
        comp_type="DATASTORE",
        role="TARGET",
        model_name="DW",
        table_name=name,
        knowledge_modules=[
            KnowledgeModuleIR(
                km_type="IKM",
                name="IKM SQL Control Append",
                options={"TRUNCATE": "true"},
            )
        ],
        attributes=list(attrs),
    )


def _tx(
    name: str,
    ctype: str,
    *attrs: AttributeIR,
    properties: dict[str, str] | None = None,
    cp_properties: dict[str, dict[str, str]] | None = None,
) -> ComponentIR:
    return ComponentIR(
        comp_id=f"c_{name}",
        name=name,
        comp_type=ctype,
        role="TRANSFORM",
        attributes=list(attrs),
        properties=properties or {},
        cp_properties=cp_properties or {},
    )


def _c(src: str, dst: str, to_cp: str = "INPUT1") -> ConnectionIR:
    return ConnectionIR(from_comp=src, from_cp="OUTPUT1", to_comp=dst, to_cp=to_cp)


def _mapping(
    components: list[ComponentIR],
    connections: list[ConnectionIR],
    *,
    variables: list[dict[str, str]] | None = None,
) -> MappingIR:
    return MappingIR(
        source_file="tf.xml",
        source_sha256="0" * 64,
        folder_name="F",
        mapping_name="M_TF",
        components=components,
        connections=connections,
        variables=variables or [],
    )


def _convert(
    m: MappingIR,
    *,
    dialect: str = "duckdb",
    overrides: OverridesConfig | None = None,
) -> ConversionResult:
    prop = build_hierarchy_proposal(m, target_dialect=dialect)
    cfg = ProjectConfig(target_dialect=dialect, overrides=overrides or OverridesConfig())
    return DeterministicOdiEngine().convert(m, prop, cfg)


def _mart_sql(res: ConversionResult) -> str:
    return next(f.content for f in res.files if f.relative_path.parts[:2] == ("models", "marts"))


def _all_sql(res: ConversionResult) -> str:
    return "\n".join(f.content for f in res.files if f.file_kind == "sql_model")


def _src_base() -> ComponentIR:
    return _src(
        "SRC",
        _a("CODE", "VARCHAR2", 20),
        _a("NUM", "NUMBER", 10),
        _a("DT_STR", "VARCHAR2", 20),
        _a("HIRE_DT", "DATE", None),
    )


def _filter_mapping(
    cond: str,
    *,
    variables: list[dict[str, str]] | None = None,
) -> MappingIR:
    return _mapping(
        [
            _src_base(),
            _tx("FIL", "FILTER", properties={"FILTER_CONDITION": cond}),
            _tgt("T", _a("NUM", "NUMBER", 10, expression="SRC.NUM")),
        ],
        [_c("SRC", "FIL"), _c("FIL", "T")],
        variables=variables,
    )


@pytest.mark.parametrize(
    "cond",
    [
        "SRC.CODE = 1",
        "1 = SRC.CODE",
        "SRC.CODE <> 0",
        "SRC.CODE > 0",
        "SRC.CODE >= 1",
        "SRC.CODE < 10",
        "SRC.CODE <= 5",
        "SRC.CODE IN (1, 2)",
        "SRC.CODE NOT IN (1, 2)",
        "SRC.NUM IN ('1', '2')",
        "SRC.CODE BETWEEN 1 AND 5",
        "SRC.CODE NOT BETWEEN 1 AND 5",
        "SRC.NUM BETWEEN '1' AND '5'",
        "SRC.CODE = SRC.NUM",
        "TRIM(SRC.CODE) > SRC.NUM",
    ],
)
def test_text_vs_numeric_comparison_in_filter_fails_closed_off_oracle(cond: str) -> None:
    res = _convert(_filter_mapping(cond), dialect="duckdb")
    assert res.status == "PARTIAL"
    assert any(
        d.code == "ODI-GEN-007" and "compares a string value with a numeric value" in d.message
        for d in res.diagnostics
    ), [d.message for d in res.diagnostics]
    assert TODO_MARKER in _all_sql(res)

    res_ora = _convert(_filter_mapping(cond), dialect="oracle")
    assert res_ora.status == "CONVERTED", [d.message for d in res_ora.diagnostics]


@pytest.mark.parametrize(
    "cond",
    [
        "SRC.CODE = '1'",
        "SRC.CODE IN ('1', '2')",
        "SRC.CODE BETWEEN 'A' AND 'Z'",
        "SRC.NUM = 1",
        "SRC.NUM IN (1, 2)",
        "SRC.NUM BETWEEN 1 AND 5",
        "TO_NUMBER(SRC.CODE) = 1",
        "CAST(SRC.CODE AS NUMBER) > 0",
        "CAST(SRC.CODE AS INTEGER) IN (1, 2)",
        "LENGTH(SRC.CODE) = 5",
        "SRC.CODE IS NULL",
    ],
)
def test_valid_comparisons_in_filter_convert_cleanly(cond: str) -> None:
    res = _convert(_filter_mapping(cond), dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]


def test_text_vs_numeric_comparison_in_join_lookup_having_and_case_decode() -> None:
    m_jn = _mapping(
        [
            _src("EMP", _a("DEPT_CODE", "VARCHAR2", 10)),
            _src("DEPT", _a("DEPT_ID", "NUMBER", 10)),
            _tx("JN", "JOIN", properties={"JOIN_CONDITION": "EMP.DEPT_CODE = DEPT.DEPT_ID"}),
            _tgt("T", _a("DEPT_ID", "NUMBER", 10, expression="DEPT.DEPT_ID")),
        ],
        [_c("EMP", "JN", "INPUT1"), _c("DEPT", "JN", "INPUT2"), _c("JN", "T")],
    )
    res_j = _convert(m_jn, dialect="duckdb")
    assert res_j.status == "PARTIAL"
    assert any("JN.JOIN_CONDITION" in d.message and "compares a string" in d.message for d in res_j.diagnostics)

    m_lkp = _mapping(
        [
            _src("ORD", _a("CUST_CODE", "VARCHAR2", 10)),
            _src("CUST", _a("CUST_ID", "NUMBER", 10), _a("NAME", "VARCHAR2", 40)),
            _tx(
                "LKP",
                "LOOKUP",
                properties={
                    "LOOKUP_CONDITION": "ORD.CUST_CODE = CUST.CUST_ID",
                    "MULTIPLE_MATCH_ROWS": "ALL_ROWS",
                },
            ),
            _tgt("T", _a("NAME", "VARCHAR2", 40, expression="CUST.NAME")),
        ],
        [_c("ORD", "LKP", "DRIVER_INPUT"), _c("CUST", "LKP", "LOOKUP_INPUT"), _c("LKP", "T")],
    )
    res_l = _convert(m_lkp, dialect="duckdb")
    assert res_l.status == "PARTIAL"
    assert any("LKP.LOOKUP_CONDITION" in d.message and "compares a string" in d.message for d in res_l.diagnostics)

    m_agg = _mapping(
        [
            _src_base(),
            _tx(
                "AGG",
                "AGGREGATE",
                _a("CODE", "VARCHAR2", 20, expression="SRC.CODE", grp_func="YES"),
                _a("CNT", "NUMBER", 10, expression="COUNT(SRC.NUM)", grp_func="NO"),
                properties={"HAVING": "MAX(SRC.CODE) > 0"},
            ),
            _tgt("T", _a("CNT", "NUMBER", 10, expression="AGG.CNT")),
        ],
        [_c("SRC", "AGG"), _c("AGG", "T")],
    )
    res_a = _convert(m_agg, dialect="duckdb")
    assert res_a.status == "PARTIAL"
    assert any("AGG.HAVING" in d.message and "compares a string" in d.message for d in res_a.diagnostics)

    for expr in [
        "CASE WHEN SRC.CODE = 1 THEN 'a' ELSE 'b' END",
        "CASE SRC.CODE WHEN 1 THEN 'a' ELSE 'b' END",
        "DECODE(SRC.CODE, 1, 'a', 'b')",
    ]:
        m_expr = _mapping(
            [
                _src_base(),
                _tgt("T", _a("LBL", "VARCHAR2", 20, expression=expr)),
            ],
            [_c("SRC", "T")],
        )
        res_e = _convert(m_expr, dialect="duckdb")
        assert res_e.status == "PARTIAL", expr
        assert any("compares a string" in d.message for d in res_e.diagnostics), expr

    m_lkp_tb = _mapping(
        [
            _src("ORD", _a("CUST_CODE", "VARCHAR2", 10)),
            _src("CUST", _a("CUST_ID", "NUMBER", 10), _a("NAME", "VARCHAR2", 40)),
            _tx(
                "LKP",
                "LOOKUP",
                properties={"LOOKUP_CONDITION": "ORD.CUST_CODE = CUST.CUST_ID"},
            ),
            _tgt("T", _a("NAME", "VARCHAR2", 40, expression="CUST.NAME")),
        ],
        [_c("ORD", "LKP", "DRIVER_INPUT"), _c("CUST", "LKP", "LOOKUP_INPUT"), _c("LKP", "T")],
    )
    res_ltb = _convert(
        m_lkp_tb,
        dialect="duckdb",
        overrides=OverridesConfig(lookup_tiebreakers={"LKP": "CUST.CUST_ID ASC"}),
    )
    assert res_ltb.status == "PARTIAL"
    assert any("LKP.LOOKUP_CONDITION" in d.message and "compares a string" in d.message for d in res_ltb.diagnostics)

    m_dst = _mapping(
        [
            _src_base(),
            _tx("DST", "DISTINCT", _a("V_CODE", None, None, expression="SRC.CODE")),
            _tgt("T", _a("ID", "NUMBER", 10, expression="DST.V_CODE")),
        ],
        [_c("SRC", "DST"), _c("DST", "T")],
    )
    res_d = _convert(m_dst, dialect="duckdb")
    assert res_d.status == "PARTIAL"
    assert any(d.code == "ODI-GEN-007" and "is loaded from" in d.message for d in res_d.diagnostics)

    ds_src = _src_base()
    ds_src.owner_component = "DS"
    m_ds = _mapping(
        [
            ds_src,
            _tx("DS", "DATASET", properties={"FILTER_CONDITION": "SRC.CODE > 0"}),
            _tgt("T", _a("NUM", "NUMBER", 10, expression="SRC.NUM")),
        ],
        [_c("DS", "T")],
    )
    res_ds = _convert(m_ds, dialect="duckdb")
    assert res_ds.status == "PARTIAL"
    assert any("DS.FILTER_CONDITION" in d.message and "compares a string" in d.message for d in res_ds.diagnostics)


def test_odi_variable_mixed_comparison_fails_closed() -> None:
    variables = [
        {"name": "NUM_VAR", "scope": "PROJ", "datatype": "NUMERIC"},
        {"name": "STR_VAR", "scope": "PROJ", "datatype": "ALPHANUMERIC"},
    ]
    res1 = _convert(_filter_mapping("SRC.CODE = #PROJ.NUM_VAR", variables=variables))
    assert res1.status == "PARTIAL"
    assert any("compares a string value with a numeric value" in d.message for d in res1.diagnostics)

    res2 = _convert(_filter_mapping("SRC.NUM = #PROJ.STR_VAR", variables=variables))
    assert res2.status == "PARTIAL"
    assert any("compares a string value with a numeric value" in d.message for d in res2.diagnostics)


def test_expression_to_expression_untyped_text_handoff_into_numeric_and_filter_fails_closed() -> None:
    m_tgt = _mapping(
        [
            _src_base(),
            _tx("EXP1", "EXPRESSION", _a("V1", None, None, expression="TRIM(SRC.CODE)")),
            _tx("EXP2", "EXPRESSION", _a("V2", None, None, expression="EXP1.V1")),
            _tgt("T", _a("ID", "NUMBER", 10, expression="EXP2.V2")),
        ],
        [_c("SRC", "EXP1"), _c("EXP1", "EXP2"), _c("EXP2", "T")],
    )
    res = _convert(m_tgt, dialect="duckdb")
    assert res.status == "PARTIAL"
    assert any(d.code == "ODI-GEN-007" and "is loaded from" in d.message for d in res.diagnostics)
    assert f"{TODO_MARKER}: ODI-GEN-007 string into numeric ID" in _mart_sql(res)

    m_fil = _mapping(
        [
            _src_base(),
            _tx("EXP1", "EXPRESSION", _a("V1", None, None, expression="TRIM(SRC.CODE)")),
            _tx("EXP2", "EXPRESSION", _a("V2", None, None, expression="EXP1.V1")),
            _tx("FIL", "FILTER", properties={"FILTER_CONDITION": "EXP2.V2 = 1"}),
            _tgt("T", _a("NUM", "NUMBER", 10, expression="SRC.NUM")),
        ],
        [_c("SRC", "EXP1"), _c("EXP1", "EXP2"), _c("EXP2", "FIL"), _c("FIL", "T")],
    )
    res_f = _convert(m_fil, dialect="duckdb")
    assert res_f.status == "PARTIAL"
    assert any("FIL.FILTER_CONDITION" in d.message and "compares a string" in d.message for d in res_f.diagnostics)


def test_text_into_numeric_inside_expression_aggregate_and_set_fails_closed() -> None:
    m_exp = _mapping(
        [
            _src_base(),
            _tx("EXP1", "EXPRESSION", _a("V_NUM", "NUMBER", 10, expression="SRC.CODE")),
            _tgt("T", _a("ID", "NUMBER", 10, expression="EXP1.V_NUM")),
        ],
        [_c("SRC", "EXP1"), _c("EXP1", "T")],
    )
    res_e = _convert(m_exp, dialect="duckdb")
    assert res_e.status == "PARTIAL"
    assert any("EXP1.V_NUM" in d.message and "numeric" in d.message for d in res_e.diagnostics)

    m_agg = _mapping(
        [
            _src_base(),
            _tx(
                "AGG",
                "AGGREGATE",
                _a("NUM", "NUMBER", 10, expression="SRC.NUM", grp_func="YES"),
                _a("MAX_CODE", None, None, expression="MAX(SRC.CODE)", grp_func="NO"),
            ),
            _tgt("T", _a("ID", "NUMBER", 10, expression="AGG.MAX_CODE")),
        ],
        [_c("SRC", "AGG"), _c("AGG", "T")],
    )
    res_a = _convert(m_agg, dialect="duckdb")
    assert res_a.status == "PARTIAL"
    assert any(d.code == "ODI-GEN-007" and "is loaded from" in d.message for d in res_a.diagnostics)

    m_set = _mapping(
        [
            _src("S1", _a("VAL", "NUMBER", 10)),
            _src("S2", _a("VAL", "VARCHAR2", 10)),
            _tx(
                "U",
                "SET",
                _a(
                    "VAL",
                    None,
                    None,
                    input_expressions={
                        "INPUT1": {"expression": "S1.VAL"},
                        "INPUT2": {"expression": "S2.VAL"},
                    },
                ),
                properties={"SET_OPERATION_TYPE": "UNION ALL"},
            ),
            _tgt("T", _a("ID", "NUMBER", 10, expression="U.VAL")),
        ],
        [_c("S1", "U", "INPUT1"), _c("S2", "U", "INPUT2"), _c("U", "T")],
    )
    res_s = _convert(m_set, dialect="duckdb")
    assert res_s.status == "PARTIAL"
    assert any(d.code == "ODI-GEN-007" and "is loaded from" in d.message for d in res_s.diagnostics)


@pytest.mark.parametrize(
    "expr",
    [
        "SRC.DT_STR",
        "'2024-01-15'",
        "SUBSTR(SRC.DT_STR, 1, 10)",
        "COALESCE(SRC.DT_STR, SRC.HIRE_DT)",
    ],
)
def test_string_into_date_target_fails_closed_off_oracle(expr: str) -> None:
    m = _mapping(
        [_src_base(), _tgt("T", _a("HIRE_DT", "DATE", None, expression=expr))],
        [_c("SRC", "T")],
    )
    res = _convert(m, dialect="duckdb")
    assert res.status == "PARTIAL"
    assert any(d.code == "ODI-GEN-007" and "TO_DATE" in d.message for d in res.diagnostics)
    assert f"{TODO_MARKER}: ODI-GEN-007 string into date HIRE_DT" in _mart_sql(res)

    res_ora = _convert(m, dialect="oracle")
    assert res_ora.status == "CONVERTED", [d.message for d in res_ora.diagnostics]


@pytest.mark.parametrize(
    "expr",
    [
        "TO_DATE(SRC.DT_STR, 'YYYY-MM-DD')",
        "CAST(SRC.DT_STR AS TIMESTAMP)",
        "SRC.HIRE_DT",
        "SYSDATE",
        "NULL",
    ],
)
@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
def test_explicit_date_conversions_do_not_false_positive(expr: str, dialect: str) -> None:
    m = _mapping(
        [_src_base(), _tgt("T", _a("HIRE_DT", "DATE", None, expression=expr))],
        [_c("SRC", "T")],
    )
    res = _convert(m, dialect=dialect)
    assert res.status == "CONVERTED", (dialect, expr, [d.message for d in res.diagnostics])


@pytest.mark.parametrize(
    "expr",
    [
        "TO_NUMBER(SRC.CODE)",
        "CAST(SRC.CODE AS NUMBER)",
        "CAST(SRC.CODE AS INTEGER)",
        "SRC.NUM + LENGTH(SRC.CODE)",
        "NULL",
    ],
)
@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
def test_explicit_numeric_conversions_do_not_false_positive(expr: str, dialect: str) -> None:
    m = _mapping(
        [_src_base(), _tgt("T", _a("ID", "NUMBER", 10, expression=expr))],
        [_c("SRC", "T")],
    )
    res = _convert(m, dialect=dialect)
    assert res.status == "CONVERTED", (dialect, expr, [d.message for d in res.diagnostics])


@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
def test_session_number_propagated_across_expression_handoff_fails_closed_everywhere(
    dialect: str,
) -> None:
    m_num = _mapping(
        [
            _src_base(),
            _tx("EXP1", "EXPRESSION", _a("V_RUN", "VARCHAR2", 60, expression=_SESS)),
            _tgt("T", _a("ID", "NUMBER", 10, expression="EXP1.V_RUN")),
        ],
        [_c("SRC", "EXP1"), _c("EXP1", "T")],
    )
    res = _convert(m_num, dialect=dialect)
    assert res.status == "PARTIAL"
    assert any("invocation_id" in d.message for d in res.diagnostics), dialect
    assert f"{TODO_MARKER}: ODI-GEN-007 string into numeric ID" in _mart_sql(res)

    m_cmp = _mapping(
        [
            _src_base(),
            _tx("EXP1", "EXPRESSION", _a("V_RUN", "VARCHAR2", 60, expression=_SESS)),
            _tx("FIL", "FILTER", properties={"FILTER_CONDITION": "EXP1.V_RUN = 'x'"}),
            _tgt("T", _a("RUN", "VARCHAR2", 60, expression="EXP1.V_RUN")),
        ],
        [_c("SRC", "EXP1"), _c("EXP1", "FIL"), _c("FIL", "T")],
    )
    res_c = _convert(m_cmp, dialect=dialect)
    assert res_c.status == "PARTIAL"
    assert any("invocation_id" in d.message for d in res_c.diagnostics), dialect


@pytest.mark.parametrize("expr", [f"TO_NUMBER({_SESS})", f"DECODE({_SESS}, 1, 'a', 'b')"])
def test_session_number_oracle_functions_fail_closed_on_oracle(expr: str) -> None:
    m = _mapping(
        [_src_base(), _tgt("T", _a("OUT", "VARCHAR2", 20, expression=expr))],
        [_c("SRC", "T")],
    )
    res = _convert(m, dialect="oracle")
    assert res.status == "PARTIAL"
    assert any("invocation_id" in d.message for d in res.diagnostics)


def test_executable_duckdb_explicit_conversions_produce_exact_rows() -> None:
    m = _mapping(
        [
            _src_base(),
            _tx(
                "EXP1",
                "EXPRESSION",
                _a("N_VAL", "NUMBER", 10, expression="TO_NUMBER(SRC.CODE) + 1"),
                _a("D_VAL", "DATE", None, expression="TO_DATE(SRC.DT_STR, 'YYYY-MM-DD')"),
            ),
            _tgt(
                "T",
                _a("N_VAL", "NUMBER", 10, expression="EXP1.N_VAL"),
                _a("D_VAL", "DATE", None, expression="EXP1.D_VAL"),
            ),
        ],
        [_c("SRC", "EXP1"), _c("EXP1", "T")],
    )
    res = _convert(m, dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    con = duckdb.connect()
    con.execute(
        "create table src as select * from (values ('41', 1, '2024-06-15', "
        "timestamp '2024-01-01 00:00:00')) t(CODE, NUM, DT_STR, HIRE_DT)"
    )
    env = jinja2.Environment(undefined=jinja2.StrictUndefined)
    sql_by_stem = {
        f.relative_path.stem: f.content for f in res.files if f.file_kind == "sql_model"
    }
    for name, body in sql_by_stem.items():
        if name.startswith("stg_"):
            q = env.from_string(body).render(
                config=lambda **_k: "",
                source=lambda _s, _t: "src",
                ref=lambda r: r,
            )
            con.execute(f"create view {name} as {q}")
    for name, body in sql_by_stem.items():
        if name.startswith("int_"):
            q = env.from_string(body).render(
                config=lambda **_k: "",
                source=lambda _s, _t: "src",
                ref=lambda r: r,
            )
            con.execute(f"create view {name} as {q}")
    mart = env.from_string(_mart_sql(res)).render(
        config=lambda **_k: "",
        source=lambda _s, _t: "src",
        ref=lambda r: r,
    )
    rows = con.execute(mart).fetchall()
    assert rows == [(42, dt.datetime(2024, 6, 15, 0, 0, 0))]
