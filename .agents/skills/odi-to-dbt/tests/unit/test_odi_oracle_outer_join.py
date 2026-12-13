from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import duckdb
import pytest

from odi2dbt.convert.deterministic import DeterministicOdiEngine
from odi2dbt.convert.engine import ConversionResult
from odi2dbt.convert.expr_translator import TODO_MARKER, translate_odi_expression
from odi2dbt.models.config import OverridesConfig, ProjectConfig
from odi2dbt.models.ir import AttributeIR, ComponentIR, ConnectionIR, KnowledgeModuleIR, MappingIR
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal

_IKM_TRUNC = KnowledgeModuleIR(
    km_type="IKM", name="IKM Oracle Insert", options={"TRUNCATE_TARGET_TABLE": "true"}
)


def _a(name: str, dt: str | None = "VARCHAR2", length: int | None = 50, **kw: Any) -> AttributeIR:
    return AttributeIR(attr_id=f"id_{name}", name=name, datatype=dt, length=length, **kw)


def _src(name: str, *cols: AttributeIR) -> ComponentIR:
    return ComponentIR(
        comp_id=name,
        name=name,
        comp_type="DATASTORE",
        role="SOURCE",
        model_name="SRCM",
        table_name=name,
        attributes=list(cols),
    )


def _tgt(name: str, *cols: AttributeIR, **kw: Any) -> ComponentIR:
    return ComponentIR(
        comp_id=name,
        name=name,
        comp_type="DATASTORE",
        role="TARGET",
        model_name="TGTM",
        table_name=name,
        attributes=list(cols),
        knowledge_modules=[_IKM_TRUNC],
        **kw,
    )


def _tx(name: str, ctype: str, *cols: AttributeIR, **kw: Any) -> ComponentIR:
    return ComponentIR(
        comp_id=name, name=name, comp_type=ctype, role="TRANSFORM", attributes=list(cols), **kw
    )


def _c(a: str, b: str, to_cp: str = "INPUT1") -> ConnectionIR:
    return ConnectionIR(from_comp=a, from_cp="OUTPUT1", to_comp=b, to_cp=to_cp)


def _mapping(components: list[ComponentIR], connections: list[ConnectionIR]) -> MappingIR:
    return MappingIR(
        source_file="t.xml",
        source_sha256="a" * 64,
        folder_name="FLD",
        mapping_name="MAP_T",
        source_technologies=["oracle"],
        components=components,
        connections=connections,
    )


def _convert(
    m: MappingIR,
    dialect: str = "duckdb",
    overrides: OverridesConfig | None = None,
) -> ConversionResult:
    ov = overrides or OverridesConfig()
    prop = build_hierarchy_proposal(m, target_dialect=dialect, overrides=ov)
    return DeterministicOdiEngine().convert(
        m, prop, ProjectConfig(target_dialect=dialect, overrides=ov)
    )


def _compile(sql: str) -> str:
    sql = re.sub(r"\{\{\s*config\(.*?\)\s*\}\}", "", sql, flags=re.S)
    sql = re.sub(r"\{\{\s*ref\('([^']+)'\)\s*\}\}", r"\1", sql)
    sql = re.sub(r"\{\{\s*source\([\"']([^\"']+)[\"'],\s*[\"']([^\"']+)[\"']\)\s*\}\}", r"\1__\2", sql)
    sql = re.sub(r"\{\{\s*var\('([^']+)'\)\s*\}\}", r"'\1'", sql)
    assert "{{" not in sql and "{%" not in sql, sql
    return sql


def _run(
    res: ConversionResult,
    data: dict[str, tuple[str, list[tuple[Any, ...]]]],
    model: str,
) -> list[tuple[Any, ...]]:
    con = duckdb.connect()
    for table, (ddl, rows) in data.items():
        con.execute(f"create table srcm__{table.lower()} ({ddl})")
        if rows:
            ph = ", ".join("?" for _ in rows[0])
            con.executemany(f"insert into srcm__{table.lower()} values ({ph})", rows)
    sql_files = {Path(f.relative_path).stem: f for f in res.files if f.file_kind == "sql_model"}
    order = sorted(
        sql_files, key=lambda n: (0 if n.startswith("stg_") else 1 if n.startswith("int_") else 2)
    )
    for name in order:
        con.execute(f"create view {name} as {_compile(sql_files[name].content)}")
    return sorted(con.execute(f"select * from {model}").fetchall(), key=repr)


def _all_sql(res: ConversionResult) -> str:
    return "\n".join(f.content for f in res.files if f.file_kind == "sql_model")


def _sql(res: ConversionResult, stem: str) -> str:
    return next(f.content for f in res.files if Path(f.relative_path).stem == stem)


def _error_codes(res: ConversionResult) -> set[str]:
    return {d.code for d in res.diagnostics if d.severity.value == "ERROR"}


def _emp_dept_join(
    join_props: dict[str, str],
    *,
    property_expressions: dict[str, dict[str, Any]] | None = None,
) -> MappingIR:
    return _mapping(
        [
            _src(
                "EMP",
                _a("EMP_ID", "NUMBER", 10),
                _a("DEPT_ID", "NUMBER", 10),
                _a("NAME"),
            ),
            _src(
                "DEPT",
                _a("DEPT_ID", "NUMBER", 10),
                _a("ALT_ID", "NUMBER", 10),
                _a("DNAME"),
                _a("ACTIVE"),
            ),
            _tx(
                "JN",
                "JOIN",
                properties=join_props,
                property_expressions=property_expressions or {},
            ),
            _tgt(
                "T_EMP",
                _a("EMP_ID", "NUMBER", 10, expression="EMP.EMP_ID"),
                _a("DNAME", expression="DEPT.DNAME"),
                _a("LABEL", expression="EMP.NAME || '-' || DEPT.DNAME"),
            ),
        ],
        [_c("EMP", "JN", "INPUT1"), _c("DEPT", "JN", "INPUT2"), _c("JN", "T_EMP")],
    )


_EMP_DEPT_DATA: dict[str, tuple[str, list[tuple[Any, ...]]]] = {
    "EMP": (
        "EMP_ID integer, DEPT_ID integer, NAME varchar",
        [(1, 10, "ann"), (2, 20, "bob"), (3, None, None), (4, 40, "dan")],
    ),
    "DEPT": (
        "DEPT_ID integer, ALT_ID integer, DNAME varchar, ACTIVE varchar",
        [(10, 100, "sales", "Y"), (30, 300, "hr", "Y"), (40, 400, "old", "N")],
    ),
}


def _lookup_mapping(
    props: dict[str, str],
    *,
    property_expressions: dict[str, dict[str, Any]] | None = None,
) -> MappingIR:
    return _mapping(
        [
            _src("ORD", _a("ORD_ID", "NUMBER", 10), _a("CUST_ID", "NUMBER", 10)),
            _src(
                "CUST",
                _a("CUST_ID", "NUMBER", 10),
                _a("CNAME"),
                _a("VER", "NUMBER", 5),
            ),
            _tx(
                "LKP",
                "LOOKUP",
                properties=props,
                property_expressions=property_expressions or {},
            ),
            _tgt(
                "T",
                _a("ORD_ID", "NUMBER", 10, expression="ORD.ORD_ID"),
                _a("CNAME", expression="CUST.CNAME"),
            ),
        ],
        [_c("ORD", "LKP", "DRIVER_INPUT"), _c("CUST", "LKP", "LOOKUP_INPUT"), _c("LKP", "T")],
    )


_LKP_DATA: dict[str, tuple[str, list[tuple[Any, ...]]]] = {
    "ORD": ("ORD_ID integer, CUST_ID integer", [(1, 7), (2, 8)]),
    "CUST": ("CUST_ID integer, CNAME varchar, VER integer", [(7, "old", 1), (7, "new", 2)]),
}


@pytest.mark.parametrize(
    "join_props",
    [
        {"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID(+)"},
        {"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID(+)", "JOIN_TYPE": "INNER"},
        {"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID(+)", "JOIN_TYPE": "LEFT_OUTER"},
        {"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID(+)", "LEFT_OUTER_JOIN": "true"},
        {"JOIN_CONDITION": "DEPT.DEPT_ID(+) = EMP.DEPT_ID"},
        {"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID (+)"},
        {"JOIN_CONDITION": "Default.EMP.DEPT_ID = Default.DEPT.DEPT_ID(+)"},
    ],
)
def test_join_right_side_mark_lowers_to_left_join_duckdb_and_oracle(
    join_props: dict[str, str],
) -> None:
    m = _emp_dept_join(join_props)

    duck = _convert(m, "duckdb")
    assert duck.status == "CONVERTED", [d.message for d in duck.diagnostics]
    assert _error_codes(duck) == set()
    duck_sql = _sql(duck, "int_fld__map_t")
    assert "left join src_dept" in duck_sql
    assert "(+)" not in _all_sql(duck)
    assert _run(duck, _EMP_DEPT_DATA, "t_emp") == [
        (1, "sales", "ann-sales"),
        (2, None, "bob-"),
        (3, None, "-"),
        (4, "old", "dan-old"),
    ]

    ora = _convert(m, "oracle")
    assert ora.status == "CONVERTED", [d.message for d in ora.diagnostics]
    assert _error_codes(ora) == set()
    ora_sql = _sql(ora, "int_fld__map_t")
    assert "left join src_dept" in ora_sql
    assert "(+)" not in _all_sql(ora)


@pytest.mark.parametrize(
    "join_props",
    [
        {"JOIN_CONDITION": "EMP.DEPT_ID(+) = DEPT.DEPT_ID"},
        {"JOIN_CONDITION": "EMP.DEPT_ID(+) = DEPT.DEPT_ID", "JOIN_TYPE": "INNER"},
        {"JOIN_CONDITION": "EMP.DEPT_ID(+) = DEPT.DEPT_ID", "JOIN_TYPE": "RIGHT_OUTER"},
        {"JOIN_CONDITION": "EMP.DEPT_ID(+) = DEPT.DEPT_ID", "RIGHT_OUTER_JOIN": "true"},
        {"JOIN_CONDITION": "DEPT.DEPT_ID = EMP.DEPT_ID(+)"},
    ],
)
def test_join_left_side_mark_lowers_to_right_join_duckdb_and_oracle(
    join_props: dict[str, str],
) -> None:
    m = _emp_dept_join(join_props)

    duck = _convert(m, "duckdb")
    assert duck.status == "CONVERTED", [d.message for d in duck.diagnostics]
    assert _error_codes(duck) == set()
    duck_sql = _sql(duck, "int_fld__map_t")
    assert "right join src_dept" in duck_sql
    assert "(+)" not in _all_sql(duck)
    assert _run(duck, _EMP_DEPT_DATA, "t_emp") == [
        (1, "sales", "ann-sales"),
        (4, "old", "dan-old"),
        (None, "hr", "-hr"),
    ]

    ora = _convert(m, "oracle")
    assert ora.status == "CONVERTED", [d.message for d in ora.diagnostics]
    assert _error_codes(ora) == set()
    ora_sql = _sql(ora, "int_fld__map_t")
    assert "right join src_dept" in ora_sql
    assert "(+)" not in _all_sql(ora)


def test_join_with_additional_marked_outer_predicate_preserves_unmatched_rows() -> None:
    cond = "EMP.DEPT_ID = DEPT.DEPT_ID(+) AND DEPT.ACTIVE(+) = 'Y'"
    m = _emp_dept_join({"JOIN_CONDITION": cond})

    duck = _convert(m, "duckdb")
    assert duck.status == "CONVERTED", [d.message for d in duck.diagnostics]
    assert "left join src_dept" in _sql(duck, "int_fld__map_t")
    assert "(+)" not in _all_sql(duck)
    assert _run(duck, _EMP_DEPT_DATA, "t_emp") == [
        (1, "sales", "ann-sales"),
        (2, None, "bob-"),
        (3, None, "-"),
        (4, None, "dan-"),
    ]

    ora = _convert(m, "oracle")
    assert ora.status == "CONVERTED", [d.message for d in ora.diagnostics]
    assert "left join src_dept" in _sql(ora, "int_fld__map_t")
    assert "(+)" not in _all_sql(ora)


def test_join_with_parenthesized_conjuncts_and_constant_in_list_on_outer_table() -> None:
    cond = "(EMP.DEPT_ID = DEPT.DEPT_ID(+)) AND (DEPT.DNAME(+) IN ('sales', 'hr'))"
    m = _emp_dept_join({"JOIN_CONDITION": cond})

    duck = _convert(m, "duckdb")
    assert duck.status == "CONVERTED", [d.message for d in duck.diagnostics]
    assert "left join src_dept" in _sql(duck, "int_fld__map_t")
    assert "(+)" not in _all_sql(duck)
    assert _run(duck, _EMP_DEPT_DATA, "t_emp") == [
        (1, "sales", "ann-sales"),
        (2, None, "bob-"),
        (3, None, "-"),
        (4, None, "dan-"),
    ]


def test_join_property_expressions_with_ref_tokens_and_odi_var() -> None:
    m = _emp_dept_join(
        {"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID(+) AND DEPT.ACTIVE(+) = #PROJ.ACTIVE_FLAG"},
        property_expressions={
            "JOIN_CONDITION": {
                "text": "EMP.DEPT_ID = DEPT.DEPT_ID(+) AND DEPT.ACTIVE(+) = #PROJ.ACTIVE_FLAG",
                "parsed": "@{R0} = @{R1}(+) AND @{R2}(+) = #PROJ.ACTIVE_FLAG",
                "refs": {"R0": "EMP.DEPT_ID", "R1": "DEPT.DEPT_ID", "R2": "DEPT.ACTIVE"},
            }
        },
    )
    for dialect in ("duckdb", "oracle"):
        res = _convert(m, dialect)
        assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
        sql = _sql(res, "int_fld__map_t")
        assert "left join src_dept" in sql
        assert "{{ var('proj_active_flag') }}" in sql
        assert "(+)" not in _all_sql(res)


def test_join_string_literal_containing_join_mark_is_not_misread_as_outer_join() -> None:
    m_inner = _emp_dept_join({"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID AND DEPT.DNAME = '(+)'"})
    duck_inner = _convert(m_inner, "duckdb")
    assert duck_inner.status == "CONVERTED", [d.message for d in duck_inner.diagnostics]
    assert "inner join src_dept" in _sql(duck_inner, "int_fld__map_t")
    data = {
        "EMP": ("EMP_ID integer, DEPT_ID integer, NAME varchar", [(1, 10, "ann"), (2, 20, "bob")]),
        "DEPT": (
            "DEPT_ID integer, ALT_ID integer, DNAME varchar, ACTIVE varchar",
            [(10, 1, "(+)", "Y"), (20, 2, "sales", "Y")],
        ),
    }
    assert _run(duck_inner, data, "t_emp") == [(1, "(+)", "ann-(+)")]

    m_outer = _emp_dept_join(
        {"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID(+) AND DEPT.DNAME(+) = '(+)'"}
    )
    duck_outer = _convert(m_outer, "duckdb")
    assert duck_outer.status == "CONVERTED", [d.message for d in duck_outer.diagnostics]
    assert "left join src_dept" in _sql(duck_outer, "int_fld__map_t")
    assert _run(duck_outer, data, "t_emp") == [(1, "(+)", "ann-(+)"), (2, None, "bob-")]


def test_self_join_with_oracle_outer_mark_preserves_unmatched_root_row() -> None:
    e1 = _src("E1", _a("ID", "NUMBER", 5), _a("MGR", "NUMBER", 5))
    e2 = _src("E2", _a("ID", "NUMBER", 5), _a("MGR", "NUMBER", 5))
    e1.table_name = e2.table_name = "EMP"
    m = _mapping(
        [
            e1,
            e2,
            _tx("JN", "JOIN", properties={"JOIN_CONDITION": "E1.MGR = E2.ID(+)"}),
            _tgt(
                "T",
                _a("ID", "NUMBER", 5, expression="E1.ID"),
                _a("BOSS", "NUMBER", 5, expression="E2.ID"),
            ),
        ],
        [_c("E1", "JN", "INPUT1"), _c("E2", "JN", "INPUT2"), _c("JN", "T")],
    )
    duck = _convert(m, "duckdb")
    assert duck.status == "CONVERTED", [d.message for d in duck.diagnostics]
    assert "left join src_e2" in _sql(duck, "int_fld__map_t")
    assert "(+)" not in _all_sql(duck)
    data = {"EMP": ("ID integer, MGR integer", [(1, None), (2, 1)])}
    assert _run(duck, data, "t") == [(1, None), (2, 1)]


def test_join_with_oracle_mark_still_blocks_session_number_comparison() -> None:
    sess = '<%=odiRef.getSession("SESS_NO")%>'
    m = _emp_dept_join(
        {"JOIN_CONDITION": f"EMP.DEPT_ID = DEPT.DEPT_ID(+) AND DEPT.ALT_ID(+) = {sess}"}
    )
    res = _convert(m, "duckdb")
    assert res.status == "PARTIAL"
    assert "ODI-GEN-007" in _error_codes(res)
    assert "(+)" not in _all_sql(res)


@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
@pytest.mark.parametrize(
    ("label", "join_props"),
    [
        ("both_sides", {"JOIN_CONDITION": "EMP.DEPT_ID(+) = DEPT.DEPT_ID(+)"}),
        (
            "or_operator",
            {"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID(+) OR EMP.EMP_ID = DEPT.DEPT_ID(+)"},
        ),
        (
            "or_inside_conjunct",
            {
                "JOIN_CONDITION": (
                    "EMP.DEPT_ID = DEPT.DEPT_ID(+) "
                    "AND (DEPT.ACTIVE(+) = 'Y' OR DEPT.DNAME(+) = 'sales')"
                )
            },
        ),
        ("not_outer", {"JOIN_CONDITION": "NOT (EMP.DEPT_ID = DEPT.DEPT_ID(+))"}),
        (
            "not_in_conjunct",
            {"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID(+) AND NOT (DEPT.ACTIVE(+) = 'Y')"},
        ),
        (
            "not_in_list",
            {"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID(+) AND DEPT.DNAME(+) NOT IN ('hr')"},
        ),
        (
            "not_like",
            {"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID(+) AND DEPT.DNAME(+) NOT LIKE 'h%'"},
        ),
        (
            "in_subquery",
            {
                "JOIN_CONDITION": (
                    "EMP.DEPT_ID = DEPT.DEPT_ID(+) "
                    "AND DEPT.DEPT_ID(+) IN (SELECT ID FROM OTHER_TAB)"
                )
            },
        ),
        (
            "scalar_subquery",
            {
                "JOIN_CONDITION": (
                    "EMP.DEPT_ID = DEPT.DEPT_ID(+) "
                    "AND DEPT.DEPT_ID(+) = (SELECT MAX(ID) FROM OTHER_TAB)"
                )
            },
        ),
        (
            "in_column_list",
            {"JOIN_CONDITION": "EMP.DEPT_ID IN (DEPT.DEPT_ID(+), DEPT.ALT_ID(+))"},
        ),
        (
            "is_null_marked",
            {"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID(+) AND DEPT.DNAME(+) IS NULL"},
        ),
        (
            "conflict_right_outer",
            {"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID(+)", "JOIN_TYPE": "RIGHT_OUTER"},
        ),
        (
            "conflict_right_flag",
            {"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID(+)", "RIGHT_OUTER_JOIN": "true"},
        ),
        (
            "conflict_left_outer",
            {"JOIN_CONDITION": "EMP.DEPT_ID(+) = DEPT.DEPT_ID", "JOIN_TYPE": "LEFT_OUTER"},
        ),
        (
            "conflict_left_flag",
            {"JOIN_CONDITION": "EMP.DEPT_ID(+) = DEPT.DEPT_ID", "LEFT_OUTER_JOIN": "true"},
        ),
        (
            "conflict_full_outer",
            {"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID(+)", "JOIN_TYPE": "FULL_OUTER"},
        ),
        (
            "conflict_cross_join",
            {"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID(+)", "JOIN_TYPE": "CROSS"},
        ),
        ("unresolved_column", {"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.NO_SUCH_COL(+)"}),
        ("ambiguous_bare_column", {"JOIN_CONDITION": "EMP.DEPT_ID = DEPT_ID(+)"}),
        ("non_column_paren", {"JOIN_CONDITION": "EMP.DEPT_ID = (DEPT.DEPT_ID)(+)"}),
        ("non_column_func", {"JOIN_CONDITION": "EMP.DEPT_ID = NVL(DEPT.DEPT_ID, 0)(+)"}),
        (
            "unmarked_outer_filter",
            {"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID(+) AND DEPT.ACTIVE = 'Y'"},
        ),
        (
            "unmarked_outer_anti_join",
            {"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID(+) AND DEPT.DNAME IS NULL"},
        ),
        (
            "partially_marked_outer_expr",
            {"JOIN_CONDITION": "EMP.DEPT_ID = COALESCE(DEPT.DEPT_ID(+), DEPT.ALT_ID)"},
        ),
        (
            "unmarked_preserved_filter",
            {"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID(+) AND EMP.NAME = 'ann'"},
        ),
    ],
)
def test_join_unsupported_or_ambiguous_oracle_mark_fails_closed(
    dialect: str, label: str, join_props: dict[str, str]
) -> None:
    res = _convert(_emp_dept_join(join_props), dialect)
    assert res.status == "PARTIAL", f"{label} [{dialect}] unexpectedly converted"
    assert _error_codes(res), f"{label} [{dialect}] missing ERROR diagnostic"
    all_sql = _all_sql(res)
    assert TODO_MARKER in all_sql, f"{label} [{dialect}] missing TODO placeholder"
    assert "(+)" not in all_sql, f"{label} [{dialect}] leaked (+) into SQL"


@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
def test_join_with_more_than_two_inputs_and_oracle_mark_fails_closed(dialect: str) -> None:
    m = _mapping(
        [
            _src("A", _a("ID", "NUMBER", 10)),
            _src("B", _a("ID", "NUMBER", 10), _a("CID", "NUMBER", 10)),
            _src("C", _a("CID", "NUMBER", 10), _a("LABEL")),
            _tx(
                "JN3",
                "JOIN",
                properties={"JOIN_CONDITION": "A.ID = B.ID(+) AND B.CID(+) = C.CID"},
            ),
            _tgt(
                "T",
                _a("ID", "NUMBER", 10, expression="A.ID"),
                _a("LABEL", expression="C.LABEL"),
            ),
        ],
        [
            _c("A", "JN3", "INPUT1"),
            _c("B", "JN3", "INPUT2"),
            _c("C", "JN3", "INPUT3"),
            _c("JN3", "T"),
        ],
    )
    res = _convert(m, dialect)
    assert res.status == "PARTIAL"
    assert "ODI-GEN-007" in _error_codes(res)
    assert TODO_MARKER in _all_sql(res)
    assert "(+)" not in _all_sql(res)


@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
def test_filter_with_oracle_mark_fails_closed(dialect: str) -> None:
    m = _mapping(
        [
            _src("EMP", _a("EMP_ID", "NUMBER", 10), _a("NAME")),
            _tx("FIL", "FILTER", properties={"FILTER_CONDITION": "EMP.EMP_ID(+) = 1"}),
            _tgt("T", _a("EMP_ID", "NUMBER", 10, expression="EMP.EMP_ID")),
        ],
        [_c("EMP", "FIL"), _c("FIL", "T")],
    )
    res = _convert(m, dialect)
    assert res.status == "PARTIAL"
    assert "ODI-PRS-002" in _error_codes(res)
    assert TODO_MARKER in _all_sql(res)
    assert "(+)" not in _all_sql(res)


def test_filter_with_literal_join_mark_string_converts_and_runs() -> None:
    m = _mapping(
        [
            _src("EMP", _a("EMP_ID", "NUMBER", 10), _a("NAME")),
            _tx("FIL", "FILTER", properties={"FILTER_CONDITION": "EMP.NAME = '(+)'"}),
            _tgt("T", _a("EMP_ID", "NUMBER", 10, expression="EMP.EMP_ID")),
        ],
        [_c("EMP", "FIL"), _c("FIL", "T")],
    )
    for dialect in ("duckdb", "oracle"):
        res = _convert(m, dialect)
        assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    data = {"EMP": ("EMP_ID integer, NAME varchar", [(1, "(+)"), (2, "ann")])}
    assert _run(_convert(m, "duckdb"), data, "t") == [(1,)]


@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
def test_dataset_filter_with_oracle_mark_fails_closed(dialect: str) -> None:
    emp = _src("EMP", _a("EMP_ID", "NUMBER", 10))
    emp.owner_component = "DS"
    m = _mapping(
        [
            emp,
            _tx("DS", "DATASET", properties={"FILTER_CONDITION": "EMP.EMP_ID(+) = 1"}),
            _tgt("T", _a("EMP_ID", "NUMBER", 10, expression="EMP.EMP_ID")),
        ],
        [_c("DS", "T")],
    )
    res = _convert(m, dialect)
    assert res.status == "PARTIAL"
    assert "ODI-PRS-002" in _error_codes(res)
    assert TODO_MARKER in _all_sql(res)
    assert "(+)" not in _all_sql(res)


def test_lookup_all_rows_with_lookup_side_mark_lowers_cleanly() -> None:
    m = _lookup_mapping(
        {
            "LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID(+)",
            "MULTIPLE_MATCH_ROWS": "ALL_ROWS",
        }
    )
    duck = _convert(m, "duckdb")
    assert duck.status == "CONVERTED", [d.message for d in duck.diagnostics]
    assert "left join src_cust" in _sql(duck, "int_fld__map_t")
    assert "(+)" not in _all_sql(duck)
    assert _run(duck, _LKP_DATA, "t") == [(1, "new"), (1, "old"), (2, None)]

    ora = _convert(m, "oracle")
    assert ora.status == "CONVERTED", [d.message for d in ora.diagnostics]
    assert "left join src_cust" in _sql(ora, "int_fld__map_t")
    assert "(+)" not in _all_sql(ora)


def test_lookup_tiebreaker_with_lookup_side_mark_and_marked_filter() -> None:
    ov = OverridesConfig(lookup_tiebreakers={"LKP": "CUST.VER DESC"})
    m = _lookup_mapping(
        {
            "JOIN_CONDITION": "ORD.CUST_ID = CUST.CUST_ID(+) AND CUST.VER(+) >= 2",
            "MULTIPLE_MATCH_ROWS": "SELECT_ANY",
        }
    )
    duck = _convert(m, "duckdb", overrides=ov)
    assert duck.status == "CONVERTED", [d.message for d in duck.diagnostics]
    assert "left join src_cust" in _sql(duck, "int_fld__map_t")
    assert "(+)" not in _all_sql(duck)
    assert _run(duck, _LKP_DATA, "t") == [(1, "new"), (2, None)]

    ora = _convert(m, "oracle", overrides=ov)
    assert ora.status == "CONVERTED", [d.message for d in ora.diagnostics]
    assert "left join src_cust" in _sql(ora, "int_fld__map_t")
    assert "(+)" not in _all_sql(ora)


@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
@pytest.mark.parametrize(
    ("label", "props"),
    [
        (
            "driver_side_mark",
            {
                "LOOKUP_CONDITION": "ORD.CUST_ID(+) = CUST.CUST_ID",
                "MULTIPLE_MATCH_ROWS": "ALL_ROWS",
            },
        ),
        (
            "both_sides_mark",
            {
                "LOOKUP_CONDITION": "ORD.CUST_ID(+) = CUST.CUST_ID(+)",
                "MULTIPLE_MATCH_ROWS": "ALL_ROWS",
            },
        ),
        (
            "conflict_no_row",
            {
                "LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID(+)",
                "MULTIPLE_MATCH_ROWS": "ALL_ROWS",
                "NO_MATCH_ROWS": "NO_ROW",
            },
        ),
        (
            "conflict_inner",
            {
                "LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID(+)",
                "MULTIPLE_MATCH_ROWS": "ALL_ROWS",
                "NO_MATCH_ROWS": "INNER",
            },
        ),
        (
            "or_with_mark",
            {
                "LOOKUP_CONDITION": (
                    "ORD.CUST_ID = CUST.CUST_ID(+) OR ORD.ORD_ID = CUST.CUST_ID(+)"
                ),
                "MULTIPLE_MATCH_ROWS": "ALL_ROWS",
            },
        ),
        (
            "unmarked_lookup_filter",
            {
                "LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID(+) AND CUST.VER = 2",
                "MULTIPLE_MATCH_ROWS": "ALL_ROWS",
            },
        ),
        (
            "unmarked_driver_filter",
            {
                "LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID(+) AND ORD.ORD_ID = 1",
                "MULTIPLE_MATCH_ROWS": "ALL_ROWS",
            },
        ),
    ],
)
def test_lookup_invalid_oracle_mark_fails_closed(
    dialect: str, label: str, props: dict[str, str]
) -> None:
    res = _convert(_lookup_mapping(props), dialect)
    assert res.status == "PARTIAL", f"{label} [{dialect}] unexpectedly converted"
    assert "ODI-GEN-007" in _error_codes(res), f"{label} [{dialect}] missing ODI-GEN-007"
    assert TODO_MARKER in _all_sql(res)
    assert "(+)" not in _all_sql(res)


@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
@pytest.mark.parametrize("expr", ["EMP.NAME(+)", "NVL(EMP.NAME(+), 'x')"])
def test_free_expression_in_target_attribute_fails_closed(dialect: str, expr: str) -> None:
    m = _mapping(
        [
            _src("EMP", _a("EMP_ID", "NUMBER", 10), _a("NAME")),
            _tgt("T", _a("NAME", expression=expr)),
        ],
        [_c("EMP", "T")],
    )
    res = _convert(m, dialect)
    assert res.status == "PARTIAL"
    assert "ODI-PRS-002" in _error_codes(res)
    assert TODO_MARKER in _all_sql(res)
    assert "(+)" not in _all_sql(res)


@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
def test_free_expression_in_expression_component_fails_closed(dialect: str) -> None:
    m = _mapping(
        [
            _src("EMP", _a("EMP_ID", "NUMBER", 10), _a("SAL", "NUMBER", 10)),
            _tx(
                "EXP",
                "EXPRESSION",
                _a("EMP_ID", "NUMBER", 10, expression="EMP.EMP_ID"),
                _a("SAL2", "NUMBER", 12, expression="EMP.SAL(+) * 2"),
            ),
            _tgt(
                "T",
                _a("EMP_ID", "NUMBER", 10, expression="EXP.EMP_ID"),
                _a("SAL2", "NUMBER", 12, expression="EXP.SAL2"),
            ),
        ],
        [_c("EMP", "EXP"), _c("EXP", "T")],
    )
    res = _convert(m, dialect)
    assert res.status == "PARTIAL"
    assert "ODI-PRS-002" in _error_codes(res)
    assert TODO_MARKER in _all_sql(res)
    assert "(+)" not in _all_sql(res)


@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
@pytest.mark.parametrize("expr", ["EMP.DEPT_ID = DEPT.DEPT_ID(+)", "1(+)", "(EMP.DEPT_ID)(+)"])
def test_translate_odi_expression_blocks_oracle_join_mark_on_all_targets(
    dialect: str, expr: str
) -> None:
    res = translate_odi_expression(
        expr,
        source_dialect="oracle",
        target_dialect=dialect,
    )
    assert res.blocked
    assert [d.code for d in res.diagnostics] == ["ODI-PRS-002"]
    assert TODO_MARKER in res.sql
    assert "(+)" not in res.sql


@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
def test_free_expression_literal_join_mark_string_is_allowed(dialect: str) -> None:
    m = _mapping(
        [
            _src("EMP", _a("EMP_ID", "NUMBER", 10)),
            _tgt("T", _a("TAG", expression="'(+)'")),
        ],
        [_c("EMP", "T")],
    )
    res = _convert(m, dialect)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]


def test_oracle_outer_join_still_runs_typeflow_text_vs_number_check() -> None:
    m = _mapping(
        [
            _src("EMP", _a("EMP_ID", "NUMBER", 10), _a("DEPT_ID", "NUMBER", 10)),
            _src("DEPT", _a("DEPT_CODE", "VARCHAR2", 10), _a("DNAME")),
            _tx("JN", "JOIN", properties={"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_CODE(+)"}),
            _tgt(
                "T",
                _a("EMP_ID", "NUMBER", 10, expression="EMP.EMP_ID"),
                _a("DNAME", expression="DEPT.DNAME"),
            ),
        ],
        [_c("EMP", "JN", "INPUT1"), _c("DEPT", "JN", "INPUT2"), _c("JN", "T")],
    )
    duck = _convert(m, "duckdb")
    assert duck.status == "PARTIAL"
    assert "ODI-GEN-007" in _error_codes(duck)
    assert "(+)" not in _all_sql(duck)

    ora = _convert(m, "oracle")
    assert ora.status == "CONVERTED", [d.message for d in ora.diagnostics]
    assert "left join src_dept" in _sql(ora, "int_fld__map_t")
    assert "(+)" not in _all_sql(ora)
