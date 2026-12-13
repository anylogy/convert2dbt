from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import duckdb
import pytest

from odi2dbt.convert.deterministic import DeterministicOdiEngine
from odi2dbt.convert.engine import ConversionResult
from odi2dbt.convert.expr_translator import TODO_MARKER
from odi2dbt.models.config import OverridesConfig, ProjectConfig
from odi2dbt.models.ir import AttributeIR, ComponentIR, ConnectionIR, KnowledgeModuleIR, MappingIR
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal

_IKM_TRUNC = KnowledgeModuleIR(km_type="IKM", name="IKM Oracle Insert", options={"TRUNCATE_TARGET_TABLE": "true"})


def _a(name: str, dt: str | None = "VARCHAR2", length: int | None = 50, **kw: Any) -> AttributeIR:
    return AttributeIR(attr_id=f"id_{name}", name=name, datatype=dt, length=length, **kw)


def _src(name: str, *cols: AttributeIR) -> ComponentIR:
    return ComponentIR(
        comp_id=name, name=name, comp_type="DATASTORE", role="SOURCE", model_name="SRCM", table_name=name,
        attributes=list(cols),
    )


def _tgt(name: str, *cols: AttributeIR, kms: list[KnowledgeModuleIR] | None = None, **kw: Any) -> ComponentIR:
    return ComponentIR(
        comp_id=name, name=name, comp_type="DATASTORE", role="TARGET", model_name="TGTM", table_name=name,
        attributes=list(cols), knowledge_modules=kms if kms is not None else [_IKM_TRUNC], **kw,
    )


def _tx(name: str, ctype: str, *cols: AttributeIR, **kw: Any) -> ComponentIR:
    return ComponentIR(comp_id=name, name=name, comp_type=ctype, role="TRANSFORM", attributes=list(cols), **kw)


def _c(a: str, b: str, to_cp: str = "INPUT1") -> ConnectionIR:
    return ConnectionIR(from_comp=a, from_cp="OUTPUT1", to_comp=b, to_cp=to_cp)


def _mapping(components: list[ComponentIR], connections: list[ConnectionIR]) -> MappingIR:
    return MappingIR(
        source_file="t.xml", source_sha256="a" * 64, folder_name="FLD", mapping_name="MAP_T",
        source_technologies=["oracle"], components=components, connections=connections,
    )


def _convert(m: MappingIR, overrides: OverridesConfig | None = None) -> ConversionResult:
    ov = overrides or OverridesConfig()
    prop = build_hierarchy_proposal(m, target_dialect="duckdb", overrides=ov)
    return DeterministicOdiEngine().convert(m, prop, ProjectConfig(target_dialect="duckdb", overrides=ov))


def _codes(res: ConversionResult) -> set[str]:
    return {d.code for d in res.diagnostics}


def _compile(sql: str) -> str:
    sql = re.sub(r"\{\{\s*config\(.*?\)\s*\}\}", "", sql, flags=re.S)
    sql = re.sub(r"\{\{\s*ref\('([^']+)'\)\s*\}\}", r"\1", sql)
    sql = re.sub(r"\{\{\s*source\([\"']([^\"']+)[\"'],\s*[\"']([^\"']+)[\"']\)\s*\}\}", r"\1__\2", sql)
    sql = re.sub(r"\{\{\s*var\('([^']+)'\)\s*\}\}", r"'\1'", sql)
    assert "{{" not in sql and "{%" not in sql, sql
    return sql


def _run(res: ConversionResult, data: dict[str, tuple[str, list[tuple[Any, ...]]]], model: str) -> list[tuple]:
    con = duckdb.connect()
    for table, (ddl, rows) in data.items():
        con.execute(f"create table srcm__{table.lower()} ({ddl})")
        if rows:
            ph = ", ".join("?" for _ in rows[0])
            con.executemany(f"insert into srcm__{table.lower()} values ({ph})", rows)
    sql_files = {Path(f.relative_path).stem: f for f in res.files if f.file_kind == "sql_model"}
    order = sorted(sql_files, key=lambda n: (0 if n.startswith("stg_") else 1 if n.startswith("int_") else 2))
    for name in order:
        con.execute(f"create view {name} as {_compile(sql_files[name].content)}")
    return sorted(con.execute(f"select * from {model}").fetchall(), key=repr)


def _sql(res: ConversionResult, stem: str) -> str:
    return next(f.content for f in res.files if Path(f.relative_path).stem == stem)


def _join_mapping(join_props: dict[str, str]) -> MappingIR:
    return _mapping(
        [
            _src("EMP", _a("EMP_ID", "NUMBER", 10), _a("DEPT_ID", "NUMBER", 10), _a("NAME")),
            _src("DEPT", _a("DEPT_ID", "NUMBER", 10), _a("DNAME")),
            _tx("JN", "JOIN", properties=join_props),
            _tgt(
                "T_EMP",
                _a("EMP_ID", "NUMBER", 10, expression="EMP.EMP_ID"),
                _a("DNAME", expression="DEPT.DNAME"),
                _a("LABEL", expression="EMP.NAME || '-' || DEPT.DNAME"),
            ),
        ],
        [_c("EMP", "JN", "INPUT1"), _c("DEPT", "JN", "INPUT2"), _c("JN", "T_EMP")],
    )


_EMP_DATA = {
    "EMP": ("EMP_ID integer, DEPT_ID integer, NAME varchar", [(1, 10, "ann"), (2, 20, "bob"), (3, None, None)]),
    "DEPT": ("DEPT_ID integer, DNAME varchar", [(10, "sales"), (30, "hr")]),
}


def test_inner_join_resolves_both_sides_and_keeps_oracle_concat_semantics() -> None:
    res = _convert(_join_mapping({"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID"}))
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert _run(res, _EMP_DATA, "t_emp") == [(1, "sales", "ann-sales")]


def test_left_outer_join_type_and_null_concat_like_oracle() -> None:
    res = _convert(_join_mapping({"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID", "JOIN_TYPE": "LEFT_OUTER"}))
    assert res.status == "CONVERTED"
    assert _run(res, _EMP_DATA, "t_emp") == [(1, "sales", "ann-sales"), (2, None, "bob-"), (3, None, "-")]


def test_join_without_condition_is_blocked_not_cross_joined() -> None:
    res = _convert(_join_mapping({}))
    assert res.status == "PARTIAL"
    assert "ODI-GEN-007" in _codes(res)
    assert TODO_MARKER in _sql(res, "int_fld__map_t")
    assert "1 = 1" not in _sql(res, "int_fld__map_t")


def test_unknown_join_type_is_blocked() -> None:
    res = _convert(_join_mapping({"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID", "JOIN_TYPE": "SEMI"}))
    assert res.status == "PARTIAL" and "ODI-GEN-007" in _codes(res)


def test_filter_without_condition_is_blocked() -> None:
    m = _mapping(
        [
            _src("EMP", _a("EMP_ID", "NUMBER", 10)),
            _tx("FIL", "FILTER"),
            _tgt("T", _a("EMP_ID", "NUMBER", 10, expression="EMP.EMP_ID")),
        ],
        [_c("EMP", "FIL"), _c("FIL", "T")],
    )
    res = _convert(m)
    assert res.status == "PARTIAL" and "ODI-GEN-007" in _codes(res)


def test_filter_and_expression_component() -> None:
    m = _mapping(
        [
            _src("EMP", _a("EMP_ID", "NUMBER", 10), _a("SAL", "NUMBER", 10, scale=2)),
            _tx("FIL", "FILTER", properties={"FILTER_CONDITION": "EMP.SAL > 100"}),
            # ODI 12c filters are pass-through: downstream expressions name the source attribute.
            _tx(
                "EXP",
                "EXPRESSION",
                _a("EMP_ID", "NUMBER", 10, expression="EMP.EMP_ID"),
                _a("SAL2", "NUMBER", 12, scale=2, expression="EMP.SAL * 2"),
            ),
            _tgt(
                "T",
                _a("EMP_ID", "NUMBER", 10, expression="EXP.EMP_ID"),
                _a("SAL2", "NUMBER", 12, scale=2, expression="EXP.SAL2"),
                _a("UNMAPPED", "DATE", None),
            ),
        ],
        [_c("EMP", "FIL"), _c("FIL", "EXP"), _c("EXP", "T")],
    )
    res = _convert(m)
    assert "ODI-GEN-009" in _codes(res)
    assert res.status == "CONVERTED"
    data = {"EMP": ("EMP_ID integer, SAL decimal(10,2)", [(1, 50), (2, 150.5)])}
    rows = _run(res, data, "t")
    assert len(rows) == 1 and rows[0][0] == 2 and float(rows[0][1]) == 301.0 and rows[0][2] is None
    mart = _sql(res, "t")
    assert "cast(null as timestamp) as UNMAPPED" in mart  # Oracle DATE has a time of day
    assert "decimal(12, 2)" in mart


def _lookup_mapping(props: dict[str, str]) -> MappingIR:
    return _mapping(
        [
            _src("ORD", _a("ORD_ID", "NUMBER", 10), _a("CUST_ID", "NUMBER", 10)),
            _src("CUST", _a("CUST_ID", "NUMBER", 10), _a("CNAME"), _a("VER", "NUMBER", 5)),
            _tx("LKP", "LOOKUP", properties=props),
            _tgt("T", _a("ORD_ID", "NUMBER", 10, expression="ORD.ORD_ID"), _a("CNAME", expression="CUST.CNAME")),
        ],
        [_c("ORD", "LKP", "DRIVER_INPUT"), _c("CUST", "LKP", "LOOKUP_INPUT"), _c("LKP", "T")],
    )


_LKP_DATA = {
    "ORD": ("ORD_ID integer, CUST_ID integer", [(1, 7), (2, 8)]),
    "CUST": ("CUST_ID integer, CNAME varchar, VER integer", [(7, "old", 1), (7, "new", 2)]),
}


def test_lookup_default_multiple_match_policy_is_blocked() -> None:
    res = _convert(_lookup_mapping({"LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID"}))
    assert {"ODI-GEN-004", "ODI-GEN-007"} <= _codes(res)
    assert res.status == "PARTIAL"


def test_lookup_tiebreaker_keeps_one_row_per_driver_row() -> None:
    ov = OverridesConfig(lookup_tiebreakers={"LKP": "CUST.VER DESC"})
    res = _convert(
        _lookup_mapping({"LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID", "MULTIPLE_MATCH_ROWS": "SELECT_ANY"}), ov
    )
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert _run(res, _LKP_DATA, "t") == [(1, "new"), (2, None)]


def test_lookup_all_rows_fans_out_like_odi() -> None:
    res = _convert(
        _lookup_mapping({"LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID", "MULTIPLE_MATCH_ROWS": "ALL_ROWS"})
    )
    assert res.status == "CONVERTED"
    assert _run(res, _LKP_DATA, "t") == [(1, "new"), (1, "old"), (2, None)]


def test_lookup_no_match_default_values_are_blocked() -> None:
    res = _convert(
        _lookup_mapping(
            {
                "LOOKUP_CONDITION": "ORD.CUST_ID = CUST.CUST_ID",
                "MULTIPLE_MATCH_ROWS": "ALL_ROWS",
                "NO_MATCH_ROWS": "DEFAULT_VALUES",
            }
        )
    )
    assert res.status == "PARTIAL" and "ODI-GEN-007" in _codes(res)


def _agg_mapping(*agg_cols: AttributeIR) -> MappingIR:
    return _mapping(
        [
            _src("TXN", _a("DEPT"), _a("NOTE"), _a("AMT", "NUMBER", 10)),
            _tx("AGG", "AGGREGATE", *agg_cols),
            _tgt("T", _a("DEPT", expression="AGG.DEPT"), _a("TOTAL", "NUMBER", 12, expression="AGG.TOTAL")),
        ],
        [_c("TXN", "AGG"), _c("AGG", "T")],
    )


_TXN = {"TXN": ("DEPT varchar, NOTE varchar, AMT integer", [("a", "x", 1), ("a", "y", 2), ("b", "z", 5)])}


def test_aggregate_groups_by_non_aggregated_auto_attributes() -> None:
    res = _convert(_agg_mapping(_a("DEPT", expression="TXN.DEPT"), _a("TOTAL", "NUMBER", 12, expression="SUM(TXN.AMT)")))
    assert res.status == "CONVERTED"
    assert [(d, int(t)) for d, t in _run(res, _TXN, "t")] == [("a", 3), ("b", 5)]


def test_aggregate_with_ungrouped_attribute_is_blocked() -> None:
    res = _convert(
        _agg_mapping(
            _a("DEPT", expression="TXN.DEPT"),
            _a("NOTE", expression="TXN.NOTE", grp_func="NO"),
            _a("TOTAL", "NUMBER", 12, expression="SUM(TXN.AMT)"),
        )
    )
    assert "ODI-GEN-002" in _codes(res) and res.status == "PARTIAL"


def test_set_union_uses_per_input_expressions_by_name() -> None:
    m = _mapping(
        [
            _src("A", _a("K", "NUMBER", 5), _a("V")),
            _src("B", _a("V"), _a("K", "NUMBER", 5)),
            _tx(
                "SETC",
                "SET",
                AttributeIR(
                    attr_id="s1", name="K", datatype="NUMBER", length=5,
                    input_expressions={"INPUT1": {"expression": "A.K"}, "INPUT2": {"expression": "B.K"}},
                ),
                AttributeIR(
                    attr_id="s2", name="V", datatype="VARCHAR2", length=50,
                    input_expressions={"INPUT1": {"expression": "A.V"}, "INPUT2": {"expression": "B.V"}},
                ),
                properties={"SET_OPERATION_TYPE": "UNION ALL"},
            ),
            _tgt("T", _a("K", "NUMBER", 5, expression="SETC.K"), _a("V", expression="SETC.V")),
        ],
        [_c("A", "SETC", "INPUT1"), _c("B", "SETC", "INPUT2"), _c("SETC", "T")],
    )
    res = _convert(m)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    data = {"A": ("K integer, V varchar", [(1, "a")]), "B": ("V varchar, K integer", [("b", 2)])}
    assert [(int(k), v) for k, v in _run(res, data, "t")] == [(1, "a"), (2, "b")]


def test_set_without_operator_is_blocked() -> None:
    m = _mapping(
        [
            _src("A", _a("K", "NUMBER", 5)),
            _src("B", _a("K", "NUMBER", 5)),
            _tx("SETC", "SET", _a("K", "NUMBER", 5)),
            _tgt("T", _a("K", "NUMBER", 5, expression="SETC.K")),
        ],
        [_c("A", "SETC", "INPUT1"), _c("B", "SETC", "INPUT2"), _c("SETC", "T")],
    )
    assert _convert(m).status == "PARTIAL"


def test_dataset_with_two_unjoined_members_is_blocked() -> None:
    a, b = _src("A", _a("K", "NUMBER", 5)), _src("B", _a("K2", "NUMBER", 5))
    a.owner_component = b.owner_component = "DS"
    m = _mapping(
        [a, b, _tx("DS", "DATASET"), _tgt("T", _a("K", "NUMBER", 5, expression="A.K"))],
        [_c("DS", "T")],
    )
    res = _convert(m)
    assert res.status == "PARTIAL" and "ODI-GEN-007" in _codes(res)


def test_unknown_component_type_is_blocked_with_placeholder() -> None:
    m = _mapping(
        [
            _src("A", _a("K", "NUMBER", 5)),
            _tx("SPL", "SPLITTER", _a("K", "NUMBER", 5, expression="A.K")),
            _tgt("T", _a("K", "NUMBER", 5, expression="SPL.K")),
        ],
        [_c("A", "SPL"), _c("SPL", "T")],
    )
    res = _convert(m)
    assert res.status == "PARTIAL" and "ODI-GEN-007" in _codes(res)
    assert TODO_MARKER in _sql(res, "t") or TODO_MARKER in _sql(res, "int_fld__map_t")


def test_unknown_target_datatype_is_blocked() -> None:
    m = _mapping(
        [_src("A", _a("K", "NUMBER", 5)), _tgt("T", _a("K", None, None, expression="A.K"))],
        [_c("A", "T")],
    )
    res = _convert(m)
    assert res.status == "PARTIAL" and "ODI-GEN-007" in _codes(res)


def test_dimension_target_is_blocked() -> None:
    tgt = _tgt("DIM", _a("K", "NUMBER", 5, expression="A.K"))
    tgt.comp_type = "DIMENSION"
    res = _convert(_mapping([_src("A", _a("K", "NUMBER", 5)), tgt], [_c("A", "DIM")]))
    assert res.status == "PARTIAL"


def test_sequence_and_udf_are_blocked() -> None:
    m = _mapping(
        [
            _src("A", _a("K", "NUMBER", 5)),
            _tgt(
                "T",
                _a("SK", "NUMBER", 10, expression=":SCHEMA.SEQ_X_NEXTVAL"),
                _a("D", "NUMBER", 10, expression="MY_UDF(A.K)"),
            ),
        ],
        [_c("A", "T")],
    )
    res = _convert(m)
    assert {"ODI-GEN-005", "ODI-PRS-002"} <= _codes(res) and res.status == "PARTIAL"


def test_self_join_shares_one_staging_model() -> None:
    e1, e2 = _src("E1", _a("ID", "NUMBER", 5), _a("MGR", "NUMBER", 5)), _src("E2", _a("ID", "NUMBER", 5), _a("MGR", "NUMBER", 5))
    e1.table_name = e2.table_name = "EMP"
    m = _mapping(
        [
            e1, e2, _tx("JN", "JOIN", properties={"JOIN_CONDITION": "E1.MGR = E2.ID"}),
            _tgt("T", _a("ID", "NUMBER", 5, expression="E1.ID"), _a("BOSS", "NUMBER", 5, expression="E2.ID")),
        ],
        [_c("E1", "JN", "INPUT1"), _c("E2", "JN", "INPUT2"), _c("JN", "T")],
    )
    res = _convert(m)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    stg = [f for f in res.files if "/staging/" in str(f.relative_path) and f.file_kind == "sql_model"]
    assert len(stg) == 1
    data = {"EMP": ("ID integer, MGR integer", [(1, None), (2, 1)])}
    assert [tuple(int(x) for x in r) for r in _run(res, data, "t")] == [(2, 1)]


def test_planner_merge_key_comes_from_update_key_constraint_not_pk() -> None:
    tgt = _tgt(
        "T",
        _a("ID", "NUMBER", 10, is_pk=True, expression="A.ID"),
        _a("CODE", expression="A.CODE"),
        _a("CREATED", "DATE", None, expression="A.CREATED", properties={"UPDATE_INDICATOR": "false"}),
        kms=[KnowledgeModuleIR(km_type="IKM", name="IKM Oracle Merge")],
        properties={"UPDATE_KEY": "MODEL.T.AK_T_CODE"},
        constraints=[{"type": "PK", "name": "PK_T", "columns": ["ID"]}, {"type": "AK", "name": "AK_T_CODE", "columns": ["CODE"]}],
    )
    m = _mapping([_src("A", _a("ID", "NUMBER", 10), _a("CODE"), _a("CREATED", "DATE", None)), tgt], [_c("A", "T")])
    prop = build_hierarchy_proposal(m, target_dialect="duckdb")
    mart = next(p for p in prop.models if p.layer == "marts")
    assert (mart.materialization, mart.incremental_strategy) == ("incremental", "merge")
    assert mart.unique_key == ["CODE"]
    assert mart.merge_exclude_columns == ["CREATED"]
    assert prop.source_sha256 == "a" * 64
    sql = _sql(_convert(m), "t")
    assert "unique_key=['CODE']" in sql and "merge_exclude_columns=['CREATED']" in sql


def test_planner_key_indicator_is_used_when_no_update_key() -> None:
    tgt = _tgt(
        "T",
        _a("ID", "NUMBER", 10, is_pk=True, expression="A.ID"),
        _a("CODE", expression="A.CODE", properties={"KEY_INDICATOR": "true"}),
        kms=[KnowledgeModuleIR(km_type="IKM", name="IKM Oracle Incremental Update")],
    )
    m = _mapping([_src("A", _a("ID", "NUMBER", 10), _a("CODE")), tgt], [_c("A", "T")])
    mart = next(p for p in build_hierarchy_proposal(m).models if p.layer == "marts")
    assert mart.unique_key == ["CODE"]


@pytest.mark.parametrize(
    ("kms", "expected", "blocked"),
    [
        ([KnowledgeModuleIR(km_type="IKM", name="IKM Oracle Insert", options={"TRUNCATE_TARGET_TABLE": "true"})], ("table", None), False),
        ([KnowledgeModuleIR(km_type="IKM", name="IKM SQL Control Append", options={"TRUNCATE": "false", "DELETE_ALL": "false"})], ("incremental", "append"), False),
        ([KnowledgeModuleIR(km_type="IKM", name="IKM Oracle Insert")], ("unresolved", None), True),
        ([], ("unresolved", None), True),
        ([KnowledgeModuleIR(km_type="IKM", name="IKM A Merge"), KnowledgeModuleIR(km_type="IKM", name="IKM B Insert")], ("unresolved", None), True),
        ([KnowledgeModuleIR(km_type="IKM", name="IKM Something Exotic")], ("unresolved", None), True),
        ([KnowledgeModuleIR(km_type="IKM", name="IKM Oracle Insert", options={"TRUNCATE_TARGET_TABLE": "true", "FLOW_CONTROL": "true"})], ("table", None), True),
    ],
)
def test_planner_load_strategy_never_guesses(kms: list[KnowledgeModuleIR], expected: tuple, blocked: bool) -> None:
    m = _mapping([_src("A", _a("K", "NUMBER", 5)), _tgt("T", _a("K", "NUMBER", 5, expression="A.K"), kms=kms)], [_c("A", "T")])
    mart = next(p for p in build_hierarchy_proposal(m).models if p.layer == "marts")
    assert (mart.materialization, mart.incremental_strategy) == expected
    assert bool(mart.review_blockers) is blocked
    if expected[0] == "unresolved":
        assert any("materialization_overrides" in b for b in mart.review_blockers)
    res = _convert(m)
    assert ("ODI-GEN-011" in _codes(res)) is blocked
    mart_sql = next(f.content for f in res.files if "/marts/" in Path(f.relative_path).as_posix())
    assert ("TODO(odi2dbt): ODI-GEN-011" in mart_sql) is blocked
    assert ("materialization is unresolved" in mart_sql) is (expected[0] == "unresolved")


def test_flow_control_can_be_acknowledged() -> None:
    kms = [KnowledgeModuleIR(km_type="IKM", name="IKM Oracle Insert", options={"TRUNCATE_TARGET_TABLE": "true", "FLOW_CONTROL": "true"})]
    m = _mapping([_src("A", _a("K", "NUMBER", 5)), _tgt("T", _a("K", "NUMBER", 5, expression="A.K"), kms=kms)], [_c("A", "T")])
    ov = OverridesConfig(flow_control_acknowledged=["T"])
    mart = next(p for p in build_hierarchy_proposal(m, overrides=ov).models if p.layer == "marts")
    assert mart.review_blockers == []


def test_scd_target_is_a_reviewed_snapshot_draft() -> None:
    kms = [KnowledgeModuleIR(km_type="IKM", name="IKM Oracle Slowly Changing Dimension")]
    tgt = _tgt("T", _a("K", "NUMBER", 5, expression="A.K", scd_behavior="NATURAL_KEY"), kms=kms)
    m = _mapping([_src("A", _a("K", "NUMBER", 5)), tgt], [_c("A", "T")])
    prop = build_hierarchy_proposal(m)
    assert prop.snapshots and prop.snapshots[0].unique_key == ["K"]
    res = _convert(m)
    assert "ODI-GEN-003" in _codes(res) and res.status == "PARTIAL"
    snap = next(f for f in res.files if f.file_kind == "snapshot")
    assert TODO_MARKER in snap.content


def test_overrides_reject_unknown_keys_and_missing_required_file(tmp_path: Path) -> None:
    bad = tmp_path / "ov.yml"
    bad.write_text("lookup_tiebreaker: {}\n", encoding="utf-8")
    with pytest.raises(ValueError):
        OverridesConfig.load(bad)
    with pytest.raises(FileNotFoundError):
        OverridesConfig.load(tmp_path / "missing.yml", required=True)


def _numeric_target_mapping(expr: str, src_type: str = "VARCHAR2") -> MappingIR:
    return _mapping(
        [
            _src("SRC", _a("CODE", src_type, 20), _a("NUM", "NUMBER", 10)),
            _tgt("T", _a("ID", "NUMBER", 10, expression=expr)),
        ],
        [_c("SRC", "T")],
    )


def _convert_for(m: MappingIR, dialect: str) -> ConversionResult:
    prop = build_hierarchy_proposal(m, target_dialect=dialect)
    return DeterministicOdiEngine().convert(m, prop, ProjectConfig(target_dialect=dialect))


def _string_numeric_blocked(res: ConversionResult) -> bool:
    return any(
        d.code == "ODI-GEN-007" and "is loaded from" in d.message for d in res.diagnostics
    ) and f"{TODO_MARKER}: ODI-GEN-007 string into numeric ID" in _sql(res, "t")


@pytest.mark.parametrize(
    "expr",
    ["SRC.CODE", "SUBSTR(SRC.CODE, 1, 3)", "SRC.CODE || '1'", "'42'"],
)
def test_string_into_numeric_target_is_blocked_off_oracle(expr: str) -> None:
    res = _convert(_numeric_target_mapping(expr))
    assert res.status == "PARTIAL"
    assert _string_numeric_blocked(res)


@pytest.mark.parametrize(
    "expr",
    [
        "NVL(SRC.CODE, 0)",
        "COALESCE(SRC.CODE, SRC.NUM)",
        "CASE WHEN SRC.NUM > 0 THEN SRC.CODE ELSE '0' END",
        "DECODE(SRC.NUM, 1, SRC.CODE, 0)",
        "NVL(DECODE(SRC.NUM, 1, SRC.CODE, NULL), 0)",
        "TRIM(SRC.CODE)",
        "SRC.CODE + 1",
        "SRC.NUM * (SRC.CODE - 1)",
        "-SRC.CODE",
        "src.code",
    ],
)
def test_nested_string_reference_into_numeric_target_is_blocked(expr: str) -> None:
    res = _convert(_numeric_target_mapping(expr))
    assert res.status == "PARTIAL"
    assert _string_numeric_blocked(res)


@pytest.mark.parametrize(
    "expr",
    [
        "NVL(SRC.NUM, 0)",
        "CASE WHEN SRC.CODE = 'x' THEN SRC.NUM ELSE 0 END",
        "DECODE(SRC.CODE, 'x', 1, 0)",
        "LENGTH(TRIM(SRC.CODE)) * 2",
    ],
)
def test_numeric_expression_over_string_columns_is_not_blocked(expr: str) -> None:
    res = _convert(_numeric_target_mapping(expr))
    assert not _string_numeric_blocked(res), [d.message for d in res.diagnostics]


def test_nested_string_reference_is_kept_on_oracle() -> None:
    res = _convert_for(_numeric_target_mapping("NVL(SRC.CODE, 0)"), "oracle")
    assert not _string_numeric_blocked(res)


def test_string_into_numeric_target_is_kept_on_oracle() -> None:
    res = _convert_for(_numeric_target_mapping("SRC.CODE"), "oracle")
    assert not _string_numeric_blocked(res)


def test_numeric_expression_into_numeric_target_converts() -> None:
    res = _convert(_numeric_target_mapping("SRC.NUM + LENGTH(SRC.CODE)"))
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    rows = _run(res, {"SRC": ("CODE varchar, NUM integer", [("abc", 1)])}, "t")
    assert rows == [(4,)]


@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
def test_session_number_into_numeric_target_is_blocked_everywhere(dialect: str) -> None:
    res = _convert_for(_numeric_target_mapping('<%=odiRef.getSession("SESS_NO")%>'), dialect)
    assert _string_numeric_blocked(res)
    assert any("invocation_id" in d.message for d in res.diagnostics)


_SESS = '<%=odiRef.getSession("SESS_NO")%>'


def _session_blocked(res: ConversionResult, component: str) -> bool:
    return res.status != "CONVERTED" and any(
        d.code == "ODI-GEN-007" and d.message.startswith(f"Blocked for review: {component} uses the ODI session number")
        for d in res.diagnostics
    )


def _filter_mapping(cond: str) -> MappingIR:
    return _mapping(
        [
            _src("EMP", _a("EMP_ID", "NUMBER", 10), _a("NAME")),
            _tx("FIL", "FILTER", properties={"FILTER_CONDITION": cond}),
            _tgt("T", _a("EMP_ID", "NUMBER", 10, expression="EMP.EMP_ID")),
        ],
        [_c("EMP", "FIL"), _c("FIL", "T")],
    )


@pytest.mark.parametrize(
    "cond",
    [
        f"EMP.EMP_ID = {_SESS}",
        f"{_SESS} > 0",
        f"({_SESS}) <> EMP.EMP_ID",
        f"{_SESS} + 1 = 2",
        f"EMP.EMP_ID IN ({_SESS}, 1)",
        f"{_SESS} = 'x'",
        f"EMP.EMP_ID BETWEEN 1 AND {_SESS}",
    ],
)
def test_session_number_compared_in_filter_is_blocked(cond: str) -> None:
    res = _convert(_filter_mapping(cond))
    assert _session_blocked(res, "FIL.FILTER_CONDITION")
    assert "invocation_id" not in _sql(res, "t")


@pytest.mark.parametrize("cond", [f"EMP.NAME = 'run-' || {_SESS}", f"NOT ('run-' || {_SESS}) IS NULL"])
def test_session_number_as_text_in_filter_is_kept(cond: str) -> None:
    res = _convert(_filter_mapping(cond))
    assert res.status == "CONVERTED"
    assert "invocation_id" in _sql(res, "t")


def test_session_number_in_join_condition_is_blocked() -> None:
    res = _convert(_join_mapping({"JOIN_CONDITION": f"EMP.DEPT_ID = DEPT.DEPT_ID AND EMP.EMP_ID < {_SESS}"}))
    assert _session_blocked(res, "JN.JOIN_CONDITION")


def test_session_number_in_lookup_condition_is_blocked() -> None:
    cond = f"ORD.CUST_ID = CUST.CUST_ID AND CUST.VER = {_SESS}"
    res = _convert(_lookup_mapping({"LOOKUP_CONDITION": cond, "MULTIPLE_MATCH_ROWS": "ALL_ROWS"}))
    assert _session_blocked(res, "LKP.LOOKUP_CONDITION")


def _expression_mapping(attr: AttributeIR) -> MappingIR:
    return _mapping(
        [
            _src("EMP", _a("EMP_ID", "NUMBER", 10)),
            _tx("EXP", "EXPRESSION", attr),
            _tgt("T", _a("RUN", "VARCHAR2", 60, expression=f"EXP.{attr.name}")),
        ],
        [_c("EMP", "EXP"), _c("EXP", "T")],
    )


@pytest.mark.parametrize(
    "attr",
    [
        _a("RUN", "NUMBER", 10, expression=_SESS),
        _a("RUN", "VARCHAR2", 60, expression=f"'r' || ({_SESS} + 1)"),
        _a("RUN", "VARCHAR2", 60, expression=f"'r' || -{_SESS}"),
        _a("RUN", "VARCHAR2", 60, expression=f"'r' || CAST({_SESS} AS NUMBER)"),
    ],
)
def test_session_number_as_number_in_expression_is_blocked(attr: AttributeIR) -> None:
    res = _convert(_expression_mapping(attr))
    assert _session_blocked(res, "EXP.RUN")


def test_session_number_as_text_in_expression_is_kept() -> None:
    res = _convert(_expression_mapping(_a("RUN", "VARCHAR2", 60, expression=f"'run-' || {_SESS}")))
    assert res.status == "CONVERTED"


def test_session_number_arithmetic_into_string_target_is_blocked() -> None:
    m = _mapping(
        [_src("EMP", _a("EMP_ID", "NUMBER", 10)), _tgt("T", _a("RUN", "VARCHAR2", 60, expression=f"'r' || ({_SESS} * 2)"))],
        [_c("EMP", "T")],
    )
    assert _session_blocked(_convert(m), "T.RUN")
