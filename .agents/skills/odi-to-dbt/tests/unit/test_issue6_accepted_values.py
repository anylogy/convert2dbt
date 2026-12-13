from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml
from signing_helpers import sign_proposal

from odi2dbt.cli import main
from odi2dbt.convert.dbt_emitter import render_template
from odi2dbt.convert.deterministic import DeterministicOdiEngine
from odi2dbt.convert.engine import ConversionResult
from odi2dbt.convert.legacy_tests import (
    ClosedExprConstraint,
    LiteralConstraint,
    extract_closed_expr_constraint,
    extract_target_accepted_values,
)
from odi2dbt.models.config import OverridesConfig, ProjectConfig
from odi2dbt.models.ir import (
    AttributeIR,
    ComponentIR,
    ConnectionIR,
    CorpusManifest,
    KnowledgeModuleIR,
    MappingIR,
)
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal
from odi2dbt.validate.dbt_validator import find_dbt_executable, subprocess_env
from odi2dbt.validate.static_validator import validate_dbt_project_static

_IKM_TRUNC = KnowledgeModuleIR(
    km_type="IKM",
    name="IKM Oracle Insert",
    options={"TRUNCATE_TARGET_TABLE": "true", "FLOW_CONTROL": "false"},
)
_IKM_INC = KnowledgeModuleIR(
    km_type="IKM",
    name="IKM Oracle Incremental Update",
    options={"TRUNCATE_TARGET_TABLE": "false", "FLOW_CONTROL": "false"},
)


def _attr(
    name: str,
    datatype: str | None = "VARCHAR2",
    length: int | None = 20,
    **kw: Any,
) -> AttributeIR:
    return AttributeIR(attr_id=f"id_{name}", name=name, datatype=datatype, length=length, **kw)


def _src(name: str, *attrs: AttributeIR, **kw: Any) -> ComponentIR:
    return ComponentIR(
        comp_id=f"c_{name}",
        name=name,
        comp_type="DATASTORE",
        role="SOURCE",
        model_name=kw.pop("model_name", "RAW"),
        table_name=kw.pop("table_name", name),
        attributes=list(attrs),
        **kw,
    )


def _tx(name: str, ctype: str, *attrs: AttributeIR, **kw: Any) -> ComponentIR:
    return ComponentIR(
        comp_id=f"c_{name}",
        name=name,
        comp_type=ctype,
        role="TRANSFORM",
        attributes=list(attrs),
        **kw,
    )


def _tgt(name: str, *attrs: AttributeIR, ikm: KnowledgeModuleIR = _IKM_TRUNC, **kw: Any) -> ComponentIR:
    return ComponentIR(
        comp_id=f"c_{name}",
        name=name,
        comp_type="DATASTORE",
        role="TARGET",
        model_name=kw.pop("model_name", "DW"),
        table_name=kw.pop("table_name", name),
        attributes=list(attrs),
        knowledge_modules=kw.pop("knowledge_modules", [ikm]),
        **kw,
    )


def _c(a: str, b: str, to_cp: str = "I") -> ConnectionIR:
    return ConnectionIR(from_comp=a, from_cp="O", to_comp=b, to_cp=to_cp)


def _mapping(
    comps: list[ComponentIR],
    conns: list[ConnectionIR],
    *,
    name: str = "MAP_TEST",
    **kw: Any,
) -> MappingIR:
    return MappingIR(
        source_file=f"{name.lower()}.xml",
        source_sha256="a" * 64,
        project_name="PRJ",
        folder_name="DW",
        mapping_name=name,
        source_technologies=["ORACLE"],
        components=comps,
        connections=conns,
        **kw,
    )


def _convert(
    m: MappingIR,
    *,
    dialect: str = "duckdb",
    overrides: OverridesConfig | None = None,
) -> ConversionResult:
    cfg = ProjectConfig(
        target_dialect=dialect,
        schema_freeze=True,
        overrides=overrides or OverridesConfig(),
    )
    prop = build_hierarchy_proposal(m, target_dialect=dialect, schema_freeze=True, overrides=cfg.overrides)
    return DeterministicOdiEngine().convert(m, prop, cfg)


def _render_models_yml(res: ConversionResult, folder: str = "dw") -> dict[str, Any]:
    return yaml.safe_load(render_template("models.yml.j2", models=res.shared["models"][folder]))


def _render_sources_yml(res: ConversionResult, schema: str = "raw") -> dict[str, Any]:
    return yaml.safe_load(render_template("sources.yml.j2", **res.shared["sources"][schema]))


def _col_map(entry: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {c["name"]: c for c in entry.get("columns") or []}


def test_extract_closed_expr_constraint_odi_case_and_decode() -> None:
    assert extract_closed_expr_constraint(
        "CASE WHEN SRC.AMT >= 1000 THEN 'VIP' WHEN SRC.AMT >= 100 THEN 'STD' ELSE 'LOW' END",
        source_dialect="oracle",
        target_dialect="duckdb",
    ) == ClosedExprConstraint(LiteralConstraint("string", ("LOW", "STD", "VIP")), False)

    assert extract_closed_expr_constraint(
        "CASE SRC.CODE WHEN 'A' THEN 'ACTIVE' WHEN 'I' THEN 'INACTIVE' END",
        source_dialect="oracle",
        target_dialect="duckdb",
    ) == ClosedExprConstraint(LiteralConstraint("string", ("ACTIVE", "INACTIVE")), True)

    assert extract_closed_expr_constraint(
        "DECODE(SRC.CODE, 'A', 'ACTIVE', 'I', 'INACTIVE', 'OTHER')",
        source_dialect="oracle",
        target_dialect="oracle",
    ) == ClosedExprConstraint(LiteralConstraint("string", ("ACTIVE", "INACTIVE", "OTHER")), False)

    assert extract_closed_expr_constraint(
        "DECODE(SRC.CODE, 'A', 1, 'B', 2, -1)",
        source_dialect="oracle",
        target_dialect="duckdb",
    ) == ClosedExprConstraint(LiteralConstraint("numeric", (-1, 1, 2)), False)

    assert extract_closed_expr_constraint(
        "DECODE(SRC.CODE, 'A', 'Y', '')",
        source_dialect="oracle",
        target_dialect="duckdb",
    ) == ClosedExprConstraint(LiteralConstraint("string", ("Y",)), True)


@pytest.mark.parametrize(
    "expr",
    [
        "CASE WHEN SRC.AMT > 0 THEN 'Y' ELSE SRC.OTHER END",
        "DECODE(SRC.CODE, 'A', 'ACTIVE', SRC.CODE)",
        "CASE WHEN SRC.AMT > 0 THEN 'Y' ELSE #PRJ.DEF_FLAG END",
        "CASE WHEN SRC.AMT > 0 THEN 'Y' ELSE 1 END",
        "CASE WHEN SRC.AMT > 0 THEN TRUE ELSE FALSE END",
        "CASE WHEN SRC.AMT > 0 THEN 1.5 ELSE 2.5 END",
        "CASE WHEN SRC.AMT > 0 THEN NULL ELSE NULL END",
        "CASE WHEN SRC.AMT > 0 THEN 'O''Brien' ELSE 'Smith' END",
        "UPPER(CASE WHEN SRC.AMT > 0 THEN 'Y' ELSE 'N' END)",
        "NVL(SRC.CODE, 'UNKNOWN')",
        "'CONST_ONLY'",
    ],
)
def test_extract_closed_expr_constraint_bails_out_on_non_closed(expr: str) -> None:
    assert (
        extract_closed_expr_constraint(expr, source_dialect="oracle", target_dialect="duckdb")
        is None
    )


def test_filter_and_dataset_lineage_through_expr_sorter_distinct_aggregate() -> None:
    src = _src(
        "SRC_ORD",
        _attr("ORD_ID", "NUMBER", 10, is_pk=True, nullable=False),
        _attr("STATUS", "VARCHAR2", 20),
        _attr("CHANNEL", "VARCHAR2", 20),
        _attr("TIER", "NUMBER", 5),
        _attr("AMT", "NUMBER", 12, scale=2),
    )
    src.owner_component = "DS_ORD"
    ds = _tx(
        "DS_ORD",
        "DATASET",
        properties={"FILTER_CONDITION": "Default.SRC_ORD.CHANNEL = 'WEB' OR Default.SRC_ORD.CHANNEL = 'APP'"},
    )
    fil = _tx(
        "FIL_ORD",
        "FILTER",
        properties={"FILTER_CONDITION": "SRC_ORD.STATUS IN ('OPEN', 'PENDING') AND SRC_ORD.TIER = 1"},
    )
    exp_comp = _tx(
        "EXP_ORD",
        "EXPRESSION",
        _attr("PASS_STATUS", "VARCHAR2", 20, expression="SRC_ORD.STATUS"),
        _attr("MUT_STATUS", "VARCHAR2", 20, expression="UPPER(SRC_ORD.STATUS)"),
        _attr("SEG", "VARCHAR2", 20, expression="DECODE(SRC_ORD.CHANNEL, 'WEB', 'W', 'APP', 'A', 'O')"),
    )
    srt = _tx("SRT_ORD", "SORTER")
    dst = _tx(
        "DST_ORD",
        "DISTINCT",
        _attr("ORD_ID", "NUMBER", 10, expression="SRC_ORD.ORD_ID"),
        _attr("STATUS", "VARCHAR2", 20, expression="EXP_ORD.PASS_STATUS"),
        _attr("MUT_STATUS", "VARCHAR2", 20, expression="EXP_ORD.MUT_STATUS"),
        _attr("CHANNEL", "VARCHAR2", 20, expression="SRC_ORD.CHANNEL"),
        _attr("TIER", "NUMBER", 5, expression="SRC_ORD.TIER"),
        _attr("SEG", "VARCHAR2", 20, expression="EXP_ORD.SEG"),
        _attr("AMT", "NUMBER", 12, scale=2, expression="SRC_ORD.AMT"),
    )
    agg = _tx(
        "AGG_ORD",
        "AGGREGATE",
        _attr("ORD_ID", "NUMBER", 10, expression="DST_ORD.ORD_ID", grp_func="YES"),
        _attr("STATUS", "VARCHAR2", 20, expression="DST_ORD.STATUS", grp_func="AUTO"),
        _attr("MUT_STATUS", "VARCHAR2", 20, expression="DST_ORD.MUT_STATUS", grp_func="AUTO"),
        _attr("CHANNEL", "VARCHAR2", 20, expression="DST_ORD.CHANNEL", grp_func="YES"),
        _attr("TIER", "NUMBER", 5, expression="DST_ORD.TIER", grp_func="AUTO"),
        _attr("SEG", "VARCHAR2", 20, expression="DST_ORD.SEG", grp_func="AUTO"),
        _attr(
            "SIZE_BAND",
            "VARCHAR2",
            10,
            expression="CASE WHEN SUM(DST_ORD.AMT) > 100 THEN 'HIGH' ELSE 'LOW' END",
        ),
    )
    tgt = _tgt(
        "FCT_ORD",
        _attr("ORD_ID", "NUMBER", 10, is_pk=True, nullable=False, expression="AGG_ORD.ORD_ID"),
        _attr("STATUS", "VARCHAR2", 20, expression="AGG_ORD.STATUS"),
        _attr("MUT_STATUS", "VARCHAR2", 20, expression="AGG_ORD.MUT_STATUS"),
        _attr("CHANNEL", "VARCHAR2", 20, expression="AGG_ORD.CHANNEL"),
        _attr("TIER", "NUMBER", 5, expression="AGG_ORD.TIER"),
        _attr("TIER_AS_STR", "VARCHAR2", 10, expression="AGG_ORD.TIER"),
        _attr("SEG", "VARCHAR2", 20, expression="AGG_ORD.SEG"),
        _attr("SIZE_BAND", "VARCHAR2", 10, expression="AGG_ORD.SIZE_BAND"),
        _attr(
            "OPT_FLAG",
            "VARCHAR2",
            5,
            expression="CASE WHEN AGG_ORD.TIER = 1 THEN 'Y' END",
        ),
    )
    m = _mapping(
        [src, ds, fil, exp_comp, srt, dst, agg, tgt],
        [
            _c("DS_ORD", "FIL_ORD"),
            _c("FIL_ORD", "EXP_ORD"),
            _c("EXP_ORD", "SRT_ORD"),
            _c("SRT_ORD", "DST_ORD"),
            _c("DST_ORD", "AGG_ORD"),
            _c("AGG_ORD", "FCT_ORD"),
        ],
    )
    av = extract_target_accepted_values(m, tgt, source_dialect="oracle", target_dialect="duckdb")
    assert av == {
        "STATUS": {"accepted_values": {"arguments": {"values": ["OPEN", "PENDING"]}}},
        "CHANNEL": {"accepted_values": {"arguments": {"values": ["APP", "WEB"]}}},
        "TIER": {"accepted_values": {"arguments": {"values": [1], "quote": False}}},
        "SEG": {"accepted_values": {"arguments": {"values": ["A", "O", "W"]}}},
        "SIZE_BAND": {"accepted_values": {"arguments": {"values": ["HIGH", "LOW"]}}},
        "OPT_FLAG": {"accepted_values": {"arguments": {"values": ["Y"]}}},
    }


def test_join_non_outer_nullable_preserved_and_outer_nullable_bailed_out() -> None:
    def _build_join(join_props: dict[str, str], join_cond: str) -> MappingIR:
        s_left = _src(
            "S_LEFT",
            _attr("ID", "NUMBER", 10),
            _attr("L_STAT", "VARCHAR2", 10),
        )
        s_right = _src(
            "S_RIGHT",
            _attr("ID", "NUMBER", 10),
            _attr("R_STAT", "VARCHAR2", 10),
        )
        f_left = _tx("F_L", "FILTER", properties={"FILTER_CONDITION": "S_LEFT.L_STAT IN ('A', 'B')"})
        f_right = _tx("F_R", "FILTER", properties={"FILTER_CONDITION": "S_RIGHT.R_STAT IN ('X', 'Y')"})
        jn = _tx("JN", "JOIN", properties={**join_props, "JOIN_CONDITION": join_cond})
        tgt = _tgt(
            "TGT",
            _attr("L_STAT", "VARCHAR2", 10, expression="S_LEFT.L_STAT"),
            _attr("R_STAT", "VARCHAR2", 10, expression="S_RIGHT.R_STAT"),
        )
        return _mapping(
            [s_left, s_right, f_left, f_right, jn, tgt],
            [
                _c("S_LEFT", "F_L"),
                _c("S_RIGHT", "F_R"),
                _c("F_L", "JN", "INPUT1"),
                _c("F_R", "JN", "INPUT2"),
                _c("JN", "TGT"),
            ],
        )

    m_inner = _build_join({"JOIN_TYPE": "INNER"}, "S_LEFT.ID = S_RIGHT.ID")
    t_inner = next(c for c in m_inner.components if c.name == "TGT")
    assert set(extract_target_accepted_values(m_inner, t_inner, target_dialect="duckdb")) == {
        "L_STAT",
        "R_STAT",
    }

    m_left = _build_join({"JOIN_TYPE": "LEFT_OUTER"}, "S_LEFT.ID = S_RIGHT.ID")
    t_left = next(c for c in m_left.components if c.name == "TGT")
    assert set(extract_target_accepted_values(m_left, t_left, target_dialect="duckdb")) == {"L_STAT"}

    m_right = _build_join({"JOIN_TYPE": "RIGHT_OUTER"}, "S_LEFT.ID = S_RIGHT.ID")
    t_right = next(c for c in m_right.components if c.name == "TGT")
    assert set(extract_target_accepted_values(m_right, t_right, target_dialect="duckdb")) == {"R_STAT"}

    m_full = _build_join({"JOIN_TYPE": "FULL_OUTER"}, "S_LEFT.ID = S_RIGHT.ID")
    t_full = next(c for c in m_full.components if c.name == "TGT")
    assert extract_target_accepted_values(m_full, t_full, target_dialect="duckdb") == {}

    # Oracle (+) mark on S_RIGHT turns an implicit INNER join into LEFT JOIN -> drop R_STAT!
    m_ora_left = _build_join({}, "S_LEFT.ID = S_RIGHT.ID(+)")
    t_ol = next(c for c in m_ora_left.components if c.name == "TGT")
    assert set(extract_target_accepted_values(m_ora_left, t_ol, target_dialect="duckdb")) == {
        "L_STAT"
    }


def test_set_union_combines_constrained_branches_and_bails_on_unconstrained() -> None:
    def _build_set(cond2: str, op: str = "UNION ALL") -> MappingIR:
        s1 = _src("S1", _attr("STATUS", "VARCHAR2", 10))
        s2 = _src("S2", _attr("STATUS", "VARCHAR2", 10))
        f1 = _tx("F1", "FILTER", properties={"FILTER_CONDITION": "S1.STATUS IN ('A', 'B')"})
        f2 = _tx("F2", "FILTER", properties={"FILTER_CONDITION": cond2})
        set_comp = _tx(
            "SET_U",
            "SET",
            _attr(
                "STATUS",
                "VARCHAR2",
                10,
                input_expressions={
                    "INPUT1": {"expression": "S1.STATUS"},
                    "INPUT2": {"expression": "S2.STATUS"},
                },
            ),
            properties={"SET_OPERATION_TYPE": op},
        )
        tgt = _tgt("TGT", _attr("STATUS", "VARCHAR2", 10, expression="SET_U.STATUS"))
        return _mapping(
            [s1, s2, f1, f2, set_comp, tgt],
            [
                _c("S1", "F1"),
                _c("S2", "F2"),
                _c("F1", "SET_U", "INPUT1"),
                _c("F2", "SET_U", "INPUT2"),
                _c("SET_U", "TGT"),
            ],
        )

    m_both = _build_set("S2.STATUS = 'C'")
    t_both = next(c for c in m_both.components if c.name == "TGT")
    assert extract_target_accepted_values(m_both, t_both, target_dialect="duckdb") == {
        "STATUS": {"accepted_values": {"arguments": {"values": ["A", "B", "C"]}}}
    }

    m_neg = _build_set("S2.STATUS <> 'Z'")
    t_neg = next(c for c in m_neg.components if c.name == "TGT")
    assert extract_target_accepted_values(m_neg, t_neg, target_dialect="duckdb") == {}

    m_inter = _build_set("S2.STATUS IN ('B', 'C')", op="INTERSECT")
    t_inter = next(c for c in m_inter.components if c.name == "TGT")
    assert extract_target_accepted_values(m_inter, t_inter, target_dialect="duckdb") == {
        "STATUS": {"accepted_values": {"arguments": {"values": ["B"]}}}
    }

    m_minus = _build_set("S2.STATUS <> 'Z'", op="MINUS")
    t_minus = next(c for c in m_minus.components if c.name == "TGT")
    assert extract_target_accepted_values(m_minus, t_minus, target_dialect="duckdb") == {
        "STATUS": {"accepted_values": {"arguments": {"values": ["A", "B"]}}}
    }


def test_bailouts_negative_predicates_contradiction_and_sql_overrides() -> None:
    s = _src("S", _attr("STATUS", "VARCHAR2", 10), _attr("AMT", "NUMBER", 10))
    f_neg = _tx(
        "F_NEG",
        "FILTER",
        properties={"FILTER_CONDITION": "S.STATUS NOT IN ('X', 'Y') AND S.STATUS <> 'Z'"},
    )
    t_neg = _tgt("T_NEG", _attr("STATUS", "VARCHAR2", 10, expression="S.STATUS"))
    m_neg = _mapping([s, f_neg, t_neg], [_c("S", "F_NEG"), _c("F_NEG", "T_NEG")])
    assert extract_target_accepted_values(m_neg, t_neg, target_dialect="duckdb") == {}

    f1 = _tx("F1", "FILTER", properties={"FILTER_CONDITION": "S.STATUS IN ('A', 'B')"})
    f2 = _tx("F2", "FILTER", properties={"FILTER_CONDITION": "S.STATUS = 'Z'"})
    t_contra = _tgt("T_C", _attr("STATUS", "VARCHAR2", 10, expression="S.STATUS"))
    m_contra = _mapping(
        [s, f1, f2, t_contra],
        [_c("S", "F1"), _c("F1", "F2"), _c("F2", "T_C")],
    )
    assert extract_target_accepted_values(m_contra, t_contra, target_dialect="duckdb") == {}

    # SQL override property on component and unmapped_column_overrides / deploy_props
    f_sql_ov = _tx(
        "F_OV",
        "FILTER",
        properties={"FILTER_CONDITION": "S.STATUS = 'A'", "CUSTOM_SQL": "SELECT * FROM S"},
    )
    t_ov = _tgt(
        "T_OV",
        _attr("STATUS", "VARCHAR2", 10, expression="S.STATUS"),
        _attr("EXTRA", "VARCHAR2", 10, expression=None),
    )
    m_ov = _mapping([s, f_sql_ov, t_ov], [_c("S", "F_OV"), _c("F_OV", "T_OV")])
    assert (
        extract_target_accepted_values(
            m_ov,
            t_ov,
            target_dialect="duckdb",
            overrides=OverridesConfig(
                unmapped_column_overrides={"T_OV": {"EXTRA": "CASE WHEN 1=1 THEN 'A' ELSE 'B' END"}}
            ),
        )
        == {}
    )

    t_cmd = _tgt("T_CMD", _attr("STATUS", "VARCHAR2", 10, expression="S.STATUS"))
    m_cmd = _mapping(
        [s, f1, t_cmd],
        [_c("S", "F1"), _c("F1", "T_CMD")],
        deploy_props={"POST_CMD": "UPDATE T_CMD SET STATUS = 'Z'"},
    )
    assert extract_target_accepted_values(m_cmd, t_cmd, target_dialect="duckdb") == {}


def test_snpcond_simple_in_emits_native_accepted_values_while_complex_stays_expression_is_true() -> None:
    ckm = KnowledgeModuleIR(
        km_type="CKM",
        name="CKM Oracle",
        options={
            "STATIC_CONTROL": "true",
            "FLOW_CONTROL": "false",
            "CHECK_CONDITION": "CHANNEL IN ('WEB', 'APP')",
        },
    )
    m = _mapping(
        [
            _src(
                "SRC_ORD",
                _attr("ORD_ID", "NUMBER", 10, is_pk=True, nullable=False),
                _attr("STATUS", "VARCHAR2", 20),
                _attr("CHANNEL", "VARCHAR2", 20),
                _attr("TIER", "NUMBER", 5),
                _attr("ORDER", "NUMBER", 5),
                _attr("AMT", "NUMBER", 12, scale=2),
                constraints=[
                    {"type": "CHECK", "name": "CK_SRC_STATUS", "expression": "SRC_ORD.STATUS IN ('OPEN', 'CLOSED')"},
                    {"type": "CHECK", "name": "CK_SRC_AMT", "expression": "AMT > 0"},
                ],
            ),
            _tgt(
                "FCT_ORD",
                _attr("ORD_ID", "NUMBER", 10, is_pk=True, nullable=False, expression="SRC_ORD.ORD_ID"),
                _attr("STATUS", "VARCHAR2", 20, expression="SRC_ORD.STATUS"),
                _attr("CHANNEL", "VARCHAR2", 20, expression="SRC_ORD.CHANNEL"),
                _attr("TIER", "NUMBER", 5, expression="SRC_ORD.TIER"),
                _attr("ORDER", "NUMBER", 5, expression='SRC_ORD."ORDER"'),
                _attr("AMT", "NUMBER", 12, scale=2, expression="SRC_ORD.AMT"),
                constraints=[
                    {"type": "CHECK", "name": "CK_STATUS_IN", "expression": "FCT_ORD.STATUS IN ('OPEN', 'CLOSED')"},
                    {"type": "CHECK", "name": "CK_TIER_IN", "expression": "TIER IN (1, 2, 3)"},
                    {"type": "CHECK", "name": "CK_RESERVED_IN", "expression": '"ORDER" IN (10, 20)'},
                    {"type": "CHECK", "name": "CK_NOT_IN", "expression": "STATUS NOT IN ('DELETED')"},
                    {"type": "CHECK", "name": "CK_COMPOUND", "expression": "STATUS IN ('OPEN', 'CLOSED') AND AMT > 0"},
                    {"type": "CHECK", "name": "CK_LOWER_IN", "expression": "LOWER(STATUS) IN ('open', 'closed')"},
                ],
                knowledge_modules=[_IKM_TRUNC, ckm],
            ),
        ],
        [_c("SRC_ORD", "FCT_ORD")],
    )
    res = _convert(m, dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]

    sources_doc = _render_sources_yml(res, "raw")
    src_tbl = sources_doc["sources"][0]["tables"][0]
    src_cols = _col_map(src_tbl)
    assert src_cols["STATUS"]["data_tests"] == [
        {"accepted_values": {"arguments": {"values": ["CLOSED", "OPEN"]}}}
    ]
    assert src_tbl["data_tests"] == [{"dbt_utils.expression_is_true": {"expression": "AMT > 0"}}]

    models_doc = _render_models_yml(res, "dw")
    mdl = models_doc["models"][0]
    cols = _col_map(mdl)
    assert cols["STATUS"]["data_tests"] == [
        {"accepted_values": {"arguments": {"values": ["CLOSED", "OPEN"]}}}
    ]
    assert cols["CHANNEL"]["data_tests"] == [
        {"accepted_values": {"arguments": {"values": ["APP", "WEB"]}}}
    ]
    assert cols["TIER"]["data_tests"] == [
        {"accepted_values": {"arguments": {"values": [1, 2, 3], "quote": False}}}
    ]
    assert cols["ORDER"]["data_tests"] == [
        {"accepted_values": {"arguments": {"values": [10, 20], "quote": False}}}
    ]
    assert cols["ORDER"]["quote"] is True

    table_exprs = [
        t["dbt_utils.expression_is_true"]["expression"]
        for t in mdl["data_tests"]
        if isinstance(t, dict) and "dbt_utils.expression_is_true" in t
    ]
    assert sorted(table_exprs) == [
        "LOWER(STATUS) IN ('open', 'closed')",
        "NOT STATUS IN ('DELETED')",
        "STATUS IN ('OPEN', 'CLOSED') AND AMT > 0",
    ]


@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
def test_e2e_odi_filter_decode_snpcond_and_incremental_warn_dbt_compile_and_build(
    dialect: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert find_dbt_executable() is not None, "dbt-core v1 executable required"

    def _make_mapping(name: str, target_name: str, ikm: KnowledgeModuleIR) -> MappingIR:
        src = _src(
            "SRC_ACCTS",
            _attr("ACCT_ID", "NUMBER", 10, is_pk=True, nullable=False),
            _attr("STATUS", "VARCHAR2", 20, nullable=False),
            _attr("AMT", "NUMBER", 10, nullable=False),
            table_name="ACCOUNTS",
        )
        src.owner_component = "DS_ACCTS"
        ds = _tx(
            "DS_ACCTS",
            "DATASET",
            properties={"FILTER_CONDITION": "SRC_ACCTS.STATUS IN ('ACTIVE', 'PENDING')"},
        )
        exp_c = _tx(
            "EXP_SEG",
            "EXPRESSION",
            _attr(
                "SEG_LABEL",
                "VARCHAR2",
                20,
                expression="CASE WHEN SRC_ACCTS.AMT >= 1000 THEN 'ENTERPRISE' ELSE 'STANDARD' END",
            ),
            _attr(
                "OPT_FLAG",
                "VARCHAR2",
                5,
                expression="DECODE(SRC_ACCTS.STATUS, 'ACTIVE', 'Y', 'PENDING', 'N')",
            ),
            _attr(
                "TIER_NO",
                "NUMBER",
                5,
                expression="DECODE(SRC_ACCTS.STATUS, 'ACTIVE', 1, 2)",
            ),
            _attr(
                "OPEN_NOTE",
                "VARCHAR2",
                20,
                expression="CASE WHEN SRC_ACCTS.AMT >= 1000 THEN 'TOP' ELSE SRC_ACCTS.STATUS END",
            ),
        )
        tgt = _tgt(
            target_name,
            _attr("ACCT_ID", "NUMBER", 10, is_pk=True, nullable=False, expression="SRC_ACCTS.ACCT_ID"),
            _attr("STATUS", "VARCHAR2", 20, nullable=False, expression="SRC_ACCTS.STATUS"),
            _attr("SEG_LABEL", "VARCHAR2", 20, nullable=False, expression="EXP_SEG.SEG_LABEL"),
            _attr("OPT_FLAG", "VARCHAR2", 5, nullable=True, expression="EXP_SEG.OPT_FLAG"),
            _attr("TIER_NO", "NUMBER", 5, nullable=False, expression="EXP_SEG.TIER_NO"),
            _attr("OPEN_NOTE", "VARCHAR2", 20, nullable=True, expression="EXP_SEG.OPEN_NOTE"),
            constraints=[
                {"type": "CHECK", "name": "CK_STATUS", "expression": "STATUS IN ('ACTIVE', 'PENDING', 'LEGACY')"},
            ],
            ikm=ikm,
        )
        return _mapping(
            [src, ds, exp_c, tgt],
            [_c("DS_ACCTS", "EXP_SEG"), _c("EXP_SEG", target_name)],
            name=name,
        )

    m_full = _make_mapping("MAP_FULL", "TGT_ACCTS_FULL", _IKM_TRUNC)
    m_inc = _make_mapping("MAP_INC", "TGT_ACCTS_INC", _IKM_INC)

    ir_dir = tmp_path / "ir"
    (ir_dir / "mappings").mkdir(parents=True)
    (ir_dir / "packages").mkdir(parents=True)
    prop_dir = tmp_path / "proposals"
    prop_dir.mkdir()
    for idx, m in enumerate((m_full, m_inc)):
        (ir_dir / "mappings" / f"m_{idx}.json").write_text(
            m.model_dump_json(indent=2), encoding="utf-8"
        )
        p = sign_proposal(build_hierarchy_proposal(m, target_dialect=dialect), mapping=m)
        (prop_dir / f"{m.mapping_name.lower()}.yml").write_text(p.to_yaml(), encoding="utf-8")
    (ir_dir / "manifest.json").write_text(
        CorpusManifest(run_id="r", files_parsed=2, mappings=["m_0.json", "m_1.json"]).model_dump_json(),
        encoding="utf-8",
    )

    dbt_dir = tmp_path / f"dbt_{dialect}"
    state_db = tmp_path / "state.db"
    rc_conv = main(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--dbt-dir",
            str(dbt_dir),
            "--target-dialect",
            dialect,
            "--packages-mode",
            "local",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    conv_out = json.loads(capsys.readouterr().out)
    assert rc_conv == 0, conv_out

    models_doc = yaml.safe_load(
        (dbt_dir / "models/marts/dw/_dw__models.yml").read_text(encoding="utf-8")
    )
    by_mod = {m["name"]: m for m in models_doc["models"]}

    full_cols = _col_map(by_mod["tgt_accts_full"])
    assert {"accepted_values": {"arguments": {"values": ["ACTIVE", "LEGACY", "PENDING"]}}} in full_cols["STATUS"]["data_tests"]
    assert {"accepted_values": {"arguments": {"values": ["ACTIVE", "PENDING"]}}} in full_cols["STATUS"]["data_tests"]
    assert full_cols["SEG_LABEL"]["data_tests"] == [
        "not_null",
        {"accepted_values": {"arguments": {"values": ["ENTERPRISE", "STANDARD"]}}},
    ]
    assert full_cols["OPT_FLAG"]["data_tests"] == [
        {"accepted_values": {"arguments": {"values": ["N", "Y"]}}}
    ]
    assert full_cols["TIER_NO"]["data_tests"] == [
        "not_null",
        {"accepted_values": {"arguments": {"values": [1, 2], "quote": False}}},
    ]
    assert "data_tests" not in full_cols["OPEN_NOTE"]

    inc_cols = _col_map(by_mod["tgt_accts_inc"])
    # Explicit SnpCond stays error severity; inferred FILTER/CASE/DECODE use config.severity=warn.
    assert {"accepted_values": {"arguments": {"values": ["ACTIVE", "LEGACY", "PENDING"]}}} in inc_cols["STATUS"]["data_tests"]
    assert {
        "accepted_values": {
            "arguments": {"values": ["ACTIVE", "PENDING"]},
            "config": {"severity": "warn"},
        }
    } in inc_cols["STATUS"]["data_tests"]
    assert inc_cols["SEG_LABEL"]["data_tests"] == [
        "not_null",
        {
            "accepted_values": {
                "arguments": {"values": ["ENTERPRISE", "STANDARD"]},
                "config": {"severity": "warn"},
            }
        },
    ]
    assert inc_cols["OPT_FLAG"]["data_tests"] == [
        {
            "accepted_values": {
                "arguments": {"values": ["N", "Y"]},
                "config": {"severity": "warn"},
            }
        }
    ]
    assert inc_cols["TIER_NO"]["data_tests"] == [
        "not_null",
        {
            "accepted_values": {
                "arguments": {"values": [1, 2], "quote": False},
                "config": {"severity": "warn"},
            }
        },
    ]
    assert "data_tests" not in inc_cols["OPEN_NOTE"]

    rc_val = main(
        [
            "validate",
            "--dbt-dir",
            str(dbt_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            dialect,
            "--offline-stubs",
            "--dbt-compile",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    val_out = json.loads(capsys.readouterr().out)
    assert rc_val == 0, val_out
    assert val_out["static_status"] == "PASS"
    assert val_out["schema_freeze_status"] == "PASS"
    assert val_out["dbt_parse_status"] == "PASS"
    assert val_out["dbt_compile_status"] == "PASS"

    srep = validate_dbt_project_static(
        dbt_dir, mappings=[m_full, m_inc], target_dialect=dialect, schema_freeze=True
    )
    assert srep.passed, [d.message for d in srep.diagnostics]

    if dialect != "duckdb":
        return

    db_file = tmp_path / "live.duckdb"
    prof_dir = tmp_path / "profiles"
    prof_dir.mkdir()
    (prof_dir / "profiles.yml").write_text(
        yaml.safe_dump(
            {
                "corporate_dwh": {
                    "target": "dev",
                    "outputs": {"dev": {"type": "duckdb", "path": str(db_file), "threads": 1}},
                }
            }
        ),
        encoding="utf-8",
    )
    con = duckdb.connect(str(db_file))
    con.execute("CREATE SCHEMA raw")
    con.execute(
        "CREATE TABLE raw.ACCOUNTS ("
        "ACCT_ID DECIMAL(10,0), STATUS VARCHAR, AMT DECIMAL(10,0))"
    )
    con.executemany(
        "INSERT INTO raw.ACCOUNTS VALUES (?, ?, ?)",
        [(1, "ACTIVE", 1500), (2, "PENDING", 250), (3, "CLOSED", 500)],
    )
    con.close()

    dbt_exe = find_dbt_executable()
    assert dbt_exe is not None

    def _run_dbt(*args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [dbt_exe, *args, "--project-dir", str(dbt_dir), "--profiles-dir", str(prof_dir)],
            capture_output=True,
            text=True,
            check=False,
            env=subprocess_env(),
        )

    init_build = _run_dbt("build")
    assert init_build.returncode == 0, f"{init_build.stdout}\n{init_build.stderr}"
    assert "MissingArgumentsPropertyInGenericTestDeprecation" not in init_build.stdout
    assert "PropertyMovedToConfigDeprecation" not in init_build.stdout

    # Insert historical row satisfying explicit SnpCond ('LEGACY') but outside inferred
    # mapping filter ('ACTIVE', 'PENDING') and outside closed CASE/DECODE domains:
    # incremental build must warn (exit 0), not fail.
    con = duckdb.connect(str(db_file))
    con.execute(
        "INSERT INTO main.tgt_accts_inc VALUES (99, 'LEGACY', 'OLD_SEG', 'Z', 9, 'OLD')"
    )
    con.close()
    inc_build = _run_dbt("build", "--select", "tgt_accts_inc")
    assert inc_build.returncode == 0, f"{inc_build.stdout}\n{inc_build.stderr}"
    assert "WARN" in inc_build.stdout

    # Violating inferred accepted_values on full-refresh table must FAIL (exit != 0).
    con = duckdb.connect(str(db_file))
    con.execute(
        "INSERT INTO main.tgt_accts_full VALUES (99, 'ACTIVE', 'BAD_SEG', 'Y', 1, 'OLD')"
    )
    con.close()
    full_test = _run_dbt("test", "--select", "tgt_accts_full")
    assert full_test.returncode != 0
    assert "accepted_values_tgt_accts_full_SEG_LABEL" in full_test.stdout
