from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from odi2dbt.convert.deterministic import DeterministicOdiEngine
from odi2dbt.convert.engine import ConversionResult
from odi2dbt.ingest.normalizer import normalize_document
from odi2dbt.ingest.property_accounting import (
    ACCOUNTED_COMPONENT_TYPES,
    PROPERTY_RULES,
    unaccounted_properties,
)
from odi2dbt.ingest.xml_loader import load_odi_xml
from odi2dbt.models.config import OverridesConfig, ProjectConfig
from odi2dbt.models.ir import (
    AttributeIR,
    ComponentIR,
    ConnectionIR,
    KnowledgeModuleIR,
    MappingIR,
)
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal

_FIXTURES = Path(__file__).resolve().parents[5] / "tests" / "fixtures" / "odi"


def _a(name: str, **kw: Any) -> AttributeIR:
    return AttributeIR(attr_id=f"id_{name}", name=name, datatype="VARCHAR2", length=20, **kw)


def _filter_mapping(filter_props: dict[str, str]) -> MappingIR:
    return MappingIR(
        source_file="issue79.xml",
        source_sha256="c" * 64,
        folder_name="FLD",
        mapping_name="MAP_ACC",
        source_technologies=["oracle"],
        components=[
            ComponentIR(
                comp_id="EMP",
                name="EMP",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="SRCM",
                table_name="EMP",
                attributes=[_a("EMP_ID"), _a("DEPT")],
            ),
            ComponentIR(
                comp_id="FIL",
                name="FIL",
                comp_type="FILTER",
                role="TRANSFORM",
                properties=filter_props,
            ),
            ComponentIR(
                comp_id="T_EMP",
                name="T_EMP",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="TGTM",
                table_name="T_EMP",
                knowledge_modules=[
                    KnowledgeModuleIR(
                        km_type="IKM",
                        name="IKM Oracle Insert",
                        options={"TRUNCATE_TARGET_TABLE": "true"},
                    )
                ],
                attributes=[
                    _a("EMP_ID", expression="EMP.EMP_ID"),
                    _a("DEPT", expression="EMP.DEPT"),
                ],
            ),
        ],
        connections=[
            ConnectionIR(from_comp="EMP", from_cp="OUTPUT1", to_comp="FIL", to_cp="INPUT1"),
            ConnectionIR(from_comp="FIL", from_cp="OUTPUT1", to_comp="T_EMP", to_cp="INPUT1"),
        ],
    )


def _convert(m: MappingIR) -> ConversionResult:
    ov = OverridesConfig()
    prop = build_hierarchy_proposal(m, target_dialect="duckdb", overrides=ov)
    return DeterministicOdiEngine().convert(
        m, prop, ProjectConfig(target_dialect="duckdb", overrides=ov)
    )


def _accounting_errors(res: ConversionResult) -> list[str]:
    return [
        d.message
        for d in res.diagnostics
        if d.code == "ODI-GEN-007" and "not known to the converter" in d.message
        or d.code == "ODI-GEN-007" and "is not reproduced when" in d.message
    ]


def test_unknown_component_property_blocks_the_mapping() -> None:
    clean = _convert(_filter_mapping({"FILTER_CONDITION": "EMP.DEPT = 'X'"}))
    assert clean.status == "CONVERTED", [d.message for d in clean.diagnostics]
    assert _accounting_errors(clean) == []

    res = _convert(
        _filter_mapping({"FILTER_CONDITION": "EMP.DEPT = 'X'", "FILTER_NULL_AS_TRUE": "true"})
    )
    assert res.status == "PARTIAL"
    errors = _accounting_errors(res)
    assert len(errors) == 1 and "FILTER_NULL_AS_TRUE" in errors[0], errors
    assert "TODO(odi2dbt)" in "\n".join(f.content for f in res.files)


def test_safe_property_does_not_block() -> None:
    res = _convert(
        _filter_mapping({"FILTER_CONDITION": "EMP.DEPT = 'X'", "EXECUTE_ON_HINT": "TARGET"})
    )
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]


@pytest.mark.parametrize(
    ("ctype", "props", "cps", "expected"),
    [
        ("FILTER", {"FILTER_CONDITION": "a = 1"}, None, []),
        ("FILTER", {"FILTER_CONDITION": "a = 1", "Some Option": ""}, None, []),
        ("FILTER", {"Some Option": "x"}, None, ["SOME_OPTION"]),
        ("EXPRESSION", {"EXECUTE_ON_HINT": "SOURCE"}, None, []),
        ("JOIN", {"JOIN_CONDITION": "a = b", "JOIN_ORDER": "10"}, None, []),
        ("JOIN", {"JOIN_CONDITION": "a = b", "JOIN_SOURCE_ORDER": "A,B"}, None, []),
        (
            "JOIN",
            {"JOIN_CONDITION": "a = b", "JOIN_SOURCE_ORDER": "A,B", "LEFT_OUTER_JOIN": "true"},
            None,
            ["JOIN_SOURCE_ORDER"],
        ),
        (
            "JOIN",
            {"JOIN_CONDITION": "a = b", "JOIN_SOURCE_ORDER": "A,B", "JOIN_TYPE": "FULL_OUTER"},
            None,
            ["JOIN_SOURCE_ORDER"],
        ),
        ("JOIN", {"JOIN_CONDITION": "a = b", "USE_ORDERED_JOIN": "true"}, None, ["USE_ORDERED_JOIN"]),
        ("JOIN", {"JOIN_CONDITION": "a = b"}, {"INPUT2": {"JOIN_INPUT_ROLE": "RIGHT"}}, []),
        ("JOIN", {"JOIN_CONDITION": "a = b"}, {"INPUT2": {"PRIORITY": "1"}}, ["PRIORITY"]),
        ("LOOKUP", {"LOOKUP_CONDITION": "a = b", "LOOKUP_TYPE": "SQL_EXPR"}, None, ["LOOKUP_TYPE"]),
        ("AGGREGATE", {"MANUAL GROUP BY CLAUSE": ""}, None, []),
        ("DATASTORE", {"ANYTHING": "x"}, None, []),
        ("DIMENSION", {"ENABLE_SOURCE_DEDUPLICATE": "true"}, None, []),
    ],
)
def test_property_rules(
    ctype: str,
    props: dict[str, str],
    cps: dict[str, dict[str, str]] | None,
    expected: list[str],
) -> None:
    problems = unaccounted_properties(ctype, props, None, cps)
    assert len(problems) == len(expected), problems
    for name, problem in zip(expected, problems, strict=True):
        assert name in problem


def test_expression_valued_property_is_accounted() -> None:
    problems = unaccounted_properties(
        "FILTER", {}, {"FILTER_EXTRA": {"text": "a = 1", "parsed": None, "refs": {}}}
    )
    assert len(problems) == 1 and "FILTER_EXTRA" in problems[0]


@pytest.mark.parametrize(
    "key", ["MANUAL GROUP BY CLAUSE", "IS_MANUAL_GROUP_BY", "USE_MANUAL_GROUP_BY", "GROUP_BY"]
)
def test_manual_group_by_variants_are_left_to_the_converter(key: str) -> None:
    assert unaccounted_properties("AGGREGATE", {key: "true"}) == []


def test_lookup_nth_index_names_match_the_converter() -> None:
    from odi2dbt.convert.deterministic import _NTH_INDEX_PROPS

    assert set(_NTH_INDEX_PROPS) <= set(PROPERTY_RULES["LOOKUP"])


def test_every_rule_has_a_reason() -> None:
    assert {"FILTER", "JOIN", "LOOKUP", "AGGREGATE", "SET"} <= ACCOUNTED_COMPONENT_TYPES
    for rules in PROPERTY_RULES.values():
        for rule in rules.values():
            assert rule.reason.strip()


def test_real_fixture_inner_join_order_properties_do_not_block_and_unknown_does() -> None:
    xml = _FIXTURES / "odi_single_mapping_join.xml"
    maps, _reusable, _pkg, _diags, accepted = normalize_document(load_odi_xml(xml))
    assert accepted
    joined = [
        m
        for m in maps
        if any(
            c.comp_type.upper() == "JOIN" and "JOIN_SOURCE_ORDER" in c.properties
            for c in m.components
        )
    ]
    assert joined, "fixture lost its JOIN_ORDER / JOIN_SOURCE_ORDER join"
    m = joined[0]
    assert _accounting_errors(_convert(m)) == []

    join = next(c for c in m.components if c.comp_type.upper() == "JOIN")
    join.properties["ENABLE_SOURCE_DEDUPLICATE"] = "true"
    res = _convert(m)
    assert res.status == "PARTIAL"
    errors = _accounting_errors(res)
    assert len(errors) == 1 and "ENABLE_SOURCE_DEDUPLICATE" in errors[0], errors
