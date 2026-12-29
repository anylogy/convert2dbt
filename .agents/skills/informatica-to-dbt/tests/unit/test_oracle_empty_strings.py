"""Oracle stores '' as NULL; conditions must still tell them apart like PowerCenter does."""

from __future__ import annotations

import pytest
from test_row_order import SRC_PORTS, _convert, _expr, _mapping, _out

from inf2dbt.convert.expr_translator import translate_expression
from inf2dbt.convert.typeflow import ValueInfo, ValueType
from inf2dbt.models.ir import ConnectorIR, MappingIR, NodeIR, PortIR

TYPES = {"S": "string", "V": "string", "A": "decimal"}
BLANK = "(NOT S IS NULL AND (LTRIM(RTRIM(S))) IS NULL)"


def _ora(expr: str, *, upstream: bool = False, **kw: bool) -> str:
    types: dict[object, object] = dict(TYPES)
    if upstream:
        types["S"] = ValueInfo(ValueType.TEXT, may_be_empty=True)
    res = translate_expression(expr, target_dialect="oracle", col_types=types, **kw)
    return res.diagnostics[0].message if res.diagnostics else res.sql


@pytest.mark.parametrize(
    ("expr", "want"),
    [
        ("IIF(LENGTH(LTRIM(RTRIM(S))) = 0, 1, 0)", f"CASE WHEN {BLANK} THEN 1 ELSE 0 END"),
        ("IIF(LTRIM(RTRIM(S)) = '', 1, 0)", f"CASE WHEN {BLANK} THEN 1 ELSE 0 END"),
        ("IIF('' = LTRIM(RTRIM(S)), 1, 0)", f"CASE WHEN {BLANK} THEN 1 ELSE 0 END"),
        ("IIF(LTRIM(S) != '', 1, 0)", "CASE WHEN LENGTH(LTRIM(S)) <> 0 THEN 1 ELSE 0 END"),
        ("IIF(ISNULL(LTRIM(S)), 1, 0)", "CASE WHEN (S IS NULL) THEN 1 ELSE 0 END"),
        (
            "IIF(ISNULL(S) OR LTRIM(S) = '', 1, 0)",
            "CASE WHEN (S IS NULL) OR (LTRIM(S) IS NULL) THEN 1 ELSE 0 END",
        ),
        # Nothing to change: a source column never holds ''.
        ("IIF(S = 'a', 1, 0)", "CASE WHEN S = 'a' THEN 1 ELSE 0 END"),
        ("LTRIM(RTRIM(S))", "LTRIM(RTRIM(S))"),
        ("IIF(LTRIM(S) = 'a', 1, 0)", "CASE WHEN LTRIM(S) = 'a' THEN 1 ELSE 0 END"),
    ],
)
def test_tests_for_an_empty_string(expr: str, want: str) -> None:
    assert _ora(expr) == want


@pytest.mark.parametrize(
    ("expr", "part"),
    [
        ("IIF(LTRIM(S) != 'a', 1, 0)", "COALESCE(LTRIM(S), CHR(0))"),
        ("LENGTH(LTRIM(S))", "COALESCE(LENGTH(LTRIM(S)), 0)"),
        ("LPAD(LTRIM(S), 6, '0')", "RPAD('0', 6, '0')"),
        ("TO_INTEGER(LTRIM(S))", ", 0)"),
        ("COUNT(LTRIM(S))", "CHR(0)"),
        ("MIN(LTRIM(S))", "NULLIF(MIN("),
        ("NVL(LTRIM(S), 'z')", "CASE WHEN NOT S IS NULL THEN LTRIM(S) ELSE 'z' END"),
    ],
)
def test_other_functions_see_the_empty_string(expr: str, part: str) -> None:
    assert part in _ora(expr)


@pytest.mark.parametrize(
    "expr",
    [
        "IIF(S = '', 1, 0)",
        "IIF(ISNULL(S), 1, 0)",
        "IIF(LENGTH(S) = 0, 1, 0)",
        "NVL(S, 'x')",
        "TO_INTEGER(S)",
    ],
)
def test_a_computed_column_that_lost_the_difference_blocks(expr: str) -> None:
    assert "computed by an earlier transformation" in _ora(expr, upstream=True)


@pytest.mark.parametrize(
    ("expr", "want"),
    [
        ("S != ''", "LENGTH(S) <> 0"),
        ("NOT ISNULL(S) AND S != ''", "NOT (S IS NULL)"),
        ("ISNULL(S) OR LENGTH(S) = 0", "(S IS NULL)"),
    ],
)
def test_conditions_that_treat_null_and_empty_alike_convert(expr: str, want: str) -> None:
    assert _ora(expr, upstream=True, is_condition=True) == want


def test_pattern_that_matches_an_empty_string_blocks() -> None:
    assert "can match an empty string" in _ora("IIF(REG_MATCH(LTRIM(S), '[a-z]*'), 1, 0)")


def test_duckdb_is_unchanged() -> None:
    sql = translate_expression("IIF(LTRIM(S) = '', 1, 0)", target_dialect="duckdb").sql
    assert "LTRIM(S) = ''" in sql


@pytest.mark.parametrize(
    ("expr", "want"),
    [
        ("ISNULL(S)", "(CASE WHEN S IS NULL THEN 1 ELSE 0 END)"),
        ("A > 1", "CASE WHEN A > 1 THEN 1 WHEN NOT (A > 1) THEN 0 END"),
        ("IIF(A, 1, 0)", "CASE WHEN A <> 0 THEN 1 ELSE 0 END"),
        ("TRUE", "1"),
    ],
)
def test_oracle_19c_gets_no_boolean_value(expr: str, want: str) -> None:
    assert _ora(expr) == want


def _two_steps(second: str) -> MappingIR:
    """An Expression trims V, and a second one tests the result."""
    m = _expr(_out("CLEAN", "LTRIM(RTRIM(V))", "string"))
    port = PortIR(name="CLEAN", datatype="string", port_type="INPUT", precision=20)
    ident = next(p for p in SRC_PORTS if p.name == "ID")
    after = NodeIR(
        instance_name="u",
        node_type="Expression",
        transformation_name="u",
        ports=[ident, port, _out("R", second)],
    )
    result = _mapping("Expression", [*SRC_PORTS, _out("R", second)], ["ID", "R"])
    links = [c for c in m.connectors if c.to_instance != "TGT"]
    links += [
        ConnectorIR(from_instance=a, from_field=f, to_instance=b, to_field=f)
        for a, b, fields in (("t", "u", ("ID", "CLEAN")), ("u", "TGT", ("ID", "R")))
        for f in fields
    ]
    return m.model_copy(
        update={"nodes": [*m.nodes[:-1], after, result.nodes[-1]], "connectors": links}
    )


def test_the_flag_follows_a_port_to_the_next_transformation() -> None:
    res, _ = _convert(_two_steps("IIF(CLEAN = '', 1, 0)"), None, "oracle")
    assert res.status != "CONVERTED"
    assert any("Oracle stores both as NULL" in d.message for d in res.diagnostics)
    res, _ = _convert(_two_steps("IIF(ISNULL(CLEAN) OR CLEAN = '', 1, 0)"), None, "oracle")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    res, _ = _convert(_two_steps("IIF(CLEAN = '', 1, 0)"), None, "duckdb")
    assert res.status == "CONVERTED"
