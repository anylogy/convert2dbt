from __future__ import annotations

import duckdb
import pytest

from odi2dbt.convert.expr_translator import TODO_MARKER, translate_odi_expression


@pytest.mark.parametrize("target", ["duckdb", "postgres"])
@pytest.mark.parametrize(
    ("expr", "what"),
    [
        ("'x' || SYSDATE", "date operand"),
        ("CONCAT(TO_DATE(A.S, 'YYYYMMDD'), 'x')", "date operand"),
        ("A.N * 2 || 'kg'", "number operand"),
        ("'v' || 0.5", "number operand"),
        ("'v' || TO_NUMBER(A.S)", "number operand"),
        ("CONCAT(A.N / 3, 'x')", "number operand"),
    ],
)
def test_nls_dependent_concat_operand_blocks(target: str, expr: str, what: str) -> None:
    res = translate_odi_expression(expr, source_dialect="oracle", target_dialect=target)
    assert res.blocked
    assert [d.code for d in res.diagnostics] == ["ODI-PRS-002"]
    assert what in res.diagnostics[0].message
    assert TODO_MARKER in res.sql


@pytest.mark.parametrize(
    ("expr", "expected"),
    [
        ("'n=' || LENGTH('abc')", "n=3"),
        ("'v' || 5", "v5"),
        ("'a' || 'b'", "ab"),
    ],
)
def test_integer_and_text_concat_operands_convert_on_duckdb(expr: str, expected: str) -> None:
    res = translate_odi_expression(expr, source_dialect="oracle", target_dialect="duckdb")
    assert not res.blocked and res.diagnostics == []
    assert duckdb.sql(f"SELECT {res.sql}").fetchall()[0][0] == expected


def test_oracle_target_keeps_native_concat() -> None:
    res = translate_odi_expression(
        "'x' || SYSDATE || (A.N * 2)", source_dialect="oracle", target_dialect="oracle"
    )
    assert not res.blocked
    assert res.sql == "'x' || SYSDATE || (A.N * 2)"


def _text_target_mapping(expr: str, src_type: tuple[str, int | None, int | None]):
    from test_typeflow import _a, _c, _mapping, _src, _tgt

    from odi2dbt.models.ir import AttributeIR

    dtype, length, scale = src_type
    src = _src("SRC", _a("V", dtype, length))
    src.attributes[0] = AttributeIR(
        **{**src.attributes[0].model_dump(), "length": length, "scale": scale}
    )
    return _mapping([src, _tgt("T", _a("TXT", "VARCHAR2", 40, expression=expr))], [_c("SRC", "T")])


@pytest.mark.parametrize(
    ("expr", "src_type"),
    [
        ("SRC.V", ("NUMBER", 10, 2)),
        ("NVL(SRC.V, 0)", ("NUMBER", 12, 4)),
        ("SRC.V", ("BINARY_DOUBLE", None, None)),
        ("SRC.V", ("DATE", None, None)),
        ("SRC.V + 1", ("DATE", None, None)),
    ],
)
def test_nls_dependent_value_into_text_target_blocks_off_oracle(
    expr: str, src_type: tuple[str, int | None, int | None]
) -> None:
    from test_typeflow import _convert, _mart_sql

    res = _convert(_text_target_mapping(expr, src_type), dialect="duckdb")
    assert res.status == "PARTIAL"
    assert any(
        d.code == "ODI-GEN-007" and "convert it to text implicitly" in d.message
        for d in res.diagnostics
    ), [d.message for d in res.diagnostics]
    assert "ODI-GEN-007 number or date into string TXT" in _mart_sql(res)

    on_oracle = _convert(_text_target_mapping(expr, src_type), dialect="oracle")
    assert on_oracle.status == "CONVERTED", [d.message for d in on_oracle.diagnostics]


@pytest.mark.parametrize(
    "src_type",
    [("NUMBER", 10, None), ("NUMBER", 10, 0), ("INTEGER", None, None), ("NUMBER", None, None)],
)
def test_integer_into_text_target_converts_off_oracle(
    src_type: tuple[str, int | None, int | None],
) -> None:
    from test_typeflow import _convert

    res = _convert(_text_target_mapping("SRC.V", src_type), dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
