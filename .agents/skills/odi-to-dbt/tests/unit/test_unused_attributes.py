"""A blocked EXPRESSION attribute blocks only the models that read it."""

from __future__ import annotations

from pathlib import Path

import pytest
from test_issue36_component_lowering import (
    _a,
    _all_sql,
    _c,
    _codes,
    _convert,
    _mapping,
    _run,
    _sql,
    _src,
    _tgt,
    _tx,
)

from odi2dbt.convert.engine import ConversionResult
from odi2dbt.convert.expr_translator import TODO_MARKER
from odi2dbt.models.diagnostics import ErrorSeverity
from odi2dbt.models.ir import ComponentIR, ConnectionIR

_DATA = {"S": ("id varchar, name varchar", [("1", "ann"), ("2", "bob")])}
_BAD = "PKG_X.UNKNOWN_FN(S.NAME, S.NO_SUCH_COLUMN)"


def _exp() -> ComponentIR:
    return _tx("EXP", "EXPRESSION", _a("OK", expression="UPPER(S.NAME)"), _a("BAD", expression=_BAD))


def _build(
    targets: dict[str, str],
    middle: list[ComponentIR] | None = None,
    dialect: str = "duckdb",
) -> ConversionResult:
    """S -> EXP -> middle... -> one target per item, whose V column reads the given expression."""
    comps = [_src("S", _a("ID"), _a("NAME")), _exp(), *(middle or [])]
    conns: list[ConnectionIR] = [_c(a.name, b.name) for a, b in zip(comps, comps[1:], strict=False)]
    last = comps[-1].name
    for name, expr in targets.items():
        comps.append(_tgt(name, _a("ID", expression="S.ID"), _a("V", expression=expr)))
        conns.append(_c(last, name))
    return _convert(_mapping(comps, conns), dialect=dialect)


def _errors(res: ConversionResult) -> list[str]:
    return [d.message for d in res.diagnostics if d.severity == ErrorSeverity.ERROR]


def _marts(res: ConversionResult) -> dict[str, str]:
    return {
        Path(f.relative_path).stem: f.content
        for f in res.files
        if f.file_kind == "sql_model" and "marts" in Path(f.relative_path).parts
    }


@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
def test_attribute_that_no_target_reads_does_not_block(dialect: str) -> None:
    res = _build({"T1": "EXP.OK"}, dialect=dialect)
    assert _errors(res) == []
    assert res.status == "CONVERTED"
    assert "ODI-GEN-016" in _codes(res)
    assert "not used by this model, so not converted: EXP.BAD" in _all_sql(res)
    assert "\x00" not in _all_sql(res)
    if dialect == "duckdb":
        (mart,) = _marts(res)
        assert _run(res, _DATA, mart) == [("1", "ANN"), ("2", "BOB")]


def test_attribute_that_the_target_reads_blocks() -> None:
    res = _build({"T1": "EXP.BAD"})
    assert res.status == "PARTIAL"
    assert _errors(res)
    assert "ODI-GEN-016" not in _codes(res)
    assert TODO_MARKER in _all_sql(res)
    assert "\x00" not in _all_sql(res)


def test_attribute_that_a_filter_reads_blocks() -> None:
    fil = _tx("FIL", "FILTER", properties={"FILTER_CONDITION": "EXP.BAD = 'x'"})
    res = _build({"T1": "EXP.OK"}, [fil])
    assert res.status == "PARTIAL"
    assert "ODI-GEN-016" not in _codes(res)


def test_attribute_before_a_blocked_component_keeps_its_blocker() -> None:
    res = _build({"T1": "PIV.OK"}, [_tx("PIV", "PIVOT", _a("OK"), _a("ID"))])
    assert res.status == "PARTIAL"
    assert "ODI-GEN-016" not in _codes(res)
    assert any("EXP.BAD" in d.component_name for d in res.diagnostics if d.component_name)


def test_distinct_over_every_column_keeps_the_blocker() -> None:
    res = _build({"T1": "EXP.OK"}, [_tx("DST", "DISTINCT")])
    assert res.status == "PARTIAL"
    assert "ODI-GEN-016" not in _codes(res)


def test_shared_attribute_that_one_of_two_targets_reads_blocks() -> None:
    res = _build({"T1": "EXP.OK", "T2": "EXP.BAD"})
    assert res.status == "PARTIAL"
    assert _errors(res)
    assert TODO_MARKER in _all_sql(res)


def test_shared_attribute_that_neither_target_reads_does_not_block() -> None:
    res = _build({"T1": "EXP.OK", "T2": "EXP.OK"})
    assert _errors(res) == []
    assert res.status == "CONVERTED"
    for mart in _marts(res):
        assert _run(res, _DATA, mart) == [("1", "ANN"), ("2", "BOB")]


def test_only_the_branch_that_reads_the_attribute_is_blocked() -> None:
    """Two separate expressions after one source: T1 does not depend on EXP2's blocked attribute."""
    exp2 = _tx("EXP2", "EXPRESSION", _a("BAD", expression=_BAD), _a("OK", expression="S.NAME"))
    comps = [
        _src("S", _a("ID"), _a("NAME")),
        _exp(),
        exp2,
        _tgt("T1", _a("ID", expression="S.ID"), _a("V", expression="EXP.OK")),
        _tgt("T2", _a("ID", expression="S.ID"), _a("V", expression="EXP2.BAD")),
    ]
    conns = [_c("S", "EXP"), _c("S", "EXP2"), _c("EXP", "T1"), _c("EXP2", "T2")]
    res = _convert(_mapping(comps, conns))
    marts = _marts(res)
    clean = [n for n, sql in marts.items() if TODO_MARKER not in sql]
    assert res.status == "PARTIAL"
    assert len(marts) == 2 and len(clean) == 1
    assert "exp__ok" in _sql(res, clean[0])
