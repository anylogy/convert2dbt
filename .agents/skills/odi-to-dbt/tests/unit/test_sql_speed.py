from __future__ import annotations

import random

import pytest
from sqlglot import exp

from odi2dbt.convert.dialects import target_write_dialect
from odi2dbt.convert.typeflow import (
    ValueInfo,
    ValueType,
    ViolationKind,
    _parse_one_cached,
    _sg_dialect,
    evaluate_sql,
)
from odi2dbt.validate.static_validator import _strip_sql_comments


def _ref_strip_sql_comments(sql: str) -> str:
    out: list[str] = []
    i = 0
    n = len(sql)
    while i < n:
        ch = sql[i]
        if ch == "'":
            j = i + 1
            while j < n:
                if sql[j] == "'":
                    if j + 1 < n and sql[j + 1] == "'":
                        j += 2
                        continue
                    break
                j += 1
            out.append(sql[i : j + 1])
            i = j + 1
        elif sql.startswith("--", i):
            j = sql.find("\n", i)
            i = n if j == -1 else j
        elif sql.startswith("/*", i):
            j = sql.find("*/", i + 2)
            out.append(" ")
            i = n if j == -1 else j + 2
        else:
            out.append(ch)
            i += 1
    return "".join(out)


_EDGE_CASES = (
    "",
    "'",
    "''",
    "'''",
    "''''",
    "'' ''",
    "'abc",
    "'abc''",
    "'a''b'",
    "'a'''",
    "'a''''",
    "'a\nb'",
    "'-- not a comment /* or block */'",
    "--",
    "-- comment",
    "-- comment\nSELECT 1",
    "-- 'quote\nnext",
    "/*",
    "/*/",
    "/*/*",
    "/*/*/",
    "/* unterminated",
    "/* a */ b /* c */",
    "/* 'quote' */ a",
    "a - b / c * d; \"x\"",
)


def test_strip_sql_comments_matches_reference() -> None:
    rng = random.Random(20261221)
    alphabet = ("'", '"', "-", "/", "*", "\n", "a", " ", ";")
    samples = [*_EDGE_CASES]
    for _ in range(3000):
        samples.append("".join(rng.choices(alphabet, k=rng.randint(0, 40))))
    for text in samples:
        assert _strip_sql_comments(text) == _ref_strip_sql_comments(text), f"mismatch: {text!r}"


def test_evaluate_sql_cache_does_not_leak_col_types() -> None:
    sql = "a + 1"
    num_types = {(None, "a"): ValueInfo(ValueType.NUMERIC)}
    txt_types = {(None, "a"): ValueInfo(ValueType.TEXT)}
    first = evaluate_sql(sql, dialect="postgres", col_types=num_types)
    second = evaluate_sql(sql, dialect="postgres", col_types=num_types)
    assert first == second == (ValueInfo(ValueType.NUMERIC), None)

    info, violation = evaluate_sql(sql, dialect="postgres", col_types=txt_types)
    assert info == ValueInfo(ValueType.NUMERIC)
    assert violation is not None
    assert violation.kind == ViolationKind.TEXT_IN_NUMERIC_OP


def test_evaluate_sql_valid_anonymous_never_calls_sql(monkeypatch: pytest.MonkeyPatch) -> None:
    tree = _parse_one_cached("CUSTOM_FN(a, 1)", target_write_dialect(_sg_dialect("postgres")))
    assert isinstance(tree, exp.Anonymous)

    def _fail(*_args: object, **_kwargs: object) -> str:
        raise AssertionError("Expression.sql must not be called without a violation")

    monkeypatch.setattr(exp.Expression, "sql", _fail)
    num_types = {(None, "a"): ValueInfo(ValueType.NUMERIC)}
    for sql in ("CUSTOM_FN(a, 1)", "a = 1", "a BETWEEN 1 AND 2"):
        _info, violation = evaluate_sql(sql, dialect="postgres", col_types=num_types)
        assert violation is None
