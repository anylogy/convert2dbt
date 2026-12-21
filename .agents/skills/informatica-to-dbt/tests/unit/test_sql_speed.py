from __future__ import annotations

import random

import pytest
from sqlglot import exp

from inf2dbt.convert.typeflow import (
    ValueInfo,
    ValueType,
    ViolationKind,
    _parse_dialect,
    _parse_one_cached,
    evaluate_sql,
)
from inf2dbt.validate.static_validator import _strip_sql_comments_and_strings


def _ref_strip_sql_comments_and_strings(sql: str, *, keep_strings: bool = False) -> str:
    out: list[str] = []
    i = 0
    n = len(sql)
    in_single = False
    while i < n:
        ch = sql[i]
        if in_single:
            if keep_strings:
                out.append(ch)
            if ch == "'":
                if i + 1 < n and sql[i + 1] == "'":
                    if keep_strings:
                        out.append("'")
                    i += 2
                    continue
                in_single = False
                if not keep_strings:
                    out.append("'")
            i += 1
            continue
        if ch == "'":
            in_single = True
            out.append("'")
            i += 1
        elif ch == "-" and i + 1 < n and sql[i + 1] == "-":
            while i < n and sql[i] != "\n":
                i += 1
        elif ch == "/" and i + 1 < n and sql[i + 1] == "*":
            i += 2
            while i + 1 < n and not (sql[i] == "*" and sql[i + 1] == "/"):
                i += 1
            i += 2
        else:
            out.append(ch)
            i += 1
    return "".join(out)


_EDGE_CASES = (
    "", "'", "''", "'''", "''''", "'' ''", "'abc", "'abc''", "'a''b'", "'a'''", "'a''''",
    "'a\nb'", "'-- not a comment /* or block */'", "--", "-- comment", "-- comment\nSELECT 1",
    "-- 'quote\nnext", "/*", "/*/", "/*/*", "/*/*/", "/* unterminated", "/* a */ b /* c */",
    "/* 'quote' */ a", 'a - b / c * d; "x"',
)


@pytest.mark.parametrize("keep_strings", [False, True])
def test_strip_comments_and_strings_matches_reference(keep_strings: bool) -> None:
    rng = random.Random(20261221)
    alphabet = ("'", '"', "-", "/", "*", "\n", "a", " ", ";")
    samples = [*_EDGE_CASES]
    for _ in range(3000):
        samples.append("".join(rng.choices(alphabet, k=rng.randint(0, 40))))
    for text in samples:
        got = _strip_sql_comments_and_strings(text, keep_strings=keep_strings)
        want = _ref_strip_sql_comments_and_strings(text, keep_strings=keep_strings)
        assert got == want, f"mismatch for keep_strings={keep_strings}: {text!r}"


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
    tree = _parse_one_cached("CUSTOM_FN(a, 1)", _parse_dialect("postgres"))
    assert isinstance(tree, exp.Anonymous)

    def _fail(*_args: object, **_kwargs: object) -> str:
        raise AssertionError("Expression.sql must not be called without a violation")

    monkeypatch.setattr(exp.Expression, "sql", _fail)
    num_types = {(None, "a"): ValueInfo(ValueType.NUMERIC)}
    for sql in ("CUSTOM_FN(a, 1)", "a = 1", "a BETWEEN 1 AND 2"):
        _info, violation = evaluate_sql(sql, dialect="postgres", col_types=num_types)
        assert violation is None
