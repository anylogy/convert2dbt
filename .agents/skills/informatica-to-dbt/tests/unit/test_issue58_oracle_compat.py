from __future__ import annotations

import sys
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest
import yaml

from inf2dbt.convert.dbt_emitter import render_template
from inf2dbt.convert.expr_translator import translate_expression

_INTEGRATION_DIR = str(Path(__file__).resolve().parents[1] / "integration")
if _INTEGRATION_DIR not in sys.path:
    sys.path.insert(0, _INTEGRATION_DIR)

import oracle_harness  # noqa: E402


@pytest.mark.parametrize(
    ("expr", "expected_oracle"),
    [
        ("o_valid_record_flag = TRUE", "o_valid_record_flag = 1"),
        ("v_flag = FALSE", "v_flag = 0"),
        ("TRUE", "1 = 1"),
        ("FALSE", "1 = 0"),
        ("(TRUE)", "(1 = 1)"),
        ("((TRUE))", "((1 = 1))"),
        ("(FALSE)", "(1 = 0)"),
        ("a = 1 AND TRUE", "a = 1 AND 1 = 1"),
        ("a = 1 OR FALSE", "a = 1 OR 1 = 0"),
        ("NOT TRUE", "NOT (1 = 1)"),
        ("NOT FALSE", "NOT (1 = 0)"),
        ("IIF(TRUE, 'a', 'b')", "CASE WHEN 1 = 1 THEN 'a' ELSE 'b' END"),
        (
            "IIF(ABS(x) > 999.99, TRUE, FALSE) = TRUE",
            "CASE WHEN ABS(x) > 999.99 THEN 1 ELSE 0 END = 1",
        ),
        (
            "DECODE(TRUE, a > 1, 'X', 'Y')",
            "CASE WHEN a > 1 THEN 'X' ELSE 'Y' END",
        ),
    ],
)
def test_oracle_exadata_19c_emits_no_sql_boolean_literals(
    expr: str,
    expected_oracle: str,
) -> None:
    is_condition = not expected_oracle.endswith("END")
    res = translate_expression(expr, target_dialect="oracle", is_condition=is_condition)
    assert res.diagnostics == []
    assert res.sql == expected_oracle
    assert "TRUE" not in res.sql.upper()
    assert "FALSE" not in res.sql.upper()


def test_duckdb_boolean_literals_remain_unchanged() -> None:
    res = translate_expression("o_valid_record_flag = TRUE", target_dialect="duckdb")
    assert res.diagnostics == []
    assert res.sql == "o_valid_record_flag = TRUE"


def test_dbt_project_template_disables_audit_helper_ext_models() -> None:
    rendered = render_template(
        "dbt_project.yml.j2",
        project_name="enterprise_dwh",
        profile_name="corporate_dwh",
        dbt_vars={},
    )
    doc = yaml.safe_load(rendered)
    assert doc["models"]["audit_helper_ext"]["+enabled"] is False
    assert doc["models"]["enterprise_dwh"]["marts"]["+materialized"] == "table"


def test_oracle_harness_skips_when_unconfigured(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in (
        "REQUIRE_ORACLE_PARITY",
        "ORACLE_DSN",
        "ORACLE_HOST",
        "ORACLE_PASSWORD",
        "ORACLE_PWD",
    ):
        monkeypatch.delenv(key, raising=False)
    with pytest.raises(pytest.skip.Exception, match="Oracle Free parity skipped"):
        oracle_harness.resolve_oracle_config(lambda: "/bin/dbt")


def test_oracle_harness_fails_closed_when_required_without_dsn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("REQUIRE_ORACLE_PARITY", "1")
    for key in ("ORACLE_DSN", "ORACLE_HOST", "ORACLE_PASSWORD", "ORACLE_PWD"):
        monkeypatch.delenv(key, raising=False)
    with pytest.raises(pytest.fail.Exception, match="ORACLE_DSN"):
        oracle_harness.resolve_oracle_config(lambda: "/bin/dbt")


def test_oracle_harness_fails_closed_when_dsn_without_password(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("REQUIRE_ORACLE_PARITY", raising=False)
    monkeypatch.setenv("ORACLE_DSN", "127.0.0.1:1521/FREEPDB1")
    monkeypatch.delenv("ORACLE_PASSWORD", raising=False)
    monkeypatch.delenv("ORACLE_PWD", raising=False)
    with pytest.raises(pytest.fail.Exception, match="ORACLE_PASSWORD"):
        oracle_harness.resolve_oracle_config(lambda: "/bin/dbt")


def test_oracle_type_and_cell_formatting() -> None:
    oracle_harness.assert_oracle_type_matches("t", "c1", "VARCHAR", "VARCHAR2", None, None)
    oracle_harness.assert_oracle_type_matches("t", "c2", "VARCHAR", "CHAR", None, None)
    oracle_harness.assert_oracle_type_matches("t", "c3", "INTEGER", "NUMBER", 10, 0)
    oracle_harness.assert_oracle_type_matches("t", "c4", "DECIMAL(8,2)", "NUMBER", 8, 2)
    oracle_harness.assert_oracle_type_matches("t", "c5", "TIMESTAMP", "DATE", None, None)
    oracle_harness.assert_oracle_type_matches("t", "c6", "TIMESTAMP", "TIMESTAMP(6)", None, 6)

    with pytest.raises(AssertionError, match="NUMBER\\(8,2\\)"):
        oracle_harness.assert_oracle_type_matches("t", "c4", "DECIMAL(8,2)", "NUMBER", 8, 0)

    assert oracle_harness.format_oracle_cell(None, "VARCHAR") == ""
    assert oracle_harness.format_oracle_cell(Decimal("12.5"), "DECIMAL(8,2)") == "12.50"
    assert oracle_harness.format_oracle_cell(Decimal("2026"), "DECIMAL(4,0)") == "2026"
    assert (
        oracle_harness.format_oracle_cell(datetime(2026, 12, 12, 0, 0, 0), "TIMESTAMP")
        == "2026-12-12 00:00:00"
    )
