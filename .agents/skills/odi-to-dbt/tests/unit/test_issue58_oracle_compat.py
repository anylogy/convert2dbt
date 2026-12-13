from __future__ import annotations

import sys
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest
import yaml

from odi2dbt.convert.dbt_emitter import render_template

_INTEGRATION_DIR = str(Path(__file__).resolve().parents[1] / "integration")
if _INTEGRATION_DIR not in sys.path:
    sys.path.insert(0, _INTEGRATION_DIR)

import oracle_harness  # noqa: E402


def test_dbt_project_template_disables_audit_helper_ext_models() -> None:
    rendered = render_template(
        "dbt_project.yml.j2",
        project_name="odi_migrated",
        profile_name="corporate_dwh",
        vars={},
    )
    doc = yaml.safe_load(rendered)
    assert doc["models"]["audit_helper_ext"]["+enabled"] is False
    assert doc["models"]["odi_migrated"]["marts"]["+materialized"] == "table"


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
    oracle_harness.assert_oracle_type_matches("t", "c4", "DECIMAL(10,2)", "NUMBER", 10, 2)
    oracle_harness.assert_oracle_type_matches("t", "c5", "TIMESTAMP", "DATE", None, None)

    with pytest.raises(AssertionError, match="NUMBER\\(10,2\\)"):
        oracle_harness.assert_oracle_type_matches("t", "c4", "DECIMAL(10,2)", "NUMBER", 10, 0)

    assert oracle_harness.format_oracle_cell(None, "VARCHAR") == ""
    assert oracle_harness.format_oracle_cell(Decimal("100"), "DECIMAL(10,2)") == "100.00"
    assert oracle_harness.format_oracle_cell(Decimal("366894"), "DECIMAL(20,0)") == "366894"
    assert (
        oracle_harness.format_oracle_cell(datetime(2026, 12, 12, 0, 0, 0), "TIMESTAMP")
        == "2026-12-12 00:00:00"
    )
