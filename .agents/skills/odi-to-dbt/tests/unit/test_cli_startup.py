"""Ensure odi2dbt.cli skips heavy and command-only imports at startup."""

from __future__ import annotations

import json
import subprocess
import sys

_FORBIDDEN_AT_STARTUP = (
    "openai",
    "duckdb",
    "sqlglot",
    "jinja2",
    "odi2dbt.convert.blocking",
    "odi2dbt.convert.deterministic",
    "odi2dbt.convert.dialects",
    "odi2dbt.convert.expr_translator",
    "odi2dbt.convert.legacy_tests",
    "odi2dbt.convert.llm_engine",
    "odi2dbt.reconcile.canonicalizer",
    "odi2dbt.reconcile.oracle_adapter",
    "odi2dbt.reconcile.query_builder",
    "odi2dbt.reconcile.reladiff_adapter",
    "odi2dbt.reconcile.runner",
    "odi2dbt.validate.dbt_jinja",
    "odi2dbt.validate.dbt_validator",
    "odi2dbt.validate.offline_sql",
    "odi2dbt.validate.recce_runner",
    "odi2dbt.validate.static_validator",
)


def test_cli_import_skips_heavy_and_command_modules() -> None:
    code = (
        "import json, sys, odi2dbt.cli\n"
        f"print(json.dumps([m for m in {_FORBIDDEN_AT_STARTUP!r} if m in sys.modules]))\n"
    )
    proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    loaded = json.loads(proc.stdout)
    assert loaded == [], f"Unexpected modules loaded on import odi2dbt.cli: {loaded}"


def test_lazy_exports_resolve_on_cli_and_packages() -> None:
    from odi2dbt import cli, convert, reconcile, validate

    for name in (
        "HybridLlmEngine",
        "find_dbt_executable",
        "validate_dbt_compile",
        "validate_dbt_project_static",
    ):
        assert getattr(cli, name) is not None
    assert convert.HybridLlmEngine is cli.HybridLlmEngine
    assert reconcile.ReconcileSuiteConfig is not None
    assert validate.validate_dbt_compile is cli.validate_dbt_compile


def test_dbt_version_lookup_does_not_load_the_validator() -> None:
    code = (
        "import sys\n"
        "from odi2dbt.state.ledger import detect_dbt_version\n"
        "detect_dbt_version(allow_subprocess=False)\n"
        "print([m for m in ('sqlglot', 'duckdb', 'odi2dbt.validate.dbt_validator')"
        " if m in sys.modules])\n"
    )
    proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert proc.stdout.strip() == "[]"
