"""Ensure inf2dbt.cli skips heavy and command-only imports at startup."""

from __future__ import annotations

import json
import subprocess
import sys

_FORBIDDEN_AT_STARTUP = (
    "openai",
    "duckdb",
    "sqlglot",
    "jinja2",
    "inf2dbt.convert.deterministic",
    "inf2dbt.convert.dialects",
    "inf2dbt.convert.expr_translator",
    "inf2dbt.convert.llm_engine",
    "inf2dbt.reconcile.canonicalizer",
    "inf2dbt.reconcile.oracle_adapter",
    "inf2dbt.reconcile.query_builder",
    "inf2dbt.reconcile.reladiff_adapter",
    "inf2dbt.reconcile.runner",
    "inf2dbt.validate.dbt_validator",
    "inf2dbt.validate.recce_runner",
    "inf2dbt.validate.static_validator",
)


def test_cli_import_skips_heavy_and_command_modules() -> None:
    code = (
        "import json, sys, inf2dbt.cli\n"
        f"print(json.dumps([m for m in {_FORBIDDEN_AT_STARTUP!r} if m in sys.modules]))\n"
    )
    proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    loaded = json.loads(proc.stdout)
    assert loaded == [], f"Unexpected modules loaded on import inf2dbt.cli: {loaded}"


def test_lazy_exports_resolve_on_cli_and_packages() -> None:
    from inf2dbt import cli, convert, reconcile, validate

    for name in (
        "DeterministicConversionEngine",
        "HybridLlmEngine",
        "find_dbt_executable",
        "run_dbt_compile",
    ):
        assert getattr(cli, name) is not None
    assert convert.HybridLlmEngine is cli.HybridLlmEngine
    assert reconcile.load_reconcile_config is not None
    assert validate.run_dbt_compile is cli.run_dbt_compile


def test_dbt_version_lookup_does_not_load_the_validator() -> None:
    code = (
        "import sys\n"
        "from inf2dbt.state.ledger import detect_dbt_version\n"
        "detect_dbt_version(allow_subprocess=False)\n"
        "print([m for m in ('sqlglot', 'duckdb', 'inf2dbt.validate.dbt_validator')"
        " if m in sys.modules])\n"
    )
    proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert proc.stdout.strip() == "[]"
