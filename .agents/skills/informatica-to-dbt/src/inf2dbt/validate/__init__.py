"""Four-gate validation harness: static (Gates 1-3), dbt-core v1 (Gate 4A), and Recce (Gate 4B)."""

from importlib import import_module
from typing import Any

_LAZY_MODULES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("inf2dbt.validate.dbt_jinja", ("DbtJinjaRenderer", "DbtRenderError")),
    ("inf2dbt.validate.dbt_validator", (
        "DEFAULT_DBT_TIMEOUT_S", "REQUIRED_DBT_MAJOR", "DbtValidationResult", "check_dbt_version",
        "find_dbt_executable", "materialize_duckdb_source_stubs", "run_dbt_compile",
        "run_offline_duckdb_explain",
    )),
    ("inf2dbt.validate.recce_runner", ("RecceValidationResult", "run_recce_checks")),
    ("inf2dbt.validate.static_validator", (
        "ValidationReport", "collect_project_files",
        "validate_emitted_files", "validate_project_directory",
    )),
)
_LAZY_EXPORTS = {name: mod for mod, names in _LAZY_MODULES for name in names}


def __getattr__(name: str) -> Any:
    mod_name = _LAZY_EXPORTS.get(name)
    if mod_name is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(import_module(mod_name), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted({*globals(), *__all__})


__all__ = [
    "DEFAULT_DBT_TIMEOUT_S",
    "REQUIRED_DBT_MAJOR",
    "DbtJinjaRenderer",
    "DbtRenderError",
    "DbtValidationResult",
    "RecceValidationResult",
    "ValidationReport",
    "check_dbt_version",
    "collect_project_files",
    "find_dbt_executable",
    "materialize_duckdb_source_stubs",
    "run_dbt_compile",
    "run_offline_duckdb_explain",
    "run_recce_checks",
    "validate_emitted_files",
    "validate_project_directory",
]
