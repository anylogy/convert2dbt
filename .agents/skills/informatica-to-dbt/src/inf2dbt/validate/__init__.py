"""Four-gate validation harness: static (Gates 1-3), dbt-core v1 (Gate 4A), and Recce (Gate 4B)."""

from inf2dbt.validate.dbt_jinja import DbtJinjaRenderer, DbtRenderError
from inf2dbt.validate.dbt_validator import (
    DEFAULT_DBT_TIMEOUT_S,
    REQUIRED_DBT_MAJOR,
    DbtValidationResult,
    check_dbt_version,
    find_dbt_executable,
    materialize_duckdb_source_stubs,
    run_dbt_compile,
    run_offline_duckdb_explain,
)
from inf2dbt.validate.recce_runner import RecceValidationResult, run_recce_checks
from inf2dbt.validate.static_validator import (
    ValidationReport,
    collect_project_files,
    validate_emitted_files,
    validate_project_directory,
)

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
