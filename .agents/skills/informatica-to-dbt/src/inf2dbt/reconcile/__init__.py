"""Reconciliation and cross-dialect data parity testing modules."""

from importlib import import_module
from typing import Any

_LAZY_MODULES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("inf2dbt.reconcile.canonicalizer", (
        "NULL_SENTINEL", "ColumnSpec", "HashAlgorithm", "build_key_encoding_expression",
        "build_row_hash_expression", "canonicalize_column_expr", "is_tz_aware_type",
        "normalize_logical_type", "quote_identifier", "sort_canonical_columns",
        "unquote_identifier",
    )),
    ("inf2dbt.reconcile.oracle_adapter", (
        "OracleConnectionConfig", "OracleDriverUnavailableError", "OracleExecutor",
        "OracleReconcileError", "build_oracle_partition_metadata_query", "connect_oracle",
        "is_oracledb_available", "oracle_parallel_hint", "resolve_oracle_connection_config",
    )),
    ("inf2dbt.reconcile.query_builder", (
        "PartitionGranularity", "PartitionKeyKind", "PartitionWindow", "ReconcileEngine",
        "ReconcileSqlPlan", "ReconcileSuiteConfig", "ReconcileTier", "TableReconcileSpec",
        "ThresholdRule", "build_count_and_aggregates_query", "build_keyed_compare_query",
        "build_keyed_diff_query", "build_keyed_side_query", "build_partition_predicate",
        "build_reconcile_sql_plan", "build_row_hash_multiset_diff_query",
        "build_row_hash_multiset_query", "build_row_hash_multiset_samples_query",
        "build_row_hash_threshold_diff_query", "build_schema_introspection_query",
        "build_threshold_compare_query", "build_threshold_side_query", "combine_filters",
        "expand_partition_windows", "filter_hash_columns", "load_reconcile_config",
        "parse_partition_window", "resolve_effective_filters", "safe_column_ref",
    )),
    ("inf2dbt.reconcile.reladiff_adapter", (
        "ReladiffResult", "build_reladiff_command", "has_reladiff_installed", "run_reladiff",
    )),
    ("inf2dbt.reconcile.runner", (
        "DbApiExecutor", "DuckDBExecutor", "ReconcileSuiteResult", "SqlExecutor",
        "TierExecutionResult", "execute_reconcile_suite", "generate_audit_helper_ext_files",
        "run_duckdb_reconciliation", "run_oracle_reconciliation", "run_reconciliation",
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
    "build_count_and_aggregates_query",
    "build_key_encoding_expression",
    "build_keyed_compare_query",
    "build_keyed_diff_query",
    "build_keyed_side_query",
    "build_oracle_partition_metadata_query",
    "build_partition_predicate",
    "build_reconcile_sql_plan",
    "build_reladiff_command",
    "build_row_hash_expression",
    "build_row_hash_multiset_diff_query",
    "build_row_hash_multiset_query",
    "build_row_hash_multiset_samples_query",
    "build_row_hash_threshold_diff_query",
    "build_schema_introspection_query",
    "build_threshold_compare_query",
    "build_threshold_side_query",
    "canonicalize_column_expr",
    "ColumnSpec",
    "combine_filters",
    "connect_oracle",
    "DbApiExecutor",
    "DuckDBExecutor",
    "execute_reconcile_suite",
    "expand_partition_windows",
    "filter_hash_columns",
    "generate_audit_helper_ext_files",
    "has_reladiff_installed",
    "HashAlgorithm",
    "is_oracledb_available",
    "is_tz_aware_type",
    "load_reconcile_config",
    "normalize_logical_type",
    "NULL_SENTINEL",
    "oracle_parallel_hint",
    "OracleConnectionConfig",
    "OracleDriverUnavailableError",
    "OracleExecutor",
    "OracleReconcileError",
    "parse_partition_window",
    "PartitionGranularity",
    "PartitionKeyKind",
    "PartitionWindow",
    "quote_identifier",
    "ReconcileEngine",
    "ReconcileSqlPlan",
    "ReconcileSuiteConfig",
    "ReconcileSuiteResult",
    "ReconcileTier",
    "ReladiffResult",
    "resolve_effective_filters",
    "resolve_oracle_connection_config",
    "run_duckdb_reconciliation",
    "run_oracle_reconciliation",
    "run_reconciliation",
    "run_reladiff",
    "safe_column_ref",
    "sort_canonical_columns",
    "SqlExecutor",
    "TableReconcileSpec",
    "ThresholdRule",
    "TierExecutionResult",
    "unquote_identifier",
]
