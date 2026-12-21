"""Hardened 4-tier reconciliation package for odi2dbt."""

from importlib import import_module
from typing import Any

_LAZY_MODULES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("odi2dbt.reconcile.canonicalizer", (
        "ColumnFamily", "ColumnSpec", "HashAlgorithm", "canonical_column_expr",
        "canonical_row_hash_expr", "canonical_row_payload_expr", "classify_type_family",
        "compatible_families",
    )),
    ("odi2dbt.reconcile.oracle_adapter", (
        "OracleConnectionConfig", "OracleDriverUnavailableError", "OracleExecutor",
        "OracleReconcileError", "build_oracle_partition_metadata_query", "connect_oracle",
        "is_oracledb_available", "oracle_parallel_hint", "resolve_oracle_connection_config",
    )),
    ("odi2dbt.reconcile.query_builder", (
        "PartitionGranularity", "PartitionKeyKind", "PartitionWindow", "ThresholdRule",
        "build_count_and_agg_sql", "build_keyed_diff_sql", "build_partition_predicate",
        "build_row_hash_diff_sql", "build_schema_introspection_sql", "combine_filters",
        "expand_partition_windows", "parse_partition_window", "safe_column_ref",
    )),
    ("odi2dbt.reconcile.runner", (
        "ColumnThresholdConfig", "DuckDBExecutor", "ReconcileSuiteConfig", "ReconcileSuiteResult",
        "ReconcileTableConfig", "SqlExecutor", "TierExecutionResult", "run_duckdb_reconciliation",
        "run_oracle_reconciliation", "run_reconciliation_suite",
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
    "ColumnFamily",
    "ColumnSpec",
    "ColumnThresholdConfig",
    "DuckDBExecutor",
    "HashAlgorithm",
    "OracleConnectionConfig",
    "OracleDriverUnavailableError",
    "OracleExecutor",
    "OracleReconcileError",
    "PartitionGranularity",
    "PartitionKeyKind",
    "PartitionWindow",
    "ReconcileSuiteConfig",
    "ReconcileSuiteResult",
    "ReconcileTableConfig",
    "SqlExecutor",
    "ThresholdRule",
    "TierExecutionResult",
    "build_count_and_agg_sql",
    "build_keyed_diff_sql",
    "build_oracle_partition_metadata_query",
    "build_partition_predicate",
    "build_row_hash_diff_sql",
    "build_schema_introspection_sql",
    "canonical_column_expr",
    "canonical_row_hash_expr",
    "canonical_row_payload_expr",
    "classify_type_family",
    "combine_filters",
    "compatible_families",
    "connect_oracle",
    "expand_partition_windows",
    "is_oracledb_available",
    "oracle_parallel_hint",
    "parse_partition_window",
    "resolve_oracle_connection_config",
    "run_duckdb_reconciliation",
    "run_oracle_reconciliation",
    "run_reconciliation_suite",
    "safe_column_ref",
]
