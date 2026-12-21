"""Mode A (dbt-audit-helper-ext generator) and Mode B (DuckDB / reladiff 4-tier runner)."""

from __future__ import annotations

import hashlib
import json
import math
import sys
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, Protocol

import sqlglot
from sqlglot import exp
from sqlglot.errors import ParseError, TokenError
from sqlglot.optimizer.simplify import simplify

from inf2dbt.convert.dbt_emitter import attach_provenance_header, ref_call
from inf2dbt.convert.egress_guard import sanitize_diagnostic_text
from inf2dbt.convert.expr_translator import normalize_dialect
from inf2dbt.core.escaping import jinja_str
from inf2dbt.core.naming import NameRegistry, stable_stem
from inf2dbt.models.diagnostics import ConversionDiagnostic, EmittedFile, ErrorSeverity
from inf2dbt.propose.hierarchy_planner import slugify
from inf2dbt.reconcile.canonicalizer import (
    ColumnSpec,
    normalize_logical_type,
    quote_identifier,
    unquote_identifier,
)
from inf2dbt.reconcile.oracle_adapter import (
    OracleDriverUnavailableError,
    OracleExecutor,
    OracleReconcileError,
    connect_oracle,
    resolve_oracle_connection_config,
)
from inf2dbt.reconcile.query_builder import (
    HASH_PAYLOAD_PLACEHOLDER,
    PartitionWindow,
    ReconcileEngine,
    ReconcileSuiteConfig,
    ReconcileTier,
    Side,
    TableReconcileSpec,
    ThresholdRule,
    UnsafeReconcileConfigError,
    build_count_and_aggregates_query,
    build_duplicate_key_query,
    build_key_lookup_query,
    build_keyed_compare_query,
    build_keyed_side_query,
    build_row_hash_multiset_diff_query,
    build_row_hash_multiset_query,
    build_row_hash_multiset_samples_query,
    build_schema_introspection_query,
    build_threshold_compare_query,
    build_threshold_side_query,
    check_hash_expression_override,
    expand_partition_windows,
    key_column_pairs,
    parse_partition_window,
    resolve_effective_filters,
    safe_column_ref,
    safe_table_ref,
    safe_where_filter,
    sql_string_literal,
    threshold_column_pairs,
)
from inf2dbt.reconcile.reladiff_adapter import run_reladiff
from inf2dbt.reconcile.relation_identity import find_self_compare
from inf2dbt.state.ledger import mask_sample_diffs

Verdict = Literal["PASS", "WARN", "FAIL", "NOT_RUN"]
SuiteStatus = Literal["PASS", "FAIL", "NOT_RUN"]
_PASSING_VERDICTS: frozenset[str] = frozenset({"PASS", "WARN"})
_DEFAULT_DECIMAL_SCALE = 6


@dataclass
class TierExecutionResult:
    model_name: str
    tier: str
    verdict: Verdict = "PASS"
    schema_match: bool = True
    source_row_count: int | None = None
    target_row_count: int | None = None
    hash_mismatch_count: int = 0
    aggregate_deltas: dict[str, float] = field(default_factory=dict)
    sample_diffs: list[dict[str, Any]] = field(default_factory=list)
    samples_masked: bool = False
    dual_run_cycles: int = 0
    partition_windows: list[str] = field(default_factory=list)
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)
    expected_empty: bool = False
    fingerprint_aggregates: dict[str, Any] = field(default_factory=dict)


@dataclass
class ModelEvidence:
    """What one model's comparison covered and left out; recorded with the run (#74).

    limits lists every option that narrows or weakens the comparison (filters, partition
    window, dropped columns, tolerances, hash override, ora_hash, expected_empty, a shared
    relation) as {"kind", "detail"}. cycle_window is the effective partition window (the
    batch window a dual-run cycle stands for). data_fingerprint is a SHA-256 over the Tier 2
    row counts, null counts, and numeric MIN/MAX/SUM of both sides, or None when Tier 2 did
    not run or compared no rows; the ledger counts two runs with one fingerprint as one cycle.
    """

    model_name: str
    limits: list[dict[str, str]] = field(default_factory=list)
    expected_empty: bool = False
    cycle_window: str | None = None
    data_fingerprint: str | None = None


@dataclass
class ReconcileSuiteResult:
    engine: str
    tier_results: list[TierExecutionResult] = field(default_factory=list)
    emitted_files: list[EmittedFile] = field(default_factory=list)
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)
    evidence: dict[str, ModelEvidence] = field(default_factory=dict)

    @property
    def passed(self) -> bool:
        """True only if at least one tier ran and every tier result is PASS or WARN."""
        return bool(self.tier_results) and all(
            r.verdict in _PASSING_VERDICTS for r in self.tier_results
        )

    @property
    def status(self) -> SuiteStatus:
        """PASS, FAIL (any FAIL), or NOT_RUN (no FAIL, but nothing or not everything ran)."""
        if any(r.verdict == "FAIL" for r in self.tier_results):
            return "FAIL"
        return "PASS" if self.passed else "NOT_RUN"


def generate_audit_helper_ext_files(
    suite: ReconcileSuiteConfig,
) -> list[EmittedFile]:
    """Mode A: Generate dbt-audit-helper / infinitelambda/dbt-audit-helper-ext parity analyses."""
    from collections import Counter

    slug_counts = Counter(slugify(spec.model_name) for spec in suite.tables)
    file_registry = NameRegistry(namespace="reconcile_file")
    emitted: list[EmittedFile] = []
    for idx, spec in enumerate(suite.tables):
        base_slug = slugify(spec.model_name)
        model_slug = (
            stable_stem(spec.model_name) if slug_counts[base_slug] > 1 else base_slug
        )
        rel_path = Path("analyses") / "reconcile" / f"reconcile_{model_slug}.sql"
        file_registry.register(rel_path.as_posix(), f"reconcile[{idx}]:{spec.model_name}")
        pk = spec.join_columns[0] if spec.join_columns else "id"
        exclude_cols = spec.drop_columns

        exclude_literal = "[" + ", ".join(jinja_str(c) for c in exclude_cols) + "]"
        body = (
            "{# Mode A Same-Engine Parity Check via dbt-audit-helper & "
            "infinitelambda/dbt-audit-helper-ext #}\n"
            f"{{%- set legacy_relation = adapter.get_relation("
            f"database=target.database, schema={jinja_str(spec.source_table.split('.')[0])}, "
            f"identifier={jinja_str(spec.source_table.split('.')[-1])}) -%}}\n"
            f"{{%- set dbt_relation = {ref_call(spec.model_name)} -%}}\n\n"
            "{# Tier 1-4: Column-level value parity using dbt-audit-helper-ext #}\n"
            "{{ audit_helper_ext.compare_all_columns(\n"
            "    a_relation=legacy_relation,\n"
            "    b_relation=dbt_relation,\n"
            f"    primary_key={jinja_str(pk)},\n"
            f"    exclude_columns={exclude_literal},\n"
            f"    summarize=true\n"
            ") }}\n"
        )
        content = attach_provenance_header(
            rel_path,
            body,
            folder="reconcile",
            workflow=spec.model_name,
            mapping=spec.model_name,
            engine="audit-helper-ext",
        )
        emitted.append(
            EmittedFile(
                relative_path=rel_path,
                content=content,
                file_kind="reconcile_sql",
            )
        )
    return emitted


class SqlExecutor(Protocol):
    """Runs SQL on one engine. dialect names the SQL dialect that engine accepts."""

    @property
    def dialect(self) -> str: ...

    def fetch(self, sql: str) -> tuple[list[str], list[tuple[Any, ...]]]:
        """Execute sql and return (column names, rows)."""
        ...


@dataclass
class DuckDBExecutor:
    """SqlExecutor over a DuckDB connection (tables local or attached to DuckDB)."""

    con: duckdb.DuckDBPyConnection
    dialect: str = "duckdb"

    def fetch(self, sql: str) -> tuple[list[str], list[tuple[Any, ...]]]:
        rel = self.con.execute(sql)
        headers = [d[0] for d in rel.description or []]
        return headers, rel.fetchall()


@dataclass
class DbApiExecutor:
    """SqlExecutor over any DB-API 2.0 connection (psycopg, oracledb, teradatasql, trino)."""

    connection: Any
    dialect: str

    def __post_init__(self) -> None:
        self.dialect = normalize_dialect(self.dialect)

    def fetch(self, sql: str) -> tuple[list[str], list[tuple[Any, ...]]]:
        cur = self.connection.cursor()
        try:
            cur.execute(sql)
            headers = [str(d[0]) for d in cur.description or []]
            return headers, [tuple(r) for r in cur.fetchall()]
        finally:
            cur.close()


ExecutorFactory = Callable[[TableReconcileSpec, Side], SqlExecutor]


def _fetch_dicts(ex: SqlExecutor, sql: str) -> list[dict[str, Any]]:
    headers, rows = ex.fetch(sql)
    return [dict(zip(headers, r, strict=False)) for r in rows]


def _fetch_one_lower(ex: SqlExecutor, sql: str) -> dict[str, Any]:
    """First row as a dict with lower-case column names (engines differ in name case)."""
    headers, rows = ex.fetch(sql)
    if not rows:
        return {}
    return {h.lower(): v for h, v in zip(headers, rows[0], strict=False)}


if TYPE_CHECKING:
    import duckdb


def _duckdb_error_types() -> tuple[type[BaseException], ...]:
    mod = sys.modules.get("duckdb")
    return (mod.Error,) if mod is not None else ()


@contextmanager
def _utc_session(con: duckdb.DuckDBPyConnection) -> Iterator[None]:
    """Pin the DuckDB session TimeZone to UTC for the run, then restore it.

    Canonical TIMESTAMPTZ text is already UTC by construction; pinning also makes implicit
    TIMESTAMPTZ casts (DATE, plain TIMESTAMP) and sample values independent of the session.
    """
    import duckdb

    try:
        previous = con.execute("SELECT current_setting('TimeZone')").fetchone()
    except duckdb.Error:  # DuckDB without ICU: TIMESTAMPTZ is always UTC.
        yield
        return
    con.execute("SET TimeZone = 'UTC'")
    current = con.execute("SELECT current_setting('TimeZone')").fetchone()
    if not current or str(current[0]) != "UTC":
        raise RuntimeError(f"Could not pin DuckDB session TimeZone to UTC (got {current!r}).")
    try:
        yield
    finally:
        if previous and previous[0] is not None:
            con.execute(f"SET TimeZone = {sql_string_literal(str(previous[0]))}")


def _introspect_table(ex: SqlExecutor, table_name: str) -> list[ColumnSpec]:
    """Read (name, type, nullable) of a table through its engine's catalog."""
    _headers, rows = ex.fetch(build_schema_introspection_query(table_name, ex.dialect))
    cols: list[ColumnSpec] = []
    for row in rows:
        col_name = str(row[0] or "").strip()
        if not col_name or col_name.startswith("#"):
            if ex.dialect == "spark":
                break  # Spark DESCRIBE appends partition / metadata sections after a blank.
            continue
        raw_type = str(row[1]).strip()
        null_str = str(row[2]).strip().upper() if len(row) > 2 and row[2] is not None else "YES"
        logical_type, scale = normalize_logical_type(raw_type)
        cols.append(
            ColumnSpec(
                name=col_name,
                logical_type=logical_type,
                scale=scale,
                nullable=null_str not in ("NO", "N", "FALSE"),
                raw_type=raw_type,
            )
        )
    return cols


def _introspect_duckdb_table(
    con: duckdb.DuckDBPyConnection,
    table_name: str,
) -> list[ColumnSpec]:
    return _introspect_table(DuckDBExecutor(con), table_name)


def _align_columns(
    src_cols: list[ColumnSpec],
    tgt_cols: list[ColumnSpec],
    spec: TableReconcileSpec,
) -> tuple[list[ColumnSpec], list[ColumnSpec], list[str], list[str], list[str]]:
    """Compare source vs target schemas respecting drop_columns and column_mapping."""
    drop_lower = {unquote_identifier(c).lower() for c in spec.drop_columns}
    col_map = {k.lower(): v.lower() for k, v in spec.column_mapping.items()}

    src_active = [c for c in src_cols if c.name.lower() not in drop_lower]
    tgt_active = [c for c in tgt_cols if c.name.lower() not in drop_lower]

    tgt_by_lower = {c.name.lower(): c for c in tgt_active}
    matched_tgt_names: set[str] = set()

    missing_in_target: list[str] = []
    type_mismatches: list[str] = []
    aligned_src: list[ColumnSpec] = []
    aligned_tgt: list[ColumnSpec] = []

    for sc in src_active:
        expected_tgt = col_map.get(sc.name.lower(), sc.name.lower())
        tc = tgt_by_lower.get(expected_tgt)
        if tc is None:
            missing_in_target.append(sc.name)
            continue
        matched_tgt_names.add(tc.name.lower())

        compatible_numeric = {sc.logical_type, tc.logical_type} <= {"INTEGER", "DECIMAL"}
        if sc.logical_type != tc.logical_type and not compatible_numeric:
            type_mismatches.append(
                f"{sc.name} ({sc.logical_type}/{sc.raw_type}) != "
                f"{tc.name} ({tc.logical_type}/{tc.raw_type})"
            )
        elif compatible_numeric and "DECIMAL" in {sc.logical_type, tc.logical_type}:
            sc, tc = _unify_decimal_pair(sc, tc)
        aligned_src.append(sc)
        aligned_tgt.append(tc)

    order = sorted(
        range(len(aligned_src)),
        key=lambda i: unquote_identifier(aligned_src[i].name).lower(),
    )
    aligned_src = [aligned_src[i] for i in order]
    aligned_tgt = [aligned_tgt[i] for i in order]

    extra_in_target = [c.name for c in tgt_active if c.name.lower() not in matched_tgt_names]
    return aligned_src, aligned_tgt, missing_in_target, extra_in_target, type_mismatches


def _unify_decimal_pair(sc: ColumnSpec, tc: ColumnSpec) -> tuple[ColumnSpec, ColumnSpec]:
    """Serialize an INTEGER/DECIMAL or DECIMAL/DECIMAL pair at one shared scale.

    Without this, 5 (INTEGER) hashes as '5' and 5.00 (DECIMAL(18,2)) as '5.00', and
    DECIMAL(18,2) vs DECIMAL(18,4) differ by trailing zeros although the values are equal.
    """
    scales = [
        (c.scale if c.scale is not None else _DEFAULT_DECIMAL_SCALE)
        if c.logical_type == "DECIMAL"
        else 0
        for c in (sc, tc)
    ]
    scale = max(scales)
    return (
        replace(sc, logical_type="DECIMAL", scale=scale),
        replace(tc, logical_type="DECIMAL", scale=scale),
    )


def _within_tolerance(
    src_val: float | None,
    tgt_val: float | None,
    rule: ThresholdRule,
) -> tuple[bool, float]:
    if src_val is None and tgt_val is None:
        return True, 0.0
    if src_val is None or tgt_val is None:
        return False, float("inf")
    if math.isnan(src_val) and math.isnan(tgt_val):
        return True, 0.0
    if math.isnan(src_val) or math.isnan(tgt_val):
        return False, float("nan")
    if src_val == tgt_val:
        return True, 0.0
    delta = abs(src_val - tgt_val)
    if rule.abs_tol is None and rule.pct_tol is None:
        return False, delta
    abs_ok = rule.abs_tol is None or delta <= rule.abs_tol
    pct_ok = rule.pct_tol is None or (
        abs(src_val) > 0.0 and (delta / abs(src_val)) * 100.0 <= rule.pct_tol
    )
    return abs_ok and pct_ok, delta


def _run_tier_schema_with_raw(
    src_ex: SqlExecutor,
    tgt_ex: SqlExecutor,
    spec: TableReconcileSpec,
) -> tuple[
    TierExecutionResult,
    list[ColumnSpec],
    list[ColumnSpec],
    list[ColumnSpec],
    list[ColumnSpec],
]:
    src_cols = _introspect_table(src_ex, spec.source_table)
    tgt_cols = _introspect_table(tgt_ex, spec.target_table)

    aligned_src, aligned_tgt, missing, extra, type_diffs = _align_columns(
        src_cols, tgt_cols, spec
    )
    diags: list[ConversionDiagnostic] = []
    if missing:
        diags.append(
            ConversionDiagnostic.from_code(
                "INF-REC-001",
                source_artifact=spec.model_name,
                message=f"Schema mismatch: columns missing in target {missing}.",
            )
        )
    if extra:
        diags.append(
            ConversionDiagnostic.from_code(
                "INF-REC-001",
                source_artifact=spec.model_name,
                message=f"Schema mismatch: unexpected columns in target {extra}.",
            )
        )
    if type_diffs:
        diags.append(
            ConversionDiagnostic.from_code(
                "INF-REC-001",
                source_artifact=spec.model_name,
                message=f"Schema datatype mismatch: {'; '.join(type_diffs)}.",
            )
        )

    matched = not diags
    return (
        TierExecutionResult(
            model_name=spec.model_name,
            tier="schema",
            verdict="PASS" if matched else "FAIL",
            schema_match=matched,
            diagnostics=diags,
        ),
        aligned_src,
        aligned_tgt,
        src_cols,
        tgt_cols,
    )


def _run_tier_schema(
    src_ex: SqlExecutor,
    tgt_ex: SqlExecutor,
    spec: TableReconcileSpec,
) -> tuple[TierExecutionResult, list[ColumnSpec], list[ColumnSpec]]:
    res, aligned_src, aligned_tgt, _raw_src, _raw_tgt = _run_tier_schema_with_raw(
        src_ex, tgt_ex, spec
    )
    return res, aligned_src, aligned_tgt


def _run_tier_count(
    src_ex: SqlExecutor,
    tgt_ex: SqlExecutor,
    spec: TableReconcileSpec,
    src_cols: list[ColumnSpec],
    tgt_cols: list[ColumnSpec],
    *,
    src_filter: str | None = None,
    tgt_filter: str | None = None,
    parallel_degree: int | None = None,
) -> TierExecutionResult:
    eff_src_flt = spec.source_filter if src_filter is None else src_filter
    eff_tgt_flt = spec.target_filter if tgt_filter is None else tgt_filter
    eff_dop = spec.parallel_degree if parallel_degree is None else parallel_degree
    src_sql = build_count_and_aggregates_query(
        spec.source_table,
        src_cols,
        dialect=src_ex.dialect,
        join_columns=spec.join_columns,
        drop_columns=spec.drop_columns,
        filter_sql=eff_src_flt,
        parallel_degree=eff_dop,
    )
    tgt_join = [
        {k.lower(): v for k, v in spec.column_mapping.items()}.get(k.lower(), k)
        for k in spec.join_columns
    ]
    tgt_sql = build_count_and_aggregates_query(
        spec.target_table,
        tgt_cols,
        dialect=tgt_ex.dialect,
        join_columns=tgt_join,
        drop_columns=spec.drop_columns,
        filter_sql=eff_tgt_flt,
        parallel_degree=eff_dop,
    )

    src_row = _fetch_one_lower(src_ex, src_sql)
    tgt_row = _fetch_one_lower(tgt_ex, tgt_sql)

    src_cnt = int(src_row.get("_row_count", 0) or 0)
    tgt_cnt = int(tgt_row.get("_row_count", 0) or 0)

    diags: list[ConversionDiagnostic] = []
    deltas: dict[str, float] = {}

    if src_cnt != tgt_cnt:
        deltas["row_count"] = float(tgt_cnt - src_cnt)
        diags.append(
            ConversionDiagnostic.from_code(
                "INF-REC-002",
                source_artifact=spec.model_name,
                message=f"Row count mismatch: source={src_cnt}, target={tgt_cnt}.",
            )
        )

    if "_distinct_key_count" in src_row and "_distinct_key_count" in tgt_row:
        s_dk = int(src_row["_distinct_key_count"] or 0)
        t_dk = int(tgt_row["_distinct_key_count"] or 0)
        if s_dk != t_dk:
            deltas["distinct_key_count"] = float(t_dk - s_dk)
            diags.append(
                ConversionDiagnostic.from_code(
                    "INF-REC-002",
                    source_artifact=spec.model_name,
                    message=f"Distinct key count mismatch: source={s_dk}, target={t_dk}.",
                )
            )

    thresh_lower = {k.lower(): v for k, v in spec.threshold_columns.items()}
    default_rule = ThresholdRule(abs_tol=0.0001)

    for sc, tc in zip(src_cols, tgt_cols, strict=False):
        s_key = sc.name.lower()
        t_key = tc.name.lower()
        rule = thresh_lower.get(s_key, default_rule)

        s_null = int(src_row.get(f"_nulls__{s_key}", 0) or 0)
        t_null = int(tgt_row.get(f"_nulls__{t_key}", 0) or 0)
        if s_null != t_null:
            deltas[f"nulls.{sc.name}"] = float(t_null - s_null)
            diags.append(
                ConversionDiagnostic.from_code(
                    "INF-REC-002",
                    source_artifact=spec.model_name,
                    message=(
                        f"Null count mismatch on column '{sc.name}': "
                        f"source={s_null}, target={t_null}."
                    ),
                )
            )

        if sc.logical_type in ("INTEGER", "DECIMAL", "FLOAT"):
            for agg_prefix in ("_min__", "_max__", "_sum__", "_avg__"):
                sv = src_row.get(f"{agg_prefix}{s_key}")
                tv = tgt_row.get(f"{agg_prefix}{t_key}")
                ok, delta = _within_tolerance(
                    float(sv) if sv is not None else None,
                    float(tv) if tv is not None else None,
                    rule,
                )
                if not ok:
                    metric_name = f"{agg_prefix.strip('_')}.{sc.name}"
                    deltas[metric_name] = delta
                    diags.append(
                        ConversionDiagnostic.from_code(
                            "INF-REC-002",
                            source_artifact=spec.model_name,
                            message=(
                                f"Aggregate {metric_name} delta ({delta}) exceeds tolerance "
                                f"(source={sv}, target={tv}, abs_tol={rule.abs_tol}, "
                                f"pct_tol={rule.pct_tol})."
                            ),
                        )
                    )

    return TierExecutionResult(
        model_name=spec.model_name,
        tier="count",
        verdict="PASS" if not diags else "FAIL",
        schema_match=True,
        source_row_count=src_cnt,
        target_row_count=tgt_cnt,
        aggregate_deltas=deltas,
        diagnostics=diags,
        fingerprint_aggregates=_fingerprint_aggregates(src_row, tgt_row),
    )


_FINGERPRINT_ADDITIVE = ("_row_count", "_nulls__", "_sum__")
_FINGERPRINT_EXTREMES = ("_min__", "_max__")


def _fingerprint_aggregates(
    src_row: dict[str, Any], tgt_row: dict[str, Any]
) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for side, row in (("source", src_row), ("target", tgt_row)):
        for key, value in row.items():
            if key.startswith(_FINGERPRINT_ADDITIVE + _FINGERPRINT_EXTREMES):
                out[f"{side}.{key}"] = value
    return out


def _merge_fingerprint_aggregates(parts: list[dict[str, Any]]) -> dict[str, Any]:
    merged: dict[str, Any] = {}
    for part in parts:
        for key, value in part.items():
            prev = merged.get(key)
            if value is None or prev is None:
                merged[key] = prev if value is None else value
                continue
            metric = key.split(".", 1)[1]
            if metric.startswith("_min__"):
                merged[key] = value if float(value) < float(prev) else prev
            elif metric.startswith("_max__"):
                merged[key] = value if float(value) > float(prev) else prev
            elif metric.startswith("_sum__"):
                merged[key] = float(prev) + float(value)
            else:
                merged[key] = int(prev) + int(value)
    return merged


def _fingerprint_value(value: Any) -> Any:
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, (float, Decimal)):
        return format(float(value), ".12g")
    return str(value)


def data_fingerprint(aggregates: dict[str, Any]) -> str | None:
    """SHA-256 of Tier 2 side aggregates, or None when no rows were compared."""
    rows = int(aggregates.get("source._row_count") or 0) + int(
        aggregates.get("target._row_count") or 0
    )
    if not aggregates or rows == 0:
        return None
    canonical = json.dumps(
        {k: _fingerprint_value(v) for k, v in aggregates.items()},
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _pop_total(rows: list[dict[str, Any]]) -> int:
    """Strip the _total_mismatches window column from sample rows and return its value."""
    total = 0
    for r in rows:
        total = int(r.pop("_total_mismatches", 0) or 0)
    return total


def _same_engine(src_ex: SqlExecutor, tgt_ex: SqlExecutor) -> bool:
    """True when one query can read both tables (both sides use the same executor)."""
    return src_ex is tgt_ex


def _duckdb_type(values: list[Any]) -> str:
    """DuckDB column type for Python values fetched from another engine."""
    kinds = {type(v) for v in values if v is not None}
    if not kinds:
        return "VARCHAR"
    if kinds == {bool}:
        return "BOOLEAN"
    if kinds <= {int}:
        return "HUGEINT"
    if kinds <= {int, float}:
        return "DOUBLE"
    if kinds <= {int, Decimal}:
        return "DECIMAL(38, 10)"
    if kinds <= {datetime}:
        return "TIMESTAMP"
    if kinds <= {date}:
        return "DATE"
    return "VARCHAR"


def _load_extract(
    local: duckdb.DuckDBPyConnection,
    name: str,
    headers: list[str],
    rows: list[tuple[Any, ...]],
    types: dict[str, str],
) -> None:
    cols = ", ".join(f'"{h}" {types[h]}' for h in headers)
    local.execute(f'CREATE TABLE "{name}" ({cols})')
    if rows:
        marks = ", ".join("?" for _ in headers)
        local.executemany(f'INSERT INTO "{name}" VALUES ({marks})', [list(r) for r in rows])


def _compare_extracts_locally(
    src_ex: SqlExecutor,
    tgt_ex: SqlExecutor,
    src_sql: str,
    tgt_sql: str,
    build_compare: Callable[[str, str], str],
) -> list[dict[str, Any]]:
    """Fetch both per-side extracts and run the compare query in a local DuckDB.

    Each side's extract SQL is in its own dialect; the compare query is DuckDB SQL over the
    two loaded extracts, so cross-engine Tier 3/4 use the same matching rules as pushdown.
    """
    src_headers, src_rows = src_ex.fetch(src_sql)
    tgt_headers, tgt_rows = tgt_ex.fetch(tgt_sql)
    src_headers = [h.lower() for h in src_headers]
    tgt_headers = [h.lower() for h in tgt_headers]
    types: dict[str, str] = {}
    for idx, h in enumerate(src_headers):
        if h in ("_key_enc", "_row_hash"):
            types[h] = "VARCHAR"
        elif h.startswith("_thr_"):
            types[h] = "DOUBLE"
        else:
            src_t = _duckdb_type([r[idx] for r in src_rows])
            tgt_idx = tgt_headers.index(h)
            tgt_t = _duckdb_type([r[tgt_idx] for r in tgt_rows])
            types[h] = src_t if src_t == tgt_t else "VARCHAR"

    def _rows(headers: list[str], rows: list[tuple[Any, ...]]) -> list[tuple[Any, ...]]:
        varchar = [types[h] == "VARCHAR" for h in headers]
        return [
            tuple(
                str(v) if is_vc and v is not None and not isinstance(v, str) else v
                for v, is_vc in zip(r, varchar, strict=True)
            )
            for r in rows
        ]

    import duckdb

    local = duckdb.connect(":memory:")
    try:
        local.execute("SET TimeZone = 'UTC'")
        _load_extract(local, "__recon_src", src_headers, _rows(src_headers, src_rows), types)
        _load_extract(local, "__recon_tgt", tgt_headers, _rows(tgt_headers, tgt_rows), types)
        sql = build_compare('SELECT * FROM "__recon_src"', 'SELECT * FROM "__recon_tgt"')
        return _fetch_dicts(DuckDBExecutor(local), sql)
    finally:
        local.close()


def _run_side_pair_query(
    src_ex: SqlExecutor,
    tgt_ex: SqlExecutor,
    build_side: Callable[[Side, str], str],
    build_compare: Callable[[str, str, str], str],
) -> list[dict[str, Any]]:
    """Run a joined compare: pushed down when both sides share an engine, else locally."""
    if _same_engine(src_ex, tgt_ex):
        d = src_ex.dialect
        return _fetch_dicts(
            src_ex, build_compare(build_side("source", d), build_side("target", d), d)
        )
    return _compare_extracts_locally(
        src_ex,
        tgt_ex,
        build_side("source", src_ex.dialect),
        build_side("target", tgt_ex.dialect),
        lambda s, t: build_compare(s, t, "duckdb"),
    )


def _count_rows(
    ex: SqlExecutor,
    table: str,
    filter_sql: str | None,
    *,
    parallel_degree: int | None = None,
) -> int:
    from inf2dbt.reconcile.oracle_adapter import oracle_parallel_hint

    safe_tbl = safe_table_ref(table, ex.dialect)
    safe_flt = safe_where_filter(filter_sql, ex.dialect)
    where_sql = f" WHERE {safe_flt}" if safe_flt else ""
    hint = oracle_parallel_hint(parallel_degree, ex.dialect)
    _h, rows = ex.fetch(f"SELECT {hint}COUNT(*) FROM {safe_tbl}{where_sql}")
    return int(rows[0][0]) if rows else 0


def _run_tier_row_hash_with_thresholds(
    src_ex: SqlExecutor,
    tgt_ex: SqlExecutor,
    spec: TableReconcileSpec,
    src_cols: list[ColumnSpec],
    tgt_cols: list[ColumnSpec],
    *,
    src_filter: str | None = None,
    tgt_filter: str | None = None,
    parallel_degree: int | None = None,
) -> TierExecutionResult:
    eff_src_flt = spec.source_filter if src_filter is None else src_filter
    eff_tgt_flt = spec.target_filter if tgt_filter is None else tgt_filter
    eff_dop = spec.parallel_degree if parallel_degree is None else parallel_degree
    diff_rows = _run_side_pair_query(
        src_ex,
        tgt_ex,
        lambda side, d: build_threshold_side_query(
            spec,
            src_cols,
            tgt_cols,
            side,
            dialect=d,
            filter_sql_override=eff_src_flt if side == "source" else eff_tgt_flt,
            parallel_degree=eff_dop,
        ),
        lambda s, t, d: build_threshold_compare_query(spec, src_cols, tgt_cols, s, t, dialect=d),
    )
    mismatches = _pop_total(diff_rows)

    diags: list[ConversionDiagnostic] = []
    if mismatches > 0:
        diags.append(
            ConversionDiagnostic.from_code(
                "INF-REC-003",
                source_artifact=spec.model_name,
                message=(
                    f"Tier 3 row-hash multiset mismatch: {mismatches} unmatched row(s) "
                    f"after comparing threshold columns within tolerance "
                    f"(samples capped at sample_limit={spec.sample_limit})."
                ),
            )
        )
    return TierExecutionResult(
        model_name=spec.model_name,
        tier="row",
        verdict="PASS" if mismatches == 0 else "FAIL",
        schema_match=True,
        source_row_count=_count_rows(
            src_ex, spec.source_table, eff_src_flt, parallel_degree=eff_dop
        ),
        target_row_count=_count_rows(
            tgt_ex, spec.target_table, eff_tgt_flt, parallel_degree=eff_dop
        ),
        hash_mismatch_count=mismatches,
        sample_diffs=diff_rows,
        diagnostics=diags,
    )


def _run_tier_row_hash(
    src_ex: SqlExecutor,
    tgt_ex: SqlExecutor,
    spec: TableReconcileSpec,
    src_cols: list[ColumnSpec],
    tgt_cols: list[ColumnSpec],
    *,
    src_filter: str | None = None,
    tgt_filter: str | None = None,
    parallel_degree: int | None = None,
) -> TierExecutionResult:
    eff_src_flt = spec.source_filter if src_filter is None else src_filter
    eff_tgt_flt = spec.target_filter if tgt_filter is None else tgt_filter
    eff_dop = spec.parallel_degree if parallel_degree is None else parallel_degree
    if threshold_column_pairs(spec, src_cols, tgt_cols):
        return _run_tier_row_hash_with_thresholds(
            src_ex,
            tgt_ex,
            spec,
            src_cols,
            tgt_cols,
            src_filter=eff_src_flt,
            tgt_filter=eff_tgt_flt,
            parallel_degree=eff_dop,
        )

    if _same_engine(src_ex, tgt_ex):
        d = src_ex.dialect
        diff_sql = build_row_hash_multiset_diff_query(
            spec,
            src_cols,
            tgt_cols,
            dialect=d,
            source_filter_override=eff_src_flt,
            target_filter_override=eff_tgt_flt,
            parallel_degree=eff_dop,
        )
        summary = _fetch_one_lower(src_ex, diff_sql)
        src_cnt = int(summary.get("_source_rows", 0) or 0)
        tgt_cnt = int(summary.get("_target_rows", 0) or 0)
        mismatches = int(summary.get("_mismatched_rows", 0) or 0)
        samples: list[dict[str, Any]] = []
        if mismatches > 0 and spec.sample_limit > 0:
            samp_sql = build_row_hash_multiset_samples_query(
                spec,
                src_cols,
                tgt_cols,
                dialect=d,
                source_filter_override=eff_src_flt,
                target_filter_override=eff_tgt_flt,
                parallel_degree=eff_dop,
            )
            _h, samp_rows = src_ex.fetch(samp_sql)
            for row in samp_rows:
                samples.append(
                    {
                        "row_hash": str(row[0]),
                        "source_count": int(row[1] or 0),
                        "target_count": int(row[2] or 0),
                    }
                )
        diags: list[ConversionDiagnostic] = []
        if mismatches > 0:
            diags.append(
                ConversionDiagnostic.from_code(
                    "INF-REC-003",
                    source_artifact=spec.model_name,
                    message=(
                        f"Tier 3 row-hash multiset mismatch: {mismatches} mismatched row(s) "
                        f"across {len(samples)} sample hash bucket(s)."
                    ),
                )
            )
        return TierExecutionResult(
            model_name=spec.model_name,
            tier="row",
            verdict="PASS" if mismatches == 0 else "FAIL",
            schema_match=True,
            source_row_count=src_cnt,
            target_row_count=tgt_cnt,
            hash_mismatch_count=mismatches,
            sample_diffs=samples,
            diagnostics=diags,
        )

    def _multiset(ex: SqlExecutor, side: Side) -> dict[str, int]:
        sql = build_row_hash_multiset_query(
            spec.source_table if side == "source" else spec.target_table,
            src_cols if side == "source" else tgt_cols,
            dialect=ex.dialect,
            drop_columns=spec.drop_columns,
            threshold_columns=spec.threshold_columns,
            filter_sql=eff_src_flt if side == "source" else eff_tgt_flt,
            algorithm=spec.hash_algorithm,
            hash_expression_override=spec.hash_expression_override,
            oracle_empty_as_null=spec.oracle_empty_as_null,
            preserve_order=True,
            parallel_degree=eff_dop,
        )
        _h, rows = ex.fetch(sql)
        return {str(r[0]): int(r[1]) for r in rows}

    src_hashes = _multiset(src_ex, "source")
    tgt_hashes = _multiset(tgt_ex, "target")

    all_hashes = set(src_hashes.keys()) | set(tgt_hashes.keys())
    mismatches = 0
    samples = []
    for h in sorted(all_hashes):
        sc = src_hashes.get(h, 0)
        tc = tgt_hashes.get(h, 0)
        if sc != tc:
            mismatches += abs(sc - tc)
            if len(samples) < spec.sample_limit:
                samples.append({"row_hash": h, "source_count": sc, "target_count": tc})

    diags = []
    if mismatches > 0:
        diags.append(
            ConversionDiagnostic.from_code(
                "INF-REC-003",
                source_artifact=spec.model_name,
                message=(
                    f"Tier 3 row-hash multiset mismatch: {mismatches} mismatched row(s) "
                    f"across {len(samples)} sample hash bucket(s)."
                ),
            )
        )

    return TierExecutionResult(
        model_name=spec.model_name,
        tier="row",
        verdict="PASS" if mismatches == 0 else "FAIL",
        schema_match=True,
        source_row_count=sum(src_hashes.values()),
        target_row_count=sum(tgt_hashes.values()),
        hash_mismatch_count=mismatches,
        sample_diffs=samples,
        diagnostics=diags,
    )


def _lookup_row(
    ex: SqlExecutor,
    table: str,
    cols: list[ColumnSpec],
    keys: list[ColumnSpec],
    key_enc: str,
    *,
    filter_sql: str | None = None,
    parallel_degree: int | None = None,
) -> tuple[Any, ...] | None:
    _h, rows = ex.fetch(
        build_key_lookup_query(
            table,
            cols,
            keys,
            key_enc,
            dialect=ex.dialect,
            filter_sql=filter_sql,
            parallel_degree=parallel_degree,
        )
    )
    return rows[0] if rows else None


def _check_duplicate_join_keys(
    src_ex: SqlExecutor,
    tgt_ex: SqlExecutor,
    spec: TableReconcileSpec,
    src_keys: list[ColumnSpec],
    tgt_keys: list[ColumnSpec],
    *,
    src_filter: str | None = None,
    tgt_filter: str | None = None,
    parallel_degree: int | None = None,
) -> tuple[str | None, int]:
    """Return (error_message, total_duplicate_rows) if join keys repeat on either side."""
    eff_src_flt = spec.source_filter if src_filter is None else src_filter
    eff_tgt_flt = spec.target_filter if tgt_filter is None else tgt_filter
    eff_dop = spec.parallel_degree if parallel_degree is None else parallel_degree
    problems: list[str] = []
    total_dup_rows = 0
    for side, ex, tbl, keys, flt in (
        ("source", src_ex, spec.source_table, src_keys, eff_src_flt),
        ("target", tgt_ex, spec.target_table, tgt_keys, eff_tgt_flt),
    ):
        sql = build_duplicate_key_query(
            tbl, keys, dialect=ex.dialect, filter_sql=flt, parallel_degree=eff_dop
        )
        row = _fetch_one_lower(ex, sql)
        dup_keys = int(row.get("_dup_keys", 0) or 0)
        dup_rows = int(row.get("_dup_rows", 0) or 0)
        if dup_keys > 0:
            total_dup_rows += dup_rows
            problems.append(
                f"{side} has {dup_keys} duplicated key value(s) over {dup_rows} row(s)"
            )
    if not problems:
        return None, 0
    return (
        f"Duplicate join keys {spec.join_columns} on '{spec.model_name}': "
        + "; ".join(problems)
        + ". A keyed comparison over duplicated keys is not reliable; fix the keys or data."
    ), total_dup_rows


def _run_tier_keyed_data(
    src_ex: SqlExecutor,
    tgt_ex: SqlExecutor,
    spec: TableReconcileSpec,
    src_cols: list[ColumnSpec],
    tgt_cols: list[ColumnSpec],
    *,
    src_filter: str | None = None,
    tgt_filter: str | None = None,
    parallel_degree: int | None = None,
) -> TierExecutionResult:
    eff_src_flt = spec.source_filter if src_filter is None else src_filter
    eff_tgt_flt = spec.target_filter if tgt_filter is None else tgt_filter
    eff_dop = spec.parallel_degree if parallel_degree is None else parallel_degree
    if not spec.join_columns:
        row_res = _run_tier_row_hash(
            src_ex,
            tgt_ex,
            spec,
            src_cols,
            tgt_cols,
            src_filter=eff_src_flt,
            tgt_filter=eff_tgt_flt,
            parallel_degree=eff_dop,
        )
        row_res.tier = "data"
        return row_res

    key_pairs = key_column_pairs(spec, src_cols, tgt_cols)
    src_keys = [p[0] for p in key_pairs]
    tgt_keys = [p[1] for p in key_pairs]

    dup_msg, dup_rows = _check_duplicate_join_keys(
        src_ex,
        tgt_ex,
        spec,
        src_keys,
        tgt_keys,
        src_filter=eff_src_flt,
        tgt_filter=eff_tgt_flt,
        parallel_degree=eff_dop,
    )
    if dup_msg is not None:
        return TierExecutionResult(
            model_name=spec.model_name,
            tier="data",
            verdict="FAIL",
            schema_match=True,
            hash_mismatch_count=dup_rows,
            diagnostics=[
                ConversionDiagnostic.from_code(
                    "INF-REC-003",
                    source_artifact=spec.model_name,
                    message=dup_msg,
                )
            ],
        )

    diff_rows = _run_side_pair_query(
        src_ex,
        tgt_ex,
        lambda side, d: build_keyed_side_query(
            spec,
            src_cols,
            tgt_cols,
            side,
            dialect=d,
            filter_sql_override=eff_src_flt if side == "source" else eff_tgt_flt,
            parallel_degree=eff_dop,
        ),
        lambda s, t, d: build_keyed_compare_query(spec, src_cols, tgt_cols, s, t, dialect=d),
    )
    total_mismatches = _pop_total(diff_rows)

    for diff in diff_rows:
        key_enc = diff.pop("_key_enc", None)
        if diff.get("_diff_status") != "VALUE_MISMATCH" or not src_cols or key_enc is None:
            continue
        s_row = _lookup_row(
            src_ex,
            spec.source_table,
            src_cols,
            src_keys,
            str(key_enc),
            filter_sql=eff_src_flt,
            parallel_degree=eff_dop,
        )
        t_row = _lookup_row(
            tgt_ex,
            spec.target_table,
            tgt_cols,
            tgt_keys,
            str(key_enc),
            filter_sql=eff_tgt_flt,
            parallel_degree=eff_dop,
        )
        if s_row and t_row:
            col_diffs: dict[str, dict[str, Any]] = {}
            for idx, (sc, _tc) in enumerate(zip(src_cols, tgt_cols, strict=False)):
                if s_row[idx] != t_row[idx]:
                    col_diffs[sc.name] = {"source": s_row[idx], "target": t_row[idx]}
            diff["column_diffs"] = col_diffs

    diags: list[ConversionDiagnostic] = []
    if total_mismatches:
        diags.append(
            ConversionDiagnostic.from_code(
                "INF-REC-003",
                source_artifact=spec.model_name,
                message=(
                    f"Tier 4 keyed data diff detected {total_mismatches} mismatched key(s) "
                    f"({len(diff_rows)} sample(s), capped at sample_limit={spec.sample_limit})."
                ),
            )
        )

    return TierExecutionResult(
        model_name=spec.model_name,
        tier="data",
        verdict="PASS" if not total_mismatches else "FAIL",
        schema_match=True,
        hash_mismatch_count=total_mismatches,
        sample_diffs=diff_rows,
        diagnostics=diags,
    )


def _not_run_result(
    spec: TableReconcileSpec,
    tier: str,
    reason: str,
    *,
    code: str = "INF-REC-003",
    schema_match: bool = True,
    severity: ErrorSeverity = ErrorSeverity.WARNING,
) -> TierExecutionResult:
    """Record a requested tier that compared nothing, so the suite cannot pass silently."""
    return TierExecutionResult(
        model_name=spec.model_name,
        tier=tier,
        verdict="NOT_RUN",
        schema_match=schema_match,
        diagnostics=[
            ConversionDiagnostic.from_code(
                code,
                source_artifact=spec.model_name,
                severity=severity,
                message=f"Tier '{tier}' not run for model '{spec.model_name}': {reason}",
            )
        ],
    )


def _apply_zero_row_rule(spec: TableReconcileSpec, res: TierExecutionResult) -> TierExecutionResult:
    """A passing count/row/data tier that compared no rows on either side is NOT_RUN.

    Two empty sides agree trivially (empty tables, a '1 = 0' filter, a window with no data),
    so the tier proves nothing unless the table declares expected_empty with a reason.
    """
    if res.verdict not in _PASSING_VERDICTS:
        return res
    src, tgt = res.source_row_count, res.target_row_count
    if src is None and tgt is None:
        reason = "the tier did not report how many rows it compared."
    elif not src and not tgt:
        if spec.expected_empty:
            res.expected_empty = True
            return res
        reason = (
            "it compared zero rows on both sides, which proves nothing (empty tables, a "
            "filter or partition window that selects no rows). If the table is expected to "
            "be empty, declare expected_empty: true with expected_empty_reason."
        )
    else:
        return res
    out = _not_run_result(
        spec, res.tier, reason, code="INF-REC-005", severity=ErrorSeverity.ERROR
    )
    out.source_row_count = src
    out.target_row_count = tgt
    out.partition_windows = res.partition_windows
    return out


def _dialect_conflict(spec: TableReconcileSpec, side: Side, ex: SqlExecutor) -> str | None:
    """Reason why an executor cannot run this side's configured dialect, else None.

    A DuckDB executor may read any configured dialect: the table is then local to DuckDB
    or attached to it, and DuckDB SQL is the right SQL. Any other engine must match.
    """
    configured = normalize_dialect(spec.source_dialect if side == "source" else spec.target_dialect)
    actual = normalize_dialect(ex.dialect)
    if actual == "duckdb" or actual == configured:
        return None
    return (
        f"{side} executor runs '{actual}' SQL but {side}_dialect is '{configured}'; "
        f"configure {side}_dialect to match the engine that holds the {side} table."
    )


def _validate_spec_safety(
    spec: TableReconcileSpec,
    src_ex: SqlExecutor,
    tgt_ex: SqlExecutor,
    *,
    suite: ReconcileSuiteConfig | None = None,
) -> tuple[str | None, str | None, list[PartitionWindow | None]]:
    """Validate table identifiers, WHERE filters, partition window, and self-compare guard."""
    eff_pkey = (
        spec.partition_key or (suite.partition_key if suite is not None else None) or ""
    ).strip() or None
    raw_win = (
        spec.partition_window
        if spec.partition_window is not None
        else (suite.partition_window if suite is not None else None)
    )
    try:
        src_ref = safe_table_ref(spec.source_table, src_ex.dialect)
        tgt_ref = safe_table_ref(spec.target_table, tgt_ex.dialect)
        src_flt = safe_where_filter(spec.source_filter, src_ex.dialect)
        tgt_flt = safe_where_filter(spec.target_filter, tgt_ex.dialect)
        win = parse_partition_window(raw_win)
        if win is not None and not eff_pkey:
            raise UnsafeReconcileConfigError(
                "partition_window requires partition_key to be configured"
            )
        if eff_pkey:
            safe_column_ref(eff_pkey, src_ex.dialect)
            col_map = {k.lower(): v for k, v in spec.column_mapping.items()}
            tgt_key = col_map.get(unquote_identifier(eff_pkey).lower(), eff_pkey)
            safe_column_ref(tgt_key, tgt_ex.dialect)
        slices: list[PartitionWindow | None] = (
            list(expand_partition_windows(win)) if win is not None else [None]
        )
    except UnsafeReconcileConfigError as exc:
        safe = sanitize_diagnostic_text(str(exc))
        return f"Unsafe reconcile config for '{spec.model_name}': {safe}", None, [None]
    if spec.hash_algorithm == "ora_hash" and (
        normalize_dialect(src_ex.dialect) != "oracle"
        or normalize_dialect(tgt_ex.dialect) != "oracle"
    ):
        return (
            f"Unsafe reconcile config for '{spec.model_name}': hash_algorithm 'ora_hash' is "
            "only supported with the Oracle dialect.",
            None,
            [None],
        )
    if _same_engine(src_ex, tgt_ex) and src_ref.lower() == tgt_ref.lower() and (src_flt or "") == (
        tgt_flt or ""
    ):
        return (
            f"Unsafe reconcile config for '{spec.model_name}': source_table and target_table "
            f"are the same relation ({src_ref}) with identical filters; a self-compare "
            "always passes.",
            None,
            [None],
        )
    if any(not str(k).strip() for k in spec.join_columns):
        return (
            f"Unsafe reconcile config for '{spec.model_name}': "
            "join_columns contains an empty name.",
            None,
            [None],
        )
    if spec.sample_limit < 0:
        return (
            f"Unsafe reconcile config for '{spec.model_name}': sample_limit must be >= 0.",
            None,
            [None],
        )
    return None, eff_pkey, slices


def _canonical_filter(filter_sql: str | None, dialect: str) -> str | None:
    """Filter in one canonical form; None when it is empty or always true ('1 = 1')."""
    safe = safe_where_filter(filter_sql, dialect)
    if safe is None:
        return None
    d = normalize_dialect(dialect)
    try:
        tree = simplify(sqlglot.parse_one(safe, read=d))
    except (ParseError, TokenError, ValueError):
        return safe
    if isinstance(tree, exp.Boolean) and tree.this is True:
        return None
    return tree.sql(dialect=d)


_HASH_PROBE_PAYLOADS = ("0|alpha|x", "1|bravo|y", "2|delta|z")


def _probe_hash_override(ex: SqlExecutor, override: str) -> None:
    """Raise UnsafeReconcileConfigError when the override is constant or NULL on probe rows."""
    d = normalize_dialect(ex.dialect)
    exprs = [
        override.replace(HASH_PAYLOAD_PLACEHOLDER, sql_string_literal(p, d))
        for p in _HASH_PROBE_PAYLOADS
    ]
    select = ", ".join(
        f"{e} AS {quote_identifier(f'h{i}', d)}" for i, e in enumerate(exprs)
    )
    sql = f"SELECT {select}" + (" FROM DUAL" if d == "oracle" else "")
    try:
        _h, rows = ex.fetch(sql)
    except Exception as exc:
        raise UnsafeReconcileConfigError(
            "hash_expression_override does not run on the "
            f"{d} engine: {sanitize_diagnostic_text(str(exc))[:200]}"
        ) from None
    values = [None if v is None else str(v) for v in (rows[0] if rows else ())]
    if len(values) != len(exprs) or None in values or len(set(values)) < len(values):
        raise UnsafeReconcileConfigError(
            "hash_expression_override returns the same value (or NULL) for different rows, "
            "so every row would hash alike and differences would hide"
        )


def _check_comparison_is_bound(
    spec: TableReconcileSpec,
    src_ex: SqlExecutor,
    tgt_ex: SqlExecutor,
) -> tuple[str | None, str | None]:
    """(unsafe_message, same_relation_note) for comparisons that cannot prove anything.

    Rejects a self-compare that the catalog can prove (one object under two names, or a view
    that reads the other side) and a hash_expression_override that is not a safe, non-constant
    function of {payload}. A shared relation with filters that really differ is allowed and
    returned as a note for the evidence limits.
    """
    prefix = f"Unsafe reconcile config for '{spec.model_name}'"
    override = spec.hash_expression_override
    if override is not None:
        try:
            for ex in (src_ex,) if src_ex is tgt_ex else (src_ex, tgt_ex):
                check_hash_expression_override(override, ex.dialect)
                _probe_hash_override(ex, override)
        except UnsafeReconcileConfigError as exc:
            return f"{prefix}: {sanitize_diagnostic_text(str(exc))}", None
    finding = find_self_compare(src_ex, tgt_ex, spec.source_table, spec.target_table)
    if finding is None:
        return None, None
    if not finding.same_relation:
        return f"{prefix}: {finding.message}; a self-compare always passes.", None
    src_flt = _canonical_filter(spec.source_filter, src_ex.dialect)
    tgt_flt = _canonical_filter(spec.target_filter, tgt_ex.dialect)
    if src_flt == tgt_flt:
        return (
            f"{prefix}: {finding.message} with equivalent filters; a self-compare always "
            "passes.",
            None,
        )
    return None, f"{finding.message}; source_filter and target_filter alone tell the rows apart"


def _evidence_limits(
    spec: TableReconcileSpec,
    *,
    partition_key: str | None,
    window_label: str | None,
    same_relation_note: str | None,
) -> list[dict[str, str]]:
    """Every option of this comparison that narrows or weakens the evidence."""
    limits: list[dict[str, str]] = []

    def add(kind: str, detail: str) -> None:
        limits.append({"kind": kind, "detail": sanitize_diagnostic_text(detail)})

    if spec.source_filter and spec.source_filter.strip():
        add("source_filter", spec.source_filter.strip())
    if spec.target_filter and spec.target_filter.strip():
        add("target_filter", spec.target_filter.strip())
    if window_label:
        add("partition_window", f"{partition_key} in [{window_label})")
    if spec.drop_columns:
        add("drop_columns", ", ".join(spec.drop_columns))
    for col in sorted(spec.threshold_columns, key=str.lower):
        rule = spec.threshold_columns[col]
        if rule.is_nonzero:
            add("tolerance", f"{col}: {rule.describe()}")
    if spec.hash_expression_override:
        add("hash_expression_override", spec.hash_expression_override)
    if spec.hash_algorithm == "ora_hash":
        add("hash_algorithm", "ora_hash is a 32-bit hash; collisions can hide row differences")
    if spec.expected_empty:
        add("expected_empty", spec.expected_empty_reason or "")
    if same_relation_note:
        add("same_relation", same_relation_note)
    return limits


def _merge_slice_tier_results(
    spec: TableReconcileSpec,
    tier_name: str,
    slice_pairs: list[tuple[str, TierExecutionResult]],
) -> TierExecutionResult:
    """Fold per-partition-slice TierExecutionResults into one canonical tier verdict."""
    labels = [lbl for lbl, _ in slice_pairs]
    verdicts = [res.verdict for _, res in slice_pairs]
    if any(v == "FAIL" for v in verdicts):
        verdict: Verdict = "FAIL"
    elif not verdicts or any(v == "NOT_RUN" for v in verdicts):
        verdict = "NOT_RUN"
    elif any(v == "WARN" for v in verdicts):
        verdict = "WARN"
    else:
        verdict = "PASS"

    src_counts = [r.source_row_count for _, r in slice_pairs if r.source_row_count is not None]
    tgt_counts = [r.target_row_count for _, r in slice_pairs if r.target_row_count is not None]
    agg_deltas: dict[str, float] = {}
    samples: list[dict[str, Any]] = []
    diags: list[ConversionDiagnostic] = []
    for label, res in slice_pairs:
        for k, v in res.aggregate_deltas.items():
            agg_deltas[f"[{label}] {k}"] = v
        for d in res.diagnostics:
            diags.append(d.model_copy(update={"message": f"[partition {label}] {d.message}"}))
        for sample in res.sample_diffs:
            if len(samples) < spec.sample_limit:
                tagged = dict(sample)
                tagged["_partition_window"] = label
                samples.append(tagged)

    return TierExecutionResult(
        model_name=spec.model_name,
        tier=tier_name,
        verdict=verdict,
        schema_match=all(r.schema_match for _, r in slice_pairs),
        source_row_count=sum(src_counts) if src_counts else None,
        target_row_count=sum(tgt_counts) if tgt_counts else None,
        hash_mismatch_count=sum(r.hash_mismatch_count for _, r in slice_pairs),
        aggregate_deltas=agg_deltas,
        sample_diffs=samples,
        partition_windows=labels,
        diagnostics=diags,
        fingerprint_aggregates=_merge_fingerprint_aggregates(
            [r.fingerprint_aggregates for _, r in slice_pairs]
        ),
    )


def _check_partition_key_present(
    spec: TableReconcileSpec,
    partition_key: str,
    raw_src_cols: list[ColumnSpec],
    raw_tgt_cols: list[ColumnSpec],
) -> str | None:
    src_names = {unquote_identifier(c.name).lower() for c in raw_src_cols}
    tgt_names = {unquote_identifier(c.name).lower() for c in raw_tgt_cols}
    key_lower = unquote_identifier(partition_key).lower()
    col_map = {k.lower(): v for k, v in spec.column_mapping.items()}
    tgt_key = unquote_identifier(col_map.get(key_lower, partition_key)).lower()
    missing: list[str] = []
    if key_lower not in src_names:
        missing.append(f"source column '{partition_key}'")
    if tgt_key not in tgt_names:
        missing.append(f"target column '{col_map.get(key_lower, partition_key)}'")
    if missing:
        return (
            f"partition_key not found on '{spec.model_name}': missing {', '.join(missing)}."
        )
    return None


def run_reconciliation(
    suite: ReconcileSuiteConfig,
    executors: ExecutorFactory,
    *,
    tier: ReconcileTier | None = None,
    engine_name: str = "duckdb",
) -> ReconcileSuiteResult:
    """Execute 4-tier progressive reconciliation with one SqlExecutor per side.

    executors(spec, "source" | "target") returns the engine for that side. Per-side SQL
    (schema, count, row multiset, keyed and threshold extracts) is generated in that
    executor's dialect. Joined compares (Tier 3 multiset/threshold, Tier 4) run pushed down
    when both sides return the same executor, else on the two extracts in a local DuckDB.
    Partition windows with granularity slice execution one window at a time and aggregate
    results into one canonical verdict per (model, tier).
    """
    effective_tier = tier or suite.tier
    tiers_to_run = (
        ["schema", "count", "row", "data"]
        if effective_tier == "all"
        else [effective_tier]
    )
    suite_result = ReconcileSuiteResult(engine=engine_name)

    def _record(res: TierExecutionResult) -> None:
        suite_result.tier_results.append(res)
        suite_result.diagnostics.extend(res.diagnostics)

    def _reject(spec: TableReconcileSpec, message: str) -> None:
        for requested in tiers_to_run:
            _record(
                _not_run_result(
                    spec, requested, message, code="INF-REC-004", severity=ErrorSeverity.ERROR
                )
            )

    for spec in suite.tables:
        evidence = ModelEvidence(
            model_name=spec.model_name,
            limits=_evidence_limits(
                spec, partition_key=None, window_label=None, same_relation_note=None
            ),
            expected_empty=spec.expected_empty,
        )
        suite_result.evidence[spec.model_name] = evidence
        src_ex = executors(spec, "source")
        tgt_ex = executors(spec, "target")
        conflict = _dialect_conflict(spec, "source", src_ex) or _dialect_conflict(
            spec, "target", tgt_ex
        )
        if conflict:
            for requested in tiers_to_run:
                _record(_not_run_result(spec, requested, conflict))
            continue

        safety_err, eff_pkey, slices = _validate_spec_safety(spec, src_ex, tgt_ex, suite=suite)
        if safety_err:
            _reject(spec, safety_err)
            continue
        bound_err, same_relation_note = _check_comparison_is_bound(spec, src_ex, tgt_ex)
        window_label = (
            f"{slices[0].start}..{slices[-1].end}"
            if slices and slices[0] is not None and slices[-1] is not None
            else None
        )
        evidence.cycle_window = window_label
        evidence.limits = _evidence_limits(
            spec,
            partition_key=eff_pkey,
            window_label=window_label,
            same_relation_note=same_relation_note,
        )
        if bound_err:
            _reject(spec, bound_err)
            continue

        eff_dop = (
            spec.parallel_degree if spec.parallel_degree is not None else suite.parallel_degree
        )
        done_tiers: set[str] = set()
        try:
            schema_res, aligned_src, aligned_tgt, raw_src, raw_tgt = _run_tier_schema_with_raw(
                src_ex, tgt_ex, spec
            )
            if schema_res.schema_match and not aligned_src:
                _reject(
                    spec,
                    f"Unsafe reconcile config for '{spec.model_name}': no column is left to "
                    "compare after drop_columns, so every row would match.",
                )
                continue

            if "schema" in tiers_to_run:
                _record(schema_res)
                done_tiers.add("schema")

            if not schema_res.schema_match:
                if "schema" not in tiers_to_run:
                    suite_result.diagnostics.extend(schema_res.diagnostics)
                for skipped in (t for t in tiers_to_run if t != "schema"):
                    _record(
                        _not_run_result(
                            spec,
                            skipped,
                            "Tier 1 schema mismatch (INF-REC-001) blocks downstream tiers.",
                            code="INF-REC-001",
                            schema_match=False,
                        )
                    )
                continue

            if eff_pkey and slices != [None]:
                pkey_err = _check_partition_key_present(spec, eff_pkey, raw_src, raw_tgt)
                if pkey_err:
                    for pending in (t for t in tiers_to_run if t not in done_tiers):
                        _record(_not_run_result(spec, pending, pkey_err, code="INF-REC-001"))
                    continue

            downstream = [t for t in tiers_to_run if t != "schema"]
            if not downstream:
                continue

            per_tier_slices: dict[str, list[tuple[str, TierExecutionResult]]] = {
                t: [] for t in downstream
            }
            for slice_win in slices:
                eff_src_flt, eff_tgt_flt = resolve_effective_filters(
                    spec,
                    source_dialect=src_ex.dialect,
                    target_dialect=tgt_ex.dialect,
                    source_columns=raw_src,
                    target_columns=raw_tgt,
                    partition_key_override=eff_pkey,
                    window_override=slice_win,
                )
                label = slice_win.label if slice_win is not None else ""
                if "count" in downstream:
                    per_tier_slices["count"].append(
                        (
                            label,
                            _run_tier_count(
                                src_ex,
                                tgt_ex,
                                spec,
                                aligned_src,
                                aligned_tgt,
                                src_filter=eff_src_flt,
                                tgt_filter=eff_tgt_flt,
                                parallel_degree=eff_dop,
                            ),
                        )
                    )
                if "row" in downstream:
                    per_tier_slices["row"].append(
                        (
                            label,
                            _run_tier_row_hash(
                                src_ex,
                                tgt_ex,
                                spec,
                                aligned_src,
                                aligned_tgt,
                                src_filter=eff_src_flt,
                                tgt_filter=eff_tgt_flt,
                                parallel_degree=eff_dop,
                            ),
                        )
                    )
                if "data" in downstream:
                    per_tier_slices["data"].append(
                        (
                            label,
                            _run_tier_keyed_data(
                                src_ex,
                                tgt_ex,
                                spec,
                                aligned_src,
                                aligned_tgt,
                                src_filter=eff_src_flt,
                                tgt_filter=eff_tgt_flt,
                                parallel_degree=eff_dop,
                            ),
                        )
                    )

                slice_results = [per_tier_slices[t][-1][1] for t in downstream]
                known = next(
                    (
                        (r.source_row_count, r.target_row_count)
                        for r in slice_results
                        if r.source_row_count is not None and r.target_row_count is not None
                    ),
                    None,
                )
                for r in slice_results:
                    if r.verdict in _PASSING_VERDICTS and (
                        r.source_row_count is None or r.target_row_count is None
                    ):
                        if known is None:
                            known = (
                                _count_rows(
                                    src_ex, spec.source_table, eff_src_flt, parallel_degree=eff_dop
                                ),
                                _count_rows(
                                    tgt_ex, spec.target_table, eff_tgt_flt, parallel_degree=eff_dop
                                ),
                            )
                        r.source_row_count, r.target_row_count = known

            compared_rows = 0
            for tname in downstream:
                pairs = per_tier_slices[tname]
                if len(pairs) == 1:
                    lbl, final = pairs[0]
                    if lbl:
                        final.partition_windows = [lbl]
                else:
                    final = _merge_slice_tier_results(spec, tname, pairs)
                if tname == "count":
                    evidence.data_fingerprint = data_fingerprint(final.fingerprint_aggregates)
                compared_rows = max(
                    compared_rows, final.source_row_count or 0, final.target_row_count or 0
                )
                _record(_apply_zero_row_rule(spec, final))
                done_tiers.add(tname)
            if spec.expected_empty and compared_rows:
                suite_result.diagnostics.append(
                    ConversionDiagnostic.from_code(
                        "INF-REC-005",
                        source_artifact=spec.model_name,
                        severity=ErrorSeverity.WARNING,
                        message=(
                            f"Model '{spec.model_name}' declares expected_empty but compared "
                            f"{compared_rows} row(s); review the declaration."
                        ),
                    )
                )
        except (OracleReconcileError, UnsafeReconcileConfigError, *_duckdb_error_types()) as exc:
            safe_err = sanitize_diagnostic_text(str(exc))[:400]
            for pending in (t for t in tiers_to_run if t not in done_tiers):
                _record(_not_run_result(spec, pending, safe_err))

    return suite_result


def _suite_with_oracle_defaults(suite: ReconcileSuiteConfig) -> ReconcileSuiteConfig:
    """Default unconfigured table dialects to 'oracle' when executing on the oracle engine."""
    updated_tables: list[TableReconcileSpec] = []
    for spec in suite.tables:
        updates: dict[str, Any] = {}
        if "source_dialect" not in spec.model_fields_set:
            updates["source_dialect"] = "oracle"
        if "target_dialect" not in spec.model_fields_set:
            updates["target_dialect"] = "oracle"
        updated_tables.append(spec.model_copy(update=updates) if updates else spec)
    return suite.model_copy(update={"tables": updated_tables})


def run_oracle_reconciliation(
    suite: ReconcileSuiteConfig,
    *,
    connection: Any | None = None,
    executor: SqlExecutor | None = None,
    executors: ExecutorFactory | None = None,
    tier: ReconcileTier | None = None,
) -> ReconcileSuiteResult:
    """Mode B (Exadata 19c): Execute 4-tier reconciliation pushed down to Oracle SQL.

    When source and target share one Oracle DSN (standard Exadata dual-run topology), a
    single shared OracleExecutor is used so Tier 2 aggregates, Tier 3 row-hash multisets,
    and Tier 4 keyed diffs execute entirely in-database with zero bulk row transfer.
    """
    eff_suite = _suite_with_oracle_defaults(suite)
    effective_tier = tier or eff_suite.tier
    tiers_to_run = (
        ["schema", "count", "row", "data"]
        if effective_tier == "all"
        else [effective_tier]
    )

    if executors is not None:
        return run_reconciliation(eff_suite, executors, tier=tier, engine_name="oracle")

    if executor is not None:
        return run_reconciliation(
            eff_suite, lambda _spec, _side: executor, tier=tier, engine_name="oracle"
        )

    if connection is not None:
        shared = OracleExecutor(connection, owns_connection=False)
        shared.init_session(parallel_degree=eff_suite.parallel_degree, pin_utc=True)
        return run_reconciliation(
            eff_suite, lambda _spec, _side: shared, tier=tier, engine_name="oracle"
        )

    def _fail_not_run(reason: str) -> ReconcileSuiteResult:
        res = ReconcileSuiteResult(engine="oracle")
        for spec in eff_suite.tables:
            for req in tiers_to_run:
                tr = _not_run_result(spec, req, reason)
                res.tier_results.append(tr)
                res.diagnostics.extend(tr.diagnostics)
        return res

    src_cfg = resolve_oracle_connection_config(
        dsn=eff_suite.oracle_source_dsn or eff_suite.oracle_dsn,
        side="source" if eff_suite.oracle_source_dsn else None,
        user=eff_suite.oracle_user,
        password_env=eff_suite.oracle_password_env,
        wallet_dir=eff_suite.oracle_wallet_dir,
        parallel_degree=eff_suite.parallel_degree,
    )
    tgt_cfg = resolve_oracle_connection_config(
        dsn=eff_suite.oracle_target_dsn or eff_suite.oracle_dsn,
        side="target" if eff_suite.oracle_target_dsn else None,
        user=eff_suite.oracle_user,
        password_env=eff_suite.oracle_password_env,
        wallet_dir=eff_suite.oracle_wallet_dir,
        parallel_degree=eff_suite.parallel_degree,
    )
    if src_cfg is None or tgt_cfg is None:
        return _fail_not_run(
            "Oracle DSN not configured; set oracle_dsn in reconcile_config.yml, pass "
            "--oracle-dsn, or export INF2DBT_ORACLE_DSN / ORACLE_DSN."
        )

    opened: list[OracleExecutor] = []
    try:
        src_ex = connect_oracle(src_cfg)
        opened.append(src_ex)
        if src_cfg.dsn == tgt_cfg.dsn and src_cfg.user == tgt_cfg.user:
            tgt_ex = src_ex
        else:
            tgt_ex = connect_oracle(tgt_cfg)
            opened.append(tgt_ex)
        return run_reconciliation(
            eff_suite,
            lambda _spec, side: src_ex if side == "source" else tgt_ex,
            tier=tier,
            engine_name="oracle",
        )
    except (OracleDriverUnavailableError, OracleReconcileError) as exc:
        return _fail_not_run(sanitize_diagnostic_text(str(exc))[:400])
    finally:
        for ex in opened:
            ex.close()


def run_duckdb_reconciliation(
    suite: ReconcileSuiteConfig,
    *,
    con: duckdb.DuckDBPyConnection | None = None,
    tier: ReconcileTier | None = None,
) -> ReconcileSuiteResult:
    """Mode B: Execute 4-tier progressive reconciliation directly via DuckDB pushdown.

    Both tables are read through one DuckDB connection (local or attached tables), so all
    SQL is DuckDB SQL. The session TimeZone is pinned to UTC for the run and then restored.
    """
    import duckdb

    owns_con = con is None
    conn = con or duckdb.connect(suite.duckdb_path or ":memory:")
    shared = DuckDBExecutor(conn)
    try:
        with _utc_session(conn):
            return run_reconciliation(suite, lambda _spec, _side: shared, tier=tier)
    finally:
        if owns_con:
            conn.close()


def _apply_sample_masking(result: ReconcileSuiteResult, *, show_sample_values: bool) -> None:
    if show_sample_values:
        return
    for tr in result.tier_results:
        if tr.sample_diffs and not tr.samples_masked:
            tr.sample_diffs = mask_sample_diffs(tr.sample_diffs)
            tr.samples_masked = True


def execute_reconcile_suite(
    suite: ReconcileSuiteConfig,
    *,
    engine: ReconcileEngine | None = None,
    tier: ReconcileTier | None = None,
    con: duckdb.DuckDBPyConnection | None = None,
    oracle_connection: Any | None = None,
    oracle_executor: SqlExecutor | None = None,
    show_sample_values: bool = False,
) -> ReconcileSuiteResult:
    """Dispatch reconciliation to Mode A (audit-helper-ext) or Mode B (oracle/reladiff/DuckDB)."""
    effective_engine = engine or suite.engine

    if effective_engine == "oracle":
        res = run_oracle_reconciliation(
            suite,
            connection=oracle_connection,
            executor=oracle_executor,
            tier=tier,
        )
        _apply_sample_masking(res, show_sample_values=show_sample_values)
        return res

    if effective_engine == "audit-helper-ext":
        files = generate_audit_helper_ext_files(suite)
        tier_results = [
            _not_run_result(
                spec,
                "audit-helper-ext",
                "Mode A generated dbt-audit-helper-ext analyses only; run them with dbt "
                "and review the results to establish parity.",
            )
            for spec in suite.tables
        ]
        return ReconcileSuiteResult(
            engine="audit-helper-ext",
            tier_results=tier_results,
            emitted_files=files,
            diagnostics=[d for r in tier_results for d in r.diagnostics],
        )

    if effective_engine == "reladiff":
        result = ReconcileSuiteResult(engine="reladiff")
        for spec in suite.tables:
            rd = run_reladiff(spec, show_sample_values=show_sample_values)
            result.diagnostics.extend(rd.diagnostics)
            if rd.reladiff_available:
                result.evidence[spec.model_name] = ModelEvidence(
                    model_name=spec.model_name,
                    limits=_evidence_limits(
                        spec, partition_key=None, window_label=None, same_relation_note=None
                    ),
                    expected_empty=spec.expected_empty,
                )
                result.tier_results.append(
                    TierExecutionResult(
                        model_name=spec.model_name,
                        tier="data",
                        verdict="PASS" if rd.matched else "FAIL",
                        schema_match=True,
                        hash_mismatch_count=rd.mismatch_count,
                        sample_diffs=[{"line": ln} for ln in rd.sample_lines],
                        samples_masked=not show_sample_values,
                        diagnostics=rd.diagnostics,
                    )
                )
                for skipped in ("schema", "count", "row"):
                    not_run = _not_run_result(
                        spec,
                        skipped,
                        "the reladiff engine does not check this tier; run duckdb or oracle.",
                    )
                    result.tier_results.append(not_run)
                    result.diagnostics.extend(not_run.diagnostics)
            elif con is not None or suite.duckdb_path:
                fallback = run_duckdb_reconciliation(
                    suite.model_copy(update={"tables": [spec]}),
                    con=con,
                    tier=tier,
                )
                _apply_sample_masking(fallback, show_sample_values=show_sample_values)
                result.tier_results.extend(fallback.tier_results)
                result.diagnostics.extend(fallback.diagnostics)
                result.evidence.update(fallback.evidence)
            else:
                not_run = _not_run_result(
                    spec,
                    "data",
                    "reladiff CLI is not installed and no DuckDB connection or duckdb_path "
                    "is configured for the fallback.",
                )
                result.tier_results.append(not_run)
                result.diagnostics.extend(not_run.diagnostics)
        return result

    res = run_duckdb_reconciliation(suite, con=con, tier=tier)
    _apply_sample_masking(res, show_sample_values=show_sample_values)
    return res
