"""Hardened 4-tier progressive reconciliation runner (Mode A audit-helper + Mode B DuckDB/Oracle/reladiff)."""

from __future__ import annotations

import hashlib
import json
import re
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, Protocol

import sqlglot
from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlglot import exp
from sqlglot.errors import ParseError, TokenError
from sqlglot.optimizer.simplify import simplify

from odi2dbt.convert.dbt_emitter import emit_files
from odi2dbt.convert.egress_guard import sanitize_diagnostic_text
from odi2dbt.core.strict_yaml import load_yaml_strict
from odi2dbt.models.diagnostics import ConversionDiagnostic, ErrorSeverity
from odi2dbt.reconcile.canonicalizer import (
    ColumnSpec,
    HashAlgorithm,
    classify_type_family,
    compatible_families,
    numeric_scale,
    quote_ident,
)
from odi2dbt.reconcile.oracle_adapter import (
    OracleDriverUnavailableError,
    OracleExecutor,
    OracleReconcileError,
    connect_oracle,
    resolve_oracle_connection_config,
)
from odi2dbt.reconcile.query_builder import (
    DEFAULT_MAX_PCT_TOL,
    PCT_TOL_CEILING,
    PartitionWindow,
    ReconcileConfigDigest,
    ThresholdRule,
    UnsafeReconcileConfigError,
    build_count_and_agg_sql,
    build_duplicate_key_sql,
    build_keyed_diff_sql,
    build_partition_predicate,
    build_row_hash_diff_sql,
    build_schema_introspection_sql,
    combine_filters,
    expand_partition_windows,
    parse_partition_window,
    reconcile_config_digest_of,
    safe_column_ref,
    safe_table_ref,
    safe_where_filter,
)
from odi2dbt.reconcile.reladiff_adapter import (
    build_audit_helper_test_file,
    is_reladiff_available,
    run_reladiff_table,
)
from odi2dbt.reconcile.relation_identity import find_self_compare

ReconcileTier = Literal["schema", "count", "row", "data", "all"]
ReconcileEngine = Literal["duckdb", "audit-helper", "reladiff", "oracle"]
Verdict = Literal["PASS", "FAIL", "NOT_RUN"]

_ALL_TIERS: tuple[Literal["schema", "count", "row", "data"], ...] = ("schema", "count", "row", "data")


class SqlExecutor(Protocol):
    """Runs reconciliation SQL on one engine (DuckDB or Oracle Exadata 19c)."""

    @property
    def dialect(self) -> str: ...

    def fetch(self, sql: str) -> tuple[list[str], list[tuple[Any, ...]]]:
        """Execute sql and return (column names, rows)."""
        ...


@dataclass
class DuckDBExecutor:
    """SqlExecutor over a DuckDB connection."""

    con: duckdb.DuckDBPyConnection
    dialect: str = "duckdb"

    def fetch(self, sql: str) -> tuple[list[str], list[tuple[Any, ...]]]:
        rel = self.con.execute(sql)
        headers = [str(d[0]) for d in rel.description or []]
        return headers, [tuple(r) for r in rel.fetchall()]


class ColumnThresholdConfig(BaseModel):
    """Numeric tolerance for one column. Negative and non-finite values are rejected."""

    model_config = ConfigDict(extra="forbid")

    abs_tol: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    pct_tol: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    reason: str | None = None

    @property
    def is_nonzero(self) -> bool:
        return bool(self.abs_tol) or bool(self.pct_tol)

    def describe(self) -> str:
        parts = []
        if self.abs_tol is not None:
            parts.append(f"abs_tol={self.abs_tol:.15g}")
        if self.pct_tol is not None:
            parts.append(f"pct_tol={self.pct_tol:.15g}%")
        text = ", ".join(parts) or "exact"
        return f"{text} (reason: {self.reason.strip()})" if self.reason else text


class ReconcileTableConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    model_name: str
    source_table: str
    target_table: str
    join_columns: list[str] = Field(default_factory=list)
    column_mapping: dict[str, str] = Field(default_factory=dict)
    thresholds: dict[str, ColumnThresholdConfig] = Field(default_factory=dict)
    where_filter: str | None = None
    source_filter: str | None = None
    target_filter: str | None = None
    partition_key: str | None = None
    partition_window: PartitionWindow | str | None = None
    hash_algorithm: HashAlgorithm = "sha256"
    parallel_degree: int | None = Field(default=None, ge=1, le=128)
    sample_limit: int = 50
    dual_run_cycles_required: int = Field(default=2, ge=1)
    expected_empty: bool = False
    expected_empty_reason: str | None = None

    @model_validator(mode="after")
    def _check_evidence_options(self) -> ReconcileTableConfig:
        reason = (self.expected_empty_reason or "").strip()
        if self.expected_empty and not reason:
            raise ValueError(
                f"Model '{self.model_name}': expected_empty: true needs expected_empty_reason "
                "(why an empty table is the correct result)."
            )
        if reason and not self.expected_empty:
            raise ValueError(
                f"Model '{self.model_name}': expected_empty_reason is set but expected_empty "
                "is not true."
            )
        for col, rule in self.thresholds.items():
            if rule.abs_tol and not (rule.reason or "").strip():
                raise ValueError(
                    f"Model '{self.model_name}': thresholds.{col} has a non-zero abs_tol "
                    "without a reason; abs_tol has no relative bound, so state why it is safe."
                )
        return self


class ReconcileSuiteConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    engine: ReconcileEngine = "duckdb"
    tier: ReconcileTier = "all"
    dialect: str = "duckdb"
    duckdb_path: str | None = None
    oracle_dsn: str | None = None
    oracle_source_dsn: str | None = None
    oracle_target_dsn: str | None = None
    oracle_user: str | None = None
    oracle_password_env: str | None = None
    oracle_wallet_dir: str | None = None
    parallel_degree: int | None = Field(default=None, ge=1, le=128)
    partition_key: str | None = None
    partition_window: PartitionWindow | str | None = None
    source_uri: str | None = None
    target_uri: str | None = None
    dbt_dir: str | None = None
    dual_run_cycles_required: int = Field(default=2, ge=1)
    max_pct_tol: float = Field(
        default=DEFAULT_MAX_PCT_TOL, ge=0, le=PCT_TOL_CEILING, allow_inf_nan=False
    )
    tables: list[ReconcileTableConfig] = Field(default_factory=list)

    @model_validator(mode="after")
    def _check_tolerance_bounds(self) -> ReconcileSuiteConfig:
        for tbl in self.tables:
            for col, rule in tbl.thresholds.items():
                if rule.pct_tol is not None and rule.pct_tol > self.max_pct_tol:
                    raise ValueError(
                        f"Model '{tbl.model_name}': thresholds.{col}.pct_tol "
                        f"{rule.pct_tol:g} exceeds max_pct_tol {self.max_pct_tol:g}; raise "
                        f"max_pct_tol (at most {PCT_TOL_CEILING:g}) only after review."
                    )
        return self

    @staticmethod
    def _read_yaml(path: Path) -> dict[str, Any]:
        data = load_yaml_strict(path) or {}
        if not isinstance(data, dict):
            raise ValueError(f"Reconcile config YAML '{path}' must be a mapping.")
        return data

    @classmethod
    def from_yaml(cls, path: Path) -> ReconcileSuiteConfig:
        return cls.model_validate(cls._read_yaml(path))

    @classmethod
    def from_yaml_with_digest(
        cls, path: Path
    ) -> tuple[ReconcileSuiteConfig, ReconcileConfigDigest]:
        """Load reconcile_config.yml once; return the suite and the digest of that content."""
        data = cls._read_yaml(path)
        return cls.model_validate(data), reconcile_config_digest_of(data)

    def configured_required_cycles_for(self, model_name: str) -> int | None:
        """Return explicitly configured dual_run_cycles_required (table overrides suite)."""
        want = model_name.strip().lower()
        for tbl in self.tables:
            if tbl.model_name.strip().lower() == want:
                if "dual_run_cycles_required" in tbl.model_fields_set:
                    return tbl.dual_run_cycles_required
                break
        if "dual_run_cycles_required" in self.model_fields_set:
            return self.dual_run_cycles_required
        return None

    def required_cycles_for(self, model_name: str) -> int:
        """Return effective dual_run_cycles_required for model_name (defaults to 2)."""
        configured = self.configured_required_cycles_for(model_name)
        return configured if configured is not None else 2


def reconcile_config_digest(path: Path) -> ReconcileConfigDigest:
    """Canonical content and SHA-256 of a reconcile_config.yml (what sign-off binds to)."""
    return reconcile_config_digest_of(ReconcileSuiteConfig._read_yaml(path))


@dataclass
class TierExecutionResult:
    model_name: str
    tier: Literal["schema", "count", "row", "data"]
    verdict: Verdict
    details: dict[str, Any] = field(default_factory=dict)
    source_row_count: int | None = None
    target_row_count: int | None = None
    expected_empty: bool = False
    fingerprint_aggregates: dict[str, Any] = field(default_factory=dict)

    def to_row(self) -> dict[str, Any]:
        return {
            "model": self.model_name,
            "tier": self.tier,
            "verdict": self.verdict,
            "summary": self.details.get("summary", "-"),
        }


@dataclass
class ModelEvidence:
    """What one model's comparison covered and left out; recorded with the run (#74).

    limits lists every option that narrows or weakens the comparison (filters, partition
    window, tolerances, ora_hash, expected_empty, a shared relation) as {"kind", "detail"}.
    cycle_window is the effective partition window (the batch window a dual-run cycle stands
    for). data_fingerprint is a SHA-256 over the Tier 2 row counts, null counts, and numeric
    MIN/MAX/SUM of both sides, or None when Tier 2 did not run or compared no rows; the
    ledger counts two runs with one fingerprint as one cycle.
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
    emitted_files: list[str] = field(default_factory=list)
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)
    evidence: dict[str, ModelEvidence] = field(default_factory=dict)

    @property
    def passed(self) -> bool:
        """Strict pass invariant: requires >= 1 result and zero FAIL or NOT_RUN verdicts."""
        if not self.tier_results:
            return False
        return all(r.verdict == "PASS" for r in self.tier_results)


_PLAIN_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")


if TYPE_CHECKING:
    import duckdb


def _duckdb_error_types() -> tuple[type[BaseException], ...]:
    mod = sys.modules.get("duckdb")
    return (mod.Error,) if mod is not None else ()


@contextmanager
def _utc_session(con: duckdb.DuckDBPyConnection) -> Iterator[None]:
    import duckdb

    try:
        previous = con.execute("SELECT current_setting('TimeZone')").fetchone()
    except duckdb.Error:  # DuckDB without ICU: TIMESTAMPTZ is always UTC.
        yield
        return
    con.execute("SET TimeZone = 'UTC'")
    try:
        yield
    finally:
        if previous and previous[0] is not None:
            # SET does not take bind parameters; the value is a quoted SQL string literal.
            con.execute("SET TimeZone = '" + str(previous[0]).replace("'", "''") + "'")


def _describe_table(
    ex: SqlExecutor,
    raw_table_name: str,
    col_rename: dict[str, str] | None = None,
) -> list[ColumnSpec]:
    rename_lower = {k.lower(): v for k, v in (col_rename or {}).items()}
    sql = build_schema_introspection_sql(raw_table_name, ex.dialect)
    _headers, rows = ex.fetch(sql)
    specs: list[ColumnSpec] = []
    for row in rows:
        phys = str(row[0] or "").strip()
        if not phys or phys.startswith("#"):
            if ex.dialect in ("spark", "hive"):
                break
            continue
        raw_t = str(row[1]).strip()
        specs.append(
            ColumnSpec(
                logical_name=rename_lower.get(phys.lower(), phys),
                physical_name=phys,
                raw_type=raw_t,
                family=classify_type_family(raw_t),
                scale=numeric_scale(raw_t),
            )
        )
    return specs


def _unify_scales(
    src_cols: list[ColumnSpec], tgt_cols: list[ColumnSpec]
) -> tuple[list[ColumnSpec], list[ColumnSpec]]:
    tgt_by_l = {c.logical_name.lower(): c for c in tgt_cols}
    new_src: list[ColumnSpec] = []
    new_tgt: dict[str, ColumnSpec] = {}
    for sc in src_cols:
        tc = tgt_by_l.get(sc.logical_name.lower())
        if tc is not None and sc.family == "numeric" and tc.family == "numeric":
            scale = max(sc.scale or 0, tc.scale or 0)
            sc = replace(sc, scale=scale)
            new_tgt[tc.logical_name.lower()] = replace(tc, scale=scale)
        new_src.append(sc)
    return new_src, [new_tgt.get(c.logical_name.lower(), c) for c in tgt_cols]


def _requested_tiers(tier: ReconcileTier) -> list[Literal["schema", "count", "row", "data"]]:
    if tier == "all":
        return list(_ALL_TIERS)
    return [tier]


def _check_schema(
    src_cols: list[ColumnSpec], tgt_cols: list[ColumnSpec], model_name: str
) -> tuple[TierExecutionResult, ConversionDiagnostic | None]:
    src_by_l = {c.logical_name.lower(): c for c in src_cols}
    tgt_by_l = {c.logical_name.lower(): c for c in tgt_cols}
    missing_in_tgt = sorted(set(src_by_l) - set(tgt_by_l))
    extra_in_tgt = sorted(set(tgt_by_l) - set(src_by_l))
    type_mismatches: list[str] = []
    for col in sorted(set(src_by_l) & set(tgt_by_l)):
        if not compatible_families(src_by_l[col].family, tgt_by_l[col].family):
            type_mismatches.append(f"{col}({src_by_l[col].raw_type} vs {tgt_by_l[col].raw_type})")
    if missing_in_tgt or extra_in_tgt or type_mismatches:
        msg = (
            f"Schema mismatch on '{model_name}': missing={missing_in_tgt}, "
            f"extra={extra_in_tgt}, type_mismatches={type_mismatches}."
        )
        return (
            TierExecutionResult(
                model_name=model_name,
                tier="schema",
                verdict="FAIL",
                details={
                    "missing": missing_in_tgt,
                    "extra": extra_in_tgt,
                    "type_mismatches": type_mismatches,
                    "summary": msg,
                },
            ),
            ConversionDiagnostic.from_code("ODI-REC-001", source_artifact=model_name, message=msg),
        )
    return (
        TierExecutionResult(
            model_name=model_name,
            tier="schema",
            verdict="PASS",
            details={"columns_matched": len(src_by_l), "summary": f"{len(src_by_l)} columns matched"},
        ),
        None,
    )


def _num_within_tol(s_val: Any, t_val: Any, rule: ThresholdRule | None) -> bool:
    if (s_val is None) != (t_val is None):
        return False
    if s_val is None and t_val is None:
        return True
    sd = Decimal(str(s_val))
    td = Decimal(str(t_val))
    if sd == td:
        return True
    if rule is None or (rule.abs_tol is None and rule.pct_tol is None):
        return False
    diff = abs(sd - td)
    abs_ok = rule.abs_tol is None or diff <= Decimal(str(rule.abs_tol))
    pct_ok = rule.pct_tol is None or (
        sd != 0 and (diff / abs(sd)) * Decimal("100") <= Decimal(str(rule.pct_tol))
    )
    return abs_ok and pct_ok


def _not_run(model: str, tier: str, summary: str) -> TierExecutionResult:
    return TierExecutionResult(model_name=model, tier=tier, verdict="NOT_RUN", details={"summary": summary})


_FINGERPRINT_ADDITIVE = ("__row_count", "__nulls_", "__sum_")
_FINGERPRINT_EXTREMES = ("__min_", "__max_")


def _fingerprint_aggregates(src_row: dict[str, Any], tgt_row: dict[str, Any]) -> dict[str, Any]:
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
            if metric.startswith("__min_"):
                merged[key] = value if float(value) < float(prev) else prev
            elif metric.startswith("__max_"):
                merged[key] = value if float(value) > float(prev) else prev
            elif metric.startswith("__sum_"):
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
        # 12 significant digits absorb float summation order noise across engines and slices.
        return format(float(value), ".12g")
    return str(value)


def data_fingerprint(aggregates: dict[str, Any]) -> str | None:
    """SHA-256 of Tier 2 side aggregates, or None when no rows were compared."""
    rows = int(aggregates.get("source.__row_count") or 0) + int(
        aggregates.get("target.__row_count") or 0
    )
    if not aggregates or rows == 0:
        return None
    canonical = json.dumps(
        {k: _fingerprint_value(v) for k, v in aggregates.items()},
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _apply_zero_row_rule(
    tbl: ReconcileTableConfig, res: TierExecutionResult, result: ReconcileSuiteResult
) -> TierExecutionResult:
    if res.verdict != "PASS" or res.tier == "schema":
        return res
    src, tgt = res.source_row_count, res.target_row_count
    if src is None and tgt is None:
        reason = "the tier did not report how many rows it compared."
    elif not src and not tgt:
        if tbl.expected_empty:
            res.expected_empty = True
            return res
        reason = (
            "it compared zero rows on both sides, which proves nothing (empty tables, a "
            "filter or partition window that selects no rows). If the table is expected to "
            "be empty, declare expected_empty: true with expected_empty_reason."
        )
    else:
        return res
    msg = f"Tier '{res.tier}' not run for model '{tbl.model_name}': {reason}"
    result.diagnostics.append(
        ConversionDiagnostic.from_code("ODI-REC-007", source_artifact=tbl.model_name, message=msg)
    )
    out = _not_run(tbl.model_name, res.tier, msg)
    out.source_row_count = src
    out.target_row_count = tgt
    if "partition_windows" in res.details:
        out.details["partition_windows"] = res.details["partition_windows"]
    return out


def _canonical_filter(filter_sql: str | None, dialect: str) -> str | None:
    safe = safe_where_filter(filter_sql, dialect)
    if safe is None:
        return None
    try:
        tree = simplify(sqlglot.parse_one(safe, read=dialect))
    except (ParseError, TokenError, ValueError):
        return safe
    if isinstance(tree, exp.Boolean) and tree.this is True:
        return None
    return tree.sql(dialect=dialect)


def _check_comparison_is_bound(
    tbl: ReconcileTableConfig, prep: _PreparedTable, ex: SqlExecutor
) -> tuple[str | None, str | None]:
    finding = find_self_compare(ex, ex, tbl.source_table, tbl.target_table)
    if finding is None:
        return None, None
    prefix = f"Unsafe reconcile config for '{tbl.model_name}'"
    if not finding.same_relation:
        return f"{prefix}: {finding.message}; a self-compare always passes.", None
    src_flt = _canonical_filter(prep.source_filter, prep.dialect)
    tgt_flt = _canonical_filter(prep.target_filter, prep.dialect)
    if src_flt == tgt_flt:
        return (
            f"{prefix}: {finding.message} with equivalent filters; a self-compare always passes.",
            None,
        )
    return None, f"{finding.message}; source_filter and target_filter alone tell the rows apart"


def _evidence_limits(
    tbl: ReconcileTableConfig,
    *,
    partition_key: str | None,
    window_label: str | None,
    same_relation_note: str | None,
) -> list[dict[str, str]]:
    limits: list[dict[str, str]] = []

    def add(kind: str, detail: str) -> None:
        limits.append({"kind": kind, "detail": sanitize_diagnostic_text(detail)})

    for kind, value in (
        ("where_filter", tbl.where_filter),
        ("source_filter", tbl.source_filter),
        ("target_filter", tbl.target_filter),
    ):
        if value and value.strip():
            add(kind, value.strip())
    if window_label:
        add("partition_window", f"{partition_key} in [{window_label})")
    for col in sorted(tbl.thresholds, key=str.lower):
        rule = tbl.thresholds[col]
        if rule.is_nonzero:
            add("tolerance", f"{col}: {rule.describe()}")
    if tbl.hash_algorithm == "ora_hash":
        add("hash_algorithm", "ora_hash is a 32-bit hash; collisions can hide row differences")
    if tbl.expected_empty:
        add("expected_empty", tbl.expected_empty_reason or "")
    if same_relation_note:
        add("same_relation", same_relation_note)
    return limits


def _window_label(slices: list[PartitionWindow | None]) -> str | None:
    if not slices or slices[0] is None or slices[-1] is None:
        return None
    return f"{slices[0].start}..{slices[-1].end}"


def _count_rows(
    ex: SqlExecutor, prep: _PreparedTable, *, src_filter: str | None, tgt_filter: str | None
) -> tuple[int, int]:
    counts: list[int] = []
    for ref, flt in ((prep.source_ref, src_filter), (prep.target_ref, tgt_filter)):
        sql, _labels = build_count_and_agg_sql(
            ref, [], where_filter=flt, dialect=prep.dialect, parallel_degree=prep.parallel_degree
        )
        counts.append(int(_fetch_row_lower(ex, sql).get("__row_count") or 0))
    return counts[0], counts[1]


@dataclass
class _PreparedTable:
    cfg: ReconcileTableConfig
    source_ref: str
    target_ref: str
    source_filter: str | None
    target_filter: str | None
    dialect: str
    partition_key: str | None
    slices: list[PartitionWindow | None]
    parallel_degree: int | None


def _prepare_table(
    tbl: ReconcileTableConfig,
    dialect: str,
    *,
    suite: ReconcileSuiteConfig | None = None,
) -> _PreparedTable:
    src = safe_table_ref(tbl.source_table, dialect)
    tgt = safe_table_ref(tbl.target_table, dialect)
    eff_pkey = (
        tbl.partition_key or (suite.partition_key if suite is not None else None) or ""
    ).strip() or None
    raw_win = (
        tbl.partition_window
        if tbl.partition_window is not None
        else (suite.partition_window if suite is not None else None)
    )
    win = parse_partition_window(raw_win)
    if win is not None and not eff_pkey:
        raise UnsafeReconcileConfigError("partition_window requires partition_key to be configured")
    if eff_pkey:
        safe_column_ref(eff_pkey, dialect)
        col_map = {k.lower(): v for k, v in tbl.column_mapping.items()}
        tgt_key = col_map.get(eff_pkey.strip('"').lower(), eff_pkey)
        safe_column_ref(tgt_key, dialect)
    slices: list[PartitionWindow | None] = (
        list(expand_partition_windows(win)) if win is not None else [None]
    )

    if tbl.hash_algorithm == "ora_hash" and dialect != "oracle":
        raise UnsafeReconcileConfigError(
            "hash_algorithm 'ora_hash' is only supported with the Oracle dialect"
        )

    src_flt = combine_filters(tbl.where_filter, tbl.source_filter, dialect=dialect)
    tgt_flt = combine_filters(tbl.where_filter, tbl.target_filter, dialect=dialect)
    if src.lower() == tgt.lower() and (src_flt or "") == (tgt_flt or ""):
        raise UnsafeReconcileConfigError(
            f"source_table and target_table are the same relation ({src}); a self-compare always passes"
        )
    if any(not str(k).strip() for k in tbl.join_columns):
        raise UnsafeReconcileConfigError("join_columns contains an empty name")
    if tbl.sample_limit < 0:
        raise UnsafeReconcileConfigError("sample_limit must be >= 0")

    eff_dop = (
        tbl.parallel_degree
        if tbl.parallel_degree is not None
        else (suite.parallel_degree if suite is not None else None)
    )
    return _PreparedTable(
        cfg=tbl,
        source_ref=src,
        target_ref=tgt,
        source_filter=src_flt,
        target_filter=tgt_flt,
        dialect=dialect,
        partition_key=eff_pkey,
        slices=slices,
        parallel_degree=eff_dop,
    )


def _reject_suite(
    result: ReconcileSuiteResult,
    suite: ReconcileSuiteConfig,
    req_tiers: list[Literal["schema", "count", "row", "data"]],
    message: str,
    *,
    code: str = "ODI-REC-005",
) -> ReconcileSuiteResult:
    for tbl in suite.tables:
        result.diagnostics.append(
            ConversionDiagnostic.from_code(code, source_artifact=tbl.model_name, message=message)
        )
        for tier in req_tiers:
            result.tier_results.append(_not_run(tbl.model_name, tier, message))
    return result


def _resolve_slice_filters(
    prep: _PreparedTable,
    slice_win: PartitionWindow | None,
    src_cols: list[ColumnSpec],
    tgt_cols: list[ColumnSpec],
) -> tuple[str | None, str | None]:
    if slice_win is None or not prep.partition_key:
        return prep.source_filter, prep.target_filter
    key_l = prep.partition_key.strip('"').lower()
    src_col = next(
        (c for c in src_cols if c.physical_name.lower() == key_l or c.logical_name.lower() == key_l),
        None,
    )
    tgt_key_l = (
        src_col.logical_name.lower()
        if src_col is not None
        else prep.cfg.column_mapping.get(prep.partition_key, prep.partition_key).strip('"').lower()
    )
    tgt_col = next(
        (c for c in tgt_cols if c.logical_name.lower() == tgt_key_l or c.physical_name.lower() == tgt_key_l),
        None,
    )
    src_phys = src_col.physical_name if src_col is not None else prep.partition_key
    tgt_phys = tgt_col.physical_name if tgt_col is not None else prep.partition_key
    src_part = build_partition_predicate(
        src_phys, slice_win, dialect=prep.dialect, preserve_case=src_col is not None
    )
    tgt_part = build_partition_predicate(
        tgt_phys, slice_win, dialect=prep.dialect, preserve_case=tgt_col is not None
    )
    return (
        combine_filters(prep.cfg.where_filter, prep.cfg.source_filter, dialect=prep.dialect, partition_predicate=src_part),
        combine_filters(prep.cfg.where_filter, prep.cfg.target_filter, dialect=prep.dialect, partition_predicate=tgt_part),
    )


def _fetch_row_lower(ex: SqlExecutor, sql: str) -> dict[str, Any]:
    headers, rows = ex.fetch(sql)
    if not rows:
        return {}
    return {h.lower(): v for h, v in zip(headers, rows[0], strict=False)}


def _duplicate_keys(
    ex: SqlExecutor,
    prep: _PreparedTable,
    src_cols: list[ColumnSpec],
    tgt_cols: list[ColumnSpec],
    *,
    src_filter: str | None,
    tgt_filter: str | None,
) -> str | None:
    keys_l = [k.lower() for k in prep.cfg.join_columns]
    src_by_l = {c.logical_name.lower(): c for c in src_cols}
    tgt_by_l = {c.logical_name.lower(): c for c in tgt_cols}
    problems: list[str] = []
    for side, ref, by_l, flt in (
        ("source", prep.source_ref, src_by_l, src_filter),
        ("target", prep.target_ref, tgt_by_l, tgt_filter),
    ):
        sql = build_duplicate_key_sql(
            ref,
            [by_l[k] for k in keys_l],
            dialect=prep.dialect,
            where_filter=flt,
            parallel_degree=prep.parallel_degree,
        )
        _h, rows = ex.fetch(sql)
        dup_keys, dup_rows = rows[0] if rows else (0, 0)
        if int(dup_keys or 0) > 0:
            problems.append(
                f"{side} has {int(dup_keys)} duplicated key value(s) over {int(dup_rows)} row(s)"
            )
    if not problems:
        return None
    return (
        f"Duplicate join keys {prep.cfg.join_columns} on '{prep.cfg.model_name}': "
        + "; ".join(problems)
        + ". A keyed comparison over duplicated keys is not reliable; fix the keys or the data."
    )


def _merge_slice_results(
    model_name: str,
    tier: Literal["schema", "count", "row", "data"],
    slice_pairs: list[tuple[str, TierExecutionResult]],
    sample_limit: int,
) -> TierExecutionResult:
    labels = [lbl for lbl, _ in slice_pairs]
    verdicts = [r.verdict for _, r in slice_pairs]
    if any(v == "FAIL" for v in verdicts):
        verdict: Verdict = "FAIL"
    elif not verdicts or any(v == "NOT_RUN" for v in verdicts):
        verdict = "NOT_RUN"
    else:
        verdict = "PASS"

    details: dict[str, Any] = {"partition_windows": labels}
    if tier == "count":
        deltas: list[str] = []
        total_rows = 0
        for lbl, r in slice_pairs:
            total_rows += int(r.details.get("row_count", 0) or 0)
            for d in r.details.get("deltas", []):
                deltas.append(f"[{lbl}] {d}")
        if deltas:
            details["deltas"] = deltas
            details["summary"] = (
                f"Tier 2 count/aggregate mismatch on '{model_name}' across {len(labels)} "
                f"partition window(s): {', '.join(deltas[:6])}."
            )
        else:
            details["row_count"] = total_rows
            details["summary"] = f"row_count={total_rows} across {len(labels)} partition window(s)"
    elif tier == "row":
        total_mism = sum(int(r.details.get("mismatched_rows", 0) or 0) for _, r in slice_pairs)
        details["mismatched_rows"] = total_mism
        details["summary"] = (
            f"0 mismatched rows across {len(labels)} partition window(s)"
            if verdict == "PASS"
            else f"Tier 3 row parity detected {total_mism} mismatched row(s) across {len(labels)} partition window(s)."
        )
    elif tier == "data":
        total_keys = sum(int(r.details.get("mismatched_keys", 0) or 0) for _, r in slice_pairs)
        samples: list[dict[str, Any]] = []
        for lbl, r in slice_pairs:
            for s in r.details.get("samples", []):
                if len(samples) < sample_limit:
                    tagged = dict(s)
                    tagged["_partition_window"] = lbl
                    samples.append(tagged)
        details["mismatched_keys"] = total_keys
        details["samples"] = samples
        details["summary"] = (
            f"0 mismatched keys across {len(labels)} partition window(s)"
            if verdict == "PASS"
            else f"Tier 4 keyed data diff detected {total_keys} mismatched key(s) across {len(labels)} partition window(s)."
        )
    src_counts = [r.source_row_count for _, r in slice_pairs if r.source_row_count is not None]
    tgt_counts = [r.target_row_count for _, r in slice_pairs if r.target_row_count is not None]
    return TierExecutionResult(
        model_name=model_name,
        tier=tier,
        verdict=verdict,
        details=details,
        source_row_count=sum(src_counts) if src_counts else None,
        target_row_count=sum(tgt_counts) if tgt_counts else None,
        fingerprint_aggregates=_merge_fingerprint_aggregates(
            [r.fingerprint_aggregates for _, r in slice_pairs]
        ),
    )


def _run_one_table(
    ex: SqlExecutor,
    tbl: ReconcileTableConfig,
    req_tiers: list[Literal["schema", "count", "row", "data"]],
    result: ReconcileSuiteResult,
    *,
    suite: ReconcileSuiteConfig | None = None,
) -> None:
    evidence = ModelEvidence(
        model_name=tbl.model_name,
        limits=_evidence_limits(tbl, partition_key=None, window_label=None, same_relation_note=None),
        expected_empty=tbl.expected_empty,
    )
    result.evidence[tbl.model_name] = evidence

    def _reject(msg: str) -> None:
        result.diagnostics.append(
            ConversionDiagnostic.from_code("ODI-REC-005", source_artifact=tbl.model_name, message=msg)
        )
        result.tier_results.extend(_not_run(tbl.model_name, t, msg) for t in req_tiers)

    try:
        prep = _prepare_table(tbl, ex.dialect, suite=suite)
    except (UnsafeReconcileConfigError, ValueError) as exc:
        _reject(f"Unsafe reconcile config for '{tbl.model_name}': {sanitize_diagnostic_text(str(exc))}")
        return

    bound_err, same_relation_note = _check_comparison_is_bound(tbl, prep, ex)
    evidence.cycle_window = _window_label(prep.slices)
    evidence.limits = _evidence_limits(
        tbl,
        partition_key=prep.partition_key,
        window_label=evidence.cycle_window,
        same_relation_note=same_relation_note,
    )
    if bound_err:
        _reject(bound_err)
        return

    done: set[str] = set()
    try:
        src_cols = _describe_table(ex, tbl.source_table, tbl.column_mapping)
        tgt_cols = _describe_table(ex, tbl.target_table)
        src_cols, tgt_cols = _unify_scales(src_cols, tgt_cols)

        schema_res, schema_diag = _check_schema(src_cols, tgt_cols, tbl.model_name)
        if schema_diag is not None:
            result.diagnostics.append(schema_diag)
            result.tier_results.append(schema_res)
            result.tier_results.extend(
                _not_run(tbl.model_name, t, "Blocked by Tier 1 schema failure.")
                for t in req_tiers
                if t != "schema"
            )
            return
        if "schema" in req_tiers:
            result.tier_results.append(schema_res)
            done.add("schema")

        missing_keys = [
            k for k in tbl.join_columns if k.lower() not in {c.logical_name.lower() for c in src_cols}
        ]
        if missing_keys:
            msg = f"join_columns {missing_keys} do not exist on '{tbl.model_name}'."
            result.diagnostics.append(
                ConversionDiagnostic.from_code("ODI-REC-005", source_artifact=tbl.model_name, message=msg)
            )
            result.tier_results.extend(_not_run(tbl.model_name, t, msg) for t in req_tiers if t not in done)
            return

        if prep.partition_key and prep.slices != [None]:
            pk_l = prep.partition_key.strip('"').lower()
            has_src_pk = any(
                c.physical_name.lower() == pk_l or c.logical_name.lower() == pk_l for c in src_cols
            )
            if not has_src_pk:
                msg = f"partition_key '{prep.partition_key}' does not exist on '{tbl.model_name}'."
                result.diagnostics.append(
                    ConversionDiagnostic.from_code("ODI-REC-005", source_artifact=tbl.model_name, message=msg)
                )
                result.tier_results.extend(_not_run(tbl.model_name, t, msg) for t in req_tiers if t not in done)
                return

        thresholds = {
            k.lower(): ThresholdRule(abs_tol=v.abs_tol, pct_tol=v.pct_tol)
            for k, v in tbl.thresholds.items()
        }
        downstream = [t for t in req_tiers if t != "schema"]
        if not downstream:
            return

        per_tier_slices: dict[Literal["count", "row", "data"], list[tuple[str, TierExecutionResult]]] = {
            t: [] for t in downstream
        }
        for slice_win in prep.slices:
            src_flt, tgt_flt = _resolve_slice_filters(prep, slice_win, src_cols, tgt_cols)
            lbl = slice_win.label if slice_win is not None else ""
            dup_msg: str | None = None
            if tbl.join_columns and ("data" in downstream or ("row" in downstream and thresholds)):
                dup_msg = _duplicate_keys(
                    ex, prep, src_cols, tgt_cols, src_filter=src_flt, tgt_filter=tgt_flt
                )
                if dup_msg:
                    tagged_dup = f"[partition {lbl}] {dup_msg}" if lbl else dup_msg
                    result.diagnostics.append(
                        ConversionDiagnostic.from_code(
                            "ODI-REC-004", source_artifact=tbl.model_name, message=tagged_dup
                        )
                    )

            if "count" in downstream:
                per_tier_slices["count"].append(
                    (
                        lbl,
                        _tier_count(
                            ex, prep, src_cols, tgt_cols, thresholds, result,
                            src_filter=src_flt, tgt_filter=tgt_flt, slice_label=lbl,
                        ),
                    )
                )
            if "row" in downstream:
                per_tier_slices["row"].append(
                    (
                        lbl,
                        _tier_row(
                            ex, prep, src_cols, tgt_cols, thresholds, dup_msg, result,
                            src_filter=src_flt, tgt_filter=tgt_flt, slice_label=lbl,
                        ),
                    )
                )
            if "data" in downstream:
                per_tier_slices["data"].append(
                    (
                        lbl,
                        _tier_data(
                            ex, prep, src_cols, tgt_cols, thresholds, dup_msg, result,
                            src_filter=src_flt, tgt_filter=tgt_flt, slice_label=lbl,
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
                if r.verdict == "PASS" and r.source_row_count is None:
                    if known is None:
                        known = _count_rows(ex, prep, src_filter=src_flt, tgt_filter=tgt_flt)
                    r.source_row_count, r.target_row_count = known

        final: dict[str, TierExecutionResult] = {}
        for tname in downstream:
            pairs = per_tier_slices[tname]
            if len(pairs) == 1:
                lbl, merged = pairs[0]
                if lbl:
                    merged.details["partition_windows"] = [lbl]
            else:
                merged = _merge_slice_results(tbl.model_name, tname, pairs, tbl.sample_limit)
            final[tname] = _apply_zero_row_rule(tbl, merged, result)
            result.tier_results.append(final[tname])
            done.add(tname)
        if "count" in final:
            evidence.data_fingerprint = data_fingerprint(final["count"].fingerprint_aggregates)
        if tbl.expected_empty and any(
            (r.source_row_count or 0) + (r.target_row_count or 0) > 0 for r in final.values()
        ):
            result.diagnostics.append(
                ConversionDiagnostic.from_code(
                    "ODI-REC-007",
                    source_artifact=tbl.model_name,
                    severity=ErrorSeverity.WARNING,
                    message=(
                        f"'{tbl.model_name}' declares expected_empty but compared rows; review "
                        "the declaration (the tiers were checked normally)."
                    ),
                )
            )
    except (OracleReconcileError, UnsafeReconcileConfigError, *_duckdb_error_types()) as exc:
        safe_err = sanitize_diagnostic_text(str(exc))[:300]
        msg = f"Reconcile query failed on '{tbl.model_name}': {safe_err}"
        result.diagnostics.append(
            ConversionDiagnostic.from_code("ODI-REC-006", source_artifact=tbl.model_name, message=msg)
        )
        result.tier_results.extend(_not_run(tbl.model_name, t, msg) for t in req_tiers if t not in done)


def _tier_count(
    ex: SqlExecutor,
    prep: _PreparedTable,
    src_cols: list[ColumnSpec],
    tgt_cols: list[ColumnSpec],
    thresholds: dict[str, ThresholdRule],
    result: ReconcileSuiteResult,
    *,
    src_filter: str | None,
    tgt_filter: str | None,
    slice_label: str = "",
) -> TierExecutionResult:
    model = prep.cfg.model_name
    s_sql, s_labels = build_count_and_agg_sql(
        prep.source_ref,
        src_cols,
        where_filter=src_filter,
        dialect=prep.dialect,
        parallel_degree=prep.parallel_degree,
    )
    tgt_by_l = {c.logical_name.lower(): c for c in tgt_cols}
    tgt_ordered = [
        tgt_by_l[c.logical_name.lower()] for c in sorted(src_cols, key=lambda x: x.logical_name.lower())
    ]
    t_sql, _t_labels = build_count_and_agg_sql(
        prep.target_ref,
        tgt_ordered,
        where_filter=tgt_filter,
        dialect=prep.dialect,
        parallel_degree=prep.parallel_degree,
    )
    s_row = _fetch_row_lower(ex, s_sql)
    t_row = _fetch_row_lower(ex, t_sql)
    deltas: list[str] = []
    if s_row["__row_count"] != t_row["__row_count"]:
        deltas.append(f"row_count({s_row['__row_count']} vs {t_row['__row_count']})")
    for label, alias in s_labels:
        sv, tv = s_row.get(alias.lower()), t_row.get(alias.lower())
        if label.startswith("nulls_"):
            if sv != tv:
                deltas.append(f"{label}({sv} vs {tv})")
            continue
        col = label.split("_", 1)[1]
        if not _num_within_tol(sv, tv, thresholds.get(col)):
            deltas.append(f"{label}({sv} vs {tv})")
    if deltas:
        prefix = f"[partition {slice_label}] " if slice_label else ""
        msg = f"{prefix}Tier 2 count/aggregate mismatch on '{model}': {', '.join(deltas[:6])}."
        result.diagnostics.append(
            ConversionDiagnostic.from_code("ODI-REC-002", source_artifact=model, message=msg)
        )
        return TierExecutionResult(
            model_name=model,
            tier="count",
            verdict="FAIL",
            details={"deltas": deltas, "summary": msg},
            source_row_count=int(s_row["__row_count"] or 0),
            target_row_count=int(t_row["__row_count"] or 0),
            fingerprint_aggregates=_fingerprint_aggregates(s_row, t_row),
        )
    return TierExecutionResult(
        model_name=model,
        tier="count",
        verdict="PASS",
        details={"row_count": s_row["__row_count"], "summary": f"row_count={s_row['__row_count']}"},
        source_row_count=int(s_row["__row_count"] or 0),
        target_row_count=int(t_row["__row_count"] or 0),
        fingerprint_aggregates=_fingerprint_aggregates(s_row, t_row),
    )


def _tier_row(
    ex: SqlExecutor,
    prep: _PreparedTable,
    src_cols: list[ColumnSpec],
    tgt_cols: list[ColumnSpec],
    thresholds: dict[str, ThresholdRule],
    dup_msg: str | None,
    result: ReconcileSuiteResult,
    *,
    src_filter: str | None,
    tgt_filter: str | None,
    slice_label: str = "",
) -> TierExecutionResult:
    model = prep.cfg.model_name
    side_rows: tuple[int | None, int | None] = (None, None)
    if thresholds and prep.cfg.join_columns:
        if dup_msg:
            return TierExecutionResult(model_name=model, tier="row", verdict="FAIL", details={"summary": dup_msg})
        cnt_sql, _ = build_keyed_diff_sql(
            prep.source_ref,
            prep.target_ref,
            src_cols,
            tgt_cols,
            prep.cfg.join_columns,
            thresholds=thresholds,
            dialect=prep.dialect,
            source_filter=src_filter,
            target_filter=tgt_filter,
            sample_limit=prep.cfg.sample_limit,
            parallel_degree=prep.parallel_degree,
        )
        _h, rows = ex.fetch(cnt_sql)
        mismatched = int(rows[0][0]) if rows else 0
    else:
        h_sql = build_row_hash_diff_sql(
            prep.source_ref,
            prep.target_ref,
            src_cols,
            tgt_cols,
            dialect=prep.dialect,
            source_filter=src_filter,
            target_filter=tgt_filter,
            algorithm=prep.cfg.hash_algorithm,
            parallel_degree=prep.parallel_degree,
        )
        _h, rows = ex.fetch(h_sql)
        mismatched = int(rows[0][0]) if rows else 0
        if rows and len(rows[0]) >= 4:
            side_rows = (int(rows[0][2] or 0), int(rows[0][3] or 0))
    if mismatched > 0:
        prefix = f"[partition {slice_label}] " if slice_label else ""
        msg = f"{prefix}Tier 3 row parity detected {mismatched} mismatched row(s) on '{model}'."
        result.diagnostics.append(
            ConversionDiagnostic.from_code("ODI-REC-003", source_artifact=model, message=msg)
        )
        return TierExecutionResult(
            model_name=model,
            tier="row",
            verdict="FAIL",
            details={"mismatched_rows": mismatched, "summary": msg},
            source_row_count=side_rows[0],
            target_row_count=side_rows[1],
        )
    return TierExecutionResult(
        model_name=model,
        tier="row",
        verdict="PASS",
        details={"mismatched_rows": 0, "summary": "0 mismatched rows"},
        source_row_count=side_rows[0],
        target_row_count=side_rows[1],
    )


def _tier_data(
    ex: SqlExecutor,
    prep: _PreparedTable,
    src_cols: list[ColumnSpec],
    tgt_cols: list[ColumnSpec],
    thresholds: dict[str, ThresholdRule],
    dup_msg: str | None,
    result: ReconcileSuiteResult,
    *,
    src_filter: str | None,
    tgt_filter: str | None,
    slice_label: str = "",
) -> TierExecutionResult:
    model = prep.cfg.model_name
    if not prep.cfg.join_columns:
        msg = "No join_columns configured for Tier 4 keyed diff."
        result.diagnostics.append(
            ConversionDiagnostic.from_code("ODI-REC-006", source_artifact=model, message=msg)
        )
        return _not_run(model, "data", msg)
    if dup_msg:
        return TierExecutionResult(model_name=model, tier="data", verdict="FAIL", details={"summary": dup_msg})
    cnt_sql, samp_sql = build_keyed_diff_sql(
        prep.source_ref,
        prep.target_ref,
        src_cols,
        tgt_cols,
        prep.cfg.join_columns,
        thresholds=thresholds or None,
        dialect=prep.dialect,
        source_filter=src_filter,
        target_filter=tgt_filter,
        sample_limit=prep.cfg.sample_limit,
        parallel_degree=prep.parallel_degree,
    )
    _ch, crows = ex.fetch(cnt_sql)
    total = int(crows[0][0]) if crows else 0
    cols, srows = ex.fetch(samp_sql)
    samples = [dict(zip(cols, r, strict=False)) for r in srows]
    if total > 0:
        prefix = f"[partition {slice_label}] " if slice_label else ""
        msg = (
            f"{prefix}Tier 4 keyed data diff detected {total} mismatched key(s) "
            f"(showing {len(samples)} sample(s))."
        )
        result.diagnostics.append(
            ConversionDiagnostic.from_code("ODI-REC-003", source_artifact=model, message=msg)
        )
        return TierExecutionResult(
            model_name=model,
            tier="data",
            verdict="FAIL",
            details={"mismatched_keys": total, "samples": samples, "summary": msg},
        )
    return TierExecutionResult(
        model_name=model,
        tier="data",
        verdict="PASS",
        details={"mismatched_keys": 0, "samples": [], "summary": "0 mismatched keys"},
    )


def run_duckdb_reconciliation(
    suite: ReconcileSuiteConfig,
    *,
    con: duckdb.DuckDBPyConnection | None = None,
    tier: ReconcileTier | None = None,
) -> ReconcileSuiteResult:
    """Execute hardened 4-tier reconciliation in DuckDB."""
    eff_tier = tier or suite.tier
    result = ReconcileSuiteResult(engine="duckdb")
    if not suite.tables:
        return result
    req_tiers = _requested_tiers(eff_tier)
    dialect = (suite.dialect or "duckdb").strip().lower()
    if dialect != "duckdb":
        return _reject_suite(
            result,
            suite,
            req_tiers,
            f"dialect '{suite.dialect}' is not supported by the duckdb engine (it runs every query in "
            "DuckDB); set dialect: duckdb, or use --engine oracle / audit-helper for Oracle Exadata.",
        )

    own_con = con is None
    if con is None:
        import duckdb

        con = duckdb.connect(suite.duckdb_path or ":memory:")
    ex = DuckDBExecutor(con)
    try:
        with _utc_session(con):
            for tbl in suite.tables:
                _run_one_table(ex, tbl, req_tiers, result, suite=suite)
    finally:
        if own_con:
            con.close()
    return result


def run_oracle_reconciliation(
    suite: ReconcileSuiteConfig,
    *,
    connection: Any | None = None,
    executor: SqlExecutor | None = None,
    tier: ReconcileTier | None = None,
) -> ReconcileSuiteResult:
    """Execute hardened 4-tier reconciliation pushed down to Oracle Exadata 19c SQL.

    All schema inspection, Tier 2 COUNT/SUM/MIN/MAX aggregates, Tier 3 STANDARD_HASH /
    ORA_HASH multiset diffs, and Tier 4 keyed diffs execute in-database with sargable
    partition pruning and optional /*+ PARALLEL(n) */ hints (zero bulk row transfer).
    """
    eff_tier = tier or suite.tier
    result = ReconcileSuiteResult(engine="oracle")
    if not suite.tables:
        return result
    req_tiers = _requested_tiers(eff_tier)
    if "dialect" in suite.model_fields_set and (suite.dialect or "").strip().lower() != "oracle":
        return _reject_suite(
            result,
            suite,
            req_tiers,
            f"dialect '{suite.dialect}' is not supported by the oracle engine; set dialect: oracle.",
        )

    if executor is not None:
        for tbl in suite.tables:
            _run_one_table(executor, tbl, req_tiers, result, suite=suite)
        return result

    if connection is not None:
        ex = OracleExecutor(connection, owns_connection=False)
        ex.init_session(parallel_degree=suite.parallel_degree, pin_utc=True)
        for tbl in suite.tables:
            _run_one_table(ex, tbl, req_tiers, result, suite=suite)
        return result

    if (
        suite.oracle_source_dsn
        and suite.oracle_target_dsn
        and suite.oracle_source_dsn.strip() != suite.oracle_target_dsn.strip()
    ):
        return _reject_suite(
            result,
            suite,
            req_tiers,
            "Oracle Exadata in-database pushdown requires source and target tables in one Oracle "
            "database/PDB (or via a DB link). Configure a shared oracle_dsn, or use reladiff for "
            "cross-instance comparison.",
            code="ODI-REC-006",
        )

    cfg = resolve_oracle_connection_config(
        dsn=suite.oracle_dsn or suite.oracle_source_dsn or suite.oracle_target_dsn,
        user=suite.oracle_user,
        password_env=suite.oracle_password_env,
        wallet_dir=suite.oracle_wallet_dir,
        parallel_degree=suite.parallel_degree,
    )
    if cfg is None:
        return _reject_suite(
            result,
            suite,
            req_tiers,
            "Oracle DSN not configured; set oracle_dsn in reconcile_config.yml, pass "
            "--oracle-dsn, or export ODI2DBT_ORACLE_DSN / ORACLE_DSN.",
            code="ODI-REC-006",
        )

    try:
        with connect_oracle(cfg) as oracle_ex:
            for tbl in suite.tables:
                _run_one_table(oracle_ex, tbl, req_tiers, result, suite=suite)
    except (OracleDriverUnavailableError, OracleReconcileError) as exc:
        return _reject_suite(
            result,
            suite,
            req_tiers,
            sanitize_diagnostic_text(str(exc))[:400],
            code="ODI-REC-006",
        )
    return result


def _plain_relation(name: str) -> str:
    parts = (name or "").strip().split(".")
    if not 1 <= len(parts) <= 3 or not all(_PLAIN_IDENT_RE.match(p) for p in parts):
        raise UnsafeReconcileConfigError(
            f"relation '{name}' must be [schema.]table made of letters, digits, '_' or '$'"
        )
    return ".".join(parts)


def run_reconciliation_suite(
    suite: ReconcileSuiteConfig,
    *,
    engine_override: ReconcileEngine | None = None,
    tier_override: ReconcileTier | None = None,
    oracle_connection: Any | None = None,
    oracle_executor: SqlExecutor | None = None,
) -> ReconcileSuiteResult:
    """Dispatch Mode A (audit-helper) or Mode B (duckdb / oracle / reladiff)."""
    engine = engine_override or suite.engine
    eff_tier = tier_override or suite.tier

    if engine == "duckdb":
        return run_duckdb_reconciliation(suite, tier=eff_tier)

    if engine == "oracle":
        return run_oracle_reconciliation(
            suite,
            connection=oracle_connection,
            executor=oracle_executor,
            tier=eff_tier,
        )

    if engine == "audit-helper":
        res = ReconcileSuiteResult(engine="audit-helper")
        dbt_root = Path(suite.dbt_dir or ".").expanduser().resolve()
        gen_files = []
        for tbl in suite.tables:
            try:
                if not _PLAIN_IDENT_RE.match(tbl.model_name):
                    raise UnsafeReconcileConfigError(f"model_name '{tbl.model_name}' is not a plain identifier")
                if not tbl.join_columns or not all(_PLAIN_IDENT_RE.match(k) for k in tbl.join_columns):
                    raise UnsafeReconcileConfigError("join_columns must be non-empty plain identifiers")
                source_relation = _plain_relation(tbl.source_table)
            except UnsafeReconcileConfigError as exc:
                msg = (
                    f"Unsafe reconcile config for '{tbl.model_name}': "
                    f"{sanitize_diagnostic_text(str(exc))}"
                )
                res.diagnostics.append(
                    ConversionDiagnostic.from_code("ODI-REC-005", source_artifact=tbl.model_name, message=msg)
                )
                res.tier_results.append(_not_run(tbl.model_name, "data", msg))
                continue
            gf = build_audit_helper_test_file(
                model_name=tbl.model_name,
                source_relation=source_relation,
                target_relation=tbl.target_table,
                join_columns=tbl.join_columns,
            )
            gen_files.append(gf)
            res.tier_results.append(
                _not_run(tbl.model_name, "data", f"Generated {gf.relative_path}; run `dbt test --select tag:reconcile`.")
            )
        if gen_files:
            summary = emit_files(dbt_root, gen_files, force=False)
            res.emitted_files = [str(p) for p in summary.files_written + summary.files_unchanged]
            res.diagnostics.extend(summary.diagnostics)
            for skipped in summary.files_skipped_human_edit:
                res.diagnostics.append(
                    ConversionDiagnostic.from_code(
                        "ODI-REC-006",
                        source_artifact=str(skipped),
                        target_path=skipped,
                        message=f"Skipped human-edited reconcile test '{skipped}' (not overwritten).",
                    )
                )
        return res

    res = ReconcileSuiteResult(engine="reladiff")
    if not is_reladiff_available() or not suite.source_uri or not suite.target_uri:
        for tbl in suite.tables:
            res.tier_results.append(
                _not_run(tbl.model_name, "data", "reladiff unavailable or source_uri/target_uri not configured.")
            )
        return res

    for tbl in suite.tables:
        res.evidence[tbl.model_name] = ModelEvidence(
            model_name=tbl.model_name,
            limits=_evidence_limits(
                tbl, partition_key=None, window_label=None, same_relation_note=None
            ),
            expected_empty=tbl.expected_empty,
        )
        if not tbl.join_columns:
            msg = f"reladiff needs join_columns for '{tbl.model_name}'."
            res.diagnostics.append(
                ConversionDiagnostic.from_code("ODI-REC-005", source_artifact=tbl.model_name, message=msg)
            )
            res.tier_results.append(_not_run(tbl.model_name, "data", msg))
            continue
        try:
            out = run_reladiff_table(
                source_uri=suite.source_uri,
                target_uri=suite.target_uri,
                source_table=tbl.source_table,
                target_table=tbl.target_table,
                join_columns=tbl.join_columns,
            )
        except Exception as exc:
            safe_err = sanitize_diagnostic_text(str(exc))[:300]
            msg = f"reladiff failed: {safe_err}"
            out = {"verdict": "NOT_RUN", "summary": msg}
            res.diagnostics.append(
                ConversionDiagnostic.from_code("ODI-REC-006", source_artifact=tbl.model_name, message=msg)
            )
        verdict: Verdict = out["verdict"]
        res.tier_results.append(TierExecutionResult(model_name=tbl.model_name, tier="data", verdict=verdict, details=out))
        for skipped_tier in ("schema", "count", "row"):
            res.tier_results.append(
                _not_run(tbl.model_name, skipped_tier, "reladiff engine does not check this tier; run duckdb or oracle.")
            )
        if verdict == "FAIL":
            res.diagnostics.append(
                ConversionDiagnostic.from_code(
                    "ODI-REC-003",
                    source_artifact=tbl.model_name,
                    message=f"reladiff detected {out.get('mismatched_keys')} mismatched key(s).",
                )
            )
    return res


__all__ = [
    "ColumnThresholdConfig",
    "DuckDBExecutor",
    "ModelEvidence",
    "OracleExecutor",
    "ReconcileSuiteConfig",
    "ReconcileSuiteResult",
    "ReconcileTableConfig",
    "SqlExecutor",
    "TierExecutionResult",
    "quote_ident",
    "reconcile_config_digest",
    "run_duckdb_reconciliation",
    "run_oracle_reconciliation",
    "run_reconciliation_suite",
]
