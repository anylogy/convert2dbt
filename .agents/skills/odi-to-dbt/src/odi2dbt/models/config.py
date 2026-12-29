"""Configuration and overrides models for odi2dbt."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from odi2dbt.core.scd2 import Scd2Target, check_snapshot_schema
from odi2dbt.core.strict_yaml import load_yaml_strict, normalize_dialect

_DBT_VAR_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_COL_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")
_SQL_TYPE_CHARS_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_(),\s*]*$")
_FORBIDDEN_SQL_TYPE_RE = re.compile(r"--|/\*|\*/|;|\{\{|\{%|['\"`]")


def _validate_sql_datatype(raw_type: str, context: str) -> str:
    val = " ".join(str(raw_type).strip().split())
    if not val:
        raise ValueError(f"{context} must be a non-empty SQL datatype")
    if _FORBIDDEN_SQL_TYPE_RE.search(val) or not _SQL_TYPE_CHARS_RE.match(val):
        raise ValueError(f"{context} contains invalid SQL datatype characters: '{raw_type}'")
    depth = 0
    for ch in val:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth < 0:
                raise ValueError(f"{context} has unbalanced parentheses: '{raw_type}'")
    if depth != 0:
        raise ValueError(f"{context} has unbalanced parentheses: '{raw_type}'")
    import sqlglot
    from sqlglot.errors import ParseError, TokenError

    try:
        sqlglot.parse_one(f"CAST(x AS {val})")
    except (ParseError, TokenError, ValueError) as exc:
        raise ValueError(f"{context} is not a valid SQL datatype '{raw_type}': {exc}") from None
    return val


class CdcWatermarkOverride(BaseModel):
    """Reviewed watermark column mapping for a journalized (CDC) source."""

    model_config = ConfigDict(extra="forbid")

    source_column: str
    target_column: str | None = None

    @field_validator("source_column", "target_column")
    @classmethod
    def _validate_column(cls, value: str | None) -> str | None:
        if value is None:
            return None
        col = str(value).strip()
        if not _COL_IDENT_RE.match(col):
            raise ValueError(
                "cdc_watermark_overrides column must be a valid column identifier "
                f"(matching [A-Za-z_][A-Za-z0-9_$]*), got '{value}'"
            )
        return col


class OverridesConfig(BaseModel):
    """Reviewed human decisions. Unknown keys are rejected so a typo never silently does nothing."""

    model_config = ConfigDict(extra="forbid")

    schema_overrides: dict[str, str] = Field(default_factory=dict)
    model_name_overrides: dict[str, str] = Field(default_factory=dict)
    materialization_overrides: dict[str, str] = Field(default_factory=dict)
    var_defaults: dict[str, str] = Field(default_factory=dict)
    refreshed_var_overrides: dict[str, str] = Field(default_factory=dict)
    cdc_watermark_overrides: dict[str, str | CdcWatermarkOverride] = Field(default_factory=dict)
    lookup_tiebreakers: dict[str, str] = Field(default_factory=dict)
    aggregate_overrides: dict[str, dict[str, str]] = Field(default_factory=dict)
    unique_key_overrides: dict[str, list[str]] = Field(default_factory=dict)
    unmapped_column_overrides: dict[str, dict[str, str]] = Field(default_factory=dict)
    type_overrides: dict[str, dict[str, str]] = Field(default_factory=dict)
    scd2_targets: dict[str, Scd2Target] = Field(default_factory=dict)
    flow_control_acknowledged: list[str] = Field(default_factory=list)
    run_id_var: str | None = None
    # Schema (on Oracle: user) that holds the dbt snapshots of SCD Type 2 targets.
    snapshot_schema: str | None = None

    @field_validator("run_id_var")
    @classmethod
    def _validate_run_id_var(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        if not cleaned or not _DBT_VAR_NAME_RE.match(cleaned):
            raise ValueError(
                "run_id_var must be a valid dbt var identifier "
                f"(matching [A-Za-z_][A-Za-z0-9_]*), got '{value}'"
            )
        return cleaned

    @field_validator("snapshot_schema")
    @classmethod
    def _validate_snapshot_schema(cls, value: str | None) -> str | None:
        return None if value is None else check_snapshot_schema(value)

    @field_validator("unmapped_column_overrides")
    @classmethod
    def _validate_unmapped_column_overrides(
        cls, value: dict[str, dict[str, str]]
    ) -> dict[str, dict[str, str]]:
        cleaned: dict[str, dict[str, str]] = {}
        seen_targets: dict[str, str] = {}
        for raw_target, cols in value.items():
            target = str(raw_target).strip()
            if not target:
                raise ValueError("unmapped_column_overrides keys must name a target component or table")
            t_norm = target.lower()
            if t_norm in seen_targets:
                raise ValueError(
                    f"Duplicate unmapped_column_overrides entry for '{target}' "
                    f"('{seen_targets[t_norm]}' and '{target}')"
                )
            seen_targets[t_norm] = target
            col_clean: dict[str, str] = {}
            seen_cols: dict[str, str] = {}
            for raw_col, raw_expr in cols.items():
                col = str(raw_col).strip()
                if not col:
                    raise ValueError(
                        f"unmapped_column_overrides['{raw_target}'] column name must be non-empty"
                    )
                c_norm = col.lower()
                if c_norm in seen_cols:
                    raise ValueError(
                        f"Duplicate unmapped_column_overrides column '{col}' on '{target}' "
                        f"('{seen_cols[c_norm]}' and '{col}')"
                    )
                seen_cols[c_norm] = col
                expr_val = str(raw_expr).strip()
                if not expr_val:
                    raise ValueError(
                        f"unmapped_column_overrides['{raw_target}']['{raw_col}'] must be a non-empty "
                        "SQL/ODI expression or 'NULL'"
                    )
                col_clean[col] = expr_val
            cleaned[target] = col_clean
        return cleaned

    @field_validator("type_overrides")
    @classmethod
    def _validate_type_overrides(
        cls, value: dict[str, dict[str, str]]
    ) -> dict[str, dict[str, str]]:
        cleaned: dict[str, dict[str, str]] = {}
        seen_targets: dict[str, str] = {}
        for raw_target, cols in value.items():
            target = str(raw_target).strip()
            if not target:
                raise ValueError("type_overrides keys must name a target component or table")
            t_norm = target.lower()
            if t_norm in seen_targets:
                raise ValueError(
                    f"Duplicate type_overrides entry for '{target}' "
                    f"('{seen_targets[t_norm]}' and '{target}')"
                )
            seen_targets[t_norm] = target
            col_clean: dict[str, str] = {}
            seen_cols: dict[str, str] = {}
            for raw_col, raw_type in cols.items():
                col = str(raw_col).strip()
                if not col:
                    raise ValueError(f"type_overrides['{raw_target}'] column name must be non-empty")
                c_norm = col.lower()
                if c_norm in seen_cols:
                    raise ValueError(
                        f"Duplicate type_overrides column '{col}' on '{target}' "
                        f"('{seen_cols[c_norm]}' and '{col}')"
                    )
                seen_cols[c_norm] = col
                col_clean[col] = _validate_sql_datatype(
                    raw_type, f"type_overrides['{raw_target}']['{raw_col}']"
                )
            cleaned[target] = col_clean
        return cleaned

    @field_validator("cdc_watermark_overrides")
    @classmethod
    def _validate_cdc_watermark_overrides(
        cls, value: dict[str, str | CdcWatermarkOverride]
    ) -> dict[str, str | CdcWatermarkOverride]:
        cleaned: dict[str, str | CdcWatermarkOverride] = {}
        seen_norm: dict[str, str] = {}
        for raw_key, raw_spec in value.items():
            key = str(raw_key).strip()
            if not key:
                raise ValueError("cdc_watermark_overrides keys must name a CDC source component or table")
            norm = key.lower()
            if norm in seen_norm:
                raise ValueError(
                    f"Duplicate cdc_watermark_overrides entry for '{key}' "
                    f"('{seen_norm[norm]}' and '{key}')"
                )
            seen_norm[norm] = key
            if isinstance(raw_spec, str):
                col = raw_spec.strip()
                if not _COL_IDENT_RE.match(col):
                    raise ValueError(
                        f"cdc_watermark_overrides['{raw_key}'] must be a valid column identifier "
                        f"(matching [A-Za-z_][A-Za-z0-9_$]*), got '{raw_spec}'"
                    )
                cleaned[key] = col
            else:
                cleaned[key] = raw_spec
        return cleaned

    @field_validator("refreshed_var_overrides")
    @classmethod
    def _validate_refreshed_var_overrides(cls, value: dict[str, str]) -> dict[str, str]:
        cleaned: dict[str, str] = {}
        seen_norm: dict[str, str] = {}
        for raw_key, raw_var in value.items():
            key = str(raw_key).strip()
            norm = key.lstrip("#:").lower()
            if not norm:
                raise ValueError("refreshed_var_overrides keys must name an ODI variable")
            if norm in seen_norm:
                raise ValueError(
                    f"Duplicate refreshed_var_overrides entry for '{norm}' "
                    f"('{seen_norm[norm]}' and '{key}')"
                )
            seen_norm[norm] = key
            dbt_var = str(raw_var).strip()
            if not _DBT_VAR_NAME_RE.match(dbt_var):
                raise ValueError(
                    f"refreshed_var_overrides['{raw_key}'] must be a valid dbt var identifier "
                    f"(matching [A-Za-z_][A-Za-z0-9_]*), got '{raw_var}'"
                )
            cleaned[key] = dbt_var
        return cleaned

    @classmethod
    def load(cls, path: Path | None, *, required: bool = False) -> OverridesConfig:
        """Load overrides; a file the user named explicitly (required=True) must exist."""
        if path is None:
            return cls()
        if not path.exists():
            if required:
                raise FileNotFoundError(f"overrides file not found: {path}")
            return cls()
        data = load_yaml_strict(path) or {}
        if not isinstance(data, dict):
            raise ValueError(f"overrides file '{path}' must be a YAML mapping")
        return cls.model_validate(data)


class ReconcileConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    engine: Literal["duckdb", "audit-helper", "reladiff"] = "duckdb"
    tier: Literal["all", "schema", "count", "row", "data"] = "all"
    dual_run_cycles_required: int = Field(default=2, ge=1)


class ProjectConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    target_dialect: str = "oracle"
    schema_freeze: bool = True
    packages_mode: Literal["local", "hub"] = "local"
    lookback_days: int = 365
    max_input_tokens: int = 12000
    max_fix_attempts: int = 2
    state_db: Path = Path(".odi2dbt/state.db")
    overrides: OverridesConfig = Field(default_factory=OverridesConfig)
    reconcile: ReconcileConfig = Field(default_factory=ReconcileConfig)

    @field_validator("target_dialect")
    @classmethod
    def _validate_target_dialect(cls, value: str) -> str:
        return normalize_dialect(value)
