"""Configuration models for inf2dbt project, overrides, LLM gateway, and reconciliation."""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from inf2dbt.core.scd2 import Scd2Target, check_snapshot_schema
from inf2dbt.models.ir import MappletIR
from inf2dbt.models.proposal import Materialization, ModelLayer, check_timezone

_DBT_VAR_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_ROW_ORDER_RE = re.compile(r"^\s*([A-Za-z_$][\w$#]*)(?:\s+(asc|desc))?\s*$", re.IGNORECASE)


@dataclass(frozen=True)
class RowOrderKey:
    port: str
    descending: bool

    def sql(self, column: str) -> str:
        """Order like a PowerCenter Sorter with its default setting: NULL is the highest value."""
        return f"{column} desc nulls first" if self.descending else f"{column} asc nulls last"


def parse_row_order(entries: Sequence[str]) -> list[RowOrderKey]:
    """Parse ``["LOAD_DT", "SEQ_ID desc"]``; raise ValueError on anything else."""
    keys: list[RowOrderKey] = []
    for entry in entries:
        m = _ROW_ORDER_RE.match(entry)
        if m is None:
            raise ValueError(f"row_order entry {entry!r} must be '<input port>' plus asc or desc")
        if m.group(1).lower() in {k.port.lower() for k in keys}:
            raise ValueError(f"row_order repeats port {m.group(1)!r}")
        keys.append(RowOrderKey(m.group(1), (m.group(2) or "").lower() == "desc"))
    if not keys:
        raise ValueError("row_order needs at least one input port")
    return keys


def row_order_key(folder: str, mapping: str, instance: str) -> str:
    """Return the ``overrides.yml`` ``row_order`` key of a transformation instance."""
    return f"{folder}/{mapping}/{instance}"


class Scd2Entry(Scd2Target):
    """An ``scd2_targets`` entry, recorded on the target instance that inserts new versions."""

    replaced_instances: list[str] = Field(default_factory=list)


class SequenceEntry(BaseModel):
    """A ``sequences`` entry: the number a Sequence Generator would give next."""

    model_config = ConfigDict(extra="forbid")

    next_value: int = Field(ge=0, strict=True)


class LlmGatewayConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    base_url: str = ""
    model: str = "Qwen3-Coder"
    allowed_api_hosts: list[str] = Field(default_factory=list)
    allow_external_egress: bool = False
    ca_bundle: str | None = None
    timeout_seconds: float = 120.0
    max_input_tokens: int = 16000
    max_fix_attempts: int = 2
    concurrency: int = 1
    redact_literals: bool = True


class OverridesConfig(BaseModel):
    """Reviewed human decisions.

    Unknown keys and values are rejected, so a typo never silently does nothing.
    """

    model_config = ConfigDict(extra="forbid")

    schema_mappings: dict[str, str] = Field(default_factory=dict)
    datatype_overrides: dict[str, str] = Field(default_factory=dict)
    model_name_overrides: dict[str, str] = Field(default_factory=dict)
    layer_overrides: dict[str, ModelLayer] = Field(default_factory=dict)
    materialization_overrides: dict[str, Materialization] = Field(default_factory=dict)
    session_variants: dict[str, str] = Field(default_factory=dict)
    command_overrides: dict[str, str] = Field(default_factory=dict)
    row_order: dict[str, list[str]] = Field(default_factory=dict)
    fixed_width_sources: list[str] = Field(default_factory=list)
    scd2_targets: dict[str, Scd2Entry | Literal[False]] = Field(default_factory=dict)
    sequences: dict[str, SequenceEntry] = Field(default_factory=dict)
    run_id_var: str | None = None
    # Time zone of the PowerCenter node, for SESSSTARTTIME.
    session_timezone: str | None = None
    # Schema (on Oracle: user) that holds the dbt snapshots of SCD Type 2 targets.
    snapshot_schema: str | None = None

    @field_validator("fixed_width_sources")
    @classmethod
    def _validate_fixed_width_sources(cls, value: list[str]) -> list[str]:
        for key in value:
            parts = key.split("/")
            if len(parts) != 2 or not all(part.strip() for part in parts):
                raise ValueError(f"fixed_width_sources needs '<FOLDER>/<source>', got {key!r}")
        if len(set(value)) != len(value):
            raise ValueError("fixed_width_sources lists a source twice")
        return value

    @field_validator("scd2_targets")
    @classmethod
    def _validate_scd2_targets(
        cls, value: dict[str, Scd2Entry | Literal[False]]
    ) -> dict[str, Scd2Entry | Literal[False]]:
        for key in value:
            parts = key.split("/")
            if len(parts) != 3 or not all(part.strip() for part in parts):
                raise ValueError(
                    f"scd2_targets keys must be '<FOLDER>/<mapping>/<target instance>', got {key!r}"
                )
        return value

    @field_validator("row_order")
    @classmethod
    def _validate_row_order(cls, value: dict[str, list[str]]) -> dict[str, list[str]]:
        for key, entries in value.items():
            parts = key.split("/")
            if len(parts) != 3 or not all(part.strip() for part in parts):
                raise ValueError(
                    f"row_order keys must be '<FOLDER>/<mapping>/<transformation>', got {key!r}"
                )
            parse_row_order(entries)
        return value

    @field_validator("sequences")
    @classmethod
    def _validate_sequences(cls, value: dict[str, SequenceEntry]) -> dict[str, SequenceEntry]:
        for key in value:
            parts = key.split("/")
            if len(parts) != 3 or not all(part.strip() for part in parts):
                raise ValueError(
                    "sequences keys must be '<FOLDER>/<mapping>/<Sequence Generator>', "
                    f"got {key!r}"
                )
        return value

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

    @field_validator("session_timezone")
    @classmethod
    def _validate_session_timezone(cls, value: str | None) -> str | None:
        return None if value is None else check_timezone(value, "session_timezone")

    @field_validator("snapshot_schema")
    @classmethod
    def _validate_snapshot_schema(cls, value: str | None) -> str | None:
        return None if value is None else check_snapshot_schema(value)

    @field_validator("command_overrides")
    @classmethod
    def _validate_command_overrides(cls, value: dict[str, str]) -> dict[str, str]:
        for key, command in value.items():
            if len(key.split("/")) != 3 or not all(part.strip() for part in key.split("/")):
                raise ValueError(
                    "command_overrides keys must be '<FOLDER>/<workflow>/<task instance>', "
                    f"got {key!r}"
                )
            if not isinstance(command, str) or not command.strip():
                raise ValueError(f"command_overrides[{key!r}] must be a non-empty command")
            if "\x00" in command:
                raise ValueError(f"command_overrides[{key!r}] contains a NUL character")
        return value


class ReconcileConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    engine: Literal["audit-helper-ext", "reladiff", "duckdb"] = "duckdb"
    tier: Literal["all", "schema", "count", "row", "data"] = "all"
    dual_run_cycles_required: int = Field(default=7, ge=1)
    row_count_tolerance_pct: float = 0.0
    aggregate_tolerance_abs: float = 0.0001


class ProjectConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    target_dialect: str = "postgres"
    schema_freeze: bool = True
    packages_mode: Literal["local", "hub"] = "local"
    state_db: Path = Path(".inf2dbt/state.db")
    ir_dir: Path = Path(".inf2dbt/ir")
    lookback_days: int = 365
    overrides: OverridesConfig = Field(default_factory=OverridesConfig)
    llm: LlmGatewayConfig = Field(default_factory=LlmGatewayConfig)
    reconcile: ReconcileConfig = Field(default_factory=ReconcileConfig)
    built_relations: dict[str, str] = Field(default_factory=dict)
    source_relations: dict[str, list[str]] = Field(default_factory=dict)
    mapplets: list[MappletIR] = Field(default_factory=list)
