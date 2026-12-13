"""Configuration models for inf2dbt project, overrides, LLM gateway, and reconciliation."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from inf2dbt.models.ir import MappletIR
from inf2dbt.models.proposal import Materialization, ModelLayer

_DBT_VAR_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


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
    run_id_var: str | None = None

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
