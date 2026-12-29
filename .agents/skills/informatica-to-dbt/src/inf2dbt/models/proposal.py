"""Hierarchy proposal Pydantic models for Stage 2 Suggest-and-Create."""

from __future__ import annotations

import re
import zoneinfo
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

ModelLayer = Literal["staging", "intermediate", "marts", "snapshots", "macros"]
Materialization = Literal["view", "ephemeral", "table", "incremental", "snapshot"]
ApprovalStatus = Literal["PROPOSED", "APPROVED", "MODIFIED"]
TriggerModel = Literal["external_scheduler", "airflow_schedule"]
_TZ_NAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_+-]*(?:/[A-Za-z0-9_+-]+)*$")


def check_timezone(value: str, field: str) -> str:
    try:
        if not _TZ_NAME_RE.match(value):
            raise ValueError(value)
        zoneinfo.ZoneInfo(value)
    except (zoneinfo.ZoneInfoNotFoundError, ValueError):
        raise ValueError(
            f"{field} must be an IANA time zone name such as Europe/Istanbul, got {value!r}"
        ) from None
    return value


class ProposedModel(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    model_name: str
    layer: ModelLayer
    relative_path: Path
    materialization: Materialization
    source_mapping: str
    upstream_refs: list[str] = Field(default_factory=list)
    rationale: str = ""
    target_instance: str | None = None
    source_system: str | None = None
    source_table: str | None = None
    tags: list[str] = Field(default_factory=list)


class OffloadTaskSpec(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    mapping_name: str
    folder_name: str
    reason: str
    target_engine: Literal["apache_hop", "dlt", "airbyte", "spark"] = "apache_hop"
    manifest_path: Path
    source_tables: list[str] = Field(default_factory=list)
    target_tables: list[str] = Field(default_factory=list)


class LegacyCommand(BaseModel):
    """One command of a PowerCenter Command task, scrubbed of credentials for review."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str
    command: str


class CommandTaskSpec(BaseModel):
    """A PowerCenter Command task: OS commands that ran on the Informatica host.

    The DAG task fails closed until a reviewer supplies ``replacement_command`` through
    ``overrides.yml`` ``command_overrides[override_key]``.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    instance_name: str
    override_key: str
    legacy_commands: list[LegacyCommand] = Field(default_factory=list)
    replacement_command: str | None = None
    manifest_path: Path


class SelectorSpec(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str
    description: str = ""
    definition: dict[str, Any] = Field(default_factory=dict)


class TriggerSpec(BaseModel):
    """How runs of the generated DAG start. The reviewer approves it with the proposal.

    ``model`` is the reviewer's choice: ``external_scheduler`` (for example BMC Control-M
    through the Airflow API; the DAG has ``schedule=None`` and documents the legacy schedule)
    or ``airflow_schedule`` (the DAG carries the legacy schedule over, or fails closed when
    it has no exact Airflow translation). ``legacy_schedule``, ``airflow_schedule`` and
    ``airflow_schedule_problem`` describe the export and are read-only: convert fails
    closed when ``airflow_schedule`` differs from the translation of the export.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    model: TriggerModel = "external_scheduler"
    legacy_schedule: str = ""
    airflow_schedule: str | None = None
    airflow_schedule_problem: str | None = None
    timezone: str | None = None
    max_active_runs: int = Field(default=1, ge=1)

    @field_validator("timezone")
    @classmethod
    def _validate_timezone(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return check_timezone(value, "timezone")


class HierarchyProposal(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    proposal_id: str = ""
    workflow_name: str
    folder_name: str = ""
    ir_dir: str | None = None
    approval_status: ApprovalStatus = "PROPOSED"
    source_sha256: str = ""
    ir_sha256: str = ""
    plan_sha256: str = ""
    overrides_sha256: str = ""
    approved_by: str | None = None
    approved_at: str | None = None
    approval_note: str | None = None
    approval_signature: str | None = None
    models: list[ProposedModel] = Field(default_factory=list)
    cosmos_dag_path: Path | None = None
    trigger: TriggerSpec = Field(default_factory=TriggerSpec)
    offload_tasks: list[str] = Field(default_factory=list)
    offload_specs: list[OffloadTaskSpec] = Field(default_factory=list)
    command_tasks: list[CommandTaskSpec] = Field(default_factory=list)
    selectors: list[SelectorSpec] = Field(default_factory=list)
