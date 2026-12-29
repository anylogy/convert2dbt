"""Reviewable dbt-core v1 hierarchy proposal models."""

from __future__ import annotations

import re
import zoneinfo
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator

from odi2dbt.core.strict_yaml import load_yaml_strict, normalize_dialect

TriggerModel = Literal["external_scheduler", "airflow_schedule"]
_TZ_NAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_+-]*(?:/[A-Za-z0-9_+-]+)*$")
ODI_LEGACY_SCHEDULE = (
    "none in the ODI export (ODI agent and load plan schedules are not part of a package export)"
)
ODI_NO_SCHEDULE_PROBLEM = "ODI package exports carry no schedule to carry over"


class TriggerSpec(BaseModel):
    """How runs of the generated DAG start. The reviewer approves it with the proposal.

    The same block as in inf2dbt. ``model`` is the reviewer's choice: ``external_scheduler``
    (for example BMC Control-M through the Airflow API; the DAG has ``schedule=None``) or
    ``airflow_schedule``, which fails closed (ODI-DAG-002) because an ODI package export has
    no schedule to carry over. ``legacy_schedule``, ``airflow_schedule`` and
    ``airflow_schedule_problem`` are read-only.
    """

    model_config = ConfigDict(extra="forbid")

    model: TriggerModel = "external_scheduler"
    legacy_schedule: str = ODI_LEGACY_SCHEDULE
    airflow_schedule: str | None = None
    airflow_schedule_problem: str | None = ODI_NO_SCHEDULE_PROBLEM
    timezone: str | None = None
    max_active_runs: int = Field(default=1, ge=1)

    @field_validator("timezone")
    @classmethod
    def _validate_timezone(cls, value: str | None) -> str | None:
        if value is None:
            return None
        try:
            if not _TZ_NAME_RE.match(value):
                raise ValueError(value)
            zoneinfo.ZoneInfo(value)
        except (zoneinfo.ZoneInfoNotFoundError, ValueError):
            raise ValueError(
                f"timezone must be an IANA time zone name such as Europe/Istanbul, got {value!r}"
            ) from None
        return value


UNRESOLVED_MATERIALIZATION = "unresolved"


class ProposedModel(BaseModel):
    model_config = ConfigDict(extra="forbid")

    layer: Literal["staging", "intermediate", "marts"]
    model_name: str
    relative_path: str
    materialization: Literal["view", "ephemeral", "table", "incremental", "unresolved"]
    incremental_strategy: str | None = None
    unique_key: list[str] = Field(default_factory=list)
    merge_exclude_columns: list[str] = Field(default_factory=list)
    review_blockers: list[str] = Field(default_factory=list)
    upstream_refs: list[str] = Field(default_factory=list)
    source_component: str | None = None
    shared_source_components: list[str] = Field(default_factory=list)
    target_component: str | None = None
    reusable_mapping: str | None = None
    rationale: str = ""


class ProposedSnapshot(BaseModel):
    model_config = ConfigDict(extra="forbid")

    snapshot_name: str
    relative_path: str
    target_component: str
    unique_key: list[str] = Field(default_factory=list)
    strategy: Literal["check", "timestamp"] = "check"
    check_cols: list[str] = Field(default_factory=list)
    updated_at: str | None = None
    upstream_ref: str = ""
    rationale: str = ""


class OffloadTask(BaseModel):
    model_config = ConfigDict(extra="forbid")

    task_name: str
    engine: Literal["dlt", "apache_hop", "spark", "airbyte_cdc", "airflow_operator"]
    source_component: str
    reason: str
    manifest_path: str


class ProposedSelector(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str
    description: str
    models: list[str] = Field(default_factory=list)


class HierarchyProposal(BaseModel):
    model_config = ConfigDict(extra="forbid")

    proposal_version: str = "1.0"
    proposal_id: str
    artifact_id: str
    mapping_name: str
    package_name: str | None = None
    folder_name: str
    target_dialect: str = "oracle"
    schema_freeze: bool = True
    status: Literal["PROPOSED", "APPROVED", "MODIFIED"] = "PROPOSED"
    skip: bool = False
    skip_reason: str | None = None
    target_load_order: list[str] = Field(default_factory=list)
    source_sha256: str = ""
    ir_sha256: str = ""
    plan_sha256: str = ""
    overrides_sha256: str = ""
    approved_by: str | None = None
    approved_at: str | None = None
    approval_note: str | None = None
    approval_signature: str | None = None
    models: list[ProposedModel] = Field(default_factory=list)
    snapshots: list[ProposedSnapshot] = Field(default_factory=list)
    offload_tasks: list[OffloadTask] = Field(default_factory=list)
    selectors: list[ProposedSelector] = Field(default_factory=list)
    cosmos_dag_path: str
    cosmos_dag_kind: Literal["DbtDag", "DbtTaskGroup"] = "DbtDag"
    # Set when package_name has several mapping steps: the DAG that starts this mapping's DAG,
    # and every step of the package in flow order.
    package_dag_path: str | None = None
    package_steps: list[str] = Field(default_factory=list)
    auxiliary_steps: list[str] = Field(default_factory=list)
    trigger: TriggerSpec = Field(default_factory=TriggerSpec)

    @field_validator("target_dialect")
    @classmethod
    def _validate_target_dialect(cls, value: str) -> str:
        return normalize_dialect(value)

    @property
    def unit_name(self) -> str:
        """The package or mapping that this proposal converts; it names the proposal file."""
        if self.package_dag_path:
            return self.mapping_name
        return self.package_name or self.mapping_name

    def to_yaml(self) -> str:
        return yaml.safe_dump(self.model_dump(mode="json"), sort_keys=False)

    @classmethod
    def from_yaml(cls, path: Path) -> HierarchyProposal:
        data = load_yaml_strict(path) or {}
        if not isinstance(data, dict):
            raise ValueError(f"Proposal YAML '{path}' must be a mapping.")
        return cls.model_validate(data)

    def to_markdown_tree(self, proposal_path: Path | None = None) -> str:
        """Render everything a reviewer must see before approving: tree, keys, blockers, next step."""
        lines = [
            f"# Proposed dbt-core v1 Hierarchy: `{self.mapping_name}`",
            "",
            f"- **Proposal file:** `{proposal_path or '-'}`",
            f"- **Status:** `{self.status}`",
        ]
        if self.skip:
            reason_txt = f" ({self.skip_reason})" if self.skip_reason else ""
            lines.append(f"- **Skip:** `True`{reason_txt}")
        lines += [
            f"- **Proposal ID:** `{self.proposal_id}`",
            f"- **Package:** `{self.package_name or '-'}`",
            f"- **Target Dialect:** `{self.target_dialect}`",
            f"- **Schema Freeze:** `{self.schema_freeze}`",
        ]
        if self.target_load_order:
            lines.append(f"- **Target Load Order:** `{' -> '.join(self.target_load_order)}`")
        lines += [
            f"- **Cosmos DAG:** `{self.cosmos_dag_path}` (`{self.cosmos_dag_kind}`)",
            "",
            "```text",
            "dbt_project/",
        ]
        for m in self.models:
            mat = m.materialization + (f":{m.incremental_strategy}" if m.incremental_strategy else "")
            lines.append(f"├── {m.relative_path}  [{mat}]  <- {', '.join(m.upstream_refs)}")
        for s in self.snapshots:
            lines.append(f"├── {s.relative_path}  [snapshot:{s.strategy}]  <- {s.upstream_ref}")
        for o in self.offload_tasks:
            lines.append(f"├── {o.manifest_path}  [offload:{o.engine}]  ({o.reason})")
        lines.append(f"└── {self.cosmos_dag_path}  [{self.cosmos_dag_kind}]")
        lines.append("```")
        lines.append("")
        lines.append("`dbt_project/` stands for the `--dbt-dir` passed to convert.")

        keyed = [m for m in self.models if m.unique_key or m.merge_exclude_columns]
        if keyed or self.snapshots:
            lines += ["", "## Keys", ""]
            for m in keyed:
                extra = f"; not updated on merge: {', '.join(m.merge_exclude_columns)}" if m.merge_exclude_columns else ""
                lines.append(f"- `{m.model_name}`: unique key {', '.join(m.unique_key) or '-'}{extra}")
            for sn in self.snapshots:
                lines.append(f"- `{sn.snapshot_name}` (snapshot): unique key {', '.join(sn.unique_key) or '-'}")
        if self.selectors:
            lines += ["", "## Selectors", ""]
            lines += [f"- `{sel.name}`: {', '.join(sel.models) or '-'}" for sel in self.selectors]
        if self.package_dag_path:
            lines += [
                "",
                "## Package Order",
                "",
                f"Package `{self.package_name}` runs several mappings. Its DAG "
                f"(`{self.package_dag_path}`) starts the DAG of each mapping in this order. `convert` "
                "writes it when every mapping of the package is approved and converted:",
                "",
            ]
            lines += [f"{i}. {step}" for i, step in enumerate(self.package_steps, start=1)]
        if self.auxiliary_steps:
            lines += ["", "## Package Steps Without a dbt Equivalent", ""]
            lines += [f"- {step} (the DAG task fails until a person implements it)" for step in self.auxiliary_steps]
        if self.offload_tasks:
            lines += ["", "## Offload Tasks", ""]
            lines += [
                f"- `{o.task_name}` ({o.engine}): {o.reason} (the DAG task fails until a person implements it)"
                for o in self.offload_tasks
            ]

        if self.package_dag_path:
            starter = (
                f"the package DAG (`{self.package_dag_path}`) starts it. The external scheduler "
                "(for example Control-M) must start the package DAG with the cadence the ODI agent "
                "or load plan used, and must not start this DAG as well."
            )
        else:
            starter = (
                "the external scheduler (for example Control-M) must start each run with the "
                "cadence the ODI agent or load plan used."
            )
        trig = self.trigger
        translation = (
            f"`{trig.airflow_schedule}`"
            if trig.airflow_schedule is not None
            else f"none: {trig.airflow_schedule_problem or 'no legacy schedule'}"
        )
        lines += [
            "",
            "## Trigger (reviewer decides)",
            "",
            "| Setting | Value |",
            "| :--- | :--- |",
            f"| `trigger.model` | `{trig.model}` |",
            f"| Legacy schedule | {trig.legacy_schedule} |",
            f"| Exact Airflow translation (`trigger.airflow_schedule`) | {translation} |",
            f"| `trigger.max_active_runs` | `{trig.max_active_runs}` |",
            "",
            f"`external_scheduler`: the DAG has `schedule=None`; {starter} "
            "`airflow_schedule` fails closed (`ODI-DAG-002`): an ODI package export has no schedule to "
            "carry over. Edit `trigger.model` or `trigger.max_active_runs` in the proposal file and "
            "approve it again to change them; the other trigger fields are read-only.",
        ]
        undecided = [m for m in self.models if m.materialization == UNRESOLVED_MATERIALIZATION]
        if undecided:
            lines += ["", "## Open Decisions", ""]
            lines += [
                f"- `{m.model_name}`: the load strategy cannot be derived from the ODI export. Set "
                f"`materialization_overrides` for `{m.target_component or m.model_name}` in overrides.yml "
                "and run propose again; deleting its review blocker alone does not decide it. Until "
                "then, convert blocks the model (ODI-GEN-011) and validate fails."
                for m in undecided
            ]

        blockers = [(m.model_name, b) for m in self.models for b in m.review_blockers]
        lines += ["", "## Review Blockers", ""]
        if blockers:
            lines += [f"- `{name}`: {text}" for name, text in blockers]
            lines += [
                "",
                "Resolve each blocker in overrides.yml and run propose again, or the reviewer accepts it by",
                "deleting it from `review_blockers` in the proposal file. Open blockers fail convert (ODI-GEN-011).",
            ]
        else:
            lines.append("None.")
        lines += [
            "",
            "## Next Step",
            "",
        ]
        if self.skip:
            reason_note = f" ({self.skip_reason})" if self.skip_reason else ""
            lines.append(
                f"This proposal is marked `skip: true`{reason_note}. A reviewer runs "
                "`odi2dbt approve --proposal <file> --by <reviewer>` (which sets `status: APPROVED` "
                "and stamps `source_sha256`, `plan_sha256`, and `overrides_sha256`) to skip "
                "conversion (no dbt SQL models, snapshots, offload manifests, or Cosmos DAG will "
                "be emitted), or sets `skip: false` and re-approves with `odi2dbt approve` to "
                "convert it instead."
            )
        else:
            lines.append(
                "A reviewer reads this plan and runs `odi2dbt approve --proposal <file> --by <reviewer>` "
                "(pass `--overrides` when overrides are used) to set `status: APPROVED` and stamp the "
                "approval seal (`source_sha256`, `plan_sha256`, `overrides_sha256`); `convert` refuses "
                "`PROPOSED`, `MODIFIED`, or any seal mismatch."
            )
        return "\n".join(lines) + "\n"
