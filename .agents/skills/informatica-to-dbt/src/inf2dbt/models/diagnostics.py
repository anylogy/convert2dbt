"""Typed diagnostics and conversion result models for inf2dbt."""

from __future__ import annotations

from enum import StrEnum
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from inf2dbt.core.redaction import scrub_credentials


class ErrorKind(StrEnum):
    INGESTION = "INGESTION"
    ANALYSIS = "ANALYSIS"
    PARSING = "PARSING"
    GENERATION = "GENERATION"
    VALIDATION = "VALIDATION"
    RECONCILIATION = "RECONCILIATION"
    SECURITY = "SECURITY"
    INTERNAL = "INTERNAL"


class ErrorSeverity(StrEnum):
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"


DIAGNOSTIC_CATALOG: dict[str, tuple[ErrorKind, ErrorSeverity, str]] = {
    "INF-ING-001": (
        ErrorKind.INGESTION,
        ErrorSeverity.WARNING,
        "XML encoding fallback applied.",
    ),
    "INF-ING-002": (
        ErrorKind.INGESTION,
        ErrorSeverity.WARNING,
        "Missing .par/.prm parameter binding for mapping variable or connection.",
    ),
    "INF-ING-003": (
        ErrorKind.INGESTION,
        ErrorSeverity.WARNING,
        "Unresolved cross-folder SHORTCUT target.",
    ),
    "INF-ING-004": (
        ErrorKind.INGESTION,
        ErrorSeverity.INFO,
        "Dormant mapping flagged via execution log audit (SKIP_DORMANT).",
    ),
    "INF-ING-005": (
        ErrorKind.INGESTION,
        ErrorSeverity.ERROR,
        "PowerCenter XML file rejected: unreadable, oversized, malformed, "
        "or not a PowerCenter export.",
    ),
    "INF-ING-020": (
        ErrorKind.INGESTION,
        ErrorSeverity.WARNING,
        "Embedded UTF-8 BOM or cp1252 BOM mojibake stripped from XML attribute values.",
    ),
    "INF-ANA-001": (
        ErrorKind.ANALYSIS,
        ErrorSeverity.WARNING,
        "Pruned IR exceeded max_input_tokens and requires topological chunking.",
    ),
    "INF-ANA-002": (
        ErrorKind.ANALYSIS,
        ErrorSeverity.WARNING,
        "Conflicting session overrides detected across multiple sessions calling one mapping.",
    ),
    "INF-ANA-003": (
        ErrorKind.ANALYSIS,
        ErrorSeverity.INFO,
        "Non-SQL / fixed-width / procedural mediation mapping routed to OFFLOAD_ETL.",
    ),
    "INF-ASM-010": (
        ErrorKind.ANALYSIS,
        ErrorSeverity.ERROR,
        "Workflow session task has no matching SESSION definition in the ingested export; "
        "mapping reference cannot be resolved.",
    ),
    "INF-ASM-011": (
        ErrorKind.ANALYSIS,
        ErrorSeverity.ERROR,
        "Workflow session references a mapping absent from the ingested IR corpus.",
    ),
    "INF-ASM-012": (
        ErrorKind.ANALYSIS,
        ErrorSeverity.WARNING,
        "Unscheduled orphan mapping is not invoked by any ingested workflow.",
    ),
    "INF-PRS-001": (
        ErrorKind.PARSING,
        ErrorSeverity.ERROR,
        "SQL parse error on Source Qualifier or Lookup SQL override.",
    ),
    "INF-PRS-002": (
        ErrorKind.PARSING,
        ErrorSeverity.ERROR,
        "Unrecognized Informatica expression function or syntax.",
    ),
    "INF-GEN-001": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "Unsupported transformation requiring offload or manual redesign.",
    ),
    "INF-GEN-002": (
        ErrorKind.GENERATION,
        ErrorSeverity.WARNING,
        "Non-grouped Aggregator pass-through port ambiguity.",
    ),
    "INF-GEN-003": (
        ErrorKind.GENERATION,
        ErrorSeverity.WARNING,
        "Stateful prior-row LOCAL VARIABLE escalated for window-function refactor.",
    ),
    "INF-GEN-004": (
        ErrorKind.GENERATION,
        ErrorSeverity.WARNING,
        "Multi-match Lookup (Use Any Value) non-deterministic row-drift hazard.",
    ),
    "INF-GEN-005": (
        ErrorKind.GENERATION,
        ErrorSeverity.WARNING,
        "Shared/reusable Sequence Generator cross-pipeline key collision hazard.",
    ),
    "INF-VAL-001": (
        ErrorKind.VALIDATION,
        ErrorSeverity.ERROR,
        "Target dialect SQL syntax error or untranslated Informatica token.",
    ),
    "INF-VAL-002": (
        ErrorKind.VALIDATION,
        ErrorSeverity.ERROR,
        "Schema-freeze violation: missing, extra, or renamed TARGETFIELD column.",
    ),
    "INF-VAL-003": (
        ErrorKind.VALIDATION,
        ErrorSeverity.ERROR,
        "dbt-core v1 parse/compile failure, Cosmos DAG AST error, or Recce failure.",
    ),
    "INF-REC-001": (
        ErrorKind.RECONCILIATION,
        ErrorSeverity.ERROR,
        "Schema datatype mismatch between legacy target and dbt model.",
    ),
    "INF-REC-002": (
        ErrorKind.RECONCILIATION,
        ErrorSeverity.ERROR,
        "Row count or aggregate delta exceeds configured threshold.",
    ),
    "INF-REC-003": (
        ErrorKind.RECONCILIATION,
        ErrorSeverity.ERROR,
        "Row hash or keyed column value mismatch.",
    ),
    "INF-REC-004": (
        ErrorKind.RECONCILIATION,
        ErrorSeverity.ERROR,
        "Unsafe or unbound reconcile config (self-compare, constant or unsafe "
        "hash_expression_override, no compared column, or an unsafe name or filter); NOT_RUN.",
    ),
    "INF-REC-005": (
        ErrorKind.RECONCILIATION,
        ErrorSeverity.ERROR,
        "A reconcile tier compared zero rows on both sides; NOT_RUN unless the table "
        "declares expected_empty with a reason.",
    ),
    "INF-REC-006": (
        ErrorKind.RECONCILIATION,
        ErrorSeverity.WARNING,
        "Reconcile run does not count as a dual-run cycle (no --cycle-id and no partition "
        "window).",
    ),
    "INF-SEC-001": (
        ErrorKind.SECURITY,
        ErrorSeverity.ERROR,
        "Blocked LLM request to non-allowlisted external host.",
    ),
    "INF-SEC-002": (
        ErrorKind.SECURITY,
        ErrorSeverity.ERROR,
        "Unredacted sensitive literal detected in prompt payload.",
    ),
    "INF-SEC-003": (
        ErrorKind.SECURITY,
        ErrorSeverity.ERROR,
        "Refused to write an emitted file outside the allowed output directory.",
    ),
    "INF-SEC-004": (
        ErrorKind.SECURITY,
        ErrorSeverity.ERROR,
        "LLM request failed (API error, redirect, or timeout); deterministic draft or last "
        "accepted files kept.",
    ),
    "INF-SEC-005": (
        ErrorKind.SECURITY,
        ErrorSeverity.ERROR,
        "Export text with Jinja delimiters ('{' followed by '{', '%' or '#') reached a generated "
        "dbt file; it is written escaped so dbt prints it literally, and the mapping is blocked "
        "for review.",
    ),
    "INF-GEN-006": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "PowerCenter semantics cannot be reproduced safely; mapping blocked for review.",
    ),
    "INF-GEN-007": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "Proposal is not approved; conversion refused.",
    ),
    "INF-GEN-008": (
        ErrorKind.GENERATION,
        ErrorSeverity.WARNING,
        "Orphaned generator-owned file detected in output directory.",
    ),
    "INF-VAL-004": (
        ErrorKind.VALIDATION,
        ErrorSeverity.ERROR,
        "Emitted model contains an unresolved conversion placeholder or undeclared source.",
    ),
    "INF-GEN-020": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "Mappings resolve one dbt var to different default values.",
    ),
    "INF-GEN-021": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "Two artifacts emit the same file path with different content.",
    ),
    "INF-GEN-022": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "A mapping named by the proposal is missing or ambiguous in the proposal folder.",
    ),
    "INF-GEN-023": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "A mapping runs in several sessions with conflicting overrides; select one session.",
    ),
    "INF-GEN-024": (
        ErrorKind.GENERATION,
        ErrorSeverity.WARNING,
        "A transformation uses the row order recorded in overrides.yml row_order; its ports "
        "must be unique per input row.",
    ),
    "INF-GEN-025": (
        ErrorKind.GENERATION,
        ErrorSeverity.WARNING,
        "A model reads a fixed-width file listed in overrides.yml fixed_width_sources; create "
        "the relation from landing/ before the first run. A number that does not match its "
        "picture becomes NULL.",
    ),
    "INF-GEN-026": (
        ErrorKind.GENERATION,
        ErrorSeverity.WARNING,
        "An SCD Type 2 table is built from a dbt snapshot, as recorded in overrides.yml "
        "scd2_targets; load the existing history before the first run.",
    ),
    "INF-GEN-027": (
        ErrorKind.GENERATION,
        ErrorSeverity.WARNING,
        "The target's Pre SQL truncates the table the session loads, so the model is rebuilt on "
        "every run.",
    ),
    "INF-GEN-028": (
        ErrorKind.GENERATION,
        ErrorSeverity.WARNING,
        "An ERROR() input default skips rows with a NULL input; the model filters them out.",
    ),
    "INF-GEN-029": (
        ErrorKind.GENERATION,
        ErrorSeverity.INFO,
        "A model carries NULL in a port that cannot be converted and that no column of the model "
        "uses.",
    ),
    "INF-GEN-030": (
        ErrorKind.GENERATION,
        ErrorSeverity.WARNING,
        "An unconnected Lookup reads the rows its own target held before the run; load the "
        "existing table before the first run.",
    ),
    "INF-GEN-031": (
        ErrorKind.GENERATION,
        ErrorSeverity.WARNING,
        "Sequence Generator numbers come from the recorded next_value and the highest number in "
        "the target; they stay unique but can differ from PowerCenter's.",
    ),
    "INF-SED-001": (
        ErrorKind.GENERATION,
        ErrorSeverity.INFO,
        "Delimited flat-file Lookup scaffolded as a dbt seed under "
        "seeds/<folder>/lkp_<name>.csv; populate the CSV before running dbt seed.",
    ),
    "INF-SED-002": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "Flat-file Lookup cannot be scaffolded as a dbt seed (fixed-width, VSAM, SQL override, "
        "indirect file list, unsupported delimiter/format, or missing ports); route to "
        "OFFLOAD_ETL or review.",
    ),
    "INF-SED-003": (
        ErrorKind.GENERATION,
        ErrorSeverity.INFO,
        "Existing user-supplied seed CSV preserved without overwriting.",
    ),
    "INF-DAG-001": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "A workflow link condition cannot be evaluated in Airflow; the DAG fails closed.",
    ),
    "INF-DAG-002": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "A session has no dbt models or offload task; the DAG fails closed.",
    ),
    "INF-DAG-003": (
        ErrorKind.GENERATION,
        ErrorSeverity.WARNING,
        "FAIL_PARENT_IF_INSTANCE_FAILS is missing from the workflow IR; the DAG treats it as YES.",
    ),
    "INF-DAG-004": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "A workflow link refers to an unknown task instance; the DAG fails closed.",
    ),
    "INF-DAG-005": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "An unsupported workflow task (Decision, non-filewatch EventWait, Assignment, "
        "Worklet, etc.) cannot run faithfully in Airflow; the DAG fails closed.",
    ),
    "INF-DAG-006": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "The approved trigger model airflow_schedule cannot carry the workflow SCHEDULEINFO "
        "over exactly (no exact cron, no time zone, or a stale proposal); the DAG fails closed.",
    ),
    "INF-DAG-007": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "A Command task has no reviewed replacement command in overrides.yml "
        "command_overrides; the DAG fails closed.",
    ),
    "INF-DAG-008": (
        ErrorKind.GENERATION,
        ErrorSeverity.INFO,
        "The legacy workflow schedule is left to the external scheduler (trigger model "
        "external_scheduler): the DAG has schedule=None and documents the legacy schedule.",
    ),
    "INF-DAG-009": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "A dbt model would be built by the DAGs of two workflows (one mapping in two workflows, "
        "or a shared staging model that is not a view over sources that the shared staging DAG "
        "builds once); two DAGs must not build the same table, so each of these DAGs fails "
        "closed.",
    ),
    "INF-VAL-005": (
        ErrorKind.VALIDATION,
        ErrorSeverity.ERROR,
        "Model is not one read-only SELECT, sets dbt config outside the allowlist in SQL or "
        "YAML (grants, schema, database, alias, hooks, dispatch, ...), installs dbt packages "
        "other than the unchanged vendored ones, or uses Jinja outside the "
        "allowlist (anything but ref, source, var, listed config keys, is_incremental, this, "
        "read-only adapter lookups, listed package macros and project macros).",
    ),
    "INF-VAL-006": (
        ErrorKind.VALIDATION,
        ErrorSeverity.ERROR,
        "Validation gate could not run (missing input, unsupported tool version, or timeout).",
    ),
    "INF-VAL-007": (
        ErrorKind.VALIDATION,
        ErrorSeverity.ERROR,
        "Generated file no longer matches its inf2dbt-hash header (edited after generation); "
        "regenerate it with 'convert --force', or remove the inf2dbt-hash line to take "
        "ownership of the file.",
    ),
    "INF-VAL-008": (
        ErrorKind.VALIDATION,
        ErrorSeverity.ERROR,
        "Airflow DAG manifest-slice gate: a Cosmos group of a generated DAG would not import "
        "(a model unknown or ephemeral in the dbt manifest, a model that two DAGs build, a model "
        "that no DAG builds, a shared staging view that cannot be built once, or a model file "
        "newer than the manifest); fix it, run dbt parse and 'inf2dbt dag-manifests' again.",
    ),
    "INF-INT-001": (
        ErrorKind.INTERNAL,
        ErrorSeverity.ERROR,
        "Unexpected internal exception during mapping conversion; mapping isolated as FAILED.",
    ),
}


class ConversionDiagnostic(BaseModel):
    model_config = ConfigDict(frozen=True)

    code: str
    kind: ErrorKind
    severity: ErrorSeverity
    source_artifact: str
    node_name: str | None = None
    message: str
    target_path: Path | None = None

    @field_validator("message")
    @classmethod
    def _scrub_credentials(cls, value: str) -> str:
        return scrub_credentials(value)

    @classmethod
    def from_code(
        cls,
        code: str,
        *,
        source_artifact: str,
        message: str,
        node_name: str | None = None,
        target_path: Path | None = None,
        severity: ErrorSeverity | None = None,
    ) -> ConversionDiagnostic:
        kind, default_severity, _ = DIAGNOSTIC_CATALOG.get(
            code, (ErrorKind.INTERNAL, ErrorSeverity.ERROR, "")
        )
        return cls(
            code=code,
            kind=kind,
            severity=severity or default_severity,
            source_artifact=source_artifact,
            node_name=node_name,
            message=message,
            target_path=target_path,
        )


class EmittedFile(BaseModel):
    model_config = ConfigDict(frozen=True)

    relative_path: Path
    content: str
    file_kind: str


class ConversionResult(BaseModel):
    model_config = ConfigDict(frozen=True)

    artifact_id: str
    engine_name: str
    files: list[EmittedFile] = Field(default_factory=list)
    diagnostics: list[ConversionDiagnostic] = Field(default_factory=list)
    status: Literal["CONVERTED", "PARTIAL", "FAILED", "SKIPPED"] = "CONVERTED"
