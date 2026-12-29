"""Typed ODI-* diagnostic registry and models."""

from __future__ import annotations

from enum import StrEnum
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, field_validator

from odi2dbt.core.redaction import scrub_credentials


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


DIAGNOSTIC_REGISTRY: dict[str, tuple[ErrorKind, ErrorSeverity, str]] = {
    "ODI-ING-001": (
        ErrorKind.INGESTION,
        ErrorSeverity.INFO,
        "Non-IANA XML encoding prolog normalized (e.g., ISO8859_1 -> ISO-8859-1).",
    ),
    "ODI-ING-002": (
        ErrorKind.INGESTION,
        ErrorSeverity.ERROR,
        "Unbound ODI variable (#PROJECT.VAR / #GLOBAL.VAR) missing from --vars and SnpVar defaults.",
    ),
    "ODI-ING-003": (
        ErrorKind.INGESTION,
        ErrorSeverity.ERROR,
        "Unresolved SnpMapRef / SnpFKXRef / SnpMapExprRef reference (datastore, column, expression ref, or reusable mapping).",
    ),
    "ODI-ING-004": (
        ErrorKind.INGESTION,
        ErrorSeverity.WARNING,
        "Dormant mapping: 0 successful runs in the execution log window; SKIP_DORMANT needs explicit approval.",
    ),
    "ODI-ING-005": (
        ErrorKind.INGESTION,
        ErrorSeverity.ERROR,
        "Package rejected: it has no mapping step, a step names a mapping that is not in the export, "
        "or a mapping is run by several packages or with several deployment specs.",
    ),
    "ODI-ING-006": (
        ErrorKind.INGESTION,
        ErrorSeverity.ERROR,
        "Incomplete ODI Plain Export detected (0 SnpMapComp rows); re-export using ODI SmartExport.",
    ),
    "ODI-ANA-001": (
        ErrorKind.ANALYSIS,
        ErrorSeverity.INFO,
        "Pruned IR exceeded max_input_tokens and was topologically chunked.",
    ),
    "ODI-ANA-002": (
        ErrorKind.ANALYSIS,
        ErrorSeverity.ERROR,
        "Multiple SnpDeploySpec definitions and no package step binding; physical design (KMs) not selected.",
    ),
    "ODI-ANA-003": (
        ErrorKind.ANALYSIS,
        ErrorSeverity.WARNING,
        "FILE datastore, cross-platform LKM (Sqoop/JDBC), or JKM CDC routed to OFFLOAD_ETL.",
    ),
    "ODI-ANA-004": (
        ErrorKind.ANALYSIS,
        ErrorSeverity.INFO,
        "Package contains non-mapping auxiliary steps, emitted as Airflow tasks that fail until implemented.",
    ),
    "ODI-PRS-001": (
        ErrorKind.PARSING,
        ErrorSeverity.ERROR,
        "sqlglot parse error on ODI expression, join condition, filter, or SQL override.",
    ),
    "ODI-PRS-002": (
        ErrorKind.PARSING,
        ErrorSeverity.ERROR,
        "Unrecognized ODI expression function or technology-specific syntax.",
    ),
    "ODI-PRS-003": (
        ErrorKind.PARSING,
        ErrorSeverity.ERROR,
        "Unresolved ODI Substitution API call (<%=odiRef...%>) or TABLE_FUNCTION requiring hybrid refinement.",
    ),
    "ODI-GEN-001": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "Unsupported non-SQL Knowledge Module or Procedure (JYTHON, GROOVY, OS, BeanShell).",
    ),
    "ODI-GEN-002": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "Non-grouped AGGREGATE pass-through attribute ambiguity (requires explicit aggregation in overrides.yml).",
    ),
    "ODI-GEN-003": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "An SCD Type 2 target needs the role of its columns in overrides.yml scd2_targets.",
    ),
    "ODI-GEN-004": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "Multi-match LOOKUP (ANY) non-deterministic row-drift hazard (requires tie-breaker in overrides.yml).",
    ),
    "ODI-GEN-005": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "Shared Oracle SEQUENCE (NEXTVAL) cross-pipeline surrogate key hazard.",
    ),
    "ODI-GEN-006": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "Incremental IKM missing unique_key, missing CDC watermark predicate, or using unsupported load options (for example INSERT=false or non-boolean flags).",
    ),
    "ODI-GEN-007": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "Blocked for review: ODI logic not reproduced exactly; a TODO(odi2dbt) placeholder was emitted.",
    ),
    "ODI-GEN-008": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "Two mappings emit different content to the same dbt file (for example the same target table).",
    ),
    "ODI-GEN-009": (
        ErrorKind.GENERATION,
        ErrorSeverity.WARNING,
        "Target column is not mapped in ODI; excluded from merge updates, or blocked as ERROR when loading NULL is unsafe (incremental merge/append defaults, NOT NULL, or key column).",
    ),
    "ODI-GEN-010": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "Proposal is not APPROVED or its approval seal (source_sha256, plan_sha256, overrides_sha256) "
        "does not match; convert refuses PROPOSED, MODIFIED, or tampered proposals.",
    ),
    "ODI-GEN-011": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "Load strategy is ambiguous (no IKM, several IKMs, or unknown truncate/flow-control options).",
    ),
    "ODI-GEN-012": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "One dbt var has different values in different mappings.",
    ),
    "ODI-GEN-013": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "Vendored dbt packages are missing or declare dbt Hub dependencies; dbt deps would need internet access.",
    ),
    "ODI-GEN-014": (
        ErrorKind.GENERATION,
        ErrorSeverity.WARNING,
        "Orphaned generator-owned file remains in the dbt project directory and is no longer produced by any active mapping or proposal.",
    ),
    "ODI-GEN-015": (
        ErrorKind.GENERATION,
        ErrorSeverity.WARNING,
        "An SCD Type 2 table is built from a dbt snapshot, as recorded in overrides.yml scd2_targets; load the existing history before the first run.",
    ),
    "ODI-GEN-016": (
        ErrorKind.GENERATION,
        ErrorSeverity.INFO,
        "An EXPRESSION attribute could not be converted, but the model does not read it; the model carries NULL for it.",
    ),
    "ODI-SED-001": (
        ErrorKind.GENERATION,
        ErrorSeverity.INFO,
        "Delimited FILE lookup datastore scaffolded as a dbt seed under "
        "seeds/<folder>/lkp_<name>.csv; populate the CSV before running dbt seed.",
    ),
    "ODI-SED-002": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "FILE datastore cannot be scaffolded as a dbt seed (fixed-width, VSAM, non-lookup usage, "
        "target FILE, non-SQL KM, unsupported delimiter/format, or missing attributes); route to "
        "OFFLOAD_ETL or review.",
    ),
    "ODI-SED-003": (
        ErrorKind.GENERATION,
        ErrorSeverity.INFO,
        "Existing user-supplied seed CSV preserved without overwriting.",
    ),
    "ODI-INT-001": (
        ErrorKind.INTERNAL,
        ErrorSeverity.ERROR,
        "Unhandled internal error during mapping conversion; this mapping failed while the rest of the batch continued.",
    ),
    "ODI-VAL-001": (
        ErrorKind.VALIDATION,
        ErrorSeverity.ERROR,
        "Target dialect SQL syntax error or untranslated ODI token (#VAR, odiRef, @{R0}).",
    ),
    "ODI-VAL-002": (
        ErrorKind.VALIDATION,
        ErrorSeverity.ERROR,
        "Schema-freeze violation: missing, extra, or renamed target SnpCol column.",
    ),
    "ODI-VAL-003": (
        ErrorKind.VALIDATION,
        ErrorSeverity.ERROR,
        "dbt-core v1 parse/compile failure, Cosmos DAG AST error, or Recce breaking-change alert.",
    ),
    "ODI-REC-001": (
        ErrorKind.RECONCILIATION,
        ErrorSeverity.ERROR,
        "Schema column/datatype mismatch between legacy ODI target and dbt model.",
    ),
    "ODI-REC-002": (
        ErrorKind.RECONCILIATION,
        ErrorSeverity.ERROR,
        "Row count or aggregate delta exceeds configured threshold.",
    ),
    "ODI-REC-003": (
        ErrorKind.RECONCILIATION,
        ErrorSeverity.ERROR,
        "Row hash or keyed column value mismatch.",
    ),
    "ODI-SEC-001": (
        ErrorKind.SECURITY,
        ErrorSeverity.ERROR,
        "Blocked LLM request to non-allowlisted external host (zero-egress guard).",
    ),
    "ODI-SEC-002": (
        ErrorKind.SECURITY,
        ErrorSeverity.ERROR,
        "Unredacted sensitive literal detected in prompt payload.",
    ),
    "ODI-SEC-003": (
        ErrorKind.SECURITY,
        ErrorSeverity.ERROR,
        "Path traversal or symlink escape attempt blocked while emitting generated files.",
    ),
    "ODI-VAL-004": (
        ErrorKind.VALIDATION,
        ErrorSeverity.ERROR,
        "Unresolved TODO(odi2dbt) placeholder remains in a generated model or snapshot.",
    ),
    "ODI-VAL-005": (
        ErrorKind.VALIDATION,
        ErrorSeverity.ERROR,
        "NOT_RUN: a requested validation gate did not run (tool missing, unsupported version, timeout, or no IR).",
    ),
    "ODI-VAL-006": (
        ErrorKind.VALIDATION,
        ErrorSeverity.ERROR,
        "Offline dbt Jinja render or DuckDB EXPLAIN failed (unknown relation, column, or function).",
    ),
    "ODI-VAL-007": (
        ErrorKind.VALIDATION,
        ErrorSeverity.ERROR,
        "dbt config (grants, schema, database, alias, hooks, dispatch, ...), dbt packages other than "
        "the unchanged vendored ones, or Jinja outside the "
        "allowlist in a generated dbt file (anything but ref, source, var, "
        "listed config keys, is_incremental, this, read-only adapter lookups, listed package macros "
        "and project macros).",
    ),
    "ODI-VAL-008": (
        ErrorKind.VALIDATION,
        ErrorSeverity.ERROR,
        "Airflow DAG gate: a generated Cosmos DAG is fail-closed because convert blocked its "
        "mapping, or a mapping with unresolved TODO(odi2dbt) placeholders has a DAG without the "
        "fail-closed guard.",
    ),
    "ODI-VAL-009": (
        ErrorKind.VALIDATION,
        ErrorSeverity.ERROR,
        "Generated file no longer matches its Content-SHA256 header (edited after generation); "
        "regenerate it with 'convert --force', or remove the Content-SHA256 line to take "
        "ownership of the file.",
    ),
    "ODI-VAL-010": (
        ErrorKind.VALIDATION,
        ErrorSeverity.ERROR,
        "Airflow DAG manifest-slice gate: a Cosmos group of a generated DAG would not import "
        "(a model unknown or ephemeral in the dbt manifest, a model that two DAGs build, a model "
        "that no DAG builds, a shared staging view that cannot be built once, or a model file "
        "newer than the manifest); fix it, run dbt parse and 'odi2dbt dag-manifests' again.",
    ),
    "ODI-VAL-011": (
        ErrorKind.VALIDATION,
        ErrorSeverity.ERROR,
        "The DAG of a package with several mappings starts a mapping DAG that does not exist.",
    ),
    "ODI-REC-004": (
        ErrorKind.RECONCILIATION,
        ErrorSeverity.ERROR,
        "Duplicate join key values on source or target; keyed comparison is not reliable.",
    ),
    "ODI-REC-005": (
        ErrorKind.RECONCILIATION,
        ErrorSeverity.ERROR,
        "Invalid, unsafe, or unbound reconciliation config (where_filter, table name, dialect, "
        "join columns, or a self-compare: one relation under two names or a view that reads "
        "the other side); NOT_RUN.",
    ),
    "ODI-REC-006": (
        ErrorKind.RECONCILIATION,
        ErrorSeverity.ERROR,
        "NOT_RUN: a reconciliation tier or engine did not execute.",
    ),
    "ODI-REC-007": (
        ErrorKind.RECONCILIATION,
        ErrorSeverity.ERROR,
        "A reconcile tier compared zero rows on both sides; NOT_RUN unless the table "
        "declares expected_empty with a reason.",
    ),
    "ODI-REC-008": (
        ErrorKind.RECONCILIATION,
        ErrorSeverity.WARNING,
        "Reconcile run does not count as a dual-run cycle (no --cycle-id and no partition "
        "window).",
    ),
    "ODI-SEC-004": (
        ErrorKind.SECURITY,
        ErrorSeverity.ERROR,
        "LLM output rejected (unknown path, file kind, refs, columns, or forbidden construct); draft kept.",
    ),
    "ODI-SEC-005": (
        ErrorKind.SECURITY,
        ErrorSeverity.WARNING,
        "Literal redaction is disabled (--no-redact-literals); prompts carry raw literals.",
    ),
    "ODI-SEC-006": (
        ErrorKind.SECURITY,
        ErrorSeverity.WARNING,
        "External LLM egress is allowed (--allow-external-egress); use only outside the air gap.",
    ),
    "ODI-SEC-007": (
        ErrorKind.SECURITY,
        ErrorSeverity.ERROR,
        "LLM request not sent or failed (API error, timeout, or IR over budget); deterministic draft kept.",
    ),
    "ODI-SEC-008": (
        ErrorKind.SECURITY,
        ErrorSeverity.ERROR,
        "Export text with Jinja delimiters ('{' followed by '{', '%' or '#') reached a generated "
        "dbt file; it is written escaped so dbt prints it literally, and the mapping is blocked "
        "for review.",
    ),
    "ODI-ING-007": (
        ErrorKind.INGESTION,
        ErrorSeverity.ERROR,
        "ODI XML file rejected: unreadable, too large, DOCTYPE present, unknown encoding, or malformed XML.",
    ),
    "ODI-ING-008": (
        ErrorKind.INGESTION,
        ErrorSeverity.WARNING,
        "Expression reference points to a non-column object (sequence, user function, component); ODI RefText kept.",
    ),
    "ODI-ING-009": (
        ErrorKind.INGESTION,
        ErrorSeverity.WARNING,
        "Suspect text encoding (C1 control characters or BOM/prolog conflict); check the export encoding.",
    ),
    "ODI-ING-010": (
        ErrorKind.INGESTION,
        ErrorSeverity.ERROR,
        "Unresolved SnpMapConn: connector point or component not found in the mapping; the edge is missing.",
    ),
    "ODI-ING-011": (
        ErrorKind.INGESTION,
        ErrorSeverity.ERROR,
        "Duplicate object key in the ODI export; the first object is kept.",
    ),
    "ODI-ING-012": (
        ErrorKind.INGESTION,
        ErrorSeverity.WARNING,
        "Mapping project not resolved; project_name is empty and project-scoped variables do not apply.",
    ),
    "ODI-ING-013": (
        ErrorKind.INGESTION,
        ErrorSeverity.ERROR,
        "Ambiguous attribute expressions (several SnpMapExpr where not supported, or SET input not resolved).",
    ),
    "ODI-ING-014": (
        ErrorKind.INGESTION,
        ErrorSeverity.ERROR,
        "Name clash: two components, or two attributes of one connector point, have the same name.",
    ),
    "ODI-ING-015": (
        ErrorKind.INGESTION,
        ErrorSeverity.ERROR,
        "Duplicate artifact id in the corpus (same folder and object name from different exports).",
    ),
    "ODI-ING-016": (
        ErrorKind.INGESTION,
        ErrorSeverity.ERROR,
        "Package rejected: non-variable step (procedure, ODI tool, scenario, other), a loop in the step "
        "flow, or several entry steps in a package with several mappings.",
    ),
    "ODI-ING-017": (
        ErrorKind.INGESTION,
        ErrorSeverity.WARNING,
        "Mapping not found in the execution log; activity is UNKNOWN (not DORMANT).",
    ),
    "ODI-ING-018": (
        ErrorKind.INGESTION,
        ErrorSeverity.ERROR,
        "Execution log row not usable: timestamp not parsed or ambiguous; affected mappings stay UNKNOWN.",
    ),
    "ODI-ING-019": (
        ErrorKind.INGESTION,
        ErrorSeverity.ERROR,
        "Deployment spec bound by the package step is not in the export; physical design (KMs) not selected.",
    ),
    "ODI-ING-020": (
        ErrorKind.INGESTION,
        ErrorSeverity.INFO,
        "Package with several mapping steps was split: one proposal and DAG for each mapping, and a "
        "package DAG that starts them in step order.",
    ),
    "ODI-ANA-005": (
        ErrorKind.ANALYSIS,
        ErrorSeverity.ERROR,
        "Unsupported component type for deterministic conversion; routed to HYBRID_LLM.",
    ),
    "ODI-ANA-006": (
        ErrorKind.ANALYSIS,
        ErrorSeverity.ERROR,
        "Mapping graph defect: cycle, dangling non-target sink, or transform without upstream.",
    ),
    "ODI-ANA-007": (
        ErrorKind.ANALYSIS,
        ErrorSeverity.ERROR,
        "Mapping has no target datastore.",
    ),
    "ODI-ANA-008": (
        ErrorKind.ANALYSIS,
        ErrorSeverity.WARNING,
        "Mapping is DORMANT; SKIP_DORMANT is applied only after explicit approval in the proposal.",
    ),
    "ODI-ANA-009": (
        ErrorKind.ANALYSIS,
        ErrorSeverity.ERROR,
        "Mapping IR carries ingest ERROR diagnostics; the deterministic route is blocked.",
    ),
    "ODI-ASM-010": (
        ErrorKind.ANALYSIS,
        ErrorSeverity.WARNING,
        "Exported REUSABLE_MAPPING is not referenced by any mapping in the ingested corpus.",
    ),
    "ODI-ASM-011": (
        ErrorKind.ANALYSIS,
        ErrorSeverity.WARNING,
        "Unpackaged STANDALONE_MAPPING orphan is not invoked by any ODI package in the ingested corpus.",
    ),
    "ODI-ASM-012": (
        ErrorKind.ANALYSIS,
        ErrorSeverity.ERROR,
        "Ingested ODI package references a mapping absent from the ingested IR corpus.",
    ),
    "ODI-ASM-013": (
        ErrorKind.ANALYSIS,
        ErrorSeverity.WARNING,
        "A mapping reads a table that an earlier step of the same package loads; dbt must build that "
        "table in the schema that the source points to.",
    ),
    "ODI-DAG-001": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "ODI package step flow cannot be represented faithfully in Airflow (missing PackageIR, "
        "unsupported step type, unknown step target, cycle, or unreachable step); the DAG fails closed.",
    ),
    "ODI-DAG-002": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "The approved trigger model airflow_schedule has no legacy schedule to carry over (ODI package "
        "exports carry no schedule); the DAG fails closed.",
    ),
    "ODI-DAG-003": (
        ErrorKind.GENERATION,
        ErrorSeverity.ERROR,
        "A shared staging or reusable-mapping model would be built by the DAGs of two mappings "
        "(it is not a view over sources that the shared staging DAG builds once, nor ephemeral); "
        "two DAGs must not build the same table, so each of these DAGs fails closed.",
    ),
    "ODI-DAG-004": (
        ErrorKind.GENERATION,
        ErrorSeverity.WARNING,
        "The DAG of a package with several mappings was not written, because some of its mappings "
        "are not converted yet.",
    ),
}


class ConversionDiagnostic(BaseModel):
    model_config = ConfigDict(frozen=True)

    code: str
    kind: ErrorKind
    severity: ErrorSeverity
    source_artifact: str
    component_name: str | None = None
    message: str
    target_path: str | None = None
    fixable_by_regeneration: bool = False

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
        message: str | None = None,
        component_name: str | None = None,
        target_path: Path | str | None = None,
        severity: ErrorSeverity | None = None,
        fixable_by_regeneration: bool = False,
    ) -> ConversionDiagnostic:
        if code not in DIAGNOSTIC_REGISTRY:
            raise ValueError(f"Unknown diagnostic code: {code}")
        kind, default_sev, default_msg = DIAGNOSTIC_REGISTRY[code]
        return cls(
            code=code,
            kind=kind,
            severity=severity or default_sev,
            source_artifact=source_artifact,
            component_name=component_name,
            message=message or default_msg,
            target_path=str(target_path) if target_path is not None else None,
            fixable_by_regeneration=fixable_by_regeneration,
        )

    def to_row(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "severity": self.severity.value,
            "artifact": self.source_artifact,
            "component": self.component_name or "-",
            "target_path": self.target_path or "-",
            "message": self.message,
        }
