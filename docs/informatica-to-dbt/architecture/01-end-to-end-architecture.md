# 01 - End-to-End Architecture

This document defines the 5-stage system pipeline, core operational invariants, local state ledger, and Python interfaces for the Informatica-to-`dbt-core v1` conversion toolkit.
For the canonical target platform stack (`dbt-core v1`, air-gapped on-premises boundaries, OSS Apache Airflow + `astronomer-cosmos`, and an OpenAI-compatible LLM gateway), see [README.md](./README.md#canonical-target-platform-profile).

## End-to-End Suggest-and-Create Pipeline

The skill operates as a two-phase interactive or batch loop: it first **analyzes and suggests** a reviewable dbt model hierarchy and Airflow/Cosmos DAG topology from the Informatica XML exports, and upon approval (or in automated wave mode) **creates, validates, and reconciles** the generated artifacts.

```mermaid
flowchart TD
    xml["Informatica Workflow XMLs + .par Files + Execution Logs"] --> stage1["Stage 1: Ingest, Sniff Encoding, Split, and Dead-Code Audit"]
    stage1 --> ir["Canonical Mapping and Workflow IR (JSON / SQLite)"]
    ir --> stage2["Stage 2: Complexity Analysis, Routing, and Hierarchy Proposal"]

    stage2 -->|"DORMANT"| retire["Skip / Archive Dormant Mapping"]
    stage2 -->|"OFFLOAD_ETL"| offload["Offload Manifest (Apache Hop / dlt / Airbyte / Spark)"]
    stage2 -->|"ACTIVE dbt Candidates"| proposal["Reviewable Hierarchy Proposal (TOON / Markdown Tree)"]

    proposal -->|"Approved / Overridden"| route{"Engine Route"}
    route -->|"LOW / MEDIUM"| det["Stage 3A: Deterministic dbt-core v1 + Cosmos Generator"]
    route -->|"HIGH / VERY HIGH or Escalated Nodes"| llm["Stage 3B: Hybrid LLM Refinement Engine"]

    det --> bundle["Emitted Bundle (dbt-core v1 Models, YAML, Macros, Cosmos DAGs)"]
    llm --> bundle

    bundle --> val["Stage 4: Static, Schema-Freeze, dbt-core v1 Compile, and Recce CI"]
    val -->|"Errors and attempts left"| fix["Bounded Auto-Fix via LLM Gateway"]
    fix --> val
    val -->|"Valid or Escalated"| project["Target dbt-core v1 Repo + Airflow/Cosmos DAGs"]

    project --> recon["Stage 5: Cross-Dialect Reconciliation (dbt-audit-helper-ext / reladiff / DuckDB)"]
    legacy["Legacy Informatica Target Tables"] --> recon
    recon --> report["Parity Sign-Off Report (TOON / Markdown)"]
```

## Stage Responsibilities

1. **Stage 1 - Ingest, Split, and Dead-Code Audit ([02-xml-parsing-and-ir-schema.md](./02-xml-parsing-and-ir-schema.md)):**
   Safely parse PowerCenter XMLs (preserving `Windows-1252`/`MS1252` encodings), resolve shortcuts, mapplets, parameter files, and session overrides, cross-reference 12-month execution logs to tag `DORMANT` objects, and emit normalized `MappingIR` and `WorkflowIR` files.
2. **Stage 2 - Assess, Route, and Suggest dbt Hierarchy ([02-xml-parsing-and-ir-schema.md](./02-xml-parsing-and-ir-schema.md), [03-transformation-mapping-and-dbt-codegen.md](./03-transformation-mapping-and-dbt-codegen.md)):**
   Score every active mapping (`LOW` to `VERY HIGH`), route non-SQL workloads to `OFFLOAD_ETL`, and synthesize a concrete **`HierarchyProposal`** mapping each Informatica workflow, mapplet, branch, and target into proposed `staging`, `intermediate`, `marts`, `snapshots`, `macros`, and Airflow/Cosmos DAG files.
   Users (or the Antigravity agent) review and adjust naming/layer overrides in `overrides.yml`; a person then approves the hierarchy with an SSH signature (`inf2dbt approve`, namespace `2dbt-approval`) before any dbt files are created.
   The agent cannot approve: `convert` verifies the signature against the operator's `allowed_signers` in a trust directory the agent cannot write.
3. **Stage 3 - Create `dbt-core v1` Models and Airflow/Cosmos DAGs ([03-transformation-mapping-and-dbt-codegen.md](./03-transformation-mapping-and-dbt-codegen.md), [04-hybrid-llm-pipeline-and-validation.md](./04-hybrid-llm-pipeline-and-validation.md)):**
   Lower `LOW`/`MEDIUM` mappings deterministically via topological DAG lowering and `sqlglot` AST transpilation; escalate `HIGH`/`VERY HIGH` mappings and complex nodes to the air-gapped hybrid LLM engine.
   Emit both the `dbt-core v1` project tree and the corresponding Airflow + `astronomer-cosmos` DAG files.
   There is one DAG per workflow; each Cosmos group loads only its own slice of the manifest, which `dag-manifests` writes after `dbt parse`, and one shared staging DAG builds the staging views over sources once per deployment ([03-transformation-mapping-and-dbt-codegen.md](./03-transformation-mapping-and-dbt-codegen.md#dag-layout-at-estate-scale-90)).
4. **Stage 4 - Validate and Auto-Fix ([04-hybrid-llm-pipeline-and-validation.md](./04-hybrid-llm-pipeline-and-validation.md)):**
   Enforce Jinja/YAML parsing, `sqlglot` target dialect parsing, the Schema-Freeze column contract, `dbt-core v1` `parse`/`compile`, and **Recce** PR checks, with a bounded auto-fix loop (`max_fix_attempts = 2`) via the configured LLM gateway.
5. **Stage 5 - Reconcile and Sign Off ([05-reconciliation-and-parity-testing.md](./05-reconciliation-and-parity-testing.md)):**
   Verify 4-tier data parity against legacy Informatica targets (`schema`, `count`+`aggregates`, `row` hash, keyed `data` diff) across required dual-run windows before cutover.

## Core Architectural Invariants

These invariants apply across every stage and are referenced (not duplicated) by downstream documents:

1. **Strict Schema-Freeze Rule (`schema_freeze: true`):**
   Target table column names, logical datatypes, and row granularity must remain frozen 1:1 with legacy Informatica `<TARGETFIELD>` contracts during migration waves.
   Redesigning schemas simultaneously breaks automated row-level parity validation; dimensional remodeling happens strictly after PowerCenter cutover and decommissioning.
2. **Idempotent, Resumable Local Execution:**
   Every stage persists state in a local SQLite or DuckDB ledger (`.inf2dbt/state.db`) so large multi-thousand-mapping estates resume cleanly after interruption without external cloud state stores.
3. **No Silent Overwrites of Human Edits:**
   Every generated SQL, YAML, and Airflow Python file includes a provenance header (source folder, workflow, mapping, XML SHA-256) and content-hash tracking so manual engineer edits are never clobbered on re-runs.
4. **Configuration Overrides Over Code Forks:**
   Project-specific schema mappings, datatype overrides, `$$PARAM` defaults, naming rules, and approved hierarchy overrides live in a declarative `overrides.yml` file rather than forked Python logic.

## Local State Ledger Schema

`.inf2dbt/state.db` tracks complete migration provenance locally in SQLite:

| Table | Primary Key | Purpose |
| :--- | :--- | :--- |
| `runs` | `run_id` | Records CLI invocation arguments, target dialect, `dbt-core v1` version, prompt version, and timestamps. |
| `source_artifacts` | `(run_id, artifact_id)` | Stores source XML path, SHA-256 hash, detected encoding, object type (`WORKFLOW`, `MAPPING`, `MAPPLET`), and token estimate. |
| `assessments` | `(run_id, artifact_id)` | Records `activity_status` (`ACTIVE`/`DORMANT`/`UNKNOWN`), complexity tier, triggers, and route (`DETERMINISTIC`/`HYBRID_LLM`/`OFFLOAD_ETL`/`MANUAL_REDESIGN`/`SKIP_DORMANT`). |
| `proposals` | `(run_id, proposal_id)` | Stores the suggested dbt model hierarchy and Airflow/Cosmos DAG plan along with approval status (`PROPOSED`/`APPROVED`/`MODIFIED`). |
| `conversions` | `(run_id, artifact_id, attempt)` | Records engine used (`deterministic`, `hybrid-llm`, `agent-native`), emitted file paths, the dbt dir written, the hash of the signed approval it was made from, token counts, latency, and status (`CONVERTED`/`PARTIAL`/`SKIPPED`/`FAILED`/`VERIFIED`). |
| `diagnostics` | `diagnostic_id` | Stores typed `INF-*` diagnostics (`ErrorKind`, `ErrorSeverity`, node name, target file path, message). |
| `reconciliations` | `(run_id, model_name, tier)` | Records schema match, row counts, hash mismatch counts, aggregate deltas, dual-run cycle count, and verdict (`PASS`/`WARN`/`FAIL`). Also the dual-run cycle id, compared window, data fingerprint, `expected_empty`, and evidence limits of the run. |
| `reconcile_configs` | `run_id` | Canonical reconcile config content (credentials removed) and its SHA-256 for each reconcile run, read by `reconcile_config_hash(run_id)`. |
| `run_evidence` | `run_id` | Records the dbt dir and the hash of every generated file that a `validate` or `reconcile --dbt-dir` run checked. The run's reconcile config hash is the one in `reconcile_configs`. |
| `decisions` | `seq` | Append-only, hash-chained log of signed approvals and sign-offs: the signed request, the SSH signature, the verified principal, and the hash of the previous row. The chain and every signature are checked whenever approval or sign-off state is read. |

## Core Python Contracts

All conversion backends share one minimal `ConversionEngine` protocol:

```python
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Protocol


class ErrorKind(str, Enum):
    INGESTION = "INGESTION"
    ANALYSIS = "ANALYSIS"
    PARSING = "PARSING"
    GENERATION = "GENERATION"
    VALIDATION = "VALIDATION"
    RECONCILIATION = "RECONCILIATION"
    SECURITY = "SECURITY"
    INTERNAL = "INTERNAL"


class ErrorSeverity(str, Enum):
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"


@dataclass(frozen=True)
class ConversionDiagnostic:
    code: str
    kind: ErrorKind
    severity: ErrorSeverity
    source_artifact: str
    node_name: str | None
    message: str
    target_path: Path | None = None


@dataclass(frozen=True)
class EmittedFile:
    relative_path: Path
    content: str
    file_kind: str  # "sql_model", "schema_yml", "sources_yml", "macro", "snapshot", "cosmos_dag", "offload_manifest"


@dataclass(frozen=True)
class ProposedModel:
    model_name: str
    layer: str  # "staging", "intermediate", "marts", "snapshots", "macros"
    relative_path: Path
    materialization: str  # "view", "ephemeral", "table", "incremental", "snapshot"
    source_mapping: str
    upstream_refs: list[str] = field(default_factory=list)
    rationale: str = ""


@dataclass(frozen=True)
class HierarchyProposal:
    workflow_name: str
    models: list[ProposedModel] = field(default_factory=list)
    cosmos_dag_path: Path | None = None
    offload_tasks: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class ConversionResult:
    artifact_id: str
    engine_name: str
    files: list[EmittedFile] = field(default_factory=list)
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)
    status: str = "CONVERTED"  # CONVERTED | PARTIAL | FAILED | SKIPPED


class ConversionEngine(Protocol):
    @property
    def name(self) -> str: ...

    def supports(self, mapping_ir: "MappingIR", assessment: "ComplexityAssessment") -> bool: ...

    def convert(
        self,
        mapping_ir: "MappingIR",
        proposal: HierarchyProposal,
        target_dialect: str,
        project_config: "ProjectConfig",
    ) -> ConversionResult: ...
```
