# 01 - End-to-End Architecture

This document defines the 5-stage system pipeline, core operational invariants, local state ledger, and Python interfaces for the ODI 12c-to-`dbt-core v1` conversion toolkit (`odi2dbt`).
For the canonical target platform stack (`dbt-core v1`, air-gapped on-premises boundaries, OSS Apache Airflow + `astronomer-cosmos`, and an OpenAI-compatible LLM gateway), see [README.md](./README.md#canonical-target-platform-profile).

## End-to-End Suggest-and-Create Pipeline

The skill operates as a two-phase interactive or batch loop: it first **analyzes and suggests** a reviewable dbt model hierarchy and Airflow/Cosmos DAG topology from ODI 12c SmartExport XMLs, and upon approval **creates, validates, and reconciles** the generated artifacts.

```mermaid
flowchart TD
    xml["ODI 12c XMLs (Mapping or Package) + Var Files + SNP_SESSION Logs"] --> stage1["Stage 1: Ingest, Normalize ISO8859_1, Check and Split Packages, Dead-Code Audit"]
    stage1 -->|"Package without a clear order or content / Plain Export"| reject["Fail Loud (ODI-ING-005 / 006 / 016)"]
    stage1 --> ir["Canonical Mapping, Package, and KM IR (JSON / SQLite)"]
    ir --> stage2["Stage 2: Complexity Analysis, KM Routing, and Hierarchy Proposal"]

    stage2 -->|"DORMANT"| retire["Skip / Archive Dormant Mapping"]
    stage2 -->|"OFFLOAD_ETL"| offload["Offload Manifest (dlt / Airbyte / Apache Hop / Spark)"]
    stage2 -->|"ACTIVE dbt Candidates"| proposal["Reviewable Hierarchy Proposal (TOON / Markdown Tree)"]

    proposal -->|"Approved / Overridden"| route{"Engine Route"}
    route -->|"LOW / MEDIUM"| det["Stage 3A: Deterministic dbt-core v1 + Snapshot + Cosmos Generator"]
    route -->|"HIGH / VERY HIGH or Escalated Nodes"| llm["Stage 3B: Hybrid LLM Refinement Engine"]

    det --> bundle["Emitted Bundle (dbt-core v1 Models, Snapshots, CKM Tests, YAML, Cosmos DAGs)"]
    llm --> bundle

    bundle --> val["Stage 4: Static, Schema-Freeze, dbt-core v1 Compile, and Recce CI"]
    val -->|"Errors and attempts left"| fix["Bounded Auto-Fix via LLM Gateway"]
    fix --> val
    val -->|"Valid or Escalated"| project["Target dbt-core v1 Repo + Airflow/Cosmos DAGs"]

    project --> recon["Stage 5: Hardened Cross-Dialect Reconciliation (dbt-audit-helper-ext / reladiff / DuckDB)"]
    legacy["Legacy ODI Target Tables"] --> recon
    recon --> report["Parity Sign-Off Report (TOON / Markdown)"]
```

## Stage Responsibilities

1. **Stage 1 - Ingest, Package Guard, and Dead-Code Audit ([02-xml-parsing-and-ir-schema.md](./02-xml-parsing-and-ir-schema.md)):**
   Safely parse ODI 12c `<SunopsisExport>` XML bytes (normalizing non-IANA `ISO8859_1` prologs and disabling external entity resolution), reconstruct the flat repository object graph via foreign keys, check each package and split it into its mappings (`ODI-ING-005`, `ODI-ING-016`, `ODI-ING-020`), reject incomplete Plain Exports (`ODI-ING-006`), resolve ODI project/global variables and reusable sub-mappings, cross-reference 12-month `SNP_SESSION` execution logs to tag `DORMANT` objects, and emit normalized `MappingIR` and `PackageIR` files.
2. **Stage 2 - Assess, Route, and Suggest dbt Hierarchy ([02-xml-parsing-and-ir-schema.md](./02-xml-parsing-and-ir-schema.md), [03-transformation-mapping-and-dbt-codegen.md](./03-transformation-mapping-and-dbt-codegen.md)):**
   Score every active mapping (`LOW` to `VERY HIGH`), classify `LKM`/`JKM`/File/Jython transport steps for `OFFLOAD_ETL`, translate `IKM`/`CKM` semantics into proposed materializations (`table`, `incremental`, `snapshot`) and tests, and synthesize a concrete **`HierarchyProposal`** covering `staging`, `intermediate`, `marts`, `snapshots`, `macros`, and Airflow/Cosmos DAG files.
   Users (or the Antigravity agent) review and adjust overrides in `overrides.yml`; a person then approves the hierarchy with an SSH signature (`odi2dbt approve`, namespace `2dbt-approval`) before any dbt files are created.
   The agent cannot approve: `convert` verifies the signature against the operator's `allowed_signers` in a trust directory the agent cannot write, and the approval seals the IR JSON content as well as the export, plan and overrides.
3. **Stage 3 - Create `dbt-core v1` Models, Snapshots, and Airflow/Cosmos DAGs ([03-transformation-mapping-and-dbt-codegen.md](./03-transformation-mapping-and-dbt-codegen.md), [04-hybrid-llm-pipeline-and-validation.md](./04-hybrid-llm-pipeline-and-validation.md)):**
   Lower `LOW`/`MEDIUM` mappings deterministically via topological component lowering, `SnpMapExprRef` column resolution, and `sqlglot` AST transpilation; escalate `HIGH`/`VERY HIGH` mappings and complex ODI constructs (`TABLE_FUNCTION`, `PIVOT`, `DIMENSION`/`CUBE`, complex `odiRef` substitutions) to the air-gapped hybrid LLM engine.
   Emit both the `dbt-core v1` project tree (with air-gapped `local:` packages by default) and the corresponding Airflow + `astronomer-cosmos` DAG files.
   There is one DAG per mapping (or per package that runs one mapping), and a package that runs several mappings gets one more DAG that starts theirs in step order; each Cosmos group loads only its own slice of the manifest, which `dag-manifests` writes after `dbt parse`, and one shared staging DAG builds the staging views over sources once per deployment ([03-transformation-mapping-and-dbt-codegen.md](./03-transformation-mapping-and-dbt-codegen.md#dag-layout-at-estate-scale-90)).
4. **Stage 4 - Validate and Auto-Fix ([04-hybrid-llm-pipeline-and-validation.md](./04-hybrid-llm-pipeline-and-validation.md)):**
   Enforce Jinja/YAML parsing, `sqlglot` target dialect parsing, the Schema-Freeze column contract, `dbt-core v1` `parse`/`compile`, Airflow DAG AST syntax, and **Recce** PR checks, with a bounded auto-fix loop (`max_fix_attempts = 2`) via the configured LLM gateway.
5. **Stage 5 - Reconcile and Sign Off ([05-reconciliation-and-parity-testing.md](./05-reconciliation-and-parity-testing.md)):**
   Verify 4-tier data parity against legacy ODI target tables (`schema`, `count`+`aggregates`, injection-proof exact-decimal `row` hash, keyed `data` diff) across required dual-run windows before cutover.

## Core Architectural Invariants

These invariants apply across every stage and are referenced (not duplicated) by downstream documents:

1. **One Unit per Mapping, Package Order Kept:**
   The unit of proposal, approval, conversion and reconciliation is one mapping.
   A package that runs several mappings is split into them, and a package DAG keeps the order of the package steps.
   A package is rejected (`ODI-ING-005`, `ODI-ING-016`) when its content or order is not certain: no mapping step, a mapping that is missing from the export, a mapping that several packages run or that runs with several deployment specs, a step that is not a mapping or a variable, a loop, or several entry steps.
   A rejected package leaves out the mappings it runs; the other packages and mappings of the export are still converted.
   Reusable sub-mappings (`IsReusable='Y'`) are inlined during normalization.
2. **Strict Schema-Freeze Rule (`schema_freeze: true`):**
   Target datastore column names, logical datatypes, and row granularity must remain frozen 1:1 with legacy ODI target `SnpTable` / `SnpCol` contracts during migration waves.
   Redesigning target schemas breaks automated row-level parity validation; dimensional remodeling happens strictly after ODI cutover.
3. **Idempotent, Resumable Local Execution:**
   Every stage persists state in a local SQLite ledger (`.odi2dbt/state.db`) so large multi-hundred-mapping estates resume cleanly after interruption without external cloud state stores.
4. **No Silent Overwrites of Human Edits & Path Containment:**
   Every generated SQL, YAML, and Airflow Python file includes a provenance header (source project, folder, package/mapping name, XML SHA-256) and content-hash tracking so manual engineer edits are never clobbered on re-runs.
   All emitted file paths are canonicalized and verified to stay strictly inside the target `--dbt-dir` / `--airflow-dags-dir` root (`ODI-SEC-003`).
5. **Configuration Overrides Over Code Forks:**
   Project-specific schema mappings, datatype overrides, `#VAR` defaults, KM option overrides, naming rules, and approved hierarchy overrides live in a declarative `overrides.yml` file rather than forked Python logic.

## Local State Ledger Schema

`.odi2dbt/state.db` tracks complete migration provenance locally across 7 normalized SQLite tables:

| Table | Primary Key | Purpose |
| :--- | :--- | :--- |
| `runs` | `run_id` | Records CLI invocation arguments, target dialect, `dbt-core v1` version, prompt version, and timestamps. |
| `source_artifacts` | `(run_id, artifact_id)` | Stores source XML path, SHA-256 hash, detected encoding, object type (`PACKAGE`, `MAPPING`, `REUSABLE_MAPPING`), KM summary, and token estimate. |
| `assessments` | `(run_id, artifact_id)` | Records `activity_status` (`ACTIVE`/`DORMANT`/`UNKNOWN`), complexity tier, triggers, and route (`DETERMINISTIC`/`HYBRID_LLM`/`OFFLOAD_ETL`/`MANUAL_REDESIGN`/`SKIP_DORMANT`). |
| `proposals` | `(run_id, proposal_id)` | Stores the suggested dbt model hierarchy, snapshot/test plan, and Airflow/Cosmos DAG plan along with approval status (`PROPOSED`/`APPROVED`/`MODIFIED`). |
| `conversions` | `(run_id, artifact_id, attempt)` | Records engine used (`deterministic`, `hybrid-llm`, `agent-native`), emitted file paths, the dbt dir written, the hash of the signed approval it was made from, token counts, latency, and status (`CONVERTED`/`PARTIAL`/`SKIPPED`/`FAILED`/`VERIFIED`). |
| `diagnostics` | `diagnostic_id` | Stores typed `ODI-*` diagnostics (`ErrorKind`, `ErrorSeverity`, component name, target file path, message). |
| `reconciliations` | `(run_id, model_name, tier)` | Records schema match, row counts, hash mismatch counts, aggregate deltas, dual-run cycle count, and verdict (`PASS`/`WARN`/`FAIL`/`NOT_RUN`). Also the dual-run cycle id, compared window, data fingerprint, `expected_empty`, and evidence limits of the run. |
| `reconcile_configs` | `run_id` | Canonical reconcile config content (credentials removed) and its SHA-256 for each reconcile run, read by `reconcile_config_hash(run_id)`. |
| `run_evidence` | `run_id` | Records the dbt dir and the hash of every generated file that a `validate` or `reconcile --dbt-dir` run checked. The run's reconcile config hash is the one in `reconcile_configs`. |
| `decisions` | `seq` | Append-only, hash-chained log of signed approvals and sign-offs: the signed request, the SSH signature, the verified principal, and the hash of the previous row. The chain and every signature are checked whenever approval or sign-off state is read. |

## Core Python Contracts

All conversion backends share one minimal protocol mirroring `informatica-to-dbt`:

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
    component_name: str | None
    message: str
    target_path: Path | None = None


@dataclass
class GeneratedFile:
    relative_path: Path
    content: str
    file_kind: str  # "sql_model" | "snapshot" | "schema_yml" | "source_yml" | "macro" | "cosmos_dag" | "offload_manifest"


@dataclass
class ConversionResult:
    artifact_id: str
    status: str  # "CONVERTED" | "PARTIAL" | "SKIPPED" | "FAILED"
    engine_name: str
    files: list[GeneratedFile] = field(default_factory=list)
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)
    prompt_tokens: int = 0
    completion_tokens: int = 0


class ConversionEngine(Protocol):
    name: str

    def convert(self, mapping_ir: "MappingIR", proposal: "HierarchyProposal", config: "ProjectConfig") -> ConversionResult:
        ...

    def fix(
        self,
        mapping_ir: "MappingIR",
        previous_result: ConversionResult,
        validation_errors: list[ConversionDiagnostic],
        config: "ProjectConfig",
    ) -> ConversionResult:
        ...
```
