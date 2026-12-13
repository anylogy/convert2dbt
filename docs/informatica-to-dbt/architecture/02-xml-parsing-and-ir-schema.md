# 02 - Informatica XML Parsing, Canonical IR, and Complexity Scoring

This document is the single source of truth for Stage 1 (encoding-safe PowerCenter XML ingestion, splitting, and Step 0 dead-code pruning) and Stage 2A (canonical IR schemas, port lineage, and complexity routing).

## Informatica PowerCenter XML Anatomy

A standard PowerCenter repository export conforms to `powrmart.dtd` and nests objects hierarchically under `<POWERMART><REPOSITORY><FOLDER>`:

```text
POWERMART
└── REPOSITORY (NAME, CODEPAGE, DATABASETYPE)
    └── FOLDER (NAME, SHARED)
        ├── SOURCE / SOURCEFIELD (physical source schemas, DBDNAME, DATABASETYPE)
        ├── TARGET / TARGETFIELD (physical target schemas, KEYTYPE, CONSTRAINT)
        ├── MAPPLET (reusable subgraph with Input/Output transformations)
        ├── TRANSFORMATION (reusable standalone transformations)
        ├── SHORTCUT (cross-folder references to shared sources, targets, mapplets)
        ├── MAPPING
        │   ├── TRANSFORMATION / TRANSFORMFIELD / TABLEATTRIBUTE
        │   ├── INSTANCE / ASSOCIATED_SOURCE_INSTANCE
        │   ├── CONNECTOR (FROMINSTANCE.FROMFIELD -> TOINSTANCE.TOFIELD)
        │   ├── TARGETLOADORDER (multi-target write ordering)
        │   └── MAPPINGVARIABLE ($$variables, aggregation type, initial value)
        ├── SESSION / SESSTRANSFORMATIONINST / SESSIONEXTENSION / CONNECTIONREFERENCE
        └── WORKFLOW
            ├── TASK / TASKINSTANCE (Start, Session, Command, Decision, EventWait, Worklet)
            ├── WORKFLOWLINK (FROMTASK -> TOTASK with CONDITION)
            ├── WORKFLOWVARIABLE
            └── SCHEDULER / SCHEDULEINFO
```

## Ingestion, Splitting, and Step 0 Dead-Code Pruning Rules

`tests/fixtures/informatica/wf_m_employees_load.XML` illustrates a common PowerCenter hazard: files frequently declare `<?xml version="1.0" encoding="Windows-1252"?>` (`CODEPAGE="MS1252"`) and raise `UnicodeDecodeError` if opened as UTF-8.

The ingestion layer enforces six rules:

1. **Parse raw bytes, never pre-decode as UTF-8.**
   Feed raw bytes directly to `lxml.etree.XMLParser(resolve_entities=False, no_network=True, load_dtd=False, recover=False)` so the parser honors the XML prolog encoding while blocking XXE and external `powrmart.dtd` fetches.
2. **Explicit encoding fallback diagnostics.**
   If an export omits or misdeclares its encoding, attempt fallback decoding (`cp1252`, `latin-1`) only after emitting diagnostic `INF-ING-001` recording the file path and recovered encoding.
3. **Preserve unescaped operators and line endings.**
   Informatica encodes line breaks (`&#xD;&#xA;`) and operators (`&lt;&gt;`, `&apos;`, `&amp;`) inside `EXPRESSION` and `TABLEATTRIBUTE` values; rely on `lxml` for unescaping and normalize line endings to `\n`.
4. **External parameter file binding (`.par` / `.prm`).**
   Parse Informatica parameter files (`[Global]`, `[Folder.WF:name]`, `[Folder.WF:name.ST:session]`) into a scoped lookup table so `$$MAPPING_VAR`, `$DBConnection_*`, and `$SourceTableName` resolve during IR lowering; missing bindings emit `INF-ING-002`.
5. **Monolithic XML splitting ("Splitter First").**
   Adapting Lakebridge's `SQL Splitter` pattern, split repository-level or folder-level XML exports into normalized per-mapping and per-workflow IR JSON files inside `.inf2dbt/ir/` before analysis.
   Teams may consult `digital-rain-tech/crawl` (Apache 2.0, `pctr-export:` offline parser patterns) as an open-source XPath design reference while keeping production parsing directly on `lxml` to avoid pre-alpha dependency risk.
6. **Step 0 dead-code pruning via repository execution history.**
   Accept optional PowerCenter execution logs (such as 12 months of `OPB_SESS_TASK_LOG` / `REP_SESS_LOG` CSV or Parquet exports).
   Cross-reference every parsed workflow and mapping against successful runs to tag `activity_status` as `ACTIVE`, `DORMANT` (0 runs within the lookback window, default 365 days), or `UNKNOWN`.
   Retiring `DORMANT` mappings in Step 0 (`INF-ING-004`) eliminates wasted conversion and dual-run effort.

## Pre-Conversion Graph Normalization

Before hierarchy proposal or code generation, `normalizer.py` resolves three Informatica indirections directly in the IR:

1. **Shortcut resolution.**
   Resolve `<SHORTCUT REFOBJECTNAME="..." FOLDERNAME="...">` elements against shared folders so every mapping IR carries complete source and target column metadata (missing targets emit `INF-ING-003`).
2. **Mapplet classification and inlining.**
   Track reuse count across the repository for every `MAPPLET`.
   Single-use mapplets inline cleanly with namespaced node IDs (`{mapplet_instance}__{node}`) for continuous column lineage; mapplets reused across 2+ mappings are flagged as candidates for shared `dbt-core v1` macros or intermediate models (`int_mplt_*`).
3. **Session override merging.**
   Merge runtime semantics attached to `<SESSION>` (`SESSTRANSFORMATIONINST` SQL overrides, target load strategy `Insert`/`Update else Insert`/`Data Driven`/`Truncate target table`, Pre-SQL/Post-SQL, and `CONNECTIONREFERENCE` bindings) onto the `MappingIR`.
   When multiple sessions invoke the same mapping with conflicting overrides, emit `INF-ANA-002` and split into session-qualified variants.

## Canonical Intermediate Representation (IR) Schema

Every parsed mapping and workflow serializes to a versioned Pydantic model consumed uniformly by the hierarchy suggester, deterministic codegen, and hybrid LLM engine:

```python
from __future__ import annotations

from typing import Literal
from pydantic import BaseModel, Field


class PortIR(BaseModel):
    name: str
    datatype: str
    precision: int | None = None
    scale: int | None = None
    port_type: Literal["INPUT", "OUTPUT", "INPUT/OUTPUT", "LOCAL VARIABLE", "RETURN", "LOOKUP"]
    expression: str | None = None
    default_value: str | None = None
    group_name: str | None = None  # Used by Router, Union, Normalizer


class NodeIR(BaseModel):
    instance_name: str
    transformation_name: str
    node_type: str  # Source Definition, Target Definition, Source Qualifier, Expression, Lookup Procedure, etc.
    reusable: bool = False
    ports: list[PortIR] = Field(default_factory=list)
    attributes: dict[str, str] = Field(default_factory=dict)  # TABLEATTRIBUTE + merged SESSION overrides
    associated_sources: list[str] = Field(default_factory=list)


class ConnectorIR(BaseModel):
    from_instance: str
    from_field: str
    to_instance: str
    to_field: str


class MappingVariableIR(BaseModel):
    name: str
    datatype: str
    is_param: bool
    aggregation: str | None = None  # MAX, MIN, COUNT
    default_value: str | None = None


class MappingIR(BaseModel):
    ir_version: str = "1.0"
    source_file: str
    source_sha256: str
    folder_name: str
    mapping_name: str
    source_db_types: list[str] = Field(default_factory=list)
    nodes: list[NodeIR] = Field(default_factory=list)
    connectors: list[ConnectorIR] = Field(default_factory=list)
    variables: list[MappingVariableIR] = Field(default_factory=list)
    target_load_order: list[str] = Field(default_factory=list)
    session_overrides: dict[str, dict[str, str]] = Field(default_factory=dict)
    activity_status: Literal["ACTIVE", "DORMANT", "UNKNOWN"] = "UNKNOWN"
    last_executed_at: str | None = None
    execution_count_12m: int | None = None


class WorkflowTaskIR(BaseModel):
    instance_name: str
    task_type: str  # Start, Session, Command, Decision, Assignment, Email, EventWait, Worklet
    mapping_name: str | None = None
    attributes: dict[str, str] = Field(default_factory=dict)


class WorkflowLinkIR(BaseModel):
    from_task: str
    to_task: str
    condition: str | None = None


class WorkflowIR(BaseModel):
    ir_version: str = "1.0"
    source_file: str
    folder_name: str
    workflow_name: str
    schedule: dict[str, str] = Field(default_factory=dict)
    tasks: list[WorkflowTaskIR] = Field(default_factory=list)
    links: list[WorkflowLinkIR] = Field(default_factory=list)
    variables: dict[str, str] = Field(default_factory=dict)
```

## Port-Level Lineage and Topological Ordering

Using `nodes` and `connectors`, `graph.py` builds two directed graphs:

1. **Instance DAG:** Nodes are `INSTANCE` names; edges connect upstream to downstream instances.
   Verify acyclicity and compute topological order from `Source Definition` to `Target Definition`, identifying fan-out points (such as `Router` or multi-branch `Expression` nodes feeding multiple targets) that inform dbt intermediate model boundaries.
2. **Column / Port Lineage Graph:** Maps every `(instance_name, port_name)` backward to its upstream source port and preserves Informatica's top-to-bottom declaration order for `LOCAL VARIABLE` (`V`) ports so prior-row stateful retention patterns are detected deterministically.

```mermaid
flowchart LR
    src["SOURCE: Employees"] --> sq["Source Qualifier: SQ_Employees"]
    sq --> exp1["Expression: Exp_employee_attr"]
    exp1 --> f1["Filter: filter_active_dept"]
    exp1 --> f2["Filter: filter_2"]
    f1 --> agg["Aggregator: AGGTRANS"]
    agg --> expFin["Expression: exp_finalize"]
    expFin --> tgt1["TARGET: dim_departments"]
    f2 --> exp2["Expression: Exp_2"]
    exp2 --> tgt2["TARGET: dim_party"]
```

## Complexity Scoring Rubric and Routing Matrix

Adapted from Lakebridge's ETL complexity rules (`complexity_scoring.mdx`) and SnowConvert's documented Informatica hazard catalog, every active `MappingIR` starts at **`LOW`** and escalates deterministically:

### Escalate to `MEDIUM` if any condition holds
1. Number of source definitions > 1 or target definitions > 1.
2. Number of Joiner transformations >= 1.
3. Number of Lookup transformations between 2 and 5.
4. Number of transformation nodes between 10 and 19.
5. Overall function call count across expressions >= 10, or 2 to 4 expressions contain 5+ function calls.
6. Presence of `Router`, `Union`, `Rank`, or `Session` SQL overrides.

### Escalate to `HIGH` if any condition holds
1. Three or more `MEDIUM` conditions trigger simultaneously.
2. Number of transformation nodes >= 20, or Lookups between 6 and 14.
3. Overall function call count >= 20, or 5 to 7 expressions contain 5+ function calls.
4. Presence of high-complexity or non-deterministic constructs:
   - `Update Strategy` (`DD_UPDATE`, `DD_DELETE`, `DD_REJECT`)
   - `Dynamic Lookup` cache (`Dynamic Lookup Cache = YES`, `NewLookupRow = 0/1/2`)
   - `Multi-Match Lookup` with `Use Any Value` (non-deterministic row drift hazard analogous to `SSC-FDM-INF0070`; emits `INF-GEN-004`)
   - `Shared / Reusable Sequence Generator` across multiple mappings (surrogate key collision hazard analogous to `SSC-EWI-INF0059`; emits `INF-GEN-005`)
   - `Unconnected Lookup` (`:LKP.*`)
   - Stateful `LOCAL VARIABLE` ports referencing prior-row values
   - `Normalizer` or `Transaction Control`

### Escalate to `VERY HIGH` (or `OFFLOAD_ETL`) if any condition holds
1. Three or more `HIGH` conditions trigger simultaneously, nodes >= 50, Lookups >= 15, or > 7 expressions with 5+ function calls.
2. Presence of non-SQL, procedural, or file-mediation constructs:
   - `Fixed-Width Flat File` sources/targets or binary CDR mediation feeds (analogous to `SSC-EWI-INF0068`)
   - `XML Source Qualifier`, `Application Source Qualifier`, `HTTP` / `Web Services Consumer`, `XML Parser`, or `XML Generator`
   - `Java Transformation`, `Custom Transformation` (C/C++), `Stored Procedure` with side effects, or row-by-row `SQL Transformation`

### Routing Decision Matrix

| Activity / Complexity | Default Route | Action |
| :--- | :--- | :--- |
| **`DORMANT` (0 runs in 12m)** | `SKIP_DORMANT` | Archive metadata only; confirm decommissioning with domain owner. |
| **Fixed-Width / CDR / Procedural Mediation** | `OFFLOAD_ETL` | Emit offload manifest for **Apache Hop**, Spark ingestion, or `dlt`/`Airbyte` (see [03-transformation-mapping-and-dbt-codegen.md](./03-transformation-mapping-and-dbt-codegen.md#decoupling-extraction-e-from-transformation-t)). |
| **`LOW`** | `DETERMINISTIC` | Auto-propose hierarchy and generate `dbt-core v1` models + Cosmos DAG deterministically. |
| **`MEDIUM`** | `DETERMINISTIC` | Deterministic generation with optional hybrid LLM fallback on complex SQL overrides or expressions. |
| **`HIGH`** | `HYBRID_LLM` | Deterministic hierarchy + hybrid LLM semantic refinement + mandatory PR/Recce review. |
| **`VERY HIGH`** | `HYBRID_LLM` / `MANUAL_REDESIGN` | Architectural escalation report + dedicated engineering redesign + full parity suite. |
