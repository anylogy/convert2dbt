# ODI 12c-to-dbt Conversion Skill Architecture

This directory contains the architecture blueprint for an Antigravity skill (backed by Python CLI tooling `odi2dbt`) that ingests Oracle Data Integrator (ODI) 12c XML exports, enforces the single-mapping package invariant, **suggests** a reviewable `dbt-core v1` model hierarchy and orchestration plan, and **creates** production-grade `dbt-core v1` models, snapshots, tests, and Apache Airflow (`astronomer-cosmos`) DAGs.
Every design decision mirrors the battle-tested principles of the sister `informatica-to-dbt` skill and adapts them natively to ODI 12c's repository-normalized `<SunopsisExport>` XML model, Knowledge Modules (`LKM`/`IKM`/`CKM`/`JKM`), and a fully air-gapped, on-premises corporate stack.

## Canonical Target Platform Profile

This section is the single source of truth for the target runtime environment across all documents in this directory:

| Layer | Corporate Standard | Architectural Mandate |
| :--- | :--- | :--- |
| **Deployment Boundary** | Air-gapped on-premises | Zero external internet egress; all wheels and dbt packages are vendored locally and verified against `SHA256SUMS`. |
| **Transformation Engine** | **`dbt-core` 1.x** (Python, Apache 2.0; `>= 1.8`; not the Rust Fusion engine or dbt 2.x) | All generated SQL models, YAML contracts, snapshots, macros, and tests target `dbt-core v1` syntax and on-premises warehouse adapters using air-gapped `local:` dbt packages. |
| **Orchestration Platform** | **Corporate OSS Apache Airflow + `astronomer-cosmos`** | ODI mappings and single-mapping packages map to Airflow `DbtDag` / `DbtTaskGroup` definitions (`ExecutionMode.LOCAL`, `LoadMode.DBT_MANIFEST`, `schedule=None`); existing enterprise schedulers (such as BMC Control-M) trigger Airflow via API/CLI. |
| **LLM Inference Gateway** | **OpenAI-compatible LLM gateway** (LiteLLM, vLLM, Ollama, Azure OpenAI) | All LLM-assisted refactoring and bounded auto-fix calls route exclusively to the configured `LLM_API_BASE_URL` (serving open-weight or internal coding models such as `Qwen3-Coder` or `DeepSeek`), guarded by a fail-closed endpoint allowlist (`LLM_ALLOWED_HOSTS`) and optional internal CA bundle (`LLM_CA_BUNDLE`). |
| **Extraction ("E") & Non-SQL Offload** | `dlt`, self-hosted `Airbyte`, CDC, **Apache Hop**, Spark | Decouples ODI `LKM` cross-server transport (Sqoop/JDBC/File), `JKM` CDC capture, and Jython/Groovy/OS procedures from set-based dbt SQL. |
| **SQL AST & Dialect Engine** | `sqlglot` (MIT) + hardened `lxml` | Deterministic XML parsing (`resolve_entities=False`, `no_network=True`), ODI expression and substitution lowering, and SQL transpilation to on-premises target dialects (Oracle, Teradata, Spark, PostgreSQL, Trino, DuckDB). |
| **CI & Parity Validation** | `reladiff`, `dbt-audit-helper`, `infinitelambda/dbt-audit-helper-ext`, **Recce** | 100% open-source schema, aggregate, exact-decimal canonical row-hash, keyed value diff, and PR breaking-change validation. |

## Core Design Principles Inherited and Extended

| Principle | Architectural Implementation in `odi-to-dbt` |
| :--- | :--- |
| **Single-Mapping Package Invariant** | When an input XML is an ODI package export (`SnpPackage`), ingestion enforces that the package contains **one and only one mapping** (`ODI-ING-005`), failing loud on zero-mapping packages, multi-mapping packages, or multi-package bundles. |
| **Relational Flat-Graph Reconstruction** | Unlike nested Informatica XML, ODI 12c SmartExport `<SunopsisExport>` serializes repository rows as flat `<Object>` siblings linked by surrogate foreign keys (`IMapping`, `IMapComp`, `IMapCp`, `IMapAttr`, `IMapConn`, `IMapExprRef`, `SnpFKXRef`). |
| **Knowledge Module (KM) Semantic Mapping** | `IKM` options drive `dbt` materializations (`table`, `incremental` merge/append, `snapshot` for SCD2), `CKM` constraints generate `dbt` data tests, and `LKM`/`JKM` transport steps route cleanly to `OFFLOAD_ETL`. |
| **Suggest-Before-Create Governance** | `odi2dbt propose` synthesizes a reviewable `HierarchyProposal` (TOON and Markdown tree) and pauses for human/agent sign-off before emitting any dbt or Airflow files. |
| **Schema-Freeze & Fail-Loud Diagnostics** | Target `<SnpTable>` / `<SnpCol>` contracts stay frozen 1:1 during migration waves (`schema_freeze: true`), and every ambiguity emits a typed `ODI-*` diagnostic rather than silently guessing. |
| **Hardened Air-Gap & Reconciliation Correctness** | Ships with offline Python wheelhouse (`vendor/wheels/`) and local dbt packages (`vendor/dbt_packages/`), fail-closed zero-egress guards, path-traversal checks, exact-decimal canonical hashing, and strict `NOT_RUN` vs `PASS` reconciliation semantics. |

## Document Map (Single Source of Truth Index)

Each document owns one distinct architectural domain to keep the blueprint DRY; read them in order when implementing the skill:

1. [01-end-to-end-architecture.md](./01-end-to-end-architecture.md) - 5-stage Suggest-and-Create pipeline, Single-Mapping Package and Schema-Freeze invariants, local state ledger, and core Python contracts.
2. [02-xml-parsing-and-ir-schema.md](./02-xml-parsing-and-ir-schema.md) - Encoding-safe ODI 12c `<SunopsisExport>` flat-graph parsing, single-mapping package enforcement, Step 0 `SNP_SESSION` dead-code pruning, canonical IR schemas, `SnpMapExprRef` lineage, and complexity scoring rubric.
3. [03-transformation-mapping-and-dbt-codegen.md](./03-transformation-mapping-and-dbt-codegen.md) - E-vs-T decoupling (`LKM`/`JKM` offload), automated dbt hierarchy proposal, ODI component and Knowledge Module (`IKM`/`CKM`) transformation matrix, expression lowering, and Airflow + `astronomer-cosmos` DAG generation.
4. [04-hybrid-llm-pipeline-and-validation.md](./04-hybrid-llm-pipeline-and-validation.md) - Air-gapped OpenAI-compatible LLM gateway integration, fail-closed zero-egress and path-containment guards, IR pruning/redaction, YAML prompt packs, 4-gate `dbt-core v1` + Recce validation, and `ODI-*` diagnostic taxonomy.
5. [05-reconciliation-and-parity-testing.md](./05-reconciliation-and-parity-testing.md) - Hardened 4-tier parity engine (`dbt-audit-helper-ext`, `reladiff`, DuckDB pushdown), injection-proof exact-decimal canonical hashing, strict `NOT_RUN` / schema-gate semantics, and dual-run sign-off gates.
6. [06-skill-implementation-blueprint.md](./06-skill-implementation-blueprint.md) - Antigravity skill layout (`SKILL.md`, `odi2dbt` Python package, offline wheelhouse, CLI commands, TOON contracts, testing strategy against `tests/fixtures/odi/`, and Phase 0-5 build roadmap).
