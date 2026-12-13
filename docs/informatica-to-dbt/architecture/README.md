# Informatica-to-dbt Conversion Skill Architecture

This directory contains the architecture blueprint for an offline agent skill (backed by Python CLI tooling) that ingests Informatica PowerCenter workflow XML files, **suggests** a reviewable dbt model hierarchy and orchestration plan, and **creates** production-grade `dbt-core v1` models and Apache Airflow (`astronomer-cosmos`) DAGs.
Every design decision targets an air-gapped, on-premises stack with zero public cloud lock-in.

## Canonical Target Platform Profile

This section is the single source of truth for the target runtime environment across all documents in this directory:

| Layer | Standard | Architectural Mandate |
| :--- | :--- | :--- |
| **Deployment Boundary** | Air-gapped on-premises | Zero external internet egress; all wheels and dbt packages are vendored locally and verified against `SHA256SUMS`. |
| **Transformation Engine** | **`dbt-core` 1.x** (Python, Apache 2.0; `>= 1.8`; not the Rust Fusion engine or dbt 2.x) | All generated SQL models, YAML contracts, macros, snapshots, and tests target `dbt-core v1` syntax and on-premises warehouse adapters. |
| **Orchestration Platform** | **Apache Airflow + `astronomer-cosmos`** | PowerCenter workflows and sessions map to Airflow `DbtDag` / `DbtTaskGroup` definitions (`ExecutionMode.LOCAL`); existing enterprise schedulers trigger Airflow via API/CLI for cross-system dependencies. |
| **LLM Inference Gateway** | **OpenAI-compatible LLM gateway** (LiteLLM, vLLM, Ollama, Azure OpenAI) | All LLM-assisted refactoring and bounded auto-fix calls route exclusively to the configured `LLM_API_BASE_URL`, guarded by a fail-closed endpoint allowlist (`LLM_ALLOWED_HOSTS`). |
| **Extraction ("E") & Non-SQL Offload** | `dlt`, self-hosted `Airbyte`, CDC, **Apache Hop** | Decouples heterogeneous database extraction and procedural/fixed-width mediation jobs from set-based dbt SQL. |
| **SQL AST & Dialect Engine** | `sqlglot` (MIT) + `lxml` | Deterministic XML parsing, Informatica expression lowering, and SQL override transpilation to on-premises target dialects (Oracle, Teradata, Spark, PostgreSQL, Trino, DuckDB). |
| **CI & Parity Validation** | `reladiff`, `dbt-audit-helper`, `infinitelambda/dbt-audit-helper-ext`, **Recce** | 100% open-source schema, aggregate, row-hash, keyed value diff, and PR breaking-change validation. |

## Core Architectural Patterns

| Pattern | Implementation |
| :--- | :--- |
| **Multi-phase migration lifecycle** | 5-stage pipeline: Ingest & Audit -> Assess & Propose Hierarchy -> Convert -> Validate & Fix -> Reconcile & Sign Off. |
| **Splitter-first decomposition** | Split monolithic `POWERMART` XML exports into self-contained mapping/workflow IR bundles before analysis. |
| **Encoding-safe XML ingestion** | Parse raw bytes with XML encoding detection (`Windows-1252`, `ISO-8859-1`, `UTF-8`) instead of assuming UTF-8. |
| **Tiered complexity scoring & routing** | Score mappings (`LOW` to `VERY HIGH`) to route deterministic vs hybrid LLM vs `OFFLOAD_ETL` targets. |
| **Fail-closed correctness & typed diagnostics** | Emit typed `INF-*` diagnostics; never silently drop transformations or guess non-deterministic semantics. |
| **Pluggable engine & multi-file emission** | Uniform `ConversionEngine` protocol emitting multi-file `dbt-core v1` and Airflow/Cosmos bundles. |
| **Multi-stage LLM + bounded fix** | Versioned YAML prompt packs (`system_message` + `few_shots`) calling an OpenAI-compatible LLM gateway with bounded `dbt-core v1` compile-fix loops. |
| **Cross-dialect canonical reconciliation** | Canonical per-dialect column serialization (`_null_recon_`, UTC timestamps, sorted identifiers) before hashing. |

## Document Map (Single Source of Truth Index)

Each document owns one distinct architectural domain to keep the blueprint DRY; read them in order when implementing the skill:

1. [01-end-to-end-architecture.md](./01-end-to-end-architecture.md) - 5-stage Suggest-and-Create pipeline, Schema-Freeze invariant, local state ledger, and core Python contracts.
2. [02-xml-parsing-and-ir-schema.md](./02-xml-parsing-and-ir-schema.md) - Encoding-safe PowerCenter XML ingestion, Step 0 dead-code pruning, canonical IR schemas, port lineage, and complexity scoring rubric.
3. [03-transformation-mapping-and-dbt-codegen.md](./03-transformation-mapping-and-dbt-codegen.md) - E-vs-T decoupling, automated dbt model hierarchy proposal and scaffolding, Informatica-to-`dbt-core v1` transformation matrix, and Airflow + `astronomer-cosmos` DAG generation.
4. [04-hybrid-llm-pipeline-and-validation.md](./04-hybrid-llm-pipeline-and-validation.md) - OpenAI-compatible LLM gateway integration, fail-closed zero-egress guard, IR pruning/redaction, YAML prompts, 4-gate `dbt-core v1` + Recce validation, and `INF-*` diagnostic taxonomy.
5. [05-reconciliation-and-parity-testing.md](./05-reconciliation-and-parity-testing.md) - 4-tier parity engine (`dbt-audit-helper-ext`, `reladiff`, DuckDB pushdown), cross-dialect canonical column hashing, dbt test generation, and dual-run sign-off gates.
6. [06-skill-implementation-blueprint.md](./06-skill-implementation-blueprint.md) - Antigravity skill layout (`SKILL.md`, Python package, CLI commands including `propose`, TOON contracts, testing strategy, and Phase 0-5 build roadmap).
