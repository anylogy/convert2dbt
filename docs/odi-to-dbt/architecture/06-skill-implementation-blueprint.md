# 06 - Antigravity Skill Implementation Blueprint

This document defines the Antigravity skill package layout, CLI command surface, TOON output contracts, `SKILL.md` behavioral runbook, air-gapped offline distribution, testing strategy against `tests/fixtures/odi/`, and the phased build roadmap.

## Target Antigravity Skill Directory Layout

```text
.agents/skills/odi-to-dbt/
├── SKILL.md                              # Lean behavioral runbook (~120-150 lines)
├── pyproject.toml                        # uv / hatchling config; force-includes assets into odi2dbt/_assets
├── references/airgap-deployment.md       # Offline install (these design docs live in the repo docs/ folder)
├── references/                           # Compact on-demand agent guides (<80 lines each)
│   ├── odi-component-matrix.md           # SnpMapComp + IKM/CKM/LKM/JKM -> dbt-core v1 quick reference
│   ├── odi-expression-functions.md       # Oracle/ODI functions, #VAR, and odiRef translation rules
│   └── cosmos-dag-patterns.md            # Air-gapped Airflow DbtDag / DbtTaskGroup & Control-M patterns
├── assets/
│   ├── templates/                        # Jinja2 templates for dbt-core v1 models, snapshots, YAML, Cosmos DAGs
│   │   ├── dbt_project.yml.j2
│   │   ├── packages.yml.j2               # Defaults to air-gapped local: vendor/dbt_packages/...
│   │   ├── selectors.yml.j2
│   │   ├── model_staging.sql.j2
│   │   ├── model_intermediate.sql.j2
│   │   ├── model_mart.sql.j2
│   │   ├── snapshot_scd2.sql.j2
│   │   ├── sources.yml.j2
│   │   ├── models.yml.j2
│   │   ├── cosmos_dag.py.j2
│   │   ├── offload_manifest.yml.j2
│   │   └── recon_audit_helper.sql.j2
│   └── prompts/                          # Versioned YAML prompt packs for the LLM gateway
│       ├── convert_hybrid.yml
│       └── fix_dbt_errors.yml
├── scripts/
│   ├── odi2dbt_cli.py                    # Thin CLI entrypoint wrapper
│   ├── build_offline_wheelhouse.sh       # Downloads Linux cp312 wheels + local wheel + dbt packages
│   └── install_offline.sh                # Zero-internet corporate server installer (--no-index --find-links)
├── vendor/                               # Populated during Phase 5 air-gap packaging
│   ├── wheels/                           # Offline Python wheels (lxml, pydantic, sqlglot, duckdb, openai, toon-format, etc.)
│   └── dbt_packages/                     # Stripped local dbt packages (dbt_utils, audit_helper, audit_helper_ext)
├── src/odi2dbt/
│   ├── cli.py
│   ├── models/
│   │   ├── ir.py                         # MappingIR, PackageIR, ComponentIR, AttributeIR, KnowledgeModuleIR
│   │   ├── diagnostics.py                # ODI-* diagnostic registry & ConversionDiagnostic
│   │   ├── proposal.py                   # HierarchyProposal, ProposedModel, OffloadTask
│   │   └── config.py                     # ProjectConfig, OverridesConfig
│   ├── ingest/
│   │   ├── xml_loader.py                 # ISO8859_1 normalization, hardened lxml parser, flat Object indexer
│   │   ├── package_guard.py              # Single-Mapping Package invariant (ODI-ING-005) & Plain Export guard (ODI-ING-006)
│   │   ├── var_parser.py                 # ODI variable file (.yml/.properties/.par) + SnpVar binding resolver
│   │   ├── exec_log_loader.py            # Step 0 SNP_SESSION / SNP_SESS_STEP dead-code pruning (ODI-ING-004)
│   │   └── normalizer.py                 # Flat-graph -> MappingIR / PackageIR, DATASET unfolding, KM attachment
│   ├── analyze/
│   │   ├── graph.py                      # SnpMapConn DAG, SnpMapExprRef lineage, fan-out detection
│   │   ├── complexity.py                 # LOW/MEDIUM/HIGH/VERY_HIGH scoring + offload/skip routing
│   │   └── token_budget.py               # IR pruning, reversible literal redaction, topological chunking
│   ├── propose/
│   │   └── hierarchy_planner.py          # Automated staging/int/marts/snapshots/tests/Cosmos DAG planner
│   ├── convert/
│   │   ├── engine.py                     # ConversionEngine protocol & registry
│   │   ├── expr_translator.py            # SnpMapExprRef substitution, #VAR / odiRef lowering, sqlglot transpile
│   │   ├── deterministic.py              # Tier 1 components + IKM/CKM lowering + offload manifests
│   │   ├── dbt_emitter.py                # Provenance headers, overwrite protection, path containment (ODI-SEC-003)
│   │   ├── cosmos_emitter.py             # Air-gapped Airflow DbtDag / DbtTaskGroup emitter
│   │   ├── egress_guard.py               # Fail-closed zero-egress allowlist (ODI-SEC-001)
│   │   └── llm_engine.py                 # Air-gapped OpenAI-compatible client + bounded auto-fix loop
│   ├── validate/
│   │   ├── static_validator.py           # Jinja, YAML, Cosmos AST, sqlglot dialect, Schema-Freeze (ODI-VAL-002)
│   │   ├── dbt_validator.py              # dbt-core v1 parse/compile + offline DuckDB source stubs
│   │   └── recce_runner.py               # Recce PR diff & breaking-change runner
│   ├── reconcile/
│   │   ├── canonicalizer.py              # Injection-proof exact-decimal per-dialect canonical serialization
│   │   ├── query_builder.py              # Tier 1 schema, Tier 2 count/agg, Tier 3 row hash, Tier 4 keyed diff
│   │   ├── reladiff_adapter.py           # Mode B reladiff adapter
│   │   └── runner.py                     # Strict schema-gated 4-tier orchestrator (Mode A + Mode B)
│   ├── state/
│   │   └── ledger.py                     # Local SQLite .odi2dbt/state.db (7 tables)
│   └── output/
│       └── formatter.py                  # TOON (toon_format.encode), JSON, and Markdown formatters
└── tests/
    ├── unit/                             # Focused unit tests per module + security & reconcile correctness suites
    └── integration/                      # End-to-end tests against tests/fixtures/odi/ + DuckDB parity
```

## Unified CLI Command Surface

All commands support `--format toon` (mandatory for agent calls), `--format json`, and `--format md`, plus `--state-db` (default `.odi2dbt/state.db`):

| Command | Purpose | Key Flags |
| :--- | :--- | :--- |
| `odi2dbt ingest` | Parse ODI 12c XML(s), enforce Single-Mapping Package invariant (`ODI-ING-005`), resolve vars, apply `SNP_SESSION` dead-code pruning, emit IR. | `--input`, `--vars`, `--exec-logs`, `--lookback-days`, `--out-ir` |
| `odi2dbt assess` | Score active mappings (`LOW` to `VERY HIGH`), classify `LKM`/`IKM`/`CKM`/`JKM`, and assign migration routes. | `--ir-dir`, `--fields` |
| `odi2dbt propose` | Suggest reviewable `dbt-core v1` model hierarchy, snapshots, CKM tests, offload tasks, and Cosmos DAG plan. | `--ir-dir`, `--mapping` / `--package`, `--overrides`, `--out-proposal` |
| `odi2dbt inspect` | Emit compact pruned IR, KM summary, and lineage for one mapping (for human or agent-native review). | `--ir-dir`, `--mapping`, `--redact-literals` |
| `odi2dbt convert` | Generate `dbt-core v1` models, snapshots, YAML contracts, offload manifests, and Airflow Cosmos DAGs from an approved proposal. | `--proposal`, `--ir-dir`, `--dbt-dir`, `--target-dialect`, `--mode {deterministic,hybrid,agent-native}`, `--schema-freeze`, `--packages-mode {local,hub}`, `--llm-base-url`, `--llm-model`, `--ca-bundle`, `--redact-literals`, `--force` |
| `odi2dbt validate` | Execute 4-gate validation (`static` with the Airflow DAG gate, `schema-freeze`, `dbt-core v1` parse/compile with `--offline-stubs` or `--profiles-dir`, `Recce`). | `--dbt-dir`, `--airflow-dags-dir`, `--ir-dir`, `--target-dialect`, `--offline-stubs` or `--profiles-dir`, `--recce` |
| `odi2dbt approve` | Write a proposal's approval request, then verify a person's SSH signature on it and record the approval. | `--proposal`, `--ir-dir`, `--overrides`, `--status APPROVED\|MODIFIED`, `--note` |
| `odi2dbt reconcile` | Execute hardened 4-tier parity checks (`schema`, `count`, `row`, `data`, or `all`) in `audit-helper`, `duckdb`, or `reladiff` mode. | `--config`, `--dbt-dir`, `--engine`, `--tier`, `--cycle-id` |
| `odi2dbt signoff` | Check the sign-off gates, write the sign-off manifest, then verify a person's SSH signature on it and record `VERIFIED`. | `--model`, `--wave`, `--config`, `--required-cycles`, `--note` |
| `odi2dbt status` | Query `.odi2dbt/state.db` for wave progress, open `ODI-*` diagnostics, and dual-run sign-off status. | `--state-db`, `--run-id`, `--fields` |

## Agent-First TOON Output Contracts

Every CLI command emits compact Token-Oriented Object Notation (`toon_format.encode`) by default for agent consumption, saving 35-50% tokens compared to JSON/Markdown tables:

```text
run_id: run_a1b2c3d4
files_parsed: 3
mappings_count: 2
packages_count: 1
rejected_count: 1
diagnostics_count: 2
mappings[2]{mapping,package,folder,encoding,components,kms,activity}:
  New_Mapping,"-",ODI_DEMO,ISO-8859-1,5,IKM_SQL_Control_Append,ACTIVE
  Copy (2) of New_Mapping,New Package,ODI_DEMO,ISO-8859-1,3,IKM_Oracle_Incremental_Update,ACTIVE
diagnostics[2]{code,severity,artifact,component,message}:
  ODI-ING-001,INFO,odi_single_mapping_join.xml,"-","Normalized non-IANA XML prolog encoding ISO8859_1 -> ISO-8859-1"
  ODI-ING-005,ERROR,odi_pkg_multi_mapping.xml,New Package,"Package XML contains 3 non-reusable mappings (expected exactly 1); rejected."
```

## Skill Execution Protocol (`SKILL.md` Behavioral Contract)

When packaged in Phase 5, `SKILL.md` enforces the exact 5-step operational runbook:

1. **Ingest & Audit:** Run `uv --directory .agents/skills/odi-to-dbt run --offline --no-sync odi2dbt ingest ... --format toon`; stop and report immediately if `ODI-ING-005` (multi-mapping or 0-mapping package) or `ODI-ING-006` (Plain Export) rejects an input file.
2. **Assess & Route:** Run `odi2dbt assess ... --format toon` to review complexity tiers, `DORMANT` skips, and `OFFLOAD_ETL` triggers.
3. **Propose & Pause for Approval:** Run `odi2dbt propose ... --format toon` and **present the suggested dbt hierarchy, snapshot/test plan, offload tasks, and Airflow Cosmos DAG to the user for explicit approval** before generating files; the user signs the approval request that `odi2dbt approve` writes, because `convert` accepts only a signed approval.
4. **Convert:** Execute `odi2dbt convert` with `--schema-freeze true` and `--packages-mode local` (air-gapped default); route `HIGH`/`VERY HIGH` mappings exclusively to the allowlisted LLM gateway.
5. **Validate & Reconcile:** Run `odi2dbt validate --offline-stubs` and `odi2dbt reconcile --dbt-dir <dir>` (then `odi2dbt signoff`, which prepares the manifest the user signs), resolving or escalating `ODI-GEN-002` / `ODI-GEN-004` / `ODI-GEN-005` / `ODI-GEN-006` explicitly rather than guessing.

## Testing Strategy Against `tests/fixtures/odi/`

All 7 real ODI 12.2.1 XML fixtures and 3 golden CSV datasets already curated in `tests/fixtures/odi/` map directly to automated test cases:

| Fixture File | Test Role | Key Assertions |
| :--- | :--- | :--- |
| `odi_single_mapping_join.xml` | Positive standalone mapping | Normalizes `ISO8859_1` (`ODI-ING-001`), reconstructs `DATASTORE`/`DATASET`/`JOIN` + `SnpMapExprRef` lineage, converts deterministically, parses with `sqlglot`, emits valid Cosmos DAG. |
| `odi_pkg_single_mapping.xml` | Positive single-mapping package | Passes `ODI-ING-005` (`1 SnpPackage` -> `1 SnpStep(M)` -> `1 non-reusable SnpMapping`), proposes & emits package-named selector + Cosmos DAG. |
| `odi_reusable_mapping.xml` | Reusable mapping library | Parses `IsReusable='Y'` with `INPUTSIGNATURE` / `OUTPUTSIGNATURE` boundary components. |
| `odi_pkg_multi_mapping.xml` | Negative guard test (Case B) | Rejected with `ODI-ING-005` (`3` non-reusable `SnpMapping` objects bundled with 1 package). |
| `odi_adwc_sample.xml` | Negative guard test (Case A) + KM fixture | Rejected as a package export with `ODI-ING-005` (`5` mapping steps in `PKG ODI_USER DW Sample Load`); individual extracted mapping IR unit tests verify `IKM Oracle Slowly Changing Dimension` -> `dbt snapshot`, `EXPRESSION`, `FILTER`, `JOIN`, `AGGREGATE`, `DIMENSION`, `CUBE`. |
| `odi_etl_offload_bdc.xml` | Negative guard test (Case C) + Offload fixture | Rejected as multi-package export with `ODI-ING-005` (`2` packages); extracted mapping IR unit tests verify `LKM`/`IKM SQL to Hive-HBase-File (SQOOP)` and `CKM Hive` routing (`ODI-ANA-003`). |
| `odi_plain_export_mapping.xml` | Negative Plain Export test | Rejected with `ODI-ING-006` (`0` `SnpMapComp` rows). |
| `sample_data/*.csv` | End-to-end DuckDB parity | Loads `SRC_PRODUCT.csv`, `CUSTOMER_SRC_FILE.csv`, `ORDERS_FILE.csv` into DuckDB and passes all 4 hardened reconciliation tiers (`schema`, `count`, `row`, `data`). |

Hybrid mode is tested against replayed gateway replies, with no network, in `tests/unit/test_gateway_replay.py`.
Only the HTTP transport is replaced (`tests/unit/gateway_replay.py`, identical in both skills); the real `HybridLlmEngine` client, egress request hook, prompt packs, redaction and reply checks run.
Scripted replies live in `tests/unit/gateway_cassettes/*.yml`, and a request a cassette does not expect fails the test.
The tests cover literal redaction and restoration, the fix loop and which errors it sends, a host outside the allowlist, a redirect that is not followed, and a server error that is not retried.
`test_gateway_recordings.py` replays replies recorded from the real gateway with `scripts/record_gateway_replies.py` and fails if a scripted reply no longer has the recorded format; see `references/airgap-deployment.md`.

## Phased Build Roadmap

| Phase | Scope & Deliverables | Verification Gate |
| :--- | :--- | :--- |
| **Phase 0: Go/No-Go Check** | Verify target warehouse `dbt-core v1` adapter compatibility, confirm ODI XML SmartExport conventions, and lock air-gapped LLM gateway endpoint details. | Architecture sign-off (this blueprint). |
| **Phase 1: Ingest, Package Guard, IR, & Assess** | `pyproject.toml`, `models/`, `ingest/` (`xml_loader.py`, `package_guard.py`, `var_parser.py`, `exec_log_loader.py`, `normalizer.py`), `analyze/` (`graph.py`, `complexity.py`), `state/ledger.py`, `output/formatter.py`, CLI `ingest`/`assess`/`status`. | All 7 `tests/fixtures/odi/` XMLs pass positive & negative guard assertions (`ODI-ING-001`, `ODI-ING-004`, `ODI-ING-005`, `ODI-ING-006`). |
| **Phase 2: Propose, Deterministic Codegen, & Cosmos DAGs** | `propose/hierarchy_planner.py`, `convert/` (`engine.py`, `expr_translator.py`, `deterministic.py`, `dbt_emitter.py`, `cosmos_emitter.py`), Jinja2 templates in `assets/templates/`, CLI `propose`/`convert --mode deterministic`. | `sqlglot` parseability, `<SnpCol>` column parity, path containment (`ODI-SEC-003`), and `ast.parse()` validity of Cosmos DAGs. |
| **Phase 3: Hybrid LLM Loop & 4-Gate Validation** | `analyze/token_budget.py`, `convert/egress_guard.py`, `convert/llm_engine.py`, YAML prompt packs in `assets/prompts/`, `validate/` (`static_validator.py`, `dbt_validator.py`, `recce_runner.py`), CLI `inspect`/`validate`. | Security hardening tests (`ODI-SEC-001`..`003`), redaction round-trips, `ODI-VAL-002` detection, mocked LLM gateway bounded retries, `dbt compile --offline-stubs`. |
| **Phase 4: Hardened 4-Tier Reconciliation** | `reconcile/` (`canonicalizer.py`, `query_builder.py`, `reladiff_adapter.py`, `runner.py`), CLI `reconcile`. | Full reconciliation correctness suite (exact decimal, delimiter escaping, `NOT_RUN` vs `PASS`, schema gate) + DuckDB parity on `sample_data/*.csv`. |
| **Phase 5: Skill Packaging & Air-Gap Bundle** | `SKILL.md`, `references/*.md`, `scripts/build_offline_wheelhouse.sh`, `scripts/install_offline.sh`, offline `vendor/wheels/` & `vendor/dbt_packages/`. | Full `pytest` + `ruff` green + isolated zero-internet venv install & E2E smoke test. |
