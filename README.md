# convert2dbt

[![CI](https://github.com/anylogy/convert2dbt/actions/workflows/ci.yml/badge.svg)](https://github.com/anylogy/convert2dbt/actions/workflows/ci.yml)
[![Version](https://img.shields.io/badge/version-0.2.0--rc.1-blue)](VERSION)
[![Python](https://img.shields.io/badge/python-3.12-3776AB)](.agents/skills/informatica-to-dbt/vendor/wheels/PYTHON_VERSION)
[![dbt-core](https://img.shields.io/badge/dbt--core-1.8%20to%201.12-FF694B)](.agents/skills/informatica-to-dbt/requirements-runtime.in)
[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-3.4-017CEE?logo=apacheairflow)](.agents/skills/informatica-to-dbt/requirements-runtime.in)
[![License](https://img.shields.io/badge/license-Anylogy%20(FSL--1.1%20to%20Apache%202.0)-green)](LICENSE)

Offline agent skills and Python CLIs that migrate Informatica PowerCenter and Oracle Data Integrator 12c exports to `dbt-core` v1 and Apache Airflow via [astronomer-cosmos](https://github.com/astronomer/astronomer-cosmos).

![convert2dbt demo showing Informatica and ODI conversion in deterministic and corporate LLM gateway modes](docs/assets/convert2dbt-demo.gif)

| Skill | Source export | CLI | Diagnostics |
| :--- | :--- | :--- | :--- |
| [`informatica-to-dbt`](.agents/skills/informatica-to-dbt/SKILL.md) | Informatica PowerCenter (`POWERMART` XML) | `inf2dbt` | `INF-*` |
| [`odi-to-dbt`](.agents/skills/odi-to-dbt/SKILL.md) | Oracle Data Integrator 12c (`SmartExport` XML) | `odi2dbt` | `ODI-*` |

## Core guarantees

- **Air-gapped by default.**
  Each skill installs from a hash-pinned offline wheelhouse and generates dbt projects backed by vendored local packages.
  No command contacts the public internet.
- **Deterministic first, corporate LLM optional.**
  Standard SQL transformations convert deterministically with `sqlglot` and `lxml`.
  Complex stateful mappings can route to an internal OpenAI-compatible gateway (LiteLLM, vLLM, Ollama, or Azure OpenAI) configured through `LLM_API_BASE_URL` and `LLM_ALLOWED_HOSTS`, with literal redaction enabled before every request.
- **Fail closed.**
  Any construct the converter cannot reproduce verbatim produces an `ERROR` diagnostic and a `TODO` placeholder that `validate` rejects.
  A skipped validation or reconciliation gate counts as a failure and exits non-zero.
- **Human governance.**
  `convert` refuses proposals that lack a person's verified SSH signature.
  Ambiguous load semantics go to `overrides.yml`, and cutover sign-off requires two passing reconciliation cycles on unchanged code.
- **Schema freeze.**
  Generated target models keep legacy column names, order, and grain so 4-tier reconciliation can compare legacy and dbt outputs row by row.

## Migration workflow

The diagram below is verified against the state model (26 reachable states, 0 deadlocks, and 0 violations of unapproved conversion, unverified sign-off, blocked pass-through, or external egress).

```mermaid
stateDiagram-v2
	[*] --> Empty
	Empty --> Ingested : ingest XML
	Ingested --> Assessed : assess (deterministic, hybrid LLM, or offload)
	Assessed --> Proposed : propose hierarchy
	Proposed --> Approved : person signs approval
	Approved --> Converted : convert deterministically or via corporate LLM gateway
	Approved --> Blocked : emit TODO or offload guard
	Converted --> Validated : validate passes
	Converted --> Blocked : validate fails closed
	Validated --> Reconciling1 : reconcile cycle 1 passes
	Validated --> Blocked : reconcile mismatch
	Reconciling1 --> Reconciling2 : reconcile cycle 2 passes
	Reconciling1 --> Blocked : reconcile mismatch
	Reconciling2 --> Verified : person signs off cutover
	Reconciling2 --> Blocked : reconcile mismatch
	Converted --> Invalidated : output edited after approval
	Validated --> Invalidated : output edited after approval
	Reconciling1 --> Invalidated : output edited after approval
	Reconciling2 --> Invalidated : output edited after approval
	Verified --> Invalidated : output edited after approval
	Blocked --> Proposed : update overrides.yml and re-propose
	Invalidated --> Proposed : update overrides.yml and re-propose
	Verified --> [*]
```

## Quickstart

Coding agents that scan `.agents/skills/` discover both skills automatically.
To run a local offline check with no database or network access, install the locked environment and run three commands against a bundled fixture.

1. Install the local virtual environment for `odi-to-dbt`.

```bash
(cd .agents/skills/odi-to-dbt && uv sync --locked)
```

2. Ingest the sample ODI single-mapping package into a temporary directory.

```bash
.agents/skills/odi-to-dbt/.venv/bin/odi2dbt ingest \
	--input tests/fixtures/odi/odi_pkg_single_mapping.xml \
	--out-ir /tmp/odi-demo/ir --state-db /tmp/odi-demo/state.db --format toon
```

Expect `files_parsed: 1` and `errors_count: 0`.

3. Assess complexity and generate an Oracle dbt-core v1 proposal.

```bash
.agents/skills/odi-to-dbt/.venv/bin/odi2dbt assess \
	--ir-dir /tmp/odi-demo/ir --state-db /tmp/odi-demo/state.db --format toon
.agents/skills/odi-to-dbt/.venv/bin/odi2dbt propose \
	--ir-dir /tmp/odi-demo/ir --target-dialect oracle \
	--out-proposal /tmp/odi-demo/proposals --state-db /tmp/odi-demo/state.db --format md
```

Expect a Markdown plan with `PROPOSED` status, the model tree, and the Airflow Cosmos DAG path.
For Informatica PowerCenter, run the matching `inf2dbt` commands against `tests/fixtures/informatica/wf_m_union_ledger.xml`.

## Target dialects and runtime requirements

Both CLIs generate SQL for `oracle`, and for `duckdb` to run and test the result locally.
The source of a mapping can still use another dialect, for example in a SQL override.
Your runtime host must provide four external tools outside `vendor/wheels/`:

- Python 3.12 on Linux x86_64.
- `dbt-core` 1.8 through 1.12.x on `PATH` or pointed to by `DBT_EXECUTABLE`.
- Your target dbt adapter, such as `dbt-oracle` with `oracledb` for Oracle Exadata 19c.
- Apache Airflow with `astronomer-cosmos` to run generated DAGs.

## Air-gapped server installation

On a connected build host, download the hash-pinned runtime stack once with `RUNTIME_ONLY=1 ./scripts/build_offline_wheelhouse.sh`.
Copy the skill folder onto the air-gapped server and run two commands inside that folder.

1. Install the CLI, dependencies, and runtime stack offline.

```bash
cd .agents/skills/odi-to-dbt
INSTALL_RUNTIME=1 ./scripts/install_offline.sh
```

Expect `OK: ... is ready for air-gapped execution.`.

2. Run the air-gap preflight check.

```bash
./scripts/check_airgap_ready.sh
```

Expect `ALL AIR-GAP PREFLIGHT CHECKS PASSED`.

To enable hybrid corporate LLM mode, copy `assets/airgap.env.example` to `.env.airgap`, set `LLM_API_BASE_URL`, `LLM_ALLOWED_HOSTS`, `LLM_MODEL`, and `LLM_CA_BUNDLE`, source the file, and rerun preflight with `CHECK_LIVE_LLM=1`.
Read the full deployment guides in [informatica-to-dbt air-gap deployment](.agents/skills/informatica-to-dbt/references/airgap-deployment.md) and [odi-to-dbt air-gap deployment](.agents/skills/odi-to-dbt/references/airgap-deployment.md), and follow the [site acceptance runbook](docs/site-acceptance.md) for on-site verification.

## Development and versioning

Run the fast local checks offline from the repository root with [Makefile](Makefile); pull request CI runs the full suites.

```bash
make quick
```

| Command | Purpose |
| :--- | :--- |
| `make quick` | Run the fast offline checks for both skills, without the test suites |
| `make check` | Run all offline checks and test suites for both skills |
| `make test SKILL=odi K=lookup` | Run targeted pytest cases for one skill |
| `make lint` | Run `ruff` on both skills |
| `make wheel` | Rebuild vendored skill wheels, `SHA256SUMS`, and SBOMs offline |
| `make shared` | Verify shared files are identical across both skills |
| `make version-check` | Verify `VERSION`, `pyproject.toml`, `__init__.py`, `uv.lock`, and wheels match |
| `make bump PART=minor` | Bump SemVer (`major`, `minor`, `patch`, or `V=X.Y.Z`) and rebuild wheels |

To regenerate the terminal demo animation from live offline CLI runs, execute `python3 .github/scripts/record_demo_gif.py`.
Read [CONTRIBUTING.md](CONTRIBUTING.md) for pull request rules and [SECURITY.md](SECURITY.md) to report vulnerabilities privately.

## Repository layout

```text
.agents/skills/<skill>/
	SKILL.md              agent instructions loaded when the skill triggers
	references/           component rules, overrides, diagnostic codes, air-gap guides
	assets/               Jinja2 templates, LLM prompt packs, air-gap env example
	scripts/              offline installer, preflight, wheelhouse builder, CLI launcher
	evals/                agent behavior evaluations
	src/, tests/          CLI source code and offline unit and integration tests
	vendor/wheels/        hash-pinned Python 3.12 wheels and SHA256SUMS
	vendor/dbt_packages/  vendored dbt_utils, audit_helper, and audit_helper_ext
.github/scripts/        CI checks for shared files, wheel parity, versioning, and demo recording
docs/<skill>/architecture/  architecture design documents
tests/fixtures/         synthetic and permissive-licensed sample exports for tests
VERSION                 single source of truth for Semantic Versioning 2.0.0
Makefile                offline runner for all local gates
```

## Licensing

The `inf2dbt` and `odi2dbt` packages and skill bundles are licensed under the Anylogy License (`LicenseRef-Anylogy-FSL-1.1-ALv2-Personal`), based on the Functional Source License, Version 1.1, ALv2 Future License, in [LICENSE](LICENSE).
Personal, family, nonprofit, classroom, free application, and 30-day internal evaluation uses are permitted without a paid license.
Commercial or organizational production use requires a license from Anylogy at [anylogy.com](https://anylogy.com).
Each release converts irrevocably to the Apache License, Version 2.0 on its second anniversary.

Third-party bundled dependencies are cataloged with SPDX identifiers and SHA-256 digests in each skill's `vendor/SBOM.cdx.json` and `vendor/THIRD_PARTY_LICENSES.md`.
Test fixture provenance is documented in [tests/fixtures/informatica/README.md](tests/fixtures/informatica/README.md) and [tests/fixtures/odi/README.md](tests/fixtures/odi/README.md).
Release archives exclude `/tests/`, `.agents/skills/*/tests/`, and `.agents/skills/*/evals/` through [.gitattributes](.gitattributes).
