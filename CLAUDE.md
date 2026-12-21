# convert2dbt

Two offline agent skills that convert legacy ETL to dbt-core 1.x and Airflow Cosmos, for an air-gapped site:

- `.agents/skills/informatica-to-dbt` (package `inf2dbt`): PowerCenter XML exports.
- `.agents/skills/odi-to-dbt` (package `odi2dbt`): Oracle Data Integrator exports.

The core promise is "never silently wrong".
Ambiguity fails closed with a TODO and a diagnostic, a person approves, and reconciliation proves parity.
A change that guesses instead of blocking is a defect.

## Commands

Run from the repo root.
Everything is offline (`uv run --offline --no-sync`); never let uv or pip reach the network.

| Task | Command |
| --- | --- |
| Targeted tests (the default while developing) | `make test SKILL=odi K=lookup` (`T=tests/unit/test_x.py` for a file; `PAR=` runs serially) |
| Fast gates without the test suites, both skills (before a commit or push) | `make quick` |
| Lint | `make lint` |
| Rebuild the vendored wheel, `SHA256SUMS`, and SBOM after a `src/` change | `make wheel` |
| Regenerate `references/diagnostic-codes.md` | `make codes` |
| Regenerate `vendor/SBOM.cdx.json` and `vendor/THIRD_PARTY_LICENSES.md` | `make sbom` |
| Refresh pinned runtime and lock files in both skills (needs PyPI; never air-gapped) | `make refresh-runtime` (`PKG="urllib3==2.8.1 idna==3.22"` updates only those pins) |
| Shared copies identical | `make shared`, `make shared-fix FROM=infa` |
| Pipeline timing benchmark (no dbt) | `make bench SKILL=odi` (`ARGS="--estate 0 --repeat 1"`) |
| Full gates and suites, only to reproduce a CI failure or when asked | `make check`, `make check-infa`, `make check-odi` |

Logs go to `.logs/<skill>-<step>.log`; a failing step prints its failures and the last 30 lines.
For one-off runs inside a skill folder: `uv run --offline --no-sync pytest -q tests/unit/test_x.py`.

## Test policy

The full suites run in GitHub-hosted CI on a pull request to `main`, not on the developer machine.
This project rule replaces any general instruction to run the full gates before a commit or push.

- Before a commit or push, run only `make quick` and targeted tests for the changed files.
  After a `src/`, `vendor/` or `DIAGNOSTIC_CATALOG` change, also run the matching `make wheel`, `make sbom` or `make codes`.
- Do not run `make check` or a whole suite locally, except to reproduce a CI failure or when the user asks.
- Mark the pull request ready to run the full suites, and merge only when `ci-gate` passes.

## Layout

The two skills mirror each other: the same module names under `src/<pkg>/` (`ingest`, `analyze`, `propose`, `convert`, `validate`, `reconcile`, `state`, `models`, `output`, `cli.py`).
A rule in `inf2dbt/convert/deterministic.py` almost always has a counterpart in `odi2dbt/convert/deterministic.py`.

- `SKILL.md`, `references/*.md`: what the agent using the skill reads. `references/diagnostic-codes.md` is generated from `models/diagnostics.py`.
- `vendor/wheels/`: the hash-pinned air-gap wheelhouse, including the skill's own wheel. CI fails if that wheel differs from the source.
- `vendor/dbt_packages/`: vendored dbt packages with `SHA256SUMS`.
- `tests/unit/gateway_cassettes/*.yml`: scripted LLM gateway replies, replayed by `gateway_replay.py`. Files named `recorded_*` come from `scripts/record_gateway_replies.py` inside the air gap (#68).
- `tests/fixtures/{informatica,odi}/` (repo root): real exports and `sample_data`, shared by both skills' tests.
- `docs/<skill>/architecture/`: design docs; update them when a pipeline stage changes.
- `.github/scripts/`: CI helpers (wheel check, shared-file check, vendored `quick_validate.py`).

## Rules for changes

- Port every rule or fix to the other skill in the same change, unless it is specific to one source format.
  Say so in the commit subject: `(both)`, `(inf2dbt)` or `(odi2dbt)`.
- Files listed in `.github/scripts/check_shared_files.py` must stay byte-identical. Edit one copy, then `make shared-fix FROM=<that skill>`.
- Shared files must pass inf2dbt's ruff, which enforces 100-character lines (odi2dbt ignores E501).
- After any change under `src/`, run `make wheel` and commit the new wheel with `vendor/wheels/SHA256SUMS`, `vendor/SBOM.cdx.json`, and `vendor/THIRD_PARTY_LICENSES.md`.
- After a change to `DIAGNOSTIC_CATALOG`, run `make codes`; never edit `diagnostic-codes.md` by hand.
- After any change under `vendor/`, run `make sbom`; never edit `SBOM.cdx.json` or `THIRD_PARTY_LICENSES.md` by hand.
- Tests run in parallel with pytest-xdist (`-n auto --dist loadfile`: each file on one worker), so a test must not depend on test order or share writable paths, fixed ports or process-wide state with other files.
  Start real dbt only when dbt output is what the test checks, and share one dbt run per file through a module fixture where the cases allow.
- Tests never touch the network: `gateway_replay.replay_gateway` patches `openai.DefaultHttpxClient` and fails any real request. openai 3.x runs on `httpx2`, not `httpx`.
- `hatchling` is pinned in both `pyproject.toml` files because the wheel check rebuilds from source.
- Both local, CI, and production environments use `dbt-core` v1 (`dbt-core` 1.12.x with `dbt-duckdb` locally and in CI, and `dbt-oracle` for Oracle Exadata 19c).
  Tests execute real `dbt parse` and `dbt compile` in both skills with no skip.

## Issues and commits

- Issues live in `anylogy/convert2dbt` with labels `P0`/`P1`/`P2` and `inf2dbt`/`odi2dbt`/`both`.
- Commit subjects are imperative sentences with the scope suffix above; the body ends with `Closes #N` or `Refs #N`.
- No agent name or `Co-Authored-By` trailer in commits.
- Never attach self-hosted GitHub Actions runners (`CI_RUNS_ON`) to a public repository.
- Open pull requests as drafts while work continues, and mark them ready when CI should run.
  CI skips draft pull requests and runs only the jobs of the skills a change touches (`.github/scripts/ci_changes.py`).
  A merge to `main` runs no CI; keep the pull request branch up to date with `main` before merging (enforced by the `main` ruleset on `ci-gate`).
