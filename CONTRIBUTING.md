# Contributing to convert2dbt

This guide explains how to set up a local development environment, run the offline verification gates, and submit a pull request.

## Contributor licensing

By submitting a pull request to `anylogy/convert2dbt`, you certify that you have the right to submit the work.
You grant Anylogy a perpetual, worldwide, irrevocable license to distribute your contribution under the Anylogy License in [LICENSE](LICENSE) and under the Apache License, Version 2.0 on each release's conversion date.

## Local setup

1. Install Python 3.12 and `uv` on Linux x86_64.
2. Synchronize the locked development environments inside both skill folders.

```bash
(cd .agents/skills/informatica-to-dbt && uv sync --locked)
(cd .agents/skills/odi-to-dbt && uv sync --locked)
```

3. Run the fast offline checks from the repository root; pull request CI runs the full suites.

```bash
make quick
```

## Rules for changes

- Port fixes and rules to both `informatica-to-dbt` and `odi-to-dbt` in the same pull request, unless the rule applies only to one source format.
- Keep shared files listed in `.github/scripts/check_shared_files.py` byte-identical by running `make shared-fix FROM=infa` or `make shared-fix FROM=odi`.
- Run `make wheel` after any edit under `src/` so the vendored wheel, `SHA256SUMS`, `SBOM.cdx.json`, and `THIRD_PARTY_LICENSES.md` match source.
- Run `make codes` after any edit to `DIAGNOSTIC_CATALOG`.
- Run `make sbom` after any edit under `vendor/`.
- Keep all tests offline with no external network calls.
- Never weaken fail-closed behavior.
  Ambiguous logic must emit an `ERROR` diagnostic and a `TODO` placeholder rather than guess.

## Airflow tests

The end-to-end Airflow DAG run tests (`tests/integration/test_airflow_dag_run.py`) are optional and off by default in pull request CI.
Run them on demand from the CLI or the GitHub Actions tab:

```bash
gh workflow run airflow-tests.yml --ref <branch>
```

From the Actions tab, open **Airflow tests**, select **Run workflow**, choose the branch, and start the run.

## Version bumps and releases

This repository follows Semantic Versioning 2.0.0 with `VERSION` as the single source of truth.
Bump versions with `make bump V=0.2.0` or `make bump PART=minor`, open a pull request, and merge to `main`.
Do not tag releases by hand.
Every release goes through the **Release** workflow (`.github/workflows/release.yml`), which creates releases only from `main`:

```bash
gh workflow run release.yml --ref main
```

From the Actions tab, open **Release**, select **Run workflow** on `main`, and start the run.
It checks `VERSION` and rejects an existing `v<VERSION>` tag or release, then runs three workflows on that exact commit SHA:

- **CI** (`ci.yml`): all skills, Airflow DagBag, and Oracle parity jobs, because a merge to `main` runs no CI.
- **Airflow tests** (`airflow-tests.yml`): end-to-end Airflow DAG run tests for both skills.
- **Release package** (`release-package.yml`): downloads both runtime wheelhouses fresh without cache, builds and verifies the offline package, proves offline install and air-gap preflight from the unpacked archive, and uploads the package as an artifact.

When all checks pass, the release job verifies `SHA256SUMS` and creates a draft GitHub release for the tested commit SHA without checking out or running repository code.
It attaches the code archive (`convert2dbt-<VERSION>.tar.gz`), both runtime wheelhouse tars (`convert2dbt-<VERSION>-<skill>-runtime-wheelhouse.tar`), the committed and runtime SBOMs and license manifests for both skills, and `SHA256SUMS` for a person to review and publish.

To rehearse the workflow on any branch without creating a release or rejecting an already-released `VERSION`, pass `dry_run=true`:

```bash
gh workflow run release.yml --ref <branch> -f dry_run=true
```

A scheduled rehearsal also runs every Monday at 04:17 UTC on `main`.
GitHub disables scheduled workflows in a public repository after 60 days without activity, so re-enable **Release** in the Actions tab if it pauses.

To prepare a release candidate for site acceptance, run `make bump V=0.2.0-rc.1`.
`VERSION` and the `README.md` badge keep `0.2.0-rc.1` (escaped as `0.2.0--rc.1` in the badge URL), while `pyproject.toml`, `__init__.py`, `uv.lock`, and the wheel file name use the PEP 440 spelling `0.2.0rc1`.
Only the `rc.N` prerelease form (`N` a positive integer without leading zeros) is supported.
When you run the **Release** workflow for a candidate on `main`, it marks the draft GitHub release as a pre-release.
After site acceptance passes, cut the final release with `make bump V=0.2.0`, merge to `main`, and run the **Release** workflow; its generated notes start from the previous final release rather than the candidate.

## Dependabot security updates

Dependabot edits only one skill's lockfile, which breaks the shared-file checks in CI.
To redo a Dependabot security update for both skills together:

1. On a connected Linux x86_64 host (never at the air-gapped site; this command needs PyPI), run `make refresh-runtime PKG="urllib3==2.8.1 idna==3.22"` with the patched `name==version` pins (or `make refresh-runtime` with no `PKG` to regenerate the runtime lock from `requirements-runtime.in` and `uv.lock`).
2. Run `make quick` to verify the offline gates for both skills.
3. Open one pull request containing the updates for both skills, mark it ready for CI, and close the Dependabot pull request.

## Pull request workflow

1. Create a topic branch from `main`.
2. Open a draft pull request while work is in progress.
3. Run `make quick` and targeted tests locally, then mark the pull request ready for review; CI runs the full suites.
4. Keep the branch up to date with `main` so `ci-gate` validates the current merge state.
