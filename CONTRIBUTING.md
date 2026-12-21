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

## Version bumps

This repository follows Semantic Versioning 2.0.0 with `VERSION` as the single source of truth.
Bump versions with `make bump V=0.2.0` or `make bump PART=minor`, then run `make check` before tagging a release.

## Pull request workflow

1. Create a topic branch from `main`.
2. Open a draft pull request while work is in progress.
3. Run `make quick` and targeted tests locally, then mark the pull request ready for review; CI runs the full suites.
4. Keep the branch up to date with `main` so `ci-gate` validates the current merge state.
