# Vendored dbt packages (air-gapped)

`odi2dbt convert --packages-mode local` copies these folders into `<dbt-dir>/vendor/` and emits a `packages.yml` with `local:` entries.

Local changes from upstream:

- `audit_helper/packages.yml` and `audit_helper_ext/dependencies.yml` declare no dependencies.
  Upstream they referenced `dbt-labs/dbt_utils` and `dbt-labs/audit_helper` on dbt Hub, which makes `dbt deps` reach the internet.
  The originals are kept as `*.upstream`.

When you refresh a package, keep these files dependency-free and run `tests/unit/test_offline_dbt_packages.py`.

`SHA256SUMS` lists every file in this folder; `scripts/check_airgap_ready.sh` verifies it and fails on unlisted files.
After a refresh, regenerate it here with `find . -type f ! -name SHA256SUMS | sed 's|^\./||' | LC_ALL=C sort | xargs -d '\n' sha256sum > SHA256SUMS`.
