# Site Acceptance Runbook

This runbook guides an operator through on-site acceptance of `informatica-to-dbt` (`inf2dbt`) and `odi-to-dbt` (`odi2dbt`) inside an air-gapped environment.
Run the kit once for each skill you deploy.
The script `scripts/site_acceptance.py` is identical in both skills and detects which skill it runs in from `src/inf2dbt` or `src/odi2dbt`.

## What to bring to the site

Bring the following items on approved offline transfer media:

1. A full repository checkout packaged as a `git bundle` (for example `git bundle create convert2dbt.bundle --all`).
   Release archives exclude `tests/`, so they cannot record or replay gateway cassettes.
2. The runtime wheelhouse (`vendor/wheels/runtime/`) built on a connected Linux x86_64 host with Python 3.12 using `RUNTIME_ONLY=1 ./scripts/build_offline_wheelhouse.sh` for each skill.
3. The SHA-256 checksum files: `vendor/wheels/SHA256SUMS`, `vendor/wheels/runtime/SHA256SUMS`, `vendor/dbt_packages/SHA256SUMS`, and an external checksum file covering the git bundle and wheelhouse archive.
4. A non-production Oracle 19c / Exadata pilot environment with one pilot export already ingested, proposed, approved with a trusted SSH signature, and converted.

Verify every checksum before you unpack or install anything.
Install `odi-to-dbt` offline from inside its folder with `INSTALL_DEV=1 INSTALL_RUNTIME=1 ./scripts/install_offline.sh`.
Install `informatica-to-dbt` offline from inside its folder with `INSTALL_RUNTIME=1 ./scripts/install_offline.sh`.
`gateway-accept` needs `pytest`, and `informatica-to-dbt` ships no dev wheels, so install the hash-pinned ones of `odi-to-dbt` from inside the `informatica-to-dbt` folder:

```bash
uv pip install --offline --no-index --require-hashes --python .venv/bin/python \
  --find-links ../odi-to-dbt/vendor/wheels/dev \
  -r ../odi-to-dbt/vendor/wheels/dev/requirements-dev.lock.txt
```

Without `uv`, use `.venv/bin/pip install --no-index --require-hashes` with the same `--find-links` and `-r` arguments.
Never install packages from the internet on the site.

## Needed database grants

Use a dedicated non-production Oracle 19c account, never a production account or `SYS`/`SYSTEM`.

- For `oracle-smoke`: `CREATE SESSION`, `CREATE TABLE` in the chosen smoke schema (with tablespace quota to create interval-partitioned tables), and `SELECT` on `PRODUCT_COMPONENT_VERSION`, `ALL_TABLES`, and `ALL_TAB_COLUMNS`.
  Grant `SELECT` on `V$CELL` if you want the kit to report whether the host is Exadata; without that grant the kit records `not checked` instead of guessing.
  The smoke step drops only the tables it created, using `DROP TABLE ... PURGE`.
- For `oracle-parity`: `CREATE SESSION`, `SELECT` on legacy source tables, `CREATE TABLE`, `CREATE VIEW`, and write quota in the non-production dbt target schema, plus `SELECT` on `ALL_TAB_COLUMNS`, `ALL_OBJECTS`, `ALL_SYNONYMS`, `ALL_VIEWS`, `ALL_MVIEWS`, `ALL_PART_KEY_COLUMNS`, and `ALL_TAB_PARTITIONS`.
  `validate` runs `dbt compile` against the profile directory you supply, and `dbt build` writes to the target schema.

## Environment variables

Source your site `.env.airgap` file (or export these variables) before running the kit.
Never put passwords or API keys on the command line or in YAML files.

### LLM gateway variables (LiteLLM / OpenAI-compatible)

- `LLM_API_BASE_URL`: HTTPS URL of the internal gateway (for example `https://llm-gateway.corp.internal/v1`).
- `LLM_API_KEY`: API key for the gateway.
- `LLM_ALLOWED_HOSTS`: comma-separated exact FQDNs allowed by the egress guard.
- `LLM_MODEL`: approved model name served by the gateway.
- `LLM_CA_BUNDLE`: optional path to the internal PKI root CA bundle.

### Oracle variables

Use either `<PKG>_ORACLE_*` (`INF2DBT_ORACLE_*` or `ODI2DBT_ORACLE_*`) or the generic `ORACLE_*` variables below:

- `ORACLE_DSN`: EZConnect string or TNS alias for the non-production Oracle 19c database.
- `ORACLE_USER` and `ORACLE_PASSWORD`: database credentials when not using an Oracle Wallet.
- `TNS_ADMIN` (or `<PKG>_ORACLE_WALLET_DIR`): Oracle Wallet directory when using passwordless external authentication.

For `validate` and `dbt build`, configure `profiles.yml` outside `~/.dbt` using `env_var(...)` for credentials, and set its default `target:` to the same non-production target name you pass to `--target`.

## Commands in order

Run every command from inside the skill folder (`.agents/skills/informatica-to-dbt` or `.agents/skills/odi-to-dbt`) with the skill's offline virtual environment (`.venv/bin/python` or `uv run --offline --no-sync python`).
Run the kit as a personal OS account rather than a shared service account named like an ordinary word (such as `oracle`), because the `local_username` scan reports every word-boundary match of the account name.
All subcommands accept `--work-dir` (default: `<skill>/.site-acceptance`), which is git-ignored.
Relative path arguments (`--work-dir`, `--dbt-dir`, `--ir-dir`, `--profiles-dir`, `--reconcile-config`, `--state-db`) are resolved against your current working directory before any subprocess runs.

### 1. Preflight

```bash
.venv/bin/python scripts/site_acceptance.py preflight
```

Expected output:

- `Environment variable check (names only):` with every required variable showing `SET` (no values printed).
- `preflight: PASS - all preflight checks passed` and exit code `0`.

### 2. Record gateway replies and scan for leaks

Pass one or more `--deny-term` flags for internal project names, client names, or environment tokens that must never become public.

```bash
.venv/bin/python scripts/site_acceptance.py gateway-record \
  --deny-term "<client-or-project-token>" \
  --deny-term "<internal-cluster-token>"
```

Expected output:

- One `REVIEW: recorded model name (becomes public): <model> (<file>)` line per cassette.
- No `LEAK:` lines.
- `gateway-record: PASS - 3 cassette(s) recorded and scanned clean` and exit code `0`.

Cassettes are written to `<work-dir>/gateway/`, never directly into `tests/unit/gateway_cassettes/`.
The deny terms passed to `gateway-record` are saved in `<work-dir>/deny-terms.json`.
Running `gateway-record` again drops any earlier `gateway-accept` result from the report because it belongs to older cassette files.

### 3. Review and accept gateway cassettes

Inspect every file in `<work-dir>/gateway/` before accepting.
Both `gateway-record` and `gateway-accept` require `LLM_API_KEY`, `LLM_API_BASE_URL`, and `LLM_ALLOWED_HOSTS` to be set (`gateway-record` also requires `LLM_MODEL`), and refuse if any is missing.
`gateway-accept` loads `<work-dir>/deny-terms.json` (refusing if it is missing or corrupt) and merges those terms with any extra `--deny-term` flags you pass.

```bash
.venv/bin/python scripts/site_acceptance.py gateway-accept \
  --reviewed-by "<your-name>" \
  --deny-term "<client-or-project-token>" \
  --deny-term "<internal-cluster-token>"
```

Expected output:

- `REVIEW:` lines for the model name(s).
- `gateway-accept: PASS - accepted 3 cassette(s) (reviewed by <your-name>)` and exit code `0`.

This step never runs `git`.
It copies the cassettes into `tests/unit/gateway_cassettes/`, runs `pytest` on `tests/unit/test_gateway_recordings.py` and `tests/unit/test_gateway_replay.py`, and restores the previous files on any exit without success (including `KeyboardInterrupt`).

### 4. Oracle 19c smoke test

Run against a non-production schema where the account may create and drop temporary tables.

```bash
.venv/bin/python scripts/site_acceptance.py oracle-smoke \
  --schema "<NON_PROD_SMOKE_SCHEMA>" \
  --allow-create-tables
```

Expected output:

- `oracle-smoke: PASS - exadata=yes (<N> cell(s)) - ...` (or `exadata=no` or `exadata=not checked`) and exit code `0`.
- All three temporary tables (names at most 30 characters, day-partitioned, with `NUMBER`, `VARCHAR2` containing Turkish characters and `NULL`s, `DATE`, and `TIMESTAMP`) are dropped in a `finally` block.
- Equal tables pass all four tiers, one changed value returns `FAIL`, and an empty partition window returns `NOT_RUN`.

### 5. Pilot parity cycle

Run one real cycle against a pilot that is already approved and converted.
Replace `<skill-state-db>` with your pilot ledger (for example `.inf2dbt/state.db` or `.odi2dbt/state.db`).
The state database file must already exist; `oracle-parity` refuses a missing path instead of creating an empty ledger.

```bash
.venv/bin/python scripts/site_acceptance.py oracle-parity \
  --reconcile-config /path/to/reconcile_config.yml \
  --dbt-dir /path/to/dbt_project \
  --ir-dir /path/to/ir \
  --profiles-dir /path/to/validate-profiles \
  --target uat \
  --select "<pilot_model_selector>" \
  --cycle-id 2026-12-01 \
  --state-db /path/to/state.db \
  --confirm-build
```

Expected output:

- `oracle-parity: PASS - pilot parity cycle '2026-12-01' passed all 4 steps` and exit code `0`.
- Steps run strictly in order: `validate`, `dbt build`, `reconcile`, `status`.
- The first failing step stops the run and marks all later steps `NOT_RUN`.

Two distinct passing dual-run cycles are required for cutover sign-off; one `oracle-parity` run produces one cycle.

### 6. Final acceptance report

```bash
.venv/bin/python scripts/site_acceptance.py report
```

Expected output:

- `gateway-accept: PASS - ...`
- `oracle-smoke: PASS - ...`
- `oracle-parity: PASS - ...`
- Exit code `0` only when all three required steps are `PASS`; any missing step is `NOT_RUN` and exits `1`.

Re-running any step overwrites its previous entry in `<work-dir>/report.json` and `<work-dir>/report.md`, so a new `FAIL` never hides behind an older `PASS`.

## What a failure means and what to do

- `preflight` fails: fix checksum mismatches, install the missing runtime wheelhouse, export missing environment variables (without putting values in tickets), or switch from a release archive to the full git bundle checkout.
- `gateway-record` fails before writing: check `LLM_API_BASE_URL`, `LLM_ALLOWED_HOSTS`, `LLM_CA_BUNDLE`, `LLM_MODEL`, and gateway reachability/auth for the rejected-model scenario.
- `gateway-record` or `gateway-accept` prints `LEAK: <file>:<line-or-yaml-path>:<kind>`: inspect that line or decoded YAML/JSON path manually.
  The scan checks raw lines, decoded YAML keys and values (including nested JSON strings), and any 64-digit hex value, which can be a hashed API key (`key_hash`).
  The kit never auto-redacts cassettes.
  If the gateway echoed sensitive metadata or a prompt, fix the gateway/proxy configuration and record again.
  Do not accept a file with an unresolved finding.
- `gateway-accept` fails on missing env vars or `deny-terms.json`: export `LLM_API_KEY`, `LLM_API_BASE_URL`, and `LLM_ALLOWED_HOSTS`, and re-run `gateway-record` if `<work-dir>/deny-terms.json` is missing or corrupt.
- `gateway-accept` fails on `pytest`: the previous cassettes were restored automatically.
  Inspect the recorded response schema differences and open an issue with sanitized schema shape notes only (never raw payloads or hosts).
- `oracle-smoke` fails on version: confirm you connected to Oracle 19.x.
- `oracle-smoke` fails on existing tables: wait for any concurrent run to finish or inspect the schema before retrying.
- `oracle-smoke` reports tables that could not be dropped: ask a DBA to drop only the listed `C2D_<run>_*` tables with `DROP TABLE ... PURGE` and verify why drop privileges failed.
- `oracle-smoke` fails a negative control: stop immediately because reconciliation failed to detect a changed value or an empty partition window.
- `oracle-parity` refuses target or profile: verify you passed `--confirm-build`, used a non-production target name (never `prod`, `prd`, `production`, or `live`), and matched `profiles.yml`'s default `target:` to `--target`.
- `oracle-parity` stops at `validate`, `dbt_build`, `reconcile`, or `status`: fix the failing sub-step on the pilot and re-run `oracle-parity`; later steps were left `NOT_RUN`.
- `report` exits `1`: check which required step is `FAIL` or `NOT_RUN` and resolve it before claiming acceptance.

## Reviewing cassettes and exporting them from the site

Before requesting export approval, manually open every `recorded_*.yml` file in `<work-dir>/gateway/` and confirm:

1. No API key, SHA-256 key hash, authorization header, cookie, prompt text, internal hostname, parent domain, IP address, e-mail address, local hostname, username, or client identifier appears anywhere in the file.
2. In `recorded_rejected.yml` especially, check error messages and payloads for masked API key fragments and team or user IDs that automated exact/hash scans cannot detect.
3. The `model:` field value is approved for publication in a public repository.
   If the internal model alias reveals vendor, tenant, or project names, stop and confirm with your security reviewer before exporting.
4. Only `recorded_convert.yml`, `recorded_fix.yml`, and `recorded_rejected.yml` are included in the export request.

Submit only those three reviewed cassette files through the site's own data-export approval workflow.
On a connected maintainer host, copy them into `tests/unit/gateway_cassettes/`, run the gateway tests, and open a pull request.

## What must never leave the site

Never export, attach to issues, or commit any of the following:

- `<work-dir>/report.json`, `<work-dir>/report.md`, or `<work-dir>/deny-terms.json` (keep them as internal site evidence only).
- `reconcile_config.yml` or any generated smoke configs.
- Any SQLite state database (`state.db` or `smoke-*.db`).
- Any IR directory (`.inf2dbt/ir/`, `.odi2dbt/ir/`) or legacy XML exports.
- Any `profiles.yml`, `.env.airgap`, Oracle wallet, CA private key, or unreviewed cassette files.
- Any raw dbt logs, mismatch sample rows, or database error dumps.

## What the kit does not prove

- It does not complete cutover sign-off: sign-off requires two distinct passing dual-run cycles, while one `oracle-parity` run produces only one cycle.
- It does not validate production scale, HCC compression performance, Exadata Smart Scan offload ratios, Resource Manager sizing, or billion-row PGA/TEMP usage.
- It does not validate Airflow worker deployment, Cosmos `DagBag` import, or shared staging DAG execution on the site's Airflow cluster.
- It does not replace human SSH-signed approval or cutover sign-off reviews, nor does it audit who holds private keys in `/etc/2dbt/allowed_signers`.
- It does not guarantee that a public-safe `model:` name is absent of sensitive meaning; a human reviewer must approve the model name.
- It does not verify every possible subtle internal identifier outside its leak patterns and the `--deny-term` values you pass.
