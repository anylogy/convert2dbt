# Air-Gapped On-Premises Deployment Guide (`odi-to-dbt`)

This guide explains how to deploy and run `odi-to-dbt` (`odi2dbt`) on a zero-internet server with optional hybrid access to an OpenAI-compatible LLM gateway (LiteLLM, vLLM, local Ollama, or Azure OpenAI).

## What Is Bundled Offline

Everything required to install, run, and self-test `odi2dbt` without internet access is already vendored inside `.agents/skills/odi-to-dbt/vendor/`:

| Path | Contents | Integrity Protection |
| :--- | :--- | :--- |
| `vendor/wheels/` | All 22 Python 3.12 (`cp312` Linux x86_64) runtime wheels including `odi2dbt-0.1.0-py3-none-any.whl` (with Jinja2 templates and YAML prompts bundled inside the wheel). | `SHA256SUMS` + `requirements.lock.txt` (`--require-hashes`) + `PYTHON_VERSION` |
| `vendor/wheels/runtime/` (built on the build host, not in git) | The runtime stack that `requirements-runtime.lock.txt` pins: `dbt-core`, `dbt-duckdb`, `dbt-oracle`, `oracledb` (python-oracledb), Apache Airflow, `astronomer-cosmos`, and their dependencies. `built-from-sdist.txt` lists the wheels that the build host built from hash-checked sdists. | `SHA256SUMS`, `requirements-runtime.lock.txt` (`--require-hashes`) |
| `vendor/wheels/dev/` | Offline test & lint wheels (`pytest`, `ruff`, and their dependencies) so you can run the full test suite on the air-gapped server. | `SHA256SUMS` + `requirements-dev.lock.txt` (`--require-hashes`) |
| `vendor/dbt_packages/` | Stripped local dbt packages (`dbt_utils`, `audit_helper`, `audit_helper_ext`) referenced by generated `packages.yml` (`--packages-mode local`). | `SHA256SUMS` (every file; unlisted files fail the preflight check) |
| `vendor/SBOM.cdx.json` & `vendor/THIRD_PARTY_LICENSES.md` | CycloneDX 1.5 SBOM and third-party SPDX license manifest covering every vendored runtime/dev wheel and dbt package. | Checked in CI by `scripts/gen_sbom.py --check` |

`requirements-runtime.lock.txt` pins the runtime stack with sha256 hashes.
CI installs the runtime stack from the same file, so the site runs the versions that CI tests.
The runtime wheels are not in git: build `vendor/wheels/runtime/` on a connected Linux x86_64 build host before you make the release tarball.

### Build the Runtime Wheelhouse (connected build host)

```bash
cd .agents/skills/odi-to-dbt
RUNTIME_ONLY=1 ./scripts/build_offline_wheelhouse.sh
```

The script downloads every file of the lock with `--require-hashes` into `vendor/wheels/runtime/` and writes `runtime/SHA256SUMS`.
A full `./scripts/build_offline_wheelhouse.sh` run also builds `runtime/`; set `INCLUDE_RUNTIME=0` to skip it.
Two pinned releases ship only an sdist (`dbt-core-experimental-parser` and `python-nvd3`).
The build host builds each one into a wheel and stops when the wheel does not install on CPython 3.12 manylinux x86_64.
`runtime/built-from-sdist.txt` lists these wheels, and `runtime/SHA256SUMS` covers them the same way `vendor/wheels/SHA256SUMS` covers the `odi2dbt` wheel.
Set `BUILD_PYTHON` to a Python 3.12 with pip when `python3` on the build host is another version.
To change a pin, edit `requirements-runtime.in` (identical in both skills) and run `./scripts/lock_runtime_requirements.sh` on a Linux x86_64 host with access to the package index.
From the repository root, `make refresh-runtime` (optionally with `PKG="name==version ..."`) refreshes both skills together, needs PyPI, and is never run at the air-gapped site.

## Step 1 - Transfer the Skill Directory

Copy `.agents/skills/odi-to-dbt/` (excluding `.venv/`, caches, `tests/`, and `evals/`) onto the air-gapped corporate server.
You can create a clean production release tarball on the build host:

```bash
tar --exclude='.venv' --exclude='.pytest_cache' --exclude='.ruff_cache' --exclude='__pycache__' \
  --exclude='.odi2dbt' --exclude='tests' --exclude='evals' \
  -czf odi-to-dbt-airgap.tar.gz -C .agents/skills odi-to-dbt
```

## Step 2 - Install Completely Offline

Run the hash-verified offline installer on the corporate server (requires Python 3.12):

```bash
cd /path/to/odi-to-dbt
./scripts/install_offline.sh
```

The installer verifies every wheel against `vendor/wheels/SHA256SUMS`, rejects any unlisted wheel, installs with `--no-index --find-links --require-hashes`, and checks `.venv/bin/odi2dbt --help`.
To also install offline dev verification tools (`pytest`, `ruff`) into `.venv`:

```bash
INSTALL_DEV=1 ./scripts/install_offline.sh
```

To also install the runtime stack from `vendor/wheels/runtime/` into `.venv`:

```bash
INSTALL_RUNTIME=1 ./scripts/install_offline.sh
```

The installer checks `runtime/SHA256SUMS`, refuses a `runtime/` built from other pins than `requirements-runtime.lock.txt`, installs the wheels in `built-from-sdist.txt` and then the lock with `--no-index --require-hashes`, and checks `.venv/bin/dbt`.
To install only the runtime stack into an existing Python 3.12 venv (for example the Airflow worker venv), give the wheel directory and the venv:

```bash
RUNTIME_ONLY=1 ./scripts/install_offline.sh "$PWD/vendor/wheels" /opt/airflow/venv
```

## Step 3 - Configure OpenAI-Compatible LLM Gateway Access

Copy `assets/airgap.env.example` to `.env.airgap` in the skill root (it is git-ignored), uncomment the provider profile that matches your gateway, set `LLM_API_KEY`, `LLM_API_BASE_URL`, `LLM_ALLOWED_HOSTS`, `LLM_MODEL`, `LLM_TIMEOUT_SECONDS`, and optional `LLM_CA_BUNDLE`, and source it:

```bash
cp assets/airgap.env.example .env.airgap
# Uncomment one provider profile in .env.airgap and set your real LLM_API_KEY (and LLM_CA_BUNDLE if using internal PKI)
source .env.airgap
```

`assets/airgap.env.example` ships with ready-to-uncomment 3-line profiles for common OpenAI-compatible gateways:

- **LiteLLM / enterprise internal gateway:** `LLM_API_BASE_URL="https://llm-gateway.example.internal/v1"`, `LLM_ALLOWED_HOSTS="llm-gateway.example.internal"`, `LLM_MODEL="qwen3-coder"`.
- **Self-hosted vLLM:** `LLM_API_BASE_URL="https://vllm.example.internal:8000/v1"`, `LLM_ALLOWED_HOSTS="vllm.example.internal"`, `LLM_MODEL="Qwen/Qwen3-Coder-30B-A3B-Instruct"`.
- **Local Ollama (loopback):** `LLM_API_BASE_URL="http://127.0.0.1:11434/v1"`, `LLM_API_KEY="ollama"`, `LLM_MODEL="qwen3-coder:latest"` (loopback needs no `LLM_ALLOWED_HOSTS` entry).
- **Azure OpenAI / cloud OpenAI-compatible gateway:** `LLM_API_BASE_URL="https://my-resource.openai.azure.com/openai/v1"`, `LLM_ALLOWED_HOSTS="my-resource.openai.azure.com"`, `LLM_MODEL="gpt-4.1"`.

Key security invariants enforced automatically by `odi2dbt`:
- **Exact FQDN Allowlist (`ODI-SEC-001`):** `egress_guard.py` permits HTTPS **only** to the exact FQDN listed in `LLM_ALLOWED_HOSTS` (for example `llm-gateway.example.internal`) or loopback; wildcards, bare hostnames, plain HTTP off loopback, embedded URL credentials, link-local metadata IPs (`169.254.169.254`), and unlisted external SaaS hosts (`api.openai.com`, `api.anthropic.com`) are blocked fail-closed.
- **Custom Internal CA Bundle:** Set `LLM_CA_BUNDLE=/path/to/corp-root-ca.pem` (or pass `--ca-bundle`, falling back to `REQUESTS_CA_BUNDLE` / `SSL_CERT_FILE`) so `openai.DefaultHttpxClient` validates TLS against your internal PKI without disabling SSL verification.
- **Reversible Literal Redaction (`--redact-literals`):** Masks every quoted literal that is data with a token such as `__ODI_LIT_001__` before a prompt leaves the host, and restores the reply locally.
  Format masks (`'YYYY-MM-DD'`), one-character flags, plain double-quoted identifiers and the names in Jinja `ref()`, `source()`, `var()` and `config()` stay readable.
  Comments that contain a quote, IP addresses, host names, TCKN, IBAN, card numbers, phone numbers, e-mail addresses and credentials (`IDENTIFIED BY`, `user/password@host`, `.LOGON`, `password=`) are masked too.
  The outbound check runs the same scanner: a prompt whose data still contains anything the redactor would mask is blocked (`ODI-SEC-002`) and nothing is sent.
- **Scrubbed Diagnostics:** Diagnostics, generated `TODO` comments, run logs and the state ledger carry a scrubbed excerpt of mapping commands and expressions: passwords become `<redacted>` or `<credentials-removed>`, and PII becomes `<redacted:kind>`.
  The IR files under `.odi2dbt/ir/` are a normalised copy of the export and keep its values; protect them like the export.
- **Zero Telemetry:** `UV_OFFLINE=1`, `PIP_NO_INDEX=1`, `DBT_SEND_ANONYMOUS_USAGE_STATS=false`, `DBT_VERSION_CHECK=false`, `DBT_DISABLE_VERSION_CHECK=true`, and `DO_NOT_TRACK=1` keep the tooling off the network.
  `odi2dbt validate` also sets these variables for every dbt and recce subprocess.

## Step 4 - Run Air-Gap Preflight Check

Verify the wheelhouse checksums (`vendor/wheels/` and every present wheel subdirectory such as `dev/` and `runtime/`, failing on missing `SHA256SUMS` or unlisted `.whl` files), the vendored dbt package checksums, the runtime stack (dbt-core v1, `dbt-duckdb`, `dbt-oracle`, python-oracledb), the offline CLI, the zero-egress guard, and the optional live corporate gateway TLS handshake.
The runtime check looks for dbt in the same order as `validate`: `DBT_EXECUTABLE`, `.venv/bin/dbt`, `PATH`, then `~/.local/bin/dbt`.
It fails when dbt is missing or is not dbt-core v1 `>= 1.8`, when the `dbt-duckdb` or `dbt-oracle` adapter is missing, or when `oracledb` (python-oracledb) does not import in the venv, because `validate` and `reconcile --engine oracle` cannot pass without them.
A version other than the pin in `requirements-runtime.lock.txt` is a warning.
`dbt --version` always asks pypi.org for the latest release, so the check runs it through a dead local proxy.
Set `CHECK_LIVE_LLM=1` (with `.env.airgap` sourced) to also probe `/v1/models` on the configured LLM gateway over TLS.

```bash
./scripts/check_airgap_ready.sh
# Optional live LLM gateway probe after sourcing .env.airgap:
CHECK_LIVE_LLM=1 ./scripts/check_airgap_ready.sh
```

## Step 5 - Run `odi2dbt` Offline

Invoke `.venv/bin/odi2dbt` directly (or `uv --directory .agents/skills/odi-to-dbt run --offline --no-sync odi2dbt ...`):

```bash
.venv/bin/odi2dbt ingest --input /data/odi_exports/ --out-ir .odi2dbt/ir --format toon
.venv/bin/odi2dbt assess --ir-dir .odi2dbt/ir --format toon
.venv/bin/odi2dbt propose --ir-dir .odi2dbt/ir --package MY_SINGLE_MAP_PKG --target-dialect oracle --format md
# A person reviews the proposal and signs the approval request (see "Approval and Sign-Off
# Signatures" below); convert refuses PROPOSED, MODIFIED, any seal mismatch, or a missing or
# untrusted signature.
.venv/bin/odi2dbt approve \
  --proposal .odi2dbt/proposals/<folder>__<package_or_mapping>__<hash>.yml \
  --ir-dir .odi2dbt/ir \
  --format toon
.venv/bin/odi2dbt convert \
  --proposal .odi2dbt/proposals/<folder>__<package_or_mapping>__<hash>.yml \
  --ir-dir .odi2dbt/ir \
  --dbt-dir /data/dbt/odi_migrated \
  --target-dialect oracle \
  --mode hybrid \
  --packages-mode local \
  --schema-freeze true \
  --format toon
```

With `--packages-mode local`, `convert` copies the vendored `dbt_utils`, `audit_helper`, and `audit_helper_ext` into `/data/dbt/odi_migrated/vendor/dbt_packages/`, so `dbt deps` and `dbt parse` need no internet access.
`odi2dbt validate` fails (`ODI-VAL-007`) if `packages.yml` names anything else, or if a vendored package file differs from `vendor/dbt_packages/SHA256SUMS`.

Literal redaction is on by default for every LLM request.
`--no-redact-literals` (convert) and `--allow-external-egress` are operator-only switches: they are refused with exit code `2` unless the operator sets `LLM_ALLOW_UNREDACTED_PROMPTS=1` or `LLM_ALLOW_EXTERNAL_EGRESS=1` in `.env.airgap`.
A flag on the agent's command line alone never turns off a security control.
With the operator setting, `--no-redact-literals` adds the warning ODI-SEC-005, and a request that still contains a TCKN, IBAN, card number, phone number, e-mail address, or credential is blocked (ODI-SEC-002).
`--allow-external-egress` adds the warning ODI-SEC-006; never set `LLM_ALLOW_EXTERNAL_EGRESS` inside the air gap.
You cannot combine `--force` with `--mode hybrid` when `--max-fix-attempts` is greater than `0`.
Resolve human-edited files before you run the hybrid auto-fix loop, or pass `--max-fix-attempts 0` with `--force`.

## Step 6 - Validate, Reconcile, and Sign Off

Every gate fails closed: a gate that did not run (`NOT_RUN`) makes the command exit 1, the same as `FAIL`.

```bash
.venv/bin/odi2dbt validate --dbt-dir /data/dbt/odi_migrated --ir-dir .odi2dbt/ir \
  --target-dialect oracle --offline-stubs --dbt-compile --timeout 900 --format toon
.venv/bin/odi2dbt reconcile --config reconcile.yml --dbt-dir /data/dbt/odi_migrated --format toon
.venv/bin/odi2dbt status --wave wave1 --format toon
.venv/bin/odi2dbt signoff --model dim_customer --wave wave1 --note "UAT cycle 2"
```

- `validate` renders every model offline, runs DuckDB `EXPLAIN` against typed source stubs, checks the schema freeze on the resolved final projection (names and order), and runs `dbt parse` (and `dbt compile` with `--dbt-compile`).
  Use `--dbt-executable` to pick the dbt binary and `--timeout` (or `ODI2DBT_SUBPROCESS_TIMEOUT`) for the subprocess limit.
  dbt needs a profile; see [The dbt Profile for `validate`](#the-dbt-profile-for-validate).
- `reconcile` stores masked samples (HMAC with `ODI2DBT_PII_HASH_KEY`) unless you pass `--show-sample-values`.
  Duplicate join keys fail the data tier (ODI-REC-004); unsafe table names or `where_filter` values are rejected (ODI-REC-005).
- `status` exits 1 when any stored gate is `FAIL` or `NOT_RUN`; with `--wave` it also exits 1 when a model of the wave is not `VERIFIED`.
- `validate` also fails (`ODI-VAL-009`) when a generated file no longer matches its `Content-SHA256` header, in the dbt project and in `--airflow-dags-dir` (the DAGs and `shared_staging_dag.py`).
- `reconcile --dbt-dir` records the dbt dir, the hash of each generated file and the canonical SHA-256 of the reconcile config (the config content, without credentials, is stored in the `reconcile_configs` table of the state database); a run without `--dbt-dir` never counts toward sign-off.
- `signoff` transitions a `CONVERTED` model to `VERIFIED` only when the conversion was made from a signed approval, there are zero open `ERROR` diagnostics, the latest `validate` run on the same dbt dir after that conversion passed with `--dbt-compile`, and the newest `dual_run_cycles_required` (default 2; `--required-cycles` can only raise it) distinct dual-run cycles of the model (`reconcile --cycle-id` or a partition window), run with `reconcile --dbt-dir` after that conversion, pass all four tiers with one reconcile config.
  Then a person signs the sign-off request (see below).
  A later failing cycle or validate run, a re-conversion, an open `ERROR` diagnostic, or any change to a file in the signed manifest changes the status to `INVALIDATED`.

## Approval and Sign-Off Signatures (operator setup)

The agent that drives the CLI must not be able to approve a proposal or sign off a model on its own.
So `approve` and `signoff` accept only an OpenSSH signature (`ssh-keygen -Y sign`) by a person listed in a trust directory that the agent cannot change.
There is no CLI flag that changes the trust directory or turns the check off.

### Set up the trust directory (once, as root)

The default trust directory is `/etc/2dbt`.
`ODI2DBT_TRUST_DIR` can name another directory, but the same ownership rules apply to it, so the variable alone gives the agent no way around the check.

```bash
sudo install -d -o root -g root -m 0755 /etc/2dbt
sudo install -o root -g root -m 0644 allowed_signers /etc/2dbt/allowed_signers
```

- `allowed_signers` uses the OpenSSH format: one line per person, `<principal> <key type> <public key>`, for example `jane.doe@example.com ssh-ed25519 AAAA...`.
  The principal becomes `approved_by` and `signed_off_by`; use plain names without spaces, commas, quotes, `*`, `?` or `!`.
- The CLI refuses the trust files when the user that runs the CLI owns them or any parent directory, when any of them is group- or world-writable, and when the CLI runs as root.
- An optional `/etc/2dbt/policy.yml` (same ownership rules) has two keys:
  `allow_same_signer: true` lets the person who approved a model also sign it off (default `false`, separation of duties), and `ssh_keygen: /path/to/ssh-keygen` picks the OpenSSH binary (default `/usr/bin/ssh-keygen`, `/bin/ssh-keygen` or `/usr/local/bin/ssh-keygen`).
- To revoke a person, remove their line.
  Approvals and sign-offs that person signed stop counting: convert refuses the proposal and status shows the model `INVALIDATED`.
- Keep the private keys on the reviewers' own accounts or hardware tokens, never on the account that runs the agent.

### How a person approves and signs off

1. `odi2dbt approve --proposal <path>` writes `<proposal>.approval.json` next to each proposal file and exits 1 with `SIGNATURE_REQUIRED`.
   The request holds the full plan and the `source_sha256`, `ir_sha256` (mapping, package and reusable mapping IR), `plan_sha256` and `overrides_sha256` seals.
2. The reviewer reads the request and signs it with their own key:
   `ssh-keygen -Y sign -f ~/.ssh/id_ed25519 -n 2dbt-approval <proposal>.approval.json`.
   This writes `<proposal>.approval.json.sig`.
3. Running the same `approve` command again verifies the signature and records the approval.
   `convert` verifies it again before it writes any file, so an edit to the proposal YAML or to the IR JSON under `.odi2dbt/ir` after approval is refused.
4. `odi2dbt signoff --model <m> --wave <wave>` checks the gates, writes `signoffs/signoff-<hash>.json` next to the state database, and exits 1 with `SIGNATURE_REQUIRED`.
   The request lists every emitted file hash, the dbt dir, the dialect, the reconcile config SHA-256 and where the config content is stored (the `reconcile_configs` table of the state database, keyed by reconcile run id), and the conversion, validate and reconcile run ids.
   The `signoff` output shows the same config SHA-256 and storage location (`reconcile_config_sha256`, `reconcile_config_stored_in`).
5. The reviewer signs it with `ssh-keygen -Y sign -f ~/.ssh/id_ed25519 -n 2dbt-signoff signoffs/signoff-<hash>.json`, and the same `signoff` command run again records `VERIFIED`.

A signature made for one namespace (`2dbt-approval` or `2dbt-signoff`) is never accepted for the other.
A request that changes after it was signed (for example a plan edit or a new conversion) needs a new signature.

### What the ledger proves, and its limits

- Approvals and sign-offs are rows in an append-only `decisions` table of the state database.
  Each row stores the signed request and its signature, and a hash of the row before it.
  The CLI checks the hash chain and the signatures every time it reads approval or sign-off state; when a row was changed, inserted or removed in the middle, `status` reports `ledger_integrity: BROKEN` and no approval or sign-off counts.
  Restore the state database from a backup to recover.
- The hash chain has no secret key, so a process that can write the database could rebuild it.
  The signatures are the control: a rebuilt row still needs a signature from a key in `allowed_signers`.
- A removed last row is not detected by the chain; the effect is fail closed (the approval or sign-off is gone).
- Validate and reconcile evidence (dbt dir, file hashes, reconcile config hash) is recorded by the CLI and not signed separately; the person signs it as part of the sign-off manifest.
  A later change to the stored reconcile config of a signed run changes the status to `INVALIDATED`.
- An agent that can change the installed `odi2dbt` code or the trust directory can bypass every check.
  Install the skill and the trust directory so that the agent's user cannot write to them.

### The dbt Profile for `validate`

`validate` runs dbt only against a profile you name on the command line.
It never reads `~/.dbt/profiles.yml`, `DBT_PROFILES_DIR`, or a `profiles.yml` in the working directory, because on a shared server those often point at production.
Without `--offline-stubs` or `--profiles-dir`, the dbt gates are `NOT_RUN` and `validate` exits 1.

- `--offline-stubs` (no database, the usual choice in the air gap): `validate` writes a temporary `profiles.yml` that points the project's profile at a DuckDB file with empty, typed copies of the declared sources.
  It needs the `dbt-duckdb` adapter next to dbt-core (the runtime stack installs it).
- `--profiles-dir <dir>` (the real `dbt-oracle` adapter): `dbt parse` and `dbt compile` use `<dir>/profiles.yml`.
  `dbt compile` connects to the target to run introspective queries, so use a non-production database and a read-only user.
  `--offline-stubs` and `--profiles-dir` cannot be combined.

Create the directory once, outside `~/.dbt`, with the profile name from the generated `dbt_project.yml` (`profile:`, `corporate_dwh` by default):

```yaml
# /data/dbt/validate-profiles/profiles.yml (chmod 600); credentials come from the environment.
corporate_dwh:
  target: uat
  outputs:
    uat:
      type: oracle
      user: "{{ env_var('DBT_ORACLE_USER') }}"
      password: "{{ env_var('DBT_ORACLE_PASSWORD') }}"
      protocol: tcps
      host: exadata-uat-scan.corp.internal
      port: 2484
      service: DWHUAT
      database: DWHUAT
      schema: ODI_MIGRATED
      threads: 4
```

```bash
.venv/bin/odi2dbt validate --dbt-dir /data/dbt/odi_migrated --ir-dir .odi2dbt/ir \
  --target-dialect oracle --profiles-dir /data/dbt/validate-profiles --dbt-compile --timeout 900 --format toon
```

## Step 7 - Deploy the dbt Project and DAGs to Airflow

The generated DAGs run dbt on the Airflow workers with astronomer-cosmos `ExecutionMode.LOCAL` and `LoadMode.DBT_MANIFEST`.
Every worker needs the four items below, at the paths you give to `convert`.
Set them on every `convert` run (keep them in your run script): a DAG file edited by hand is marked human-edited, and a later `convert` skips it.

| Item on the Airflow workers | `convert` flag | Default |
| :--- | :--- | :--- |
| Deployed dbt project folder, with `dbt_project.yml`, `target/manifest.json` and `target/dag_manifests/` | `--airflow-dbt-project-path` | `/opt/airflow/dbt/odi_migrated` |
| `dbt` executable of a dbt-core v1 venv | `--airflow-dbt-executable` | `/opt/airflow/venvs/dbt-core-v1/bin/dbt` |
| `profiles.yml` | `--airflow-profiles-yml` | `/opt/airflow/dbt/profiles/profiles.yml` |
| Target in `profiles.yml` that the DAGs run | `--airflow-dbt-target` | `prod` |

Paths must be absolute POSIX paths with only the characters `A-Z a-z 0-9 _ . / -` and no `..`.
The profiles file must be called `profiles.yml`, because Cosmos gives its folder to `dbt --profiles-dir`.
`convert` refuses any other value with exit code 2 before it writes a file.
With `--airflow-dags-dir <dir>`, the DAG files go straight into `<dir>` (for example the Airflow `dags_folder`); without it, they go to `<dbt-dir>/airflow/dags/`.
The two skills use the same flags and the same layout.

```bash
.venv/bin/odi2dbt convert --proposal <proposal file or dir> --ir-dir .odi2dbt/ir \
  --target-dialect oracle --dbt-dir /data/dbt/odi_migrated --airflow-dags-dir /data/airflow/dags \
  --airflow-dbt-project-path /srv/airflow/dbt/dwh --airflow-dbt-executable /srv/airflow/venvs/dbt/bin/dbt \
  --airflow-profiles-yml /srv/airflow/dbt/profiles/profiles.yml --airflow-dbt-target prod \
  --mode deterministic --packages-mode local --schema-freeze true --format toon
```

### dbt venv

The runtime wheelhouse (`vendor/wheels/runtime/`, installed with `INSTALL_RUNTIME=1` in Step 2) contains dbt-core 1.12.x, `dbt-duckdb`, `dbt-oracle` and `python-oracledb`, pinned with hashes in `requirements-runtime.lock.txt`.
Install it into a dedicated venv on each worker and give that venv's `bin/dbt` to `--airflow-dbt-executable`.
The same lock pins Apache Airflow and astronomer-cosmos at the versions the generated DAGs are tested with.
The generated DAGs need Airflow 3 (they import from `airflow.sdk` and `airflow.providers.standard`); CI imports them with the pinned Airflow 3.4.1 and Cosmos 1.16.1.
The DAGs never run `dbt deps` (`install_dbt_deps=False`), so ship the project with the `dbt_packages/` that `dbt deps` wrote when you built the manifest.
If the workers' Airflow is managed separately, keep it at those versions so the DAGs import as tested.

### profiles.yml

The generated `dbt_project.yml` uses the profile `corporate_dwh`, and the DAGs run dbt with that profile and with the target given by `--airflow-dbt-target`.
Write `profiles.yml` on the workers with that profile and target, and read secrets from the environment (`env_var`), never from the file:

```yaml
corporate_dwh:
  target: prod
  outputs:
    prod:
      type: oracle
      user: "{{ env_var('DBT_ORACLE_USER') }}"
      pass: "{{ env_var('DBT_ORACLE_PASSWORD') }}"
      protocol: tcps
      host: exadata-scan.example.internal
      port: 2484
      service: DWH_PRD
      database: DWH_PRD
      schema: DWH
      threads: 8
```

### target/manifest.json and target/dag_manifests

The DAGs use `LoadMode.DBT_MANIFEST`, but no DAG reads the manifest of the whole estate: each Cosmos group loads a small slice of it (#90).
After every `convert`, build the manifest with the same dbt-core version as the workers' venv, then write the slices with `dag-manifests`, and ship both with the project.
`dbt parse` does not connect to the warehouse, but it needs a `profiles.yml` with the same profile and target:

```bash
cd /data/dbt/odi_migrated
dbt deps --profiles-dir <folder of profiles.yml>
dbt parse --no-partial-parse --profiles-dir <folder of profiles.yml> --target prod
.venv/bin/odi2dbt dag-manifests --dbt-dir /data/dbt/odi_migrated --airflow-dags-dir /data/airflow/dags
```

With `--packages-mode local`, `dbt deps` installs only the vendored packages and needs no internet access.
`dag-manifests` reads `DAG_ID` and `DBT_MANIFEST_SLICES` from the DAG files (it does not run them) and replaces `target/dag_manifests/` with one slice per Cosmos group and `shared_staging.json`.
It exits 1 when a group is blocked and lists why; the DAG of a blocked group refuses to import with the same reason (see [cosmos-dag-patterns.md](cosmos-dag-patterns.md) "Fail-closed slices").
Run it right after `dbt parse`, in the same folder: it blocks a group when a YAML file or `dbt_project.yml` is newer than `target/manifest.json`.
Run it again after every `dbt parse`: a DAG also refuses a slice when a model, YAML, `dbt_project.yml` or shared view file it depends on changed after the slice was written, and a slice that was edited by hand (its `content_sha256` seal no longer matches).
Never edit the slices; fix the project, then run `dbt parse` and `dag-manifests` again.

Copy the project folder, including `target/manifest.json` and `target/dag_manifests/`, to `--airflow-dbt-project-path` on every worker, and the DAG files, including `shared_staging_dag.py`, to the Airflow `dags_folder`.

### Build the shared staging views once per deployment

Staging views over sources are built by one DAG, `odi2dbt__shared_staging`, not by each DAG that reads them.
After each deployment, trigger it once (for example `airflow dags trigger odi2dbt__shared_staging`, or from Control-M) before or with the first runs of the other DAGs.
It runs one `dbt run` for the views whose deployed version differs from the version recorded in the Airflow Variable `odi2dbt__shared_staging_versions`, then records the versions of the views that built.
Each DAG that reads a view waits in its `shared_staging_gate` until the recorded versions match, and fails after one hour.
A view that failed to build keeps its readers waiting until it is fixed and the staging DAG runs again.
`dag_run.conf {"rebuild_all": true}` rebuilds every view, for example after the views were dropped in the warehouse.
The views to build lose their recorded version before `dbt run` starts, so their readers wait while they build, and also when the rebuild fails.

The `airflow-dagbag` CI job runs this sequence with non-default paths and imports the DAGs with Airflow `DagBag` (`tests/integration/test_airflow_dagbag_import.py`).
It also checks the parse time per DAG file of a 500-mapping estate against a budget (`tests/integration/test_airflow_dagbag_scale.py`).

## Recording Gateway Replies for the Tests (maintainers, inside the air gap)

The hybrid-mode tests replay gateway replies with no network (`tests/unit/test_gateway_replay.py`).
Most replies are scripted by hand; `tests/unit/test_gateway_recordings.py` checks them against replies recorded from a real OpenAI-compatible gateway.
Record the replies once, and again after a gateway, LiteLLM, vLLM, model or `openai` upgrade:

```bash
LLM_API_KEY=... uv run --offline --no-sync python scripts/record_gateway_replies.py \
  --base-url https://<gateway>/v1 --allowed-hosts <gateway host> --model <approved model>
```

- The script runs the real engine on small synthetic mappings: a convert request, a fix request, and one request for an unknown model that the gateway must reject.
- It uses the same guarded client as hybrid mode: the allowlist, the CA bundle (`--ca-bundle` or `LLM_CA_BUNDLE`), no redirects and no retries.
  A host outside `--allowed-hosts` is refused before any request.
- It writes `tests/unit/gateway_cassettes/recorded_<scenario>.yml` only when every scenario succeeds.
  A cassette keeps the request method and path and the response status, content type and JSON body; never the prompts, the API key, the `Authorization` header or cookies.
  It is not written if a reply contains the API key.
- Review the recorded files, run the test suite, and commit them.
  The tests then replay the recordings through the engine and fail if a scripted reply no longer has the recorded format.
- For the full on-site recording, leak-scan, smoke, and pilot acceptance procedure, follow [the site acceptance runbook](../../../../docs/site-acceptance.md).
