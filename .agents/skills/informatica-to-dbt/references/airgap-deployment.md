# Air-Gapped On-Premises Deployment (`informatica-to-dbt`)

Read this when you install the skill on a server without internet access, configure an OpenAI-compatible LLM gateway (LiteLLM, vLLM, local Ollama, or Azure OpenAI), or diagnose an install or egress problem.

## What Is Bundled Offline

Everything needed to install and run `inf2dbt` without internet access is in `vendor/`:

| Path | Contents | Integrity protection |
| :--- | :--- | :--- |
| `vendor/wheels/` | All Python 3.12 (`cp312`, Linux x86_64) runtime wheels, including the `inf2dbt` wheel with its Jinja2 templates, YAML prompts and vendored dbt packages. | `SHA256SUMS`, `requirements.lock.txt` (`--require-hashes`), `PYTHON_VERSION` |
| `vendor/wheels/runtime/` (built on the build host, not in git) | The runtime stack that `requirements-runtime.lock.txt` pins: `dbt-core`, `dbt-duckdb`, `dbt-oracle`, `oracledb` (python-oracledb), Apache Airflow, `astronomer-cosmos`, and their dependencies. `built-from-sdist.txt` lists the wheels that the build host built from hash-checked sdists. | `SHA256SUMS`, `requirements-runtime.lock.txt` (`--require-hashes`) |
| `vendor/dbt_packages/` | Dependency-free copies of `dbt_utils`, `audit_helper` and `audit_helper_ext` for the generated `packages.yml` (`--packages-mode local`). | `SHA256SUMS` (every file; unlisted files fail the preflight) |
| `vendor/SBOM.cdx.json` & `vendor/THIRD_PARTY_LICENSES.md` | CycloneDX 1.5 SBOM and third-party SPDX license manifest covering every vendored wheel and dbt package. | Checked in CI by `scripts/gen_sbom.py --check` |

`informatica-to-dbt` does not carry a `dev/` wheelhouse.
Recce is not part of the runtime stack; install it from your internal mirror if you use it.
`requirements-runtime.lock.txt` pins the runtime stack with sha256 hashes.
CI installs the runtime stack from the same file, so the site runs the versions that CI tests.
The runtime wheels are not in git: build `vendor/wheels/runtime/` on a connected Linux x86_64 build host before you make the release tarball.

### Build the Runtime Wheelhouse (connected build host)

```bash
cd .agents/skills/informatica-to-dbt
RUNTIME_ONLY=1 ./scripts/build_offline_wheelhouse.sh
```

The script downloads every file of the lock with `--require-hashes` into `vendor/wheels/runtime/` and writes `runtime/SHA256SUMS`.
A full `./scripts/build_offline_wheelhouse.sh` run also builds `runtime/`; set `INCLUDE_RUNTIME=0` to skip it.
Two pinned releases ship only an sdist (`dbt-core-experimental-parser` and `python-nvd3`).
The build host builds each one into a wheel and stops when the wheel does not install on CPython 3.12 manylinux x86_64.
`runtime/built-from-sdist.txt` lists these wheels, and `runtime/SHA256SUMS` covers them the same way `vendor/wheels/SHA256SUMS` covers the `inf2dbt` wheel.
Set `BUILD_PYTHON` to a Python 3.12 with pip when `python3` on the build host is another version.
To change a pin, edit `requirements-runtime.in` (identical in both skills) and run `./scripts/lock_runtime_requirements.sh` on a Linux x86_64 host with access to the package index.
From the repository root, `make refresh-runtime` (optionally with `PKG="name==version ..."`) refreshes both skills together, needs PyPI, and is never run at the air-gapped site.

## Step 1 - Transfer the Skill Directory

On the build host, create a clean production release tarball without virtual environments, caches, tests, or evals:

```bash
tar --exclude='.venv' --exclude='.pytest_cache' --exclude='.ruff_cache' --exclude='__pycache__' \
  --exclude='.inf2dbt' --exclude='tests' --exclude='evals' \
  -czf informatica-to-dbt-airgap.tar.gz -C .agents/skills informatica-to-dbt
```

Unpack it on the corporate server at `.agents/skills/informatica-to-dbt/` of the repository the agent works in.

## Step 2 - Install Offline

Python 3.12 is required.

```bash
cd .agents/skills/informatica-to-dbt
./scripts/install_offline.sh
```

The installer checks every wheel against `vendor/wheels/SHA256SUMS`, refuses unlisted wheels, installs with `--no-index --require-hashes`, and runs `.venv/bin/inf2dbt --help`.
To also install the runtime stack from `vendor/wheels/runtime/` into `.venv`:

```bash
INSTALL_RUNTIME=1 ./scripts/install_offline.sh
```

The installer checks `runtime/SHA256SUMS`, refuses a `runtime/` built from other pins than `requirements-runtime.lock.txt`, installs the wheels in `built-from-sdist.txt` and then the lock with `--no-index --require-hashes`, and checks `.venv/bin/dbt`.
To install only the runtime stack into an existing Python 3.12 venv (for example the Airflow worker venv), give the wheel directory and the venv:

```bash
RUNTIME_ONLY=1 ./scripts/install_offline.sh "$PWD/vendor/wheels" /opt/airflow/venv
```

## Step 3 - Configure the OpenAI-Compatible LLM Gateway (hybrid mode only)

Deterministic mode needs no network access at all.
For `--mode hybrid`, copy the template, uncomment the provider profile that matches your gateway, fill in the real key, and source it:

```bash
cp assets/airgap.env.example .env.airgap   # .env.airgap is git-ignored
source .env.airgap
```

`assets/airgap.env.example` ships with ready-to-uncomment 3-line profiles for common OpenAI-compatible gateways:

- **LiteLLM / enterprise internal gateway:** `LLM_API_BASE_URL="https://llm-gateway.example.internal/v1"`, `LLM_ALLOWED_HOSTS="llm-gateway.example.internal"`, `LLM_MODEL="qwen3-coder"`.
- **Self-hosted vLLM:** `LLM_API_BASE_URL="https://vllm.example.internal:8000/v1"`, `LLM_ALLOWED_HOSTS="vllm.example.internal"`, `LLM_MODEL="Qwen/Qwen3-Coder-30B-A3B-Instruct"`.
- **Local Ollama (loopback):** `LLM_API_BASE_URL="http://127.0.0.1:11434/v1"`, `LLM_API_KEY="ollama"`, `LLM_MODEL="qwen3-coder:latest"` (loopback needs no `LLM_ALLOWED_HOSTS` entry).
- **Azure OpenAI / cloud OpenAI-compatible gateway:** `LLM_API_BASE_URL="https://my-resource.openai.azure.com/openai/v1"`, `LLM_ALLOWED_HOSTS="my-resource.openai.azure.com"`, `LLM_MODEL="gpt-4.1"`.

What `inf2dbt` enforces:

- **Exact FQDN allowlist (`INF-SEC-001`):** HTTPS only to a host listed exactly in `LLM_ALLOWED_HOSTS`, or to loopback.
  Wildcards, bare names, unlisted private IP addresses, link-local metadata addresses and public SaaS hosts are refused.
- **Internal CA bundle:** set `LLM_CA_BUNDLE` (or `--ca-bundle`, falling back to `SSL_CERT_FILE` / `REQUESTS_CA_BUNDLE`) so TLS is verified against the internal PKI; verification is never turned off.
- **Literal redaction:** on by default.
  Every quoted literal that is data is masked with a token such as `__INF_LIT_001__` before a prompt leaves the host, and the reply is restored locally.
  Format masks (`'YYYY-MM-DD'`), one-character flags, plain double-quoted identifiers and the names in Jinja `ref()`, `source()`, `var()` and `config()` stay readable.
  Comments that contain a quote, IP addresses, host names, TCKN, IBAN, card numbers, phone numbers, e-mail addresses and credentials (`IDENTIFIED BY`, `user/password@host`, `.LOGON`, `password=`) are masked too.
  The outbound check runs the same scanner: a prompt whose data still contains anything the redactor would mask is blocked (`INF-SEC-002`) and nothing is sent.
- **Operator-only switches:** `--no-redact-literals` (convert) and `--allow-external-egress` are refused with exit code `2` unless the operator sets `LLM_ALLOW_UNREDACTED_PROMPTS=1` or `LLM_ALLOW_EXTERNAL_EGRESS=1` in `.env.airgap`.
  A flag on the agent's command line alone never turns off a security control.
  Even with `LLM_ALLOW_UNREDACTED_PROMPTS=1`, a prompt that contains a credential or PII shape is blocked (`INF-SEC-002`).
- **Scrubbed diagnostics:** diagnostics, generated `TODO` comments, run logs and the state ledger carry a scrubbed excerpt of Pre/Post SQL and expressions: passwords become `<redacted>` or `<credentials-removed>`, and PII becomes `<redacted:kind>`.
  The IR files under `.inf2dbt/ir/` are a normalised copy of the export and keep its values; protect them like the export.
- **Gateway model and timeout:** configure `LLM_MODEL` (or `--llm-model`) and `LLM_TIMEOUT_SECONDS` (or `--llm-timeout`, default `120` s); pass `--concurrency N` (default `1`, sequential) only when running multi-mapping hybrid batches.
- **Human-edit protection in hybrid mode:** `inf2dbt convert` refuses `--force` with `--mode hybrid` when `--max-fix-attempts` is greater than `0` (default `2`).
  Fix human-edited files first, or pass `--max-fix-attempts 0` to overwrite them without the auto-fix loop.
- **No telemetry:** the template sets `DO_NOT_TRACK`, `DBT_SEND_ANONYMOUS_USAGE_STATS=false` and the dbt version-check switches; `validate` sets them for every dbt and Recce subprocess too.
- **Masked reconcile samples:** set `INF2DBT_PII_HASH_KEY` to correlate keyed-HMAC sample hashes across runs (otherwise a random per-process key is used unless `--show-sample-values` is passed).

Never pass `--allow-external-egress` or `--packages-mode hub` on the corporate server, and never set `LLM_ALLOW_UNREDACTED_PROMPTS` or `LLM_ALLOW_EXTERNAL_EGRESS` there.
`inf2dbt validate` fails (`INF-VAL-005`) if `packages.yml` names anything but the vendored packages, or if a vendored package file differs from `vendor/dbt_packages/SHA256SUMS`.

## Step 4 - Run the Preflight Check

```bash
./scripts/check_airgap_ready.sh
```

It verifies the wheelhouse checksums (`vendor/wheels/` and any present wheel subdirectory such as `runtime/`, failing on missing `SHA256SUMS` or unlisted `.whl` files), the vendored dbt package checksums, the runtime stack (dbt-core v1, `dbt-duckdb`, `dbt-oracle`, python-oracledb), the `inf2dbt` CLI, and the egress guard.
The runtime check looks for dbt in the same order as `validate`: `DBT_EXECUTABLE`, `.venv/bin/dbt`, `PATH`, then `~/.local/bin/dbt`.
It fails when dbt is missing or is not dbt-core v1 `>= 1.8`, when the `dbt-duckdb` or `dbt-oracle` adapter is missing, or when `oracledb` (python-oracledb) does not import in the venv, because `validate` and `reconcile --engine oracle` cannot pass without them.
A version other than the pin in `requirements-runtime.lock.txt` is a warning.
`dbt --version` always asks pypi.org for the latest release, so the check runs it through a dead local proxy.
Set `CHECK_LIVE_LLM=1` (with `.env.airgap` sourced) to also list the models on the gateway.

## Step 5 - Run

Use `.venv/bin/inf2dbt ...` or `uv --directory .agents/skills/informatica-to-dbt run --offline --no-sync inf2dbt ...`.
The workflow is in `SKILL.md`.
`validate` fails closed: a gate that did not run (`NOT_RUN`) makes it exit 1.
Use `--dbt-executable` to pick the dbt binary and `--timeout` (or `INF2DBT_SUBPROCESS_TIMEOUT`) for the subprocess limit.

### The dbt Profile for `validate`

`validate --dbt-compile` runs dbt only against a profile you name on the command line.
It never reads `~/.dbt/profiles.yml`, `DBT_PROFILES_DIR`, or a `profiles.yml` in the working directory, because on a shared server those often point at production.
Without `--offline-stubs` or `--profiles-dir`, `dbt compile` is `NOT_RUN` and `validate` exits 1.

- `--offline-stubs` (no database, the usual choice in the air gap): `validate` writes a temporary `profiles.yml` that points the project's profile at a DuckDB file with empty, typed copies of the declared sources.
  It needs the `dbt-duckdb` adapter next to dbt-core (the runtime stack installs it).
- `--profiles-dir <dir>` (the real `dbt-oracle` adapter): `dbt compile` uses `<dir>/profiles.yml`.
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
      schema: INF_MIGRATED
      threads: 4
```

```bash
.venv/bin/inf2dbt validate --dbt-dir /data/dbt/inf_migrated --ir-dir .inf2dbt/ir \
  --target-dialect oracle --offline-stubs --dbt-compile --timeout 900 --format toon
.venv/bin/inf2dbt validate --dbt-dir /data/dbt/inf_migrated --ir-dir .inf2dbt/ir \
  --target-dialect oracle --profiles-dir /data/dbt/validate-profiles --dbt-compile --timeout 900 --format toon
```

## Step 6 - Deploy the dbt Project and DAGs to Airflow

The generated DAGs run dbt on the Airflow workers with astronomer-cosmos `ExecutionMode.LOCAL` and `LoadMode.DBT_MANIFEST`.
Every worker needs the four items below, at the paths you give to `convert`.
Set them on every `convert` run (keep them in your run script): a DAG file edited by hand is marked human-edited, and a later `convert` skips it.

| Item on the Airflow workers | `convert` flag | Default |
| :--- | :--- | :--- |
| Deployed dbt project folder, with `dbt_project.yml`, `target/manifest.json` and `target/dag_manifests/` | `--airflow-dbt-project-path` | `/opt/airflow/dbt/enterprise_dwh` |
| `dbt` executable of a dbt-core v1 venv | `--airflow-dbt-executable` | `/opt/airflow/venvs/dbt-core-v1/bin/dbt` |
| `profiles.yml` | `--airflow-profiles-yml` | `/opt/airflow/dbt/profiles/profiles.yml` |
| Target in `profiles.yml` that the DAGs run | `--airflow-dbt-target` | `prod` |

Paths must be absolute POSIX paths with only the characters `A-Z a-z 0-9 _ . / -` and no `..`.
The profiles file must be called `profiles.yml`, because Cosmos gives its folder to `dbt --profiles-dir`.
`convert` refuses any other value with exit code 2 before it writes a file.
With `--airflow-dags-dir <dir>`, the DAG files go straight into `<dir>` (for example the Airflow `dags_folder`); without it, they go to `<dbt-dir>/airflow/dags/`.
The two skills use the same flags and the same layout.

```bash
.venv/bin/inf2dbt convert --proposal <proposal file or dir> --ir-dir .inf2dbt/ir \
  --target-dialect oracle --dbt-dir /data/dbt/enterprise_dwh --airflow-dags-dir /data/airflow/dags \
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
cd /data/dbt/enterprise_dwh
dbt deps --profiles-dir <folder of profiles.yml>
dbt parse --no-partial-parse --profiles-dir <folder of profiles.yml> --target prod
.venv/bin/inf2dbt dag-manifests --dbt-dir /data/dbt/enterprise_dwh --airflow-dags-dir /data/airflow/dags
```

With `--packages-mode local`, `dbt deps` installs only the vendored packages and needs no internet access.
`dag-manifests` reads `DAG_ID` and `DBT_MANIFEST_SLICES` from the DAG files (it does not run them) and replaces `target/dag_manifests/` with one slice per Cosmos group and `shared_staging.json`.
It exits 1 when a group is blocked and lists why; the DAG of a blocked group refuses to import with the same reason (see [cosmos-dag-patterns.md](cosmos-dag-patterns.md) "Fail-closed slices").
Run it right after `dbt parse`, in the same folder: it blocks a group when a YAML file or `dbt_project.yml` is newer than `target/manifest.json`.
Run it again after every `dbt parse`: a DAG also refuses a slice when a model, YAML, `dbt_project.yml` or shared view file it depends on changed after the slice was written, and a slice that was edited by hand (its `content_sha256` seal no longer matches).
Never edit the slices; fix the project, then run `dbt parse` and `dag-manifests` again.

Copy the project folder, including `target/manifest.json` and `target/dag_manifests/`, to `--airflow-dbt-project-path` on every worker, and the DAG files, including `shared_staging_dag.py`, to the Airflow `dags_folder`.

### Build the shared staging views once per deployment

Staging views over sources are built by one DAG, `inf2dbt__shared_staging`, not by each DAG that reads them.
After each deployment, trigger it once (for example `airflow dags trigger inf2dbt__shared_staging`, or from Control-M) before or with the first runs of the other DAGs.
It runs one `dbt run` for the views whose deployed version differs from the version recorded in the Airflow Variable `inf2dbt__shared_staging_versions`, then records the versions of the views that built.
Each DAG that reads a view waits in its `shared_staging_gate` until the recorded versions match, and fails after one hour.
A view that failed to build keeps its readers waiting until it is fixed and the staging DAG runs again.
`dag_run.conf {"rebuild_all": true}` rebuilds every view, for example after the views were dropped in the warehouse.
The views to build lose their recorded version before `dbt run` starts, so their readers wait while they build, and also when the rebuild fails.

The `airflow-dagbag` CI job runs this sequence with non-default paths and imports the DAGs with Airflow `DagBag` (`tests/integration/test_airflow_dagbag_import.py`).
It also checks the parse time per DAG file of a 500-mapping estate against a budget (`tests/integration/test_airflow_dagbag_scale.py`).

## Approval and Sign-Off Signatures (operator setup)

The agent that drives the CLI must not be able to approve a proposal or sign off a model on its own.
So `approve` and `signoff` accept only an OpenSSH signature (`ssh-keygen -Y sign`) by a person listed in a trust directory that the agent cannot change.
There is no CLI flag that changes the trust directory or turns the check off.

### Set up the trust directory (once, as root)

The default trust directory is `/etc/2dbt`.
`INF2DBT_TRUST_DIR` can name another directory, but the same ownership rules apply to it, so the variable alone gives the agent no way around the check.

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

1. `inf2dbt approve --proposal <path>` writes `<proposal>.approval.json` next to each proposal file and exits 1 with `SIGNATURE_REQUIRED`.
   The request holds the full plan and the `source_sha256`, `ir_sha256`, `plan_sha256` and `overrides_sha256` seals.
2. The reviewer reads the request and signs it with their own key:
   `ssh-keygen -Y sign -f ~/.ssh/id_ed25519 -n 2dbt-approval <proposal>.approval.json`.
   This writes `<proposal>.approval.json.sig`.
3. Running the same `approve` command again verifies the signature and records the approval.
   `convert` verifies it again before it writes any file.
4. `inf2dbt signoff --model <m> --wave <wave>` checks the gates, writes `signoffs/signoff-<hash>.json` next to the state database, and exits 1 with `SIGNATURE_REQUIRED`.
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
- An agent that can change the installed `inf2dbt` code or the trust directory can bypass every check.
  Install the skill and the trust directory so that the agent's user cannot write to them.

## Rebuilding the Wheelhouse (connected build host only)

After a code change, rebuild the wheels so the air-gapped install matches the source:

```bash
scripts/build_offline_wheelhouse.sh
```

It rewrites `vendor/wheels/*.whl`, `requirements.lock.txt`, `PYTHON_VERSION`, `vendor/wheels/SHA256SUMS`, `vendor/wheels/runtime/` (see [Build the Runtime Wheelhouse](#build-the-runtime-wheelhouse-connected-build-host)), `vendor/dbt_packages/SHA256SUMS`, `vendor/SBOM.cdx.json`, and `vendor/THIRD_PARTY_LICENSES.md`.
After you refresh a vendored dbt package, regenerate `vendor/dbt_packages/SHA256SUMS` and run `python3 scripts/gen_sbom.py`:

```bash
cd vendor/dbt_packages && find . -type f ! -name SHA256SUMS | sed 's|^\./||' | LC_ALL=C sort \
  | xargs -d '\n' sha256sum > SHA256SUMS
```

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
