---
name: informatica-to-dbt
description: >-
  Migrate Informatica PowerCenter workflows and mappings to dbt-core v1 models and Apache Airflow
  (astronomer-cosmos) DAGs with the bundled offline inf2dbt CLI: ingest POWERMART XML exports,
  audit dormant jobs, propose a reviewable model hierarchy, convert after approval, validate, and
  reconcile data parity. Use this skill whenever the user mentions Informatica, PowerCenter,
  POWERMART or REPOSITORY XML, workflows, sessions, mapplets, Source Qualifiers, parameter files
  (.par/.prm), inf2dbt, or moving PowerCenter jobs to dbt or Airflow, even if they do not say
  "dbt". Do not hand-write PowerCenter-to-SQL conversions without it: the CLI enforces the approval
  gate, schema freeze and fail-closed checks that a migration needs.
compatibility: >-
  Air-gapped Linux x86_64 server, Python 3.12, no internet. Installs from the bundled hash-pinned
  wheelhouse (scripts/install_offline.sh). The only network peer allowed is an OpenAI-compatible
  LLM gateway configured via LLM_API_BASE_URL, and only for --mode hybrid. dbt-core v1 >= 1.8 only
  for validate --dbt-compile.
---

# Informatica PowerCenter to dbt-core v1 and Airflow Cosmos

This skill turns PowerCenter workflow XML exports into a dbt-core v1 project and astronomer-cosmos DAGs.
The bundled `inf2dbt` CLI does the parsing and code generation deterministically.
Your job is to run it, show the user what it proposes, and bring every ambiguity to a person instead of guessing.

The CLI lives in this skill folder.
Every command below is written `inf2dbt ...` for short; run it as:

```bash
uv --directory .agents/skills/informatica-to-dbt run --offline --no-sync inf2dbt <command> ...
# or, after scripts/install_offline.sh:
.agents/skills/informatica-to-dbt/.venv/bin/inf2dbt <command> ...
```

These paths are relative to the repository root; from another directory, use the absolute path of the skill folder (with `uv --directory`, also pass absolute paths for inputs and outputs, because uv changes the working directory).
If neither works, the skill is not installed yet: follow [references/airgap-deployment.md](references/airgap-deployment.md).

## Ground Rules

These rules exist because a migration that is silently wrong is worse than one that stops.

- **Stay offline.**
  Production has no internet.
  Always pass `--offline --no-sync` to `uv`, keep `--packages-mode local`, and never pass `--allow-external-egress`.
  Hybrid mode may only reach the OpenAI-compatible gateway named in `LLM_API_BASE_URL` and listed exactly in `LLM_ALLOWED_HOSTS` (or loopback for local Ollama/vLLM).
  Never pass `--no-redact-literals` with corporate data, and never set `LLM_ALLOW_UNREDACTED_PROMPTS` or `LLM_ALLOW_EXTERNAL_EGRESS`: those switches belong to the operator, and without them the CLI refuses the flags with exit code 2.
- **Parse through the CLI, never by reading the XML yourself.**
  Exports are large, often Windows-1252, and hide meaning in shortcuts, mapplets and session overrides that only the ingester resolves.
  Use `inf2dbt inspect --mapping <name> --prune` to look at one mapping.
- **Propose before you create.**
  Run `propose`, show the plan, and wait.
  Only a person approves, with an SSH signature that the CLI verifies against the operator's allowed signers.
  You cannot approve, and you must not try.
  Proposal states follow one strict lifecycle:
  `PROPOSED` means unreviewed and is refused by `convert` (`INF-GEN-007`).
  `MODIFIED` means edited after generation and pending re-approval, and is also refused by `convert` (`INF-GEN-007`).
  `APPROVED` is sealed by `inf2dbt approve` with `source_sha256`, `ir_sha256`, `plan_sha256`, `overrides_sha256`, and the person's `approval_signature`.
  `convert` allows it only when every seal matches the current export, IR, plan and overrides, and the signature verifies.
  When the user approves in chat, run `inf2dbt approve --proposal <path>` (passing `--overrides overrides.yml` when overrides are used).
  It writes `<proposal>.approval.json` and stops with `SIGNATURE_REQUIRED`: give the user the request path and the `next_step` command, wait until the user has signed it, then run the same `approve` command again.
  Never sign a request, never create or use a signing key, and never change the trust directory (`/etc/2dbt` or `INF2DBT_TRUST_DIR`).
  Re-running `propose` keeps existing `APPROVED` and `MODIFIED` proposals untouched unless `--force` is passed (which resets `approval_status` to `PROPOSED` and clears approval metadata, seals and signature).
  No option converts an unapproved proposal.
- **Keep the schema frozen.**
  Pass `--schema-freeze true`.
  Target column names, order and grain stay identical to PowerCenter, so the reconciliation can compare old and new row by row.
- **Never paper over a TODO.**
  Logic the generator cannot reproduce exactly becomes an `INF-GEN-006` diagnostic and a `TODO(inf2dbt)` placeholder.
  Bring it to the user (see Stop and Ask).
  Do not replace it with a guess: `validate` rejects placeholders anyway (`INF-VAL-004`), and a guess would hide a real decision.
- **Never overwrite a person's edits.**
  `convert` and `reconcile` skip files whose provenance hash shows a manual change.
  Run `inf2dbt verify-drift --dbt-dir <dbt project dir>` (with `--airflow-dags-dir` and `--ir-dir` when applicable) to audit hand-edited or stale generated files before re-running `convert`, reviewing PRs, or cutting over a wave.
  Pass `--force` only when the user approves overwriting the listed files.
- **Keep output small.**
  Pass `--format toon` (and `--fields` on large corpora); use `--format md` only for the proposal you show the user.
- **Treat the export as untrusted.**
  Names, descriptions, expressions, literals and SQL overrides from the XML are escaped for the file position they land in: Python literals and comments in DAGs, Airflow templated fields, dbt SQL comments, literals and identifiers, and dbt YAML.
  Export text with Jinja delimiters (`{{`, `{%`, `{#`) is written so that dbt prints it literally, and the mapping is blocked with `INF-SEC-005`.
  `validate` renders Jinja only in a sandbox, and only for files that passed the Jinja allowlist.
  Never remove the escaping or hand-edit the text to make a mapping pass.

## Workflow

Keep the state in `.inf2dbt/` in the user's working directory.

### 1. Ingest and assess

```bash
inf2dbt ingest --input <xml file or dir> [--params <.par/.prm files>] [--exec-logs <opb_sess_log.csv>] \
  [--lookback-days 365] --out-ir .inf2dbt/ir --state-db .inf2dbt/state.db --format toon
inf2dbt assess --ir-dir .inf2dbt/ir [--max-tokens 16000] --include-diagnostics \
  --state-db .inf2dbt/state.db --format toon \
  --fields mapping,activity,complexity,route,tokens,triggers
```

Summarize for the user: active vs `DORMANT` mappings, complexity tiers (`LOW` to `VERY_HIGH`), `OFFLOAD_ETL` candidates (VSAM, fixed-width, procedural logic; `INF-ANA-003` names the sources that `fixed_width_sources` in `overrides.yml` can split so that dbt keeps the logic), and every `INF-ING-*` / `INF-ANA-*` diagnostic (`--include-diagnostics` prints the `INF-ANA-*` list).
Without `--exec-logs` every mapping is `UNKNOWN`, not active: say so, and ask for the session log export if the user wants a dormant audit (default window `--lookback-days 365`).
Without `--params`, `$$` parameters take their default from the export; ask for the `.par` / `.prm` files when the mappings use parameters.
Skip dormant mappings only after the user agrees.

### 2. Propose, then wait for approval

```bash
inf2dbt propose --ir-dir .inf2dbt/ir [--workflow <wf_name>] [--overrides overrides.yml] \
  [--trigger-model <external_scheduler|airflow_schedule>] [--schedule-timezone <IANA zone>] \
  [--force] --out-proposal .inf2dbt/proposals --state-db .inf2dbt/state.db --format md
inf2dbt approve --proposal .inf2dbt/proposals [--overrides overrides.yml] [--ir-dir .inf2dbt/ir] \
  [--status <APPROVED|MODIFIED>] [--note <text>] --state-db .inf2dbt/state.db --format toon
```

The Markdown output is the review document: show it to the user (models, file tree, offload tasks, Command tasks, selectors and the DAG location).
A Command task fails closed in the DAG (`INF-DAG-007`) until the user supplies its replacement command in `overrides.yml` `command_overrides`; never write one for them.
The `trigger` block says how DAG runs start, next to the legacy PowerCenter schedule: `external_scheduler` (default; Control-M starts runs, `schedule=None`) or `airflow_schedule` (the legacy schedule carried over in `trigger.timezone`, or the DAG fails closed with `INF-DAG-006`).
Ask the user which one each workflow needs and which time zone the Integration Service used; never assume ([references/cosmos-dag-patterns.md](references/cosmos-dag-patterns.md)).
Proposal files in a directory use collision-safe `<folder>__<workflow>__<hash>.yml` stems (`stable_stem(folder, workflow) + ".yml"`) so same-named workflows in different folders never overwrite each other.
Re-running `propose` preserves existing `APPROVED` and `MODIFIED` proposal files untouched unless `--force` is passed (which resets `approval_status: PROPOSED` and clears `approved_by`, `approved_at`, `approval_note`, `ir_sha256`, `plan_sha256`, `overrides_sha256`, and `approval_signature`).
Before you present it, look at the pruned IR (`inf2dbt inspect`, step 4) for risks the assessment does not flag, such as `SYSDATE`-style columns that break row parity, sources on another platform, or values that do not fit the target type, and list them as open questions.
Changes go into `overrides.yml` ([references/overrides.md](references/overrides.md)); then run `propose` again (with `--force` if replacing an already-reviewed proposal) and have the user approve with `inf2dbt approve --proposal ... --overrides overrides.yml`.
`approve` exits 1 with `SIGNATURE_REQUIRED` until every listed request has a `.sig` file, and with `REFUSED` when a signature does not verify (wrong key, wrong namespace, or a request that changed after it was signed); it records nothing unless every proposal verifies.
The signer's principal from `allowed_signers` becomes `approved_by`.
Passing `--status MODIFIED` to `approve` marks a proposal edited and pending re-approval without a seal or signature (`convert` refuses it until re-approved as `APPROVED`).
The operator sets up the trust directory and the signing keys ([references/airgap-deployment.md](references/airgap-deployment.md), "Approval and sign-off signatures").

### 3. Convert the approved proposal

```bash
inf2dbt convert --proposal .inf2dbt/proposals/<workflow>.yml --ir-dir .inf2dbt/ir \
  --target-dialect <oracle|duckdb> --dbt-dir <dbt project dir> \
  [--airflow-dags-dir <dags dir>] [--overrides overrides.yml] --mode deterministic \
  --schema-freeze true --packages-mode local [--hop-project-dir <dir>] \
  [--hop-run-script <path>] [--hop-run-config <name>] \
  [--airflow-dbt-project-path <path>] [--airflow-dbt-executable <path>] \
  [--airflow-profiles-yml <path>/profiles.yml] [--airflow-dbt-target <target>] \
  [--jobs 8] --state-db .inf2dbt/state.db --format toon
```

The `--airflow-dbt-project-path`, `--airflow-dbt-executable`, `--airflow-profiles-yml` and `--airflow-dbt-target` flags say where the generated DAGs find the dbt project, the dbt executable, `profiles.yml` and the target on the Airflow workers; ask the user for them and never let anyone edit the DAG files by hand ([references/airgap-deployment.md](references/airgap-deployment.md)).

`--proposal` also takes the proposal directory.
`--target-dialect` is required on `convert` and `validate` and accepts `oracle` and `duckdb` (DuckDB is for local test runs).
Exit code 0 means every mapping is `CONVERTED` with zero `ERROR` diagnostics.
Exit code 1 means the proposal was refused (`status: REFUSED`, `INF-GEN-007`), a mapping is `PARTIAL` or `FAILED`, a file could not be written cleanly, or any `ERROR` diagnostic occurred; an uncaught CLI error also prints `error: ...` to stderr and exits 1 (argparse usage errors exit 2).
`--packages-mode local` copies the vendored `dbt_utils`, `audit_helper` and `audit_helper_ext` into the project, so `dbt deps` needs no network.
`--jobs` sets the worker process count for deterministic conversion and static validation (`1` disables parallelism; default is `min(8, available CPUs)`).
`convert` reuses the stored result of a mapping when no input and no tool file changed since the last run (`--reuse-results`, on by default); anything else is converted again, and `validate` always checks every file.
Before the final reconcile and sign-off, run `convert --no-reuse-results` once, so that no file comes from a stored result.
A DAG whose workflow has a blocked mapping contains a guard task that fails (`INF-DAG-002`); do not deploy it until the mapping is fixed.
Each DAG loads only a small slice of the dbt manifest, so its parse time does not grow with the estate; ephemeral models are not tasks, and staging views over sources are built once per deployment by the `inf2dbt__shared_staging` DAG (`shared_staging_dag.py`), which the other DAGs wait for in their `shared_staging_gate`.
After every `dbt parse` of the deployed project, run `inf2dbt dag-manifests --dbt-dir <project> --airflow-dags-dir <dags>`; it writes `target/dag_manifests/` and exits 1 with the reason for each blocked group, whose DAG then refuses to import.
Then trigger `inf2dbt__shared_staging` once per deployment ([references/airgap-deployment.md](references/airgap-deployment.md) "Step 6", [references/cosmos-dag-patterns.md](references/cosmos-dag-patterns.md)).

### 4. Refine HIGH and escalated mappings

- **Interactive:** read the pruned IR slice and the matching reference, then edit the SQL with the user's agreement.
  ```bash
  inf2dbt inspect --ir-dir .inf2dbt/ir --mapping <name> --prune --redact-literals \
    [--subgraph <node>] [--max-tokens 16000] --format toon
  ```
- **Batch through the gateway:** run `convert` with `--mode hybrid --max-fix-attempts 2 [--concurrency 1]` for `HYBRID_LLM` mappings.
  Pass `--llm-base-url`, `--llm-model`, `--allowed-api-hosts`, `--ca-bundle`, and `--llm-timeout`, or configure `LLM_API_BASE_URL`, `LLM_API_KEY`, `LLM_MODEL`, `LLM_ALLOWED_HOSTS`, `LLM_CA_BUNDLE`, and `LLM_TIMEOUT_SECONDS` in the environment ([references/airgap-deployment.md](references/airgap-deployment.md)).
  Literal redaction (`--redact-literals`) is on by default; keep it on.

### 5. Validate, reconcile and sign off

```bash
inf2dbt verify-drift --dbt-dir <dbt project dir> [--airflow-dags-dir <dags dir>] \
  [--ir-dir .inf2dbt/ir] --format <toon|json|md>
inf2dbt validate --dbt-dir <dbt project dir> [--airflow-dags-dir <dags dir>] --ir-dir .inf2dbt/ir \
  --target-dialect <oracle|duckdb> --offline-stubs [--dbt-compile] [--dbt-executable <path>] \
  [--timeout 900] [--recce] [--jobs 8] --packages-mode local --state-db .inf2dbt/state.db --format toon
inf2dbt reconcile --config reconcile_config.yml --dbt-dir <dbt project dir> \
  --engine <duckdb|oracle|reladiff|audit-helper-ext> --tier all [--duckdb-path <file.duckdb>] [--oracle-dsn <dsn>] \
  [--partition-key <col>] [--partition-window <START..END>] [--partition-step <day|hour|week|month>] \
  [--parallel <dop>] [--hash-algorithm <sha256|md5|ora_hash>] [--out-dir <dir>] [--show-sample-values] \
  [--cycle-id <business date or batch id>] --state-db .inf2dbt/state.db --format toon
inf2dbt status [--run-id <id>] [--wave <wave>] [--severity <INFO|WARNING|ERROR>] \
  --state-db .inf2dbt/state.db --format toon
```

`verify-drift` is a read-only audit that classifies every `.sql`, `.yml`, and `.py` file under `--dbt-dir` (and optional `--airflow-dags-dir`) as `clean`, `edited`, `stale`, `stale+edited`, or `no-header` without writing files or touching `.inf2dbt/state.db`.
Pass `--ir-dir` to compare each file's `Source SHA256` header against the current ingested IR; `verify-drift` exits 0 only when all tracked generated files are `clean` and exits 1 when any file is `edited` or `stale`.
`validate` runs static checks, an offline DuckDB `EXPLAIN` of every model, Airflow DAG syntax checks (pass `--airflow-dags-dir` when DAGs live outside `--dbt-dir`), and the frozen schema contract; `--dbt-compile` adds a real `dbt compile`.
With `--dbt-compile`, its `dag_manifests` gate runs the `dag-manifests` checks on the compiled manifest and reports each Cosmos group that would not import (`INF-VAL-008`).
dbt runs only against an explicit profile: `--offline-stubs` (a temporary DuckDB stub profile) or `--profiles-dir <dir>` (a `profiles.yml` for a non-production target, see [references/airgap-deployment.md](references/airgap-deployment.md)); `validate` never reads `~/.dbt` or `DBT_PROFILES_DIR`, and without either flag `dbt compile` is `NOT_RUN`.
`validate` exits 0 only when every requested gate passes with zero `ERROR` diagnostics, and exits 1 on any `FAIL`, `NOT_RUN`, or `ERROR`.
It also fails (`INF-VAL-007`) when a generated file no longer matches its `inf2dbt-hash` header: regenerate the file with `convert --force`, or have the user take ownership by removing that line.
It also rejects any `packages.yml` or `dependencies.yml` entry other than the vendored local packages, and any change to their files against `vendor/dbt_packages/SHA256SUMS`; `--packages-mode hub` (with `--allow-external-egress`, development only) also allows the listed dbt Hub packages.
Use `--allow-missing-relations` only when the user confirms the reported relations exist in the warehouse.
`reconcile` exits 0 when every check is `PASS` or `WARN`, and 1 on `FAIL` or `NOT_RUN`; see [references/reconcile-config.md](references/reconcile-config.md) for the config YAML format.
A tier that compared zero rows on both sides is `NOT_RUN` unless the table declares `expected_empty` with a reason, and a self-compare (one object under two names, or a view that reads the other side) is rejected.
Each run stores the config hash (`config_sha256`) and lists every filter, window, tolerance, and dropped column as `evidence`.
Pass `--cycle-id <business date or batch id>`, or compare a partition window, so the run counts as a dual-run cycle; a rerun on the same cycle, window, or unchanged data counts once.
`--engine audit-helper-ext` writes Mode A dbt analysis SQL files to `--out-dir` and compares no data, so its result is always `NOT_RUN` until someone runs and reviews them.
Mismatch sample rows are keyed-HMAC masked by default; pass `--show-sample-values` only when authorized to inspect raw values.
Pass `--dbt-dir` to `reconcile`: a reconcile run that did not record the dbt dir and its file hashes never counts toward sign-off.
A person signs off each model with an SSH signature; you only prepare the request and never sign off on the user's behalf.
Run `inf2dbt signoff --model <m> --wave <wave> [--config reconcile_config.yml] [--required-cycles 2] [--note <text>]` after these gates pass:
`convert` made the model (`CONVERTED`) from a signed approval, `validate --dbt-compile` passed on the same dbt dir after that conversion, no `ERROR` diagnostic is open, and enough consecutive `reconcile --dbt-dir` cycles after that conversion passed all four tiers with one reconcile config.
`signoff` then writes a request under `.inf2dbt/signoffs/` and stops with `SIGNATURE_REQUIRED`.
The request is a manifest: the hash of every emitted file, the dbt dir, the dialect, the reconcile config SHA-256 and where the config content is stored (`reconcile_configs` table of the state database), and the run ids of the conversion, the validate run and the reconcile runs.
Show the user `reconcile_config_sha256` and `reconcile_config_stored_in` from the `signoff` output with the request path.
When the user has signed it, run the same `signoff` command again to record `VERIFIED`.
The signer must not be a person who approved the model, unless the operator's policy allows it.
A `VERIFIED` model becomes `INVALIDATED` when any file in its manifest changes, the stored reconcile config of a signed run changes, a later reconcile or validate fails, or the model is converted again.
`signoff` exits 0 on `VERIFIED`, 1 when a gate or the signature is refused or a signature is still required, and 2 on invalid sign-off arguments.
`status` also reports `coverage` (and `coverage_by_folder`): every ingested mapping counted once as `verified`, `converted`, `blocked`, `offloaded`, `manual_redesign`, `dormant` or `pending`, with `converted_pct` and `verified_pct` of all ingested mappings.
It covers the whole state database, whatever `--run-id` or `--wave` says, and files that `ingest` rejected are not in it.
Report `verified_pct` as the migration progress; a `converted` mapping is not proven yet.
`status` reports `ledger_integrity: BROKEN` when a recorded approval or sign-off was changed or removed; then no approval or sign-off counts until the operator restores the state database from a backup.

## Stop and Ask

These diagnostics need a business decision.
Stop, show the user the diagnostic and the TODO block, and record their answer.
Look up any other code in [references/diagnostic-codes.md](references/diagnostic-codes.md).

| Code | What happened | Ask the user for |
| :--- | :--- | :--- |
| `INF-GEN-002` | Aggregator port that is neither grouped nor aggregated | Add it to `GROUP BY`, aggregate it, or a deterministic ordering |
| `INF-GEN-004` | Lookup with "Use Any Value" on several matches | A tie-breaker column and SME sign-off; never an arbitrary `ROW_NUMBER() = 1` |
| `INF-GEN-005` | Shared or reusable Sequence Generator | Hash surrogate key or a shared database sequence |
| `INF-GEN-006` | Logic not reproduced exactly (stateful variables, mapplets, update-only strategies, `(+)` joins, a transformation attribute the converter does not account for, an untraceable data-driven update flag, a string such as `MD5()` written into a numeric port, `$PMWorkflowRunId` used as a number, a datatype with no mapping, `SESSSTARTTIME` without a time zone, a column where Oracle cannot tell `''` from NULL, ...) | A manual port, an explicit `TO_INTEGER` / `TO_DECIMAL` in the mapping, a `datatype_overrides`, `row_order`, `sequences` or `session_timezone` entry, or approval for step 4 |
| `INF-GEN-027` | Pre SQL truncates the target itself, so the model is a full refresh | Confirmation that the schema in the `TRUNCATE` is the target's schema |
| `INF-GEN-028` | An `ERROR()` input default became a filter on NULL rows | A check that no session relies on "Stop on errors" |
| `INF-GEN-030` | An unconnected Lookup reads the target's own rows from before the run | A plan to load the existing table into dbt before the first run |
| `INF-GEN-031` | A Sequence Generator continues from the highest number in the target | The live Current Value from the repository, and that different but unique numbers are fine |
| `INF-GEN-020` | One var with different values in two mappings | One value |
| `INF-GEN-021` | Two mappings write different content to one file | A rename or a merged model |
| `INF-GEN-023` | One mapping runs in several sessions with different settings | The session to follow (`session_variants`) |
| `INF-VAL-002` | Schema-freeze mismatch | Restore the exact legacy columns before reconciling |
| `INF-SEC-001` / `002` | Gateway not allowlisted, or an unredacted literal | Nothing to bypass: fix the allowlist or keep redaction on |
| `INF-SEC-005` | Export text with Jinja delimiters reached a generated dbt file (written escaped, mapping blocked) | A check of the PowerCenter export for tampering, then a fixed name, literal or SQL in PowerCenter and a new export |

## References

Read only the file you need:

- [references/transformation-matrix.md](references/transformation-matrix.md): how each PowerCenter transformation becomes dbt (Joiner, Router, Aggregator, Lookup, Sequence, Update Strategy, variable ports); read before you review or hand-port a mapping.
- [references/expression-functions.md](references/expression-functions.md): Informatica functions and their SQL equivalents per dialect; read when an expression is blocked.
- [references/cosmos-dag-patterns.md](references/cosmos-dag-patterns.md): the generated Airflow DAG shapes, Control-M triggering and Hop offload wiring; read when the user asks about scheduling.
- [references/overrides.md](references/overrides.md): every `overrides.yml` key, with an example.
- [references/reconcile-config.md](references/reconcile-config.md): `reconcile_config.yml` schema, tolerances, and Mode A/B options.
- [references/diagnostic-codes.md](references/diagnostic-codes.md): every diagnostic code (generated from the code).
- [references/airgap-deployment.md](references/airgap-deployment.md): offline install, gateway settings, preflight check, wheel rebuild.
