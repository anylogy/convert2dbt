---
name: odi-to-dbt
description: >-
  Migrate Oracle Data Integrator (ODI) 12c mappings and packages to dbt-core v1 models, snapshots,
  data tests and Apache Airflow (astronomer-cosmos) DAGs with the bundled offline odi2dbt CLI:
  ingest SmartExport XML, audit dormant jobs, propose a reviewable model hierarchy, convert after
  approval, validate, and reconcile data parity. Use this skill whenever the user mentions ODI,
  Oracle Data Integrator, SmartExport or SunopsisExport XML, SnpMapping or SnpPackage, Knowledge
  Modules (IKM, LKM, CKM, JKM), odi2dbt, or moving Oracle ELT jobs to dbt or Airflow, even if they
  do not say "dbt". Do not hand-write ODI-to-SQL conversions without it: the CLI enforces the
  approval gate, schema freeze and fail-closed checks that a migration needs.
compatibility: >-
  Air-gapped Linux x86_64 server, Python 3.12, no internet. Installs from the bundled hash-pinned
  wheelhouse (scripts/install_offline.sh). The only network peer allowed is an OpenAI-compatible
  LLM gateway configured via LLM_API_BASE_URL, and only for --mode hybrid. dbt-core v1 >= 1.8 is
  needed for validate.
---

# ODI 12c to dbt-core v1 and Airflow Cosmos

This skill turns ODI 12c SmartExport XML into a dbt-core v1 project (models, SCD2 snapshots, data tests) and astronomer-cosmos DAGs.
The bundled `odi2dbt` CLI does the parsing and code generation deterministically.
Your job is to run it, show the user what it proposes, and bring every ambiguity to a person instead of guessing.

The CLI lives in this skill folder.
Every command below is written `odi2dbt ...` for short; run it as:

```bash
uv --directory .agents/skills/odi-to-dbt run --offline --no-sync odi2dbt <command> ...
# or, after scripts/install_offline.sh:
.agents/skills/odi-to-dbt/.venv/bin/odi2dbt <command> ...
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
  Exports are large, use legacy encodings, and hide meaning in `SnpMapRef` cross-references that only the ingester resolves.
  Use `odi2dbt inspect --mapping <name>` to look at one mapping.
- **Propose before you create.**
  Run `propose`, show the plan, and wait.
  Only a person approves, with an SSH signature that the CLI verifies against the operator's allowed signers.
  You cannot approve, and you must not try.
  When they approve in chat, run `odi2dbt approve` (with `--overrides` if overrides are used); it stops with `SIGNATURE_REQUIRED` until the user has signed the request it wrote.
  Never sign a request, never create or use a signing key, and never change the trust directory (`/etc/2dbt` or `ODI2DBT_TRUST_DIR`).
  Proposal statuses follow one strict contract:
  - `PROPOSED`: unreviewed (refused by `convert`).
  - `MODIFIED`: edited after generation, pending re-approval (refused by `convert`; protected by `propose` unless `--force`).
  - `APPROVED`: sealed by `odi2dbt approve` with `source_sha256`, `ir_sha256`, `plan_sha256`, `overrides_sha256`, and the person's `approval_signature` (allowed by `convert` ONLY when every seal matches and the signature verifies).
  No option converts an unapproved proposal.
- **Keep the schema frozen.**
  Pass `--schema-freeze true` to `convert` (it is the default elsewhere; only canonical `true`/`false`/`1`/`0`/`yes`/`no`/`y`/`n` values are accepted, and typos fail closed).
  Target column names, order and grain stay identical to ODI, so the reconciliation can compare old and new row by row.
- **Never paper over a TODO.**
  Logic the generator cannot reproduce exactly becomes an ERROR diagnostic and a `null /* TODO(odi2dbt): CODE ... */` placeholder.
  Bring it to the user (see Stop and Ask).
  Do not replace it with a guess: `validate` rejects placeholders anyway, and a guess would hide a real decision.
- **Keep output small.**
  Pass `--format toon` (and `--fields` on large corpora) so payloads stay compact; use `--format md` only for the proposal you show the user.
- **Treat the export as untrusted.**
  Names, descriptions, expressions and literals from the XML are escaped for the file position they land in: Python literals and comments in DAGs, Airflow templated fields, dbt SQL comments, literals and identifiers, and dbt YAML.
  Export text with Jinja delimiters (`{{`, `{%`, `{#`) is written so that dbt prints it literally, and the mapping is blocked with `ODI-SEC-008`.
  `validate` renders Jinja only in a sandbox, and only for files that passed the Jinja allowlist.
  Never remove the escaping or hand-edit the text to make a mapping pass.
- **Let the CLI split packages.**
  A package may run several mappings: `ingest` splits it, and the generated package DAG keeps the step order.
  Never split or edit the XML yourself.
  When `ingest` rejects a package (`ODI-ING-005`, `ODI-ING-016`), it leaves out the mappings of that package and keeps the rest of the export: show the user the reason and stop work on that package.

## Workflow

Keep the state in `.odi2dbt/` in the user's working directory.

### 1. Ingest

```bash
odi2dbt ingest --input <xml file or dir> [--vars <vars.yml|.par>] [--exec-logs <snp_session.csv>] \
  [--lookback-days 365] [--log-timezone <IANA_tz>] [--max-xml-mb 512] [--overrides overrides.yml] \
  --out-ir .odi2dbt/ir --state-db .odi2dbt/state.db --format toon
```

Report `files_rejected` and every ERROR diagnostic.
A rejected file does not stop the others, but `ingest` exits 2 whenever `--input` is missing/empty, any file is rejected, or any ERROR diagnostic occurs (0 when clean).
An ERROR during ingest means a broken or ambiguous export: ask for a clean SmartExport rather than working around it.
Values for unbound `#PROJECT.VAR` / `#GLOBAL.VAR` (`ODI-ING-002`) come from `--vars` or `var_defaults` in `overrides.yml` (re-run `ingest --overrides overrides.yml` after updating `var_defaults`).

### 2. Assess

```bash
odi2dbt assess --ir-dir .odi2dbt/ir --state-db .odi2dbt/state.db --format toon
```

Summarize for the user: active vs `DORMANT` mappings, complexity tiers, and routes (`DETERMINISTIC`, `HYBRID_LLM`, `OFFLOAD_ETL`, `SKIP_DORMANT`).
Without `--exec-logs` every mapping is `UNKNOWN`, not active: say so, and ask for the `SNP_SESSION` export if the user wants a dormant audit.
Skip dormant mappings only after the user agrees.
`ODI-ASM-013` means that a mapping reads a table which an earlier step of its package loads.
Its dbt models read that table as a source, in the schema that ODI loads: tell the user, who must make dbt build the earlier models in that schema or point the source at the dbt schema.

### 3. Propose, then wait for approval

```bash
odi2dbt propose --ir-dir .odi2dbt/ir [--mapping <name> | --package <name>] \
  --target-dialect <oracle|duckdb> \
  --schema-freeze true [--overrides overrides.yml] [--force] \
  --out-proposal .odi2dbt/proposals --state-db .odi2dbt/state.db --format md
```

`--target-dialect` is required explicitly on `propose`, `convert`, and `validate` (no silent default). It accepts `oracle` and `duckdb` (DuckDB is for local test runs).
Take the mapping or package name from the ingest or assess output; with neither flag, propose plans every mapping.
Each proposal is written to `.odi2dbt/proposals/<folder>__<package_or_mapping>__<hash>.yml` (using the package name when the package runs one mapping and the mapping name otherwise, with an 8-hex raw-input hash suffix to prevent name collisions).
A package with several mappings gets one proposal for each mapping, and each one lists the `Package Order`; show the user all of them, because the package DAG needs every mapping approved.
The Markdown output is the review document: show it to the user, including the keys, selectors and every review blocker.
A blocker means the planner could not tell the load strategy from the Knowledge Module options.
When the planner cannot derive it at all, the mart shows `materialization: unresolved` and the Markdown lists it under `Open Decisions`; there is no default.
Offer the choices (`table`, `incremental` with a merge key, `incremental:append`, `snapshot`); `odi2dbt inspect --mapping <name> [--max-input-tokens 12000]` shows the target's update key and primary key, which are the usual merge-key candidates.
The user decides in `overrides.yml` ([references/overrides.md](references/overrides.md)), and you run `propose` again, or the user accepts the blocker by deleting it from `review_blockers` (mark the edited file `MODIFIED` or re-approve it with `odi2dbt approve`).
Deleting the blocker of an `unresolved` materialization does not decide it: `convert` blocks that model with `ODI-GEN-011` until `materialization_overrides` sets it (or the user sets `materialization` in the proposal and re-approves it as `MODIFIED`).
`propose` keeps existing `APPROVED` and `MODIFIED` proposals untouched unless you pass `--force` (which resets `status` to `PROPOSED` and clears approval metadata, seals and signature) and exits 1 when a reviewed proposal differs from the new plan or overrides; ask before passing `--force`.

Once the user explicitly approves, run `odi2dbt approve`:

```bash
odi2dbt approve --proposal .odi2dbt/proposals/<folder>__<package_or_mapping>__<hash>.yml \
  [--ir-dir .odi2dbt/ir] [--status <APPROVED|MODIFIED>] [--overrides overrides.yml] \
  [--note <text>] --state-db .odi2dbt/state.db --format toon
```

With `--status APPROVED` (the default), the first run writes `<proposal>.approval.json` next to each proposal and exits 1 with `SIGNATURE_REQUIRED`.
Give the user the request path and the `next_step` command, wait until the user has signed it, then run the same `approve` command again.
That run verifies `<request>.sig` against the operator's allowed signers and stamps `source_sha256`, `ir_sha256` (the mapping IR, its packages and the reusable mappings it calls), `plan_sha256`, `overrides_sha256` (empty overrides when `--overrides` is omitted), and `approval_signature` alongside `status: APPROVED`.
The signer's principal from `allowed_signers` becomes `approved_by`.
`approve` exits 1 with `REFUSED` when a signature does not verify (wrong key, wrong namespace, or a request that changed after it was signed), and records nothing unless every listed proposal verifies.
With `--status MODIFIED`, `approve` records `status: MODIFIED` without a seal or signature so `convert` refuses it until re-approved.
The operator sets up the trust directory and the signing keys ([references/airgap-deployment.md](references/airgap-deployment.md), "Approval and Sign-Off Signatures").

### 4. Convert the approved proposal

```bash
odi2dbt convert --proposal .odi2dbt/proposals/<folder>__<package_or_mapping>__<hash>.yml --ir-dir .odi2dbt/ir \
  --dbt-dir <dbt project dir> [--airflow-dags-dir <dags dir>] --target-dialect <dialect> \
  --mode deterministic --packages-mode local --schema-freeze true [--overrides overrides.yml] \
  [--airflow-dbt-project-path <path>] [--airflow-dbt-executable <path>] \
  [--airflow-profiles-yml <path>/profiles.yml] [--airflow-dbt-target <target>] \
  [--jobs 8] --state-db .odi2dbt/state.db --format toon
```

The `--airflow-dbt-project-path`, `--airflow-dbt-executable`, `--airflow-profiles-yml` and `--airflow-dbt-target` flags say where the generated DAGs find the dbt project, the dbt executable, `profiles.yml` and the target on the Airflow workers; ask the user for them and never let anyone edit the DAG files by hand ([references/airgap-deployment.md](references/airgap-deployment.md)).

Pass the proposal directory instead of one file to convert every approved proposal together.
`convert` verifies `status: APPROVED`, every seal hash (`source_sha256`, `ir_sha256`, `plan_sha256`, and `overrides_sha256`), and the person's signature; any `PROPOSED` or `MODIFIED` proposal, missing seal or signature, post-approval edit to the proposal YAML or to the IR JSON under `.odi2dbt/ir`, changed ODI export, or post-approval change to `overrides.yml` (including convert-time keys such as `lookup_tiebreakers`, `aggregate_overrides`, `var_defaults`, `refreshed_var_overrides`, or `cdc_watermark_overrides`) is refused with `ODI-GEN-010`, exit code 1, and zero files written.
`--jobs` sets the worker process count for deterministic conversion and static validation (`1` disables parallelism; default is `min(8, available CPUs)`).
`convert` reuses the stored result of a mapping when no input and no tool file changed since the last run (`--reuse-results`, on by default); anything else is converted again, and `validate` always checks every file.
Before the final reconcile and sign-off, run `convert --no-reuse-results` once, so that no file comes from a stored result.
Exit code 0 means every requested mapping is `CONVERTED` with zero `ERROR` diagnostics, zero rejected proposals, and zero skipped human-edited files.
Exit code 1 means `result: FAILED` (an `ERROR` diagnostic, an unapproved/modified proposal, seal mismatch, or `--target-dialect` mismatch refusal `ODI-GEN-010`, a `PARTIAL`/`FAILED` mapping, or a skipped hand-edited file); uncaught errors exit 1 and argparse usage errors exit 2.
For a package with several mappings, each mapping gets its own DAG, and `dag_package_<package>.py` starts those DAGs in step order.
`convert` writes the package DAG only when every mapping of the package has a DAG; until then it reports `ODI-DAG-004`, which names the missing mappings.
Tell the user that the external scheduler must start only the package DAG, and that the mapping DAGs must be unpaused.
Shared files (`sources.yml`, `models.yml`, vars, `selectors.yml`) are rebuilt from all approved proposals in the directory, so converting one mapping never drops another's entries.
Files a person edited after generation are skipped and reported; overwrite them with `--force` only when the user says so.
Run `odi2dbt verify-drift --dbt-dir <dbt project dir>` (with `--airflow-dags-dir` and `--ir-dir` when applicable) to audit hand-edited or stale generated files before re-running `convert`, reviewing PRs, or cutting over a wave.
Offload and package-step tasks in the generated DAG fail until a person implements them, so dbt never runs on stale data; tell the user which ones exist.
Each DAG follows the proposal's `trigger` block: `external_scheduler` (default; the enterprise scheduler starts runs, `schedule=None`) with `max_active_runs` from `trigger.max_active_runs`; `airflow_schedule` fails closed (`ODI-DAG-002`) because an ODI export carries no schedule.
Each DAG loads only a small slice of the dbt manifest, so its parse time does not grow with the estate; ephemeral models are not tasks, and staging views over sources are built once per deployment by the `odi2dbt__shared_staging` DAG (`shared_staging_dag.py`), which the other DAGs wait for in their `shared_staging_gate`.
After every `dbt parse` of the deployed project, run `odi2dbt dag-manifests --dbt-dir <project> --airflow-dags-dir <dags>`; it writes `target/dag_manifests/` and exits 1 with the reason for each blocked group, whose DAG then refuses to import.
Then trigger `odi2dbt__shared_staging` once per deployment ([references/airgap-deployment.md](references/airgap-deployment.md) "Step 7", [references/cosmos-dag-patterns.md](references/cosmos-dag-patterns.md)).

For `HYBRID_LLM` mappings or SQL-blocked drafts (`ODI-PRS-*`, `ODI-GEN-007`), use `--mode hybrid --max-fix-attempts 2`; pure `DETERMINISTIC` mappings with zero SQL blockers make zero gateway calls.
Pass `--llm-base-url`, `--llm-model`, `--allowed-api-hosts`, `--ca-bundle`, and `--llm-timeout`, or configure `LLM_API_BASE_URL`, `LLM_API_KEY`, `LLM_MODEL`, `LLM_ALLOWED_HOSTS`, `LLM_CA_BUNDLE`, and `LLM_TIMEOUT_SECONDS` in the environment ([references/airgap-deployment.md](references/airgap-deployment.md)).
Literal redaction (`--redact-literals`) is on by default; keep it on.
In an interactive session you can use `--mode agent-native` instead.
It writes the deterministic draft, and you refine each `TODO(odi2dbt)` block with `odi2dbt inspect`, after the user agrees with each change.
Every `ERROR` that blocks a mapping leaves at least one `TODO(odi2dbt)` marker in its models and the fail-closed guard (`odi_fail_closed_guard`) in its DAG; `validate` rejects both.
Never delete a marker of a structural blocker (`ODI-GEN-006`, `ODI-GEN-011`) by hand: the user decides it in `overrides.yml`, and you run `propose`, `approve` and `convert` again.
The DAG guard goes away only when `convert` reports no `ERROR` for the mapping.

### 5. Validate and reconcile

```bash
odi2dbt verify-drift --dbt-dir <dbt project dir> [--airflow-dags-dir <dags dir>] \
  [--ir-dir .odi2dbt/ir] --format <toon|json|md>
odi2dbt validate --dbt-dir <dbt project dir> [--airflow-dags-dir <dags dir>] --ir-dir .odi2dbt/ir \
  [--overrides overrides.yml] --target-dialect <dialect> --offline-stubs [--dbt-compile] [--dbt-executable <path>] \
  [--timeout 900] [--recce] [--jobs 8] --packages-mode local --state-db .odi2dbt/state.db --format toon
odi2dbt reconcile --config <reconcile.yml> --dbt-dir <dbt project dir> \
  [--engine <duckdb|oracle|audit-helper|reladiff>] \
  [--tier <schema|count|row|data|all>] [--oracle-dsn <dsn>] \
  [--partition-key <col>] [--partition-window <START..END>] [--partition-step <day|hour|week|month>] \
  [--parallel <dop>] [--hash-algorithm <sha256|md5|ora_hash>] [--show-sample-values] \
  [--cycle-id <business date or batch id>] --state-db .odi2dbt/state.db --format toon
odi2dbt status [--run-id <id>] [--wave <wave>] --state-db .odi2dbt/state.db --format toon
```

`verify-drift` is a read-only audit that classifies every `.sql`, `.yml`, and `.py` file under `--dbt-dir` (and optional `--airflow-dags-dir`) as `clean`, `edited`, `stale`, `stale+edited`, or `no-header` without writing files or touching `.odi2dbt/state.db`.
Pass `--ir-dir` to compare each file's `SHA256` provenance header against the current ingested IR; `verify-drift` exits 0 only when all tracked generated files are `clean` and exits 1 when any file is `edited` or `stale`.
`validate` renders every model, runs an offline DuckDB `EXPLAIN`, checks the frozen schema (pass `--overrides` when `model_name_overrides` was used), and runs `dbt parse` (`--dbt-compile` adds `dbt compile`).
It fails on every `TODO(odi2dbt)` marker (`ODI-VAL-004`), so a mapping that `convert` blocked never passes.
Its Airflow DAG gate parses every generated DAG and fails on a DAG with the fail-closed guard, or a DAG without it for a mapping that still has `TODO(odi2dbt)` markers (`ODI-VAL-003`, `ODI-VAL-008`); pass `--airflow-dags-dir` when `convert` wrote the DAGs outside `--dbt-dir`.
Its `dag_manifests` gate runs the `dag-manifests` checks on the manifest of its `dbt parse` and reports each Cosmos group that would not import (`ODI-VAL-010`).
dbt runs only against an explicit profile: `--offline-stubs` (a temporary DuckDB stub profile) or `--profiles-dir <dir>` (a `profiles.yml` for a non-production target, see [references/airgap-deployment.md](references/airgap-deployment.md)); `validate` never reads `~/.dbt` or `DBT_PROFILES_DIR`, and without either flag the dbt gates are `NOT_RUN`.
Every gate fails closed: `validate` exits 0 only when all gates are `PASS` (or `SKIPPED` when disabled) with zero `ERROR` diagnostics, and exits 1 on `FAIL` or `NOT_RUN`.
It also fails (`ODI-VAL-009`) when a generated file (in the dbt project or in `--airflow-dags-dir`) no longer matches its `Content-SHA256` header: regenerate the file with `convert --force`, or have the user take ownership by removing that line.
It also rejects any `packages.yml` or `dependencies.yml` entry other than the vendored local packages, and any change to their files against `vendor/dbt_packages/SHA256SUMS`; `--packages-mode hub` (with `--allow-external-egress`, development only) also allows the listed dbt Hub packages.
`reconcile` compares schema, counts, rows and data between the ODI and dbt outputs and exits 0 only when every tier is `PASS` (1 on any `FAIL` or `NOT_RUN`); see [references/reconcile-config.md](references/reconcile-config.md) for the config YAML format.
A tier that compared zero rows on both sides is `NOT_RUN` unless the table declares `expected_empty` with a reason, and a self-compare (one object under two names, or a view that reads the other side) is rejected.
Each run stores the config hash (`config_sha256`) and lists every filter, window, and tolerance as `evidence`.
Pass `--cycle-id <business date or batch id>`, or compare a partition window, so the run counts as a dual-run cycle; a rerun on the same cycle, window, or unchanged data counts once.
Mismatch samples are keyed-HMAC masked by default; pass `--show-sample-values` only when authorized to inspect raw values.
`status` exits 1 when any stored gate is `FAIL`/`NOT_RUN` or any `--wave` model is not `VERIFIED`.
Pass `--dbt-dir` to `reconcile`: a reconcile run that did not record the dbt dir and its file hashes never counts toward sign-off.
A person signs off each model with an SSH signature; you only prepare the request and never sign off on the user's behalf.
Run `odi2dbt signoff --model <m> [--wave <wave>] [--config <reconcile.yml>] [--required-cycles 2] [--note <text>]` after these gates pass:
`convert` made the model (`CONVERTED`) from a signed approval, `validate --dbt-compile` passed on the same dbt dir after that conversion, no `ERROR` diagnostic is open, and enough consecutive `reconcile --dbt-dir` cycles after that conversion passed all four tiers with one reconcile config.
`signoff` then writes a request under `.odi2dbt/signoffs/` and stops with `SIGNATURE_REQUIRED`.
The request is a manifest: the hash of every emitted file, the dbt dir, the dialect, the reconcile config SHA-256 and where the config content is stored (`reconcile_configs` table of the state database), and the run ids of the conversion, the validate run and the reconcile runs.
Show the user `reconcile_config_sha256` and `reconcile_config_stored_in` from the `signoff` output with the request path.
When the user has signed it, run the same `signoff` command again to record `VERIFIED`.
The signer must not be a person who approved the model, unless the operator's policy allows it.
A `VERIFIED` model becomes `INVALIDATED` when any file in its manifest changes, the stored reconcile config of a signed run changes, a later reconcile or validate fails, or the model is converted again.
`signoff` exits 0 on `VERIFIED`, 1 when a gate or the signature is refused or a signature is still required, and 2 on invalid arguments.
`status` also reports `coverage` (and `coverage_by_folder`): every ingested mapping counted once as `verified`, `converted`, `blocked`, `offloaded`, `manual_redesign`, `dormant` or `pending`, with `converted_pct` and `verified_pct` of all ingested mappings.
It covers the whole state database, whatever `--run-id` or `--wave` says, and files that `ingest` rejected are not in it.
Report `verified_pct` as the migration progress; a `converted` mapping is not proven yet.
`status` reports `ledger_integrity: BROKEN` when a recorded approval or sign-off was changed or removed; then no approval or sign-off counts until the operator restores the state database from a backup.

## Stop and Ask

These diagnostics need a business decision.
Stop, show the user the diagnostic and the TODO block, and record their answer where the table says.
Look up any other code in [references/diagnostic-codes.md](references/diagnostic-codes.md).

| Code | What happened | Ask the user for |
| :--- | :--- | :--- |
| `ODI-ING-005` / `006` | Package without a mapping step, with a mapping that is missing from the export or that another package runs too, or an incomplete Plain Export | A SmartExport that holds the package and its mappings, or a changed package in ODI |
| `ODI-ING-015` | Two exports hold different versions of the same object | Which export is the current one |
| `ODI-ING-016` | Package with a procedure, tool or scenario step, a loop, or several entry steps | How to run that package outside this skill, or a changed package in ODI |
| `ODI-ASM-013` | A mapping reads a table that an earlier step of its package loads | Whether dbt builds that table in the schema that ODI loads, or the source must point at the dbt schema |
| `ODI-GEN-002` | AGGREGATE attribute that is neither grouped nor aggregated | Its aggregate expression (`aggregate_overrides`) |
| `ODI-GEN-003` | SCD IKM; the snapshot history layout differs from ODI | The role of each column (`scd2_targets`) |
| `ODI-GEN-004` | LOOKUP that may match several rows | A tie-breaker `ORDER BY` (`lookup_tiebreakers`) |
| `ODI-GEN-005` | Oracle sequence surrogate key | Hash surrogate key or database sequence |
| `ODI-GEN-006` | Incremental merge without a key | The merge key (`unique_key_overrides`) |
| `ODI-GEN-007` | Logic not reproduced exactly (including text loaded into a numeric column off Oracle, the ODI session number used as a number, and a component property the converter does not account for) | A manual port, an explicit conversion in the mapping, or an override, never a guess |
| `ODI-GEN-008` | Two mappings write the same dbt file | A rename (`model_name_overrides`) or a merged model |
| `ODI-GEN-010` | Proposal is `PROPOSED`/`MODIFIED`, missing a seal or a verified signature, or `source_sha256`/`ir_sha256`/`plan_sha256`/`overrides_sha256`/`target_dialect` changed after approval | Re-propose if the export or plan changed, then run `odi2dbt approve` (with `--overrides` when used) after user review, and have the user sign the request |
| `ODI-GEN-011` | Ambiguous load strategy (`review_blockers`, or `materialization: unresolved`) | `materialization_overrides` or `flow_control_acknowledged` |
| `ODI-GEN-012` | One dbt var with different values in two mappings | One value (`var_defaults`) |
| `ODI-PRS-001` / `002` | Expression or Oracle function without an exact equivalent | A manual port, or approval to use hybrid mode |
| `ODI-SEC-008` | Export text with Jinja delimiters reached a generated dbt file (written escaped, mapping blocked) | A check of the ODI export for tampering, then a fixed name, expression or SQL in ODI and a new export |
| `ODI-SEC-*` | Egress blocked, unredacted literal, or unsafe path | Nothing to bypass: fix the gateway allowlist or the input |

## References

Read only the file you need:

- [references/odi-component-matrix.md](references/odi-component-matrix.md): how each ODI component and Knowledge Module becomes dbt; read before you review or hand-port a mapping.
- [references/odi-expression-functions.md](references/odi-expression-functions.md): ODI and Oracle expression lowering, variables and `odiRef`; read when an expression is blocked.
- [references/cosmos-dag-patterns.md](references/cosmos-dag-patterns.md): the generated Airflow DAG shapes and Control-M triggering; read when the user asks about scheduling.
- [references/overrides.md](references/overrides.md): every `overrides.yml` key, with an example.
- [references/reconcile-config.md](references/reconcile-config.md): `reconcile_config.yml` schema, tolerances, and engine options.
- [references/diagnostic-codes.md](references/diagnostic-codes.md): every diagnostic code (generated from the code).
- [references/airgap-deployment.md](references/airgap-deployment.md): offline install, gateway settings, preflight check, wheel rebuild.
