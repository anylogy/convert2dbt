"""Unified CLI for odi2dbt (Phases 1-2: ingest, assess, propose, convert, status)."""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import re
import sys
import time
import uuid
from collections.abc import Collection, Iterable, Iterator, Mapping, Sequence
from datetime import UTC, datetime
from importlib import import_module
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml

from odi2dbt.analyze.complexity import assess_corpus, assess_mapping
from odi2dbt.analyze.graph import build_component_graph
from odi2dbt.analyze.lookup_seeds import mapping_lookup_seeds
from odi2dbt.analyze.reusable import ReusableMappingIndex, count_reusable_callers
from odi2dbt.analyze.token_budget import LiteralRedactor, chunk_mapping_ir
from odi2dbt.convert.cosmos_emitter import (
    DEFAULT_DBT_EXECUTABLE_PATH,
    DEFAULT_DBT_PROJECT_PATH,
    DEFAULT_DBT_TARGET,
    DEFAULT_PROFILES_YML_PATH,
    SHARED_STAGING_DAG_FILE,
    build_cosmos_dag_file,
    build_shared_staging_dag_file,
    check_dbt_target,
    check_deployment_path,
    check_profiles_yml_path,
    cosmos_dag_diagnostics,
    dag_subpath_from_relpath,
    dbt_group_slice,
    mapping_dag_id,
)
from odi2dbt.convert.dbt_emitter import (
    EmitSummary,
    build_dbt_project_scaffold_files,
    emit_files,
    escaped_jinja_diagnostics,
    merge_with_existing_project_files,
    provenance_name,
    render_template,
)
from odi2dbt.convert.dbt_packages import install_vendored_packages
from odi2dbt.convert.egress_guard import EgressBlockedError, sanitize_diagnostic_text
from odi2dbt.convert.engine import ConversionResult, GeneratedFile
from odi2dbt.convert.package_dag import build_package_dag_file, package_dag_diagnostics
from odi2dbt.core import dag_manifests
from odi2dbt.core.approval import (
    ApprovalRefusedError,
    ApprovalRequest,
    VerifiedApproval,
    apply_signed_approval,
    approval_request_path,
    build_approval_request,
    compute_overrides_sha256,
    compute_plan_sha256,
    mark_proposal_modified,
    proposal_ir_binding,
    reset_proposal_approval,
    verify_signed_approval,
    write_yaml_atomic,
)
from odi2dbt.core.human_signature import (
    APPROVAL_NAMESPACE,
    SIGNOFF_NAMESPACE,
    SignatureError,
    TrustAnchor,
    load_trust_anchor,
    sign_command,
    verify_signature,
)
from odi2dbt.core.io_safety import (
    RunLogger,
    WorkspaceLockError,
    atomic_write_text,
    find_orphaned_files,
    workspace_lock,
)
from odi2dbt.core.naming import NameCollisionError, NameRegistry, ascii_fold
from odi2dbt.core.parallel import map_ordered, resolve_jobs
from odi2dbt.core.redaction import operator_gate_problem
from odi2dbt.core.strict_yaml import (
    DIALECT_ALIASES,
    TARGET_DIALECTS,
    DuplicateKeyError,
    ambiguous_bare_components,
    load_yaml_strict,
    normalize_dialect,
    parse_strict_bool,
    validate_override_usage,
)
from odi2dbt.ingest.normalizer import (
    has_errors,
    ingest_odi_corpus,
    plan_ir_paths,
    safe_ir_filename,
    write_corpus_manifest,
    write_ir_json,
)
from odi2dbt.models.config import OverridesConfig, ProjectConfig
from odi2dbt.models.diagnostics import ConversionDiagnostic, ErrorSeverity
from odi2dbt.models.ir import CorpusManifest, MappingIR, PackageIR, package_mapping_keys
from odi2dbt.models.proposal import HierarchyProposal
from odi2dbt.output.formatter import OutputFormat, format_output
from odi2dbt.propose.hierarchy_planner import (
    apply_scd2_targets,
    build_hierarchy_proposal,
    build_pkg_by_map,
    collect_known_override_targets,
    mapping_folder_key,
    mapping_package_key,
    package_dag_path,
    package_mapping_key,
    proposal_filename,
    write_proposal_yaml,
)
from odi2dbt.state.ledger import (
    LedgerIntegrityError,
    SignOffRefusedError,
    StateLedger,
    detect_dbt_version,
    hash_relative_files,
    prompt_pack_metadata,
)
from odi2dbt.validate.provenance_check import (
    DriftStatus,
    IrSourceIndex,
    audit_drift,
    check_provenance_hashes,
)

_LAZY_EXPORTS: dict[str, str] = {
    "HybridLlmEngine": "odi2dbt.convert.llm_engine",
    "find_dbt_executable": "odi2dbt.validate.dbt_validator",
    "validate_dbt_compile": "odi2dbt.validate.dbt_validator",
    "validate_dbt_project_static": "odi2dbt.validate.static_validator",
}


def __getattr__(name: str) -> Any:
    mod_name = _LAZY_EXPORTS.get(name)
    if mod_name is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(import_module(mod_name), name)
    globals()[name] = value
    return value


def _lazy(name: str) -> Any:
    return globals()[name] if name in globals() else __getattr__(name)

_ascii_fold = ascii_fold
_safe_filename = safe_ir_filename
DEFAULT_LOCK_TIMEOUT_SECONDS = 30.0


def _parse_fields(raw: str | None) -> list[str] | None:
    if not raw:
        return None
    parts = [p.strip() for p in raw.split(",") if p.strip()]
    return parts or None


def _strict_bool_type(flag: str):
    def _parse(raw: str) -> bool:
        try:
            return parse_strict_bool(raw, flag=flag)
        except ValueError as exc:
            raise argparse.ArgumentTypeError(str(exc)) from exc

    return _parse


def _coerce_bool_flag(val: bool | str, *, flag: str) -> bool:
    if isinstance(val, bool):
        return val
    return parse_strict_bool(val, flag=flag)


def _dialect_arg(raw: str) -> str:
    key = raw.strip().lower()
    return DIALECT_ALIASES.get(key, key)


def _overrides_have_entries(overrides: OverridesConfig) -> bool:
    return any(
        bool(getattr(overrides, field_name))
        for field_name in (
            "schema_overrides",
            "model_name_overrides",
            "materialization_overrides",
            "var_defaults",
            "refreshed_var_overrides",
            "cdc_watermark_overrides",
            "lookup_tiebreakers",
            "aggregate_overrides",
            "unique_key_overrides",
            "unmapped_column_overrides",
            "type_overrides",
            "scd2_targets",
            "flow_control_acknowledged",
        )
    )


def _validate_overrides_against_corpus(
    overrides: OverridesConfig,
    mappings: Sequence[MappingIR],
    *,
    reusables: Sequence[MappingIR] = (),
) -> set[str]:
    """Validate overrides against ingested corpus IR; return ambiguous bare component names."""
    (
        known_models,
        known_folders,
        known_dbdnames,
        known_components,
        known_variables,
    ) = collect_known_override_targets(mappings, reusables=reusables, overrides=overrides)
    ambiguous_fc = ambiguous_bare_components(known_components)
    if _overrides_have_entries(overrides):
        errors = validate_override_usage(
            overrides,
            known_models=known_models,
            known_folders=known_folders,
            known_dbdnames=known_dbdnames,
            known_components=known_components,
            known_variables=known_variables,
        )
        for mapping in mappings:
            try:
                apply_scd2_targets(mapping, overrides)
            except ValueError as exc:
                errors.append(f"{exc}.")
        if errors:
            raise ValueError("Invalid overrides configuration:\n- " + "\n- ".join(errors))
    return ambiguous_fc


def _elapsed_ms(start_mono: float) -> int:
    return max(0, int((time.monotonic() - start_mono) * 1000))


def _resolve_lock_timeout(raw: float | None = None) -> float:
    if raw is not None:
        return float(raw)
    env_raw = os.environ.get("ODI2DBT_LOCK_TIMEOUT_SECONDS")
    if env_raw:
        try:
            return float(env_raw)
        except ValueError:
            pass
    return DEFAULT_LOCK_TIMEOUT_SECONDS


def _state_lock_path(state_db: Path) -> Path:
    resolved = state_db.expanduser().resolve()
    return resolved.with_name(f"{resolved.name}.lock")


def _dbt_lock_path(dbt_dir: Path) -> Path:
    return dbt_dir.expanduser().resolve() / ".odi2dbt" / "workspace.lock"


@contextlib.contextmanager
def _acquire_workspace_locks(
    lock_paths: Sequence[Path],
    *,
    timeout_s: float = DEFAULT_LOCK_TIMEOUT_SECONDS,
) -> Iterator[None]:
    """Acquire exclusive locks in canonical sorted path order to avoid deadlocks."""
    unique_sorted = sorted({p.expanduser().resolve() for p in lock_paths}, key=str)
    with contextlib.ExitStack() as stack:
        for lp in unique_sorted:
            stack.enter_context(workspace_lock(lp, timeout_s=timeout_s))
        yield


def _resolve_run_log_path(
    run_log_arg: str | None,
    *,
    run_id: str,
    dbt_dir: Path | None = None,
    state_db: Path | None = None,
    allow_create_dbt_dir: bool = True,
) -> Path:
    if run_log_arg:
        return Path(run_log_arg).expanduser().resolve()
    if dbt_dir is not None and (allow_create_dbt_dir or dbt_dir.exists()):
        return dbt_dir.expanduser().resolve() / ".odi2dbt" / "runs" / f"{run_id}.jsonl"
    if state_db is not None:
        return state_db.expanduser().resolve().parent / "runs" / f"{run_id}.jsonl"
    return Path(".odi2dbt") / "runs" / f"{run_id}.jsonl"


def _expected_paths_for_proposal(
    prop: HierarchyProposal,
    *,
    include_dag: bool = True,
    include_skipped: bool = False,
) -> set[Path]:
    """Return expected relative paths under dbt_dir implied by a HierarchyProposal."""
    if prop.skip and not include_skipped:
        return set()
    expected: set[Path] = {
        Path("dbt_project.yml"),
        Path("packages.yml"),
        Path("selectors.yml"),
    }
    for pm in prop.models:
        rel = Path(pm.relative_path)
        expected.add(rel)
        if pm.layer == "staging":
            expected.add(rel.parent / f"_{rel.parent.name}__sources.yml")
        elif pm.layer == "marts":
            expected.add(rel.parent / f"_{rel.parent.name}__models.yml")
            expected.add(Path(f"analyses/reconcile/recon_{pm.model_name}.sql"))
    for sn in prop.snapshots:
        expected.add(Path(sn.relative_path))
        expected.add(Path(f"analyses/reconcile/recon_{sn.snapshot_name}.sql"))
    for off in prop.offload_tasks:
        expected.add(Path(off.manifest_path))
    if include_dag:
        expected.update(_dag_paths(prop))
    return expected


def _dag_paths(prop: HierarchyProposal) -> list[Path]:
    """The mapping's DAG file and, for a mapping of a multi-mapping package, the package DAG."""
    return [Path(p) for p in (prop.cosmos_dag_path, prop.package_dag_path) if p]


def _build_package_dags(
    packages: Sequence[PackageIR],
    *,
    converted: Mapping[str, HierarchyProposal],
    loaded: Sequence[HierarchyProposal],
    sibling_dir: Path | None,
    dags_root: Path,
    separate_dags_dir: bool,
    run_id_var: str | None,
) -> tuple[list[tuple[PackageIR, GeneratedFile]], list[ConversionDiagnostic]]:
    """Build the DAG of each multi-mapping package whose mappings all have a DAG.

    ``converted`` has the proposals converted in this run, by artifact id. A mapping converted
    earlier counts when its proposal is approved and its DAG file is there. A package with a
    mapping that has no DAG gets ODI-DAG-004 instead: its DAG would run a part of the package.
    """
    files: list[tuple[PackageIR, GeneratedFile]] = []
    diags: list[ConversionDiagnostic] = []
    if not packages:
        return files, diags

    def _key(prop: HierarchyProposal) -> tuple[str, str]:
        return (prop.folder_name.strip().lower(), prop.mapping_name.strip().lower())

    proposals = {_key(p): p for p in loaded}
    if sibling_dir is not None:
        for path in sorted(sibling_dir.glob("*.yml")):
            try:
                prop = HierarchyProposal.from_yaml(path)
            except Exception:  # not a proposal; convert never read it
                continue
            proposals.setdefault(_key(prop), prop)

    for package in packages:
        dag_ids: dict[tuple[str, str], str] = {}
        missing: list[str] = []
        skipped = 0
        for key in package_mapping_keys(package):
            prop = proposals.get(key)
            if prop is None:
                missing.append(f"{key[1]} (no proposal)")
            elif prop.artifact_id in converted:
                dag_ids[key] = mapping_dag_id(prop)
            elif prop.status != "APPROVED":
                missing.append(f"{prop.mapping_name} (proposal is {prop.status})")
            elif prop.skip:
                skipped += 1
                missing.append(f"{prop.mapping_name} (skipped in its approved proposal)")
            elif not (
                dags_root / _dag_out_rel_path(prop, separate_dags_dir=separate_dags_dir)
            ).is_file():
                missing.append(f"{prop.mapping_name} (not converted)")
            else:
                dag_ids[key] = mapping_dag_id(prop)
        if missing:
            if skipped < len(package_mapping_keys(package)):
                diags.append(
                    ConversionDiagnostic.from_code(
                        "ODI-DAG-004",
                        source_artifact=package.artifact_id,
                        component_name=package.package_name,
                        target_path=package_dag_path(package),
                        message=(
                            f"The DAG of package '{package.package_name}' is not written: "
                            f"{len(missing)} of its mappings have no DAG ({', '.join(missing)}). "
                            "Approve them and run convert again. Until then nothing runs the "
                            "converted mappings in the order of the package."
                        ),
                    )
                )
            continue
        problems = package_dag_diagnostics(package)
        diags.extend(problems)
        if problems:
            continue
        dag_file = build_package_dag_file(package, dag_ids, run_id_var=run_id_var)
        if separate_dags_dir:
            dag_file = GeneratedFile(
                relative_path=dag_subpath_from_relpath(Path(dag_file.relative_path)),
                content=dag_file.content,
                file_kind=dag_file.file_kind,
            )
        files.append((package, dag_file))
    return files, diags


def _dag_out_rel_path(prop: HierarchyProposal, *, separate_dags_dir: bool) -> Path:
    """Path of a proposal's DAG file below the DAG output root.

    With ``--airflow-dags-dir`` the ``airflow/dags/`` prefix is dropped, as in inf2dbt.
    """
    rel = Path(prop.cosmos_dag_path)
    return dag_subpath_from_relpath(rel) if separate_dags_dir else rel


def _shared_staging_dag_rel_path(*, separate_dags_dir: bool) -> Path:
    """Path of the shared staging DAG below the DAG output root (#90)."""
    rel = Path("airflow") / "dags" / SHARED_STAGING_DAG_FILE
    return dag_subpath_from_relpath(rel) if separate_dags_dir else rel


def _external_dag_paths_under_dbt_dir(
    props: Iterable[HierarchyProposal], *, dbt_dir: Path, dags_root: Path
) -> set[Path]:
    """DAG paths relative to ``dbt_dir`` when ``--airflow-dags-dir`` is a folder inside it."""
    if dags_root == dbt_dir or not dags_root.is_relative_to(dbt_dir):
        return set()
    return {
        (dags_root / dag_subpath_from_relpath(rel)).relative_to(dbt_dir)
        for p in props
        if not p.skip
        for rel in _dag_paths(p)
    }


def _collect_ledger_rel_paths(
    ledger: StateLedger,
    dbt_dir: Path,
    *,
    artifact_ids: Collection[str] | None = None,
) -> set[Path]:
    """Return relative paths under dbt_dir recorded in latest ledger conversions."""
    root = dbt_dir.expanduser().resolve()
    out: set[Path] = set()
    for paths in ledger.latest_conversion_files(artifact_ids=artifact_ids).values():
        for raw in paths:
            p = Path(raw)
            if p.is_absolute():
                try:
                    rel = p.resolve().relative_to(root)
                except ValueError:
                    continue
            else:
                rel = p
            out.add(rel)
            if rel.parts[:2] == ("models", "staging") and len(rel.parts) >= 3:
                out.add(rel.parent / f"_{rel.parent.name}__sources.yml")
            elif rel.parts[:2] == ("models", "marts") and len(rel.parts) >= 3:
                out.add(rel.parent / f"_{rel.parent.name}__models.yml")
    return out


def _collect_active_test_rel_paths(dbt_dir: Path, active_mapping_names: set[str]) -> set[Path]:
    """Return singular test SQL paths under dbt_dir/tests/ owned by active mappings."""
    root = dbt_dir.expanduser().resolve()
    tests_dir = root / "tests"
    if not tests_dir.is_dir() or not active_mapping_names:
        return set()
    from odi2dbt.validate.static_validator import provenance_mapping

    want = {
        provenance_name(name).strip().lower() for name in active_mapping_names if name and name.strip()
    }
    out: set[Path] = set()
    for sql_file in sorted(tests_dir.rglob("*.sql")):
        if sql_file.is_symlink() or not sql_file.is_file():
            continue
        try:
            text = sql_file.read_text(encoding="utf-8", errors="replace")
        except OSError:
            continue
        prov = provenance_mapping(text)
        if prov and prov.strip().lower() in want:
            out.add(sql_file.relative_to(root))
    return out


def _orphan_diagnostics(dbt_dir: Path, orphans: Sequence[Path]) -> list[ConversionDiagnostic]:
    return [
        ConversionDiagnostic.from_code(
            "ODI-GEN-014",
            source_artifact=str(dbt_dir),
            target_path=rel.as_posix(),
            message=(
                f"Orphaned generator-owned file '{rel.as_posix()}' in '{dbt_dir}' is not produced "
                "by any active proposal or IR mapping; review and remove if obsolete."
            ),
        )
        for rel in orphans
    ]


def _read_yaml_approval_meta(path: Path) -> dict[str, str | None]:
    """Read optional approval metadata (approved_by/approved_at/approval_note) from YAML."""
    try:
        raw = load_yaml_strict(path) or {}
    except (OSError, yaml.YAMLError, DuplicateKeyError):
        return {}
    if not isinstance(raw, dict):
        return {}
    return {
        "approved_by": str(raw["approved_by"]).strip() if raw.get("approved_by") else None,
        "approved_at": str(raw["approved_at"]).strip() if raw.get("approved_at") else None,
        "approval_note": str(raw["approval_note"]).strip() if raw.get("approval_note") else None,
    }


def _load_mappings_and_packages(
    ir_dir: Path,
    *,
    artifact_ids: Collection[str] | None = None,
) -> tuple[list[MappingIR], list[PackageIR]]:
    """Load the IR of the latest ingest run: only the files its manifest.json lists.

    Files left in the directory by an earlier ingest are ignored, so a renamed or deleted
    mapping never reappears. Two mappings with one artifact id are an error.
    When `artifact_ids` is provided, only matching mappings (and their packages) are
    deserialized into full Pydantic IR models.
    """
    maps_dir = ir_dir / "mappings"
    if not maps_dir.is_dir():
        raise FileNotFoundError(f"IR mappings directory not found: {maps_dir}")
    manifest_path = ir_dir / "manifest.json"
    if not manifest_path.is_file():
        raise FileNotFoundError(f"IR manifest not found: {manifest_path}; run odi2dbt ingest again")
    manifest = CorpusManifest.model_validate_json(manifest_path.read_text(encoding="utf-8"))

    def _read(sub: str, names: list[str]) -> list[Path]:
        paths = []
        for name in names:
            path = ir_dir / sub / Path(name).name
            if not path.is_file():
                raise FileNotFoundError(f"IR file listed in {manifest_path} is missing: {path}")
            paths.append(path)
        return paths

    wanted_ids = set(artifact_ids) if artifact_ids is not None else None
    mappings: list[MappingIR] = []
    seen: set[str] = set()
    for p in _read("mappings", manifest.mappings):
        raw_text = p.read_text(encoding="utf-8")
        if wanted_ids is None:
            m = MappingIR.model_validate_json(raw_text)
            if m.artifact_id in seen:
                raise ValueError(
                    f"Two ingested mappings share the artifact id '{m.artifact_id}'; rename one in ODI."
                )
            seen.add(m.artifact_id)
            mappings.append(m)
            continue
        raw = json.loads(raw_text)
        prefix = raw.get("folder_name") or raw.get("project_name") or "DEFAULT"
        aid = f"{prefix}/{raw.get('mapping_name', '')}"
        if aid in seen:
            raise ValueError(f"Two ingested mappings share the artifact id '{aid}'; rename one in ODI.")
        seen.add(aid)
        if aid in wanted_ids:
            mappings.append(MappingIR.model_validate(raw))

    wanted_map_keys = (
        {mapping_package_key(m) for m in mappings} if wanted_ids is not None else None
    )
    packages: list[PackageIR] = []
    for p in _read("packages", manifest.packages):
        pkg = PackageIR.model_validate_json(p.read_text(encoding="utf-8"))
        if wanted_map_keys is None or not wanted_map_keys.isdisjoint(package_mapping_keys(pkg)):
            packages.append(pkg)
    return mappings, packages


def _load_reusable_mappings(ir_dir: Path) -> list[MappingIR]:
    """Load reusable MappingIRs listed in manifest.json (empty list if none)."""
    manifest_path = ir_dir / "manifest.json"
    if not manifest_path.is_file():
        return []
    manifest = CorpusManifest.model_validate_json(manifest_path.read_text(encoding="utf-8"))
    if not manifest.reusable_mappings:
        return []
    reusables: list[MappingIR] = []
    for name in manifest.reusable_mappings:
        path = ir_dir / "reusable_mappings" / Path(name).name
        if not path.is_file():
            raise FileNotFoundError(f"IR file listed in {manifest_path} is missing: {path}")
        reusables.append(MappingIR.model_validate_json(path.read_text(encoding="utf-8")))
    return reusables


def _cmd_ingest(args: argparse.Namespace) -> int:
    t0 = time.monotonic()
    input_paths = [Path(p) for p in args.input]
    var_paths = [Path(p) for p in (args.vars or [])]
    exec_log_paths = [Path(p) for p in (args.exec_logs or [])]
    overrides = OverridesConfig.load(
        Path(args.overrides) if args.overrides else None, required=bool(args.overrides)
    )
    out_ir = Path(args.out_ir).expanduser().resolve()
    state_db = Path(args.state_db)

    log_tz = None
    if args.log_timezone:
        try:
            log_tz = ZoneInfo(args.log_timezone)
        except (ZoneInfoNotFoundError, ValueError) as exc:
            print(f"error: unknown --log-timezone '{args.log_timezone}': {exc}", file=sys.stderr)
            return 2
    if args.max_xml_mb <= 0:
        print("error: --max-xml-mb must be positive", file=sys.stderr)
        return 2

    try:
        corpus = ingest_odi_corpus(
            input_paths,
            var_paths=var_paths or None,
            exec_log_paths=exec_log_paths or None,
            lookback_days=args.lookback_days,
            var_defaults=overrides.var_defaults or None,
            max_xml_bytes=args.max_xml_mb * 1024 * 1024,
            log_timezone=log_tz,
        )
    except FileNotFoundError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    try:
        planned_mappings, planned_reusables, planned_packages = plan_ir_paths(
            corpus, filename_fn=_safe_filename
        )
    except NameCollisionError:
        duplicates = [d for d in corpus.diagnostics if d.code == "ODI-ING-015"]
        if not duplicates:
            raise
        for dup in duplicates:
            print(f"error: {dup.code}: {dup.message}", file=sys.stderr)
        print("error: nothing was written; pass one export of each object.", file=sys.stderr)
        return 2

    dbt_ver = detect_dbt_version()
    prompt_ver, prompt_hash = prompt_pack_metadata()
    lock_timeout = _resolve_lock_timeout(getattr(args, "lock_timeout", None))
    run_log_path: Path | None = None
    with (
        _acquire_workspace_locks(
            [_state_lock_path(state_db), out_ir / ".ingest.lock"],
            timeout_s=lock_timeout,
        ),
        StateLedger(state_db) as ledger,
    ):
        run_id = ledger.start_run(
            "ingest",
            args={
                "input": [str(p) for p in input_paths],
                "vars": [str(p) for p in var_paths],
                "exec_logs": [str(p) for p in exec_log_paths],
                "lookback_days": args.lookback_days,
                "out_ir": str(out_ir),
            },
            dbt_version=dbt_ver,
            prompt_version=prompt_ver,
            prompt_hash=prompt_hash,
        )
        run_log_path = _resolve_run_log_path(
            getattr(args, "run_log", None),
            run_id=run_id,
            state_db=state_db,
        )
        with RunLogger(run_log_path, run_id=run_id, command="ingest") as run_logger:
            run_logger.log(
                "run_started",
                input=[str(p) for p in input_paths],
                out_ir=str(out_ir),
                lookback_days=args.lookback_days,
            )

            maps_dir = out_ir / "mappings"
            reusables_dir = out_ir / "reusable_mappings"
            pkgs_dir = out_ir / "packages"
            maps_dir.mkdir(parents=True, exist_ok=True)
            reusables_dir.mkdir(parents=True, exist_ok=True)
            pkgs_dir.mkdir(parents=True, exist_ok=True)

            mapping_files: list[str] = []
            for m, fname in planned_mappings:
                write_ir_json(maps_dir / fname, m.model_dump_json(indent=2))
                mapping_files.append(fname)
                kms = sorted({km.name for c in m.components for km in c.knowledge_modules})
                ledger.record_source_artifact(
                    run_id,
                    artifact_id=m.artifact_id,
                    source_file=m.source_file,
                    sha256=m.source_sha256,
                    encoding=m.source_encoding,
                    object_type="MAPPING",
                    kms=kms,
                    token_estimate=max(100, int(len(m.model_dump_json()) / 3.5)),
                )

            reusable_files: list[str] = []
            for rm, fname in planned_reusables:
                write_ir_json(reusables_dir / fname, rm.model_dump_json(indent=2))
                reusable_files.append(fname)
                ledger.record_source_artifact(
                    run_id,
                    artifact_id=rm.artifact_id,
                    source_file=rm.source_file,
                    sha256=rm.source_sha256,
                    encoding=rm.source_encoding,
                    object_type="REUSABLE_MAPPING",
                    kms=[],
                    token_estimate=max(100, int(len(rm.model_dump_json()) / 3.5)),
                )

            pkg_files: list[str] = []
            for pkg, fname in planned_packages:
                write_ir_json(pkgs_dir / fname, pkg.model_dump_json(indent=2))
                pkg_files.append(fname)
                ledger.record_source_artifact(
                    run_id,
                    artifact_id=pkg.artifact_id,
                    source_file=pkg.source_file,
                    sha256=pkg.source_sha256,
                    encoding="ISO-8859-1",
                    object_type="PACKAGE",
                )

            manifest = CorpusManifest(
                run_id=run_id,
                files_parsed=corpus.files_parsed,
                files_rejected=corpus.files_rejected,
                mappings=mapping_files,
                reusable_mappings=reusable_files,
                packages=pkg_files,
            )
            write_corpus_manifest(out_ir / "manifest.json", manifest)
            ledger.record_diagnostics(run_id, corpus.diagnostics)
            errors_count = sum(1 for d in corpus.diagnostics if d.severity == ErrorSeverity.ERROR)
            ingest_failed = (
                corpus.files_parsed == 0
                or corpus.files_rejected > 0
                or has_errors(corpus.diagnostics)
            )
            for diag in corpus.diagnostics:
                if diag.severity == ErrorSeverity.ERROR:
                    run_logger.log(
                        "ingest_error",
                        level="ERROR",
                        code=diag.code,
                        source_artifact=diag.source_artifact,
                        message=diag.message,
                    )
            latency_ms = _elapsed_ms(t0)
            ledger.finish_run(
                run_id,
                status="FAILED" if ingest_failed else "COMPLETED",
                latency_ms=latency_ms,
            )
            run_logger.log(
                "run_finished",
                level="ERROR" if ingest_failed else "INFO",
                status="FAILED" if ingest_failed else "COMPLETED",
                files_parsed=corpus.files_parsed,
                files_rejected=corpus.files_rejected,
                mappings_count=len(corpus.mappings),
                reusable_mappings_count=len(corpus.reusable_mappings),
                packages_count=len(corpus.packages),
                errors_count=errors_count,
                latency_ms=latency_ms,
                exit_code=2 if ingest_failed else 0,
            )

    mapping_rows = [
        {
            "mapping": m.mapping_name,
            "package": m.package_name or "-",
            "folder": m.folder_name or m.project_name or "DEFAULT",
            "encoding": m.source_encoding,
            "sources": len(m.source_components),
            "targets": len(m.target_components),
            "components": len(m.components),
            "kms": "|".join(sorted({km.name for c in m.components for km in c.knowledge_modules})) or "-",
            "activity": m.activity_status,
            "errors": sum(1 for d in m.ingest_diagnostics if d.severity.value == "ERROR"),
        }
        for m in corpus.mappings
    ]

    payload = {
        "run_id": run_id,
        "ir_dir": str(out_ir),
        "run_log": str(run_log_path) if run_log_path is not None else "-",
        "files_parsed": corpus.files_parsed,
        "files_rejected": corpus.files_rejected,
        "mappings_count": len(corpus.mappings),
        "reusable_mappings_count": len(corpus.reusable_mappings),
        "packages_count": len(corpus.packages),
        "diagnostics_count": len(corpus.diagnostics),
        "errors_count": errors_count,
        "mappings": mapping_rows,
        "diagnostics": [d.to_row() for d in corpus.diagnostics],
    }
    print(format_output(payload, args.format, fields=_parse_fields(args.fields)))
    return 2 if ingest_failed else 0


def _cmd_assess(args: argparse.Namespace) -> int:
    t0 = time.monotonic()
    ir_dir = Path(args.ir_dir).expanduser().resolve()
    mappings, packages = _load_mappings_and_packages(ir_dir)
    reusables = _load_reusable_mappings(ir_dir)
    records, all_diags, summary = assess_corpus(
        mappings,
        reusable_mappings=reusables,
        packages=packages,
    )

    dbt_ver = detect_dbt_version()
    prompt_ver, prompt_hash = prompt_pack_metadata()
    with StateLedger(Path(args.state_db)) as ledger:
        run_id = ledger.start_run(
            "assess",
            args={"ir_dir": str(ir_dir)},
            dbt_version=dbt_ver,
            prompt_version=prompt_ver,
            prompt_hash=prompt_hash,
        )
        for rec in records:
            ledger.record_assessment(
                run_id,
                artifact_id=rec.artifact_id,
                activity_status=rec.activity_status,
                complexity_tier=rec.complexity_tier,
                route=rec.route,
                triggers=rec.triggers,
            )
        ledger.record_diagnostics(run_id, all_diags)
        ledger.finish_run(run_id, status="COMPLETED", latency_ms=_elapsed_ms(t0))

    payload: dict[str, Any] = {
        "run_id": run_id,
        "mappings_assessed": len(records),
        "route_summary": summary.route_counts,
        "diagnostics_count": len(all_diags),
        "errors_count": sum(1 for d in all_diags if d.severity == ErrorSeverity.ERROR),
        "corpus_summary": {
            "completeness_status": summary.completeness_status,
            "mappings_count": summary.mappings_count,
            "packaged_mappings_count": summary.packaged_mappings_count,
            "standalone_orphan_mappings_count": summary.standalone_orphan_mappings_count,
            "reusable_mappings_count": summary.reusable_mappings_count,
            "unused_reusable_mappings_count": summary.unused_reusable_mappings_count,
            "packages_count": summary.packages_count,
            "missing_package_mappings_count": summary.missing_package_mappings_count,
            "missing_reusable_references_count": summary.missing_reusable_references_count,
            "missing_references_count": summary.missing_references_count,
            "orphan_mappings_count": summary.orphan_mappings_count,
        },
        "component_types": summary.component_type_counts,
        "dormant_pending_approval": [
            {"mapping": r.mapping_name, "artifact": r.artifact_id, "route_if_not_skipped": r.active_route}
            for r in records
            if r.approval_required
        ],
        "assessments": [r.to_row() for r in records],
        "diagnostics": [d.to_row() for d in all_diags],
    }
    if summary.missing_references:
        payload["missing_references"] = [
            {
                "artifact": ref.source_artifact,
                "component": ref.component_name or "-",
                "target": ref.target,
                "reason": ref.reference_kind,
            }
            for ref in summary.missing_references
        ]
    if summary.standalone_orphan_mappings:
        payload["standalone_orphan_mappings"] = [
            {"artifact": art_id} for art_id in summary.standalone_orphan_mappings
        ]
    if summary.unused_reusable_mappings:
        payload["unused_reusable_mappings"] = [
            {"artifact": art_id} for art_id in summary.unused_reusable_mappings
        ]
    print(
        format_output(
            payload,
            args.format,
            fields=_parse_fields(args.fields),
            list_keys=("assessments",),
        )
    )
    return 0


def _cmd_propose(args: argparse.Namespace) -> int:
    t0 = time.monotonic()
    schema_freeze = _coerce_bool_flag(args.schema_freeze, flag="--schema-freeze")
    target_dialect = normalize_dialect(args.target_dialect)
    ir_dir = Path(args.ir_dir).expanduser().resolve()
    out_dir = Path(args.out_proposal).expanduser().resolve()
    overrides = OverridesConfig.load(Path(args.overrides) if args.overrides else None, required=bool(args.overrides))
    mappings, packages = _load_mappings_and_packages(ir_dir)
    reusables = _load_reusable_mappings(ir_dir)
    ambiguous_fc = _validate_overrides_against_corpus(overrides, mappings, reusables=reusables)
    reusable_usage_counts = count_reusable_callers(mappings, ReusableMappingIndex(reusables))
    out_dir.mkdir(parents=True, exist_ok=True)

    pkg_by_map = build_pkg_by_map(packages)
    selected = mappings
    if args.package:
        want_pkg = args.package.strip().lower()
        selected = [
            m for m in mappings if (m.package_name or "").strip().lower() == want_pkg
        ]
    elif args.mapping:
        want_map = args.mapping.strip().lower()
        selected = [
            m
            for m in mappings
            if m.mapping_name.strip().lower() == want_map
            or m.artifact_id.strip().lower() == want_map
        ]

    if not selected:
        raise ValueError(
            f"No ingested mapping matched filter (mapping={args.mapping}, package={args.package})."
        )

    planned: list[tuple[MappingIR, HierarchyProposal, Path]] = []
    name_registry = NameRegistry()
    proposal_id_registry = NameRegistry()
    for m in selected:
        pkg = pkg_by_map.get(mapping_package_key(m))
        prop = build_hierarchy_proposal(
            m,
            package=pkg,
            target_dialect=target_dialect,
            schema_freeze=schema_freeze,
            overrides=overrides,
            reusable_mappings=reusables,
            reusable_usage_counts=reusable_usage_counts,
            ambiguous_flow_control_components=ambiguous_fc,
        )
        prop_filename = proposal_filename(
            prop.folder_name, prop.unit_name
        )
        name_registry.register(prop_filename, prop.artifact_id)
        proposal_id_registry.register(prop.proposal_id, prop.artifact_id)
        planned.append((m, prop, out_dir / prop_filename))

    proposals: list[tuple[HierarchyProposal, Path]] = []
    kept: list[str] = []
    current_overrides_sha = compute_overrides_sha256(overrides)
    dbt_ver = detect_dbt_version()
    prompt_ver, prompt_hash = prompt_pack_metadata()
    state_db = Path(args.state_db)
    lock_timeout = _resolve_lock_timeout(getattr(args, "lock_timeout", None))
    with (
        _acquire_workspace_locks([_state_lock_path(state_db)], timeout_s=lock_timeout),
        StateLedger(state_db) as ledger,
    ):
        run_id = ledger.start_run(
            "propose",
            target_dialect=target_dialect,
            args={"ir_dir": str(ir_dir), "mapping": args.mapping, "package": args.package},
            dbt_version=dbt_ver,
            prompt_version=prompt_ver,
            prompt_hash=prompt_hash,
        )
        for _m, prop, prop_path in planned:
            outcome = write_proposal_yaml(prop, prop_path, force=args.force)
            if outcome == "PRESERVED_REVIEWED":
                existing = HierarchyProposal.from_yaml(prop_path)
                plan_differs = compute_plan_sha256(existing) != compute_plan_sha256(prop)
                overrides_differ = (
                    existing.status == "APPROVED"
                    and bool((existing.overrides_sha256 or "").strip())
                    and existing.overrides_sha256.strip() != current_overrides_sha
                )
                if plan_differs or overrides_differ:
                    kept.append(str(prop_path))
                    continue
                meta = _read_yaml_approval_meta(prop_path)
                ledger.record_proposal_approval(
                    existing.proposal_id,
                    status=existing.status,
                    approved_by=meta.get("approved_by"),
                    approved_at=meta.get("approved_at"),
                    approval_note=meta.get("approval_note"),
                    approval_run_id=run_id,
                    artifact_id=existing.artifact_id,
                    proposal_path=str(prop_path),
                    preserve_existing_approver=True,
                )
                proposals.append((existing, prop_path))
                continue
            written_prop = reset_proposal_approval(prop) if args.force else prop
            ledger.record_proposal(
                run_id,
                proposal_id=written_prop.proposal_id,
                artifact_id=written_prop.artifact_id,
                proposal_path=str(prop_path),
                status="PROPOSED",
            )
            proposals.append((written_prop, prop_path))
        ledger.finish_run(
            run_id,
            status="FAILED" if kept else "COMPLETED",
            latency_ms=_elapsed_ms(t0),
        )

    for path in kept:
        print(
            f"kept reviewed proposal {path}: the new plan or overrides differ; pass --force to replace it (approval is reset)",
            file=sys.stderr,
        )
    if args.format == "md":
        print("\n---\n".join(p.to_markdown_tree(path) for p, path in proposals))
        return 1 if kept else 0

    if len(proposals) == 1:
        prop, prop_path = proposals[0]
        payload = {
            "run_id": run_id,
            "mapping": prop.mapping_name,
            "package": prop.package_name or "-",
            "proposal_path": str(prop_path),
            "skip": prop.skip,
            "skip_reason": prop.skip_reason or "-",
            "cosmos_dag": prop.cosmos_dag_path,
            "cosmos_dag_kind": prop.cosmos_dag_kind,
            "package_dag": prop.package_dag_path or "-",
            "proposed_models": [
                {
                    "layer": pm.layer,
                    "model_name": pm.model_name,
                    "materialization": pm.materialization,
                    "upstream_refs": "|".join(pm.upstream_refs),
                    "rationale": pm.rationale,
                }
                for pm in prop.models
            ],
            "proposed_snapshots": [
                {
                    "snapshot_name": s.snapshot_name,
                    "unique_key": s.unique_key,
                    "strategy": s.strategy,
                    "upstream_ref": s.upstream_ref,
                }
                for s in prop.snapshots
            ],
            "offload_tasks": [
                {
                    "task_name": o.task_name,
                    "engine": o.engine,
                    "manifest_path": o.manifest_path,
                    "reason": o.reason,
                }
                for o in prop.offload_tasks
            ],
            "selectors": [s.name for s in prop.selectors],
        }
        print(
            format_output(
                payload,
                args.format,
                fields=_parse_fields(args.fields),
                list_keys=("proposed_models", "proposed_snapshots", "offload_tasks"),
            )
        )
        return 1 if kept else 0

    payload = {
        "run_id": run_id,
        "proposals_count": len(proposals),
        "proposals": [
            {
                "proposal_id": p.proposal_id,
                "mapping": p.mapping_name,
                "package": p.package_name or "-",
                "skip": p.skip,
                "models": len(p.models),
                "snapshots": len(p.snapshots),
                "offload_tasks": len(p.offload_tasks),
                "proposal_path": str(pp),
            }
            for p, pp in proposals
        ],
    }
    print(format_output(payload, args.format, fields=_parse_fields(args.fields), list_keys=("proposals",)))
    return 1 if kept else 0


def _proposal_files(proposal_arg: Path) -> list[Path]:
    if proposal_arg.is_dir():
        return sorted(p for p in proposal_arg.glob("*.yml") if p.is_file())
    return [proposal_arg]


def _cmd_approve(args: argparse.Namespace) -> int:
    """Record a person's signed approval (or mark proposals MODIFIED) (#72).

    APPROVED needs a signature: the first run writes ``<proposal>.approval.json`` next to each
    proposal and stops with SIGNATURE_REQUIRED; a person reviews it and runs
    ``ssh-keygen -Y sign -n 2dbt-approval`` on it; the next run verifies ``<request>.sig``
    against the operator's allowed signers and records the approval. Nothing is recorded
    unless every listed proposal verifies.
    """
    t0 = time.monotonic()
    proposal_arg = Path(args.proposal).expanduser().resolve()
    if not proposal_arg.exists():
        print(
            format_output(
                {"approved": False, "error": f"Proposal path not found: {proposal_arg}"},
                args.format,
            )
        )
        return 1
    proposal_files = _proposal_files(proposal_arg)
    if not proposal_files:
        print(
            format_output(
                {"approved": False, "error": f"No proposal YAML files found at: {proposal_arg}"},
                args.format,
            )
        )
        return 1

    overrides = OverridesConfig.load(
        Path(args.overrides) if args.overrides else None,
        required=bool(args.overrides),
    )

    loaded: list[tuple[Path, HierarchyProposal]] = []
    for pf in proposal_files:
        raw = load_yaml_strict(pf)
        if not isinstance(raw, dict):
            print(
                format_output(
                    {"approved": False, "error": f"Proposal YAML '{pf}' must be a mapping."},
                    args.format,
                )
            )
            return 1
        loaded.append((pf, HierarchyProposal.model_validate(raw)))

    now = datetime.now(UTC).isoformat()
    prepared: list[tuple[Path, HierarchyProposal, ApprovalRequest | None, str | None]] = []
    pending: list[dict[str, Any]] = []
    if args.status == "MODIFIED":
        prepared = [(pf, mark_proposal_modified(prop, note=args.note), None, None) for pf, prop in loaded]
    else:
        ir_dir = Path(args.ir_dir).expanduser().resolve()
        grounded = {
            prop.artifact_id for _pf, prop in loaded if (prop.source_sha256 or "").strip()
        }
        mappings: list[MappingIR] = []
        packages: list[PackageIR] = []
        reusables: list[MappingIR] = []
        if grounded:
            mappings, packages = _load_mappings_and_packages(ir_dir, artifact_ids=grounded)
            reusables = _load_reusable_mappings(ir_dir)
        maps_by_id = {m.artifact_id: m for m in mappings}
        anchor: TrustAnchor | None = None
        anchor_error: str | None = None
        for pf, prop in loaded:
            row: dict[str, Any] = {
                "proposal_id": prop.proposal_id,
                "artifact_id": prop.artifact_id,
                "proposal_path": str(pf),
            }
            mapping = maps_by_id.get(prop.artifact_id)
            if not (prop.source_sha256 or "").strip():
                reason = "the proposal has no source_sha256; run odi2dbt propose again before approving"
            elif mapping is None:
                reason = f"no mapping IR '{prop.artifact_id}' in {ir_dir}; run odi2dbt ingest"
            else:
                reason = None
            if reason is not None or mapping is None:
                pending.append({**row, "status": "REFUSED", "reason": reason})
                continue
            binding = proposal_ir_binding(mapping, packages, reusables)
            if prop.source_sha256.strip() != binding.source_sha256:
                pending.append(
                    {
                        **row,
                        "status": "REFUSED",
                        "reason": (
                            "the ODI export changed after propose (source_sha256 differs); "
                            "re-run odi2dbt propose --force"
                        ),
                    }
                )
                continue
            note = args.note if args.note is not None else prop.approval_note
            request = build_approval_request(prop, binding=binding, overrides=overrides, note=note)
            req_path = approval_request_path(pf)
            if not req_path.is_file() or req_path.read_text(encoding="utf-8") != request.text:
                atomic_write_text(req_path, request.text, encoding="utf-8")
            sig_path = req_path.with_name(req_path.name + ".sig")
            row.update(
                {
                    "request": str(req_path),
                    "signature": str(sig_path),
                    "request_sha256": request.sha256,
                }
            )
            if not sig_path.is_file():
                pending.append({**row, "status": "SIGNATURE_REQUIRED", "reason": "not signed"})
                continue
            if anchor is None and anchor_error is None:
                try:
                    anchor = load_trust_anchor()
                except SignatureError as exc:
                    anchor_error = str(exc)
            if anchor is None:
                pending.append({**row, "status": "REFUSED", "reason": anchor_error})
                continue
            signature = sig_path.read_text(encoding="utf-8")
            try:
                principal = verify_signature(
                    request.text, signature, namespace=APPROVAL_NAMESPACE, anchor=anchor
                )
            except SignatureError as exc:
                pending.append(
                    {
                        **row,
                        "status": "REFUSED",
                        "reason": (
                            f"{exc}; if the proposal changed, review the new request and sign it "
                            "again (replace the old .sig)"
                        ),
                    }
                )
                continue
            sealed = apply_signed_approval(
                prop,
                binding=binding,
                overrides=overrides,
                signature=signature,
                principal=principal,
                approved_at=now,
                note=note,
            )
            prepared.append((pf, sealed, request, signature))

    if pending:
        waiting = all(p["status"] == "SIGNATURE_REQUIRED" for p in pending)
        refusal: dict[str, Any] = {
            "approved": False,
            "status": "SIGNATURE_REQUIRED" if waiting else "REFUSED",
            "recorded": False,
            "namespace": APPROVAL_NAMESPACE,
            "next_step": (
                "A person reviews each request file and signs it with: "
                + sign_command(Path("<request>"), APPROVAL_NAMESPACE)
                + "; then run this approve command again."
            ),
            "proposals": pending,
        }
        print(format_output(refusal, args.format, list_keys=("proposals",)))
        return 1

    dbt_ver = detect_dbt_version()
    prompt_ver, prompt_hash = prompt_pack_metadata()
    approved_rows: list[dict[str, Any]] = []
    state_db = Path(args.state_db)
    lock_timeout = _resolve_lock_timeout(getattr(args, "lock_timeout", None))
    with (
        _acquire_workspace_locks([_state_lock_path(state_db)], timeout_s=lock_timeout),
        StateLedger(state_db) as ledger,
    ):
        problems = ledger.decision_chain_problems()
        if problems:
            raise LedgerIntegrityError(problems[0])
        run_id = ledger.start_run(
            "approve",
            args={
                "proposal": str(proposal_arg),
                "status": args.status,
                "note": args.note,
                "overrides": args.overrides,
            },
            dbt_version=dbt_ver,
            prompt_version=prompt_ver,
            prompt_hash=prompt_hash,
        )
        for pf, updated, request, signature in prepared:
            if request is not None and signature is not None:
                ledger.record_approval_decision(
                    proposal_id=updated.proposal_id,
                    payload=request.text,
                    signature=signature,
                    run_id=run_id,
                )
            write_yaml_atomic(pf, updated.to_yaml())
            ledger.record_proposal_approval(
                updated.proposal_id,
                status=args.status,
                approved_by=updated.approved_by,
                approved_at=updated.approved_at or now,
                approval_note=updated.approval_note,
                approval_run_id=run_id,
                artifact_id=updated.artifact_id,
                proposal_path=str(pf),
                require_approver=args.status == "APPROVED",
            )
            approved_rows.append(
                {
                    "proposal_id": updated.proposal_id,
                    "artifact_id": updated.artifact_id,
                    "status": updated.status,
                    "approved_by": updated.approved_by or "-",
                    "approved_at": updated.approved_at or "-",
                    "source_sha256": updated.source_sha256,
                    "ir_sha256": updated.ir_sha256,
                    "plan_sha256": updated.plan_sha256,
                    "overrides_sha256": updated.overrides_sha256,
                    "proposal_path": str(pf),
                }
            )
        ledger.finish_run(run_id, status="COMPLETED", latency_ms=_elapsed_ms(t0))

    signers = sorted({str(r["approved_by"]) for r in approved_rows} - {"-"})
    payload = {
        "run_id": run_id,
        "approved": args.status == "APPROVED",
        "status": args.status,
        "recorded": True,
        "approved_by": ", ".join(signers) or "-",
        "approved_at": now,
        "proposals": approved_rows,
    }
    print(
        format_output(
            payload,
            args.format,
            fields=_parse_fields(args.fields),
            list_keys=("proposals",),
        )
    )
    return 0


def _approval_problem(
    prop: HierarchyProposal,
    mapping: MappingIR,
    *,
    packages: Sequence[PackageIR],
    reusables: Sequence[MappingIR],
    anchor: TrustAnchor | None,
    anchor_error: str,
    target_dialect: str | None = None,
    overrides: OverridesConfig | None = None,
) -> tuple[str | None, VerifiedApproval | None]:
    """Why convert must refuse this proposal, or the verified signed approval (#72, #75).

    The seals must match the current export, IR content (mapping, its packages and the
    reusable mappings it calls), plan and overrides, and a person's signature over the
    approval request must verify against the operator's allowed signers.
    """
    if anchor is None:
        return anchor_error, None
    try:
        verified = verify_signed_approval(
            prop,
            binding=proposal_ir_binding(mapping, packages, reusables),
            overrides=overrides,
            anchor=anchor,
            expected_target_dialect=target_dialect,
        )
    except ApprovalRefusedError as exc:
        return str(exc), None
    return None, verified


def _merge_shared_yaml(
    results: list[tuple[HierarchyProposal, MappingIR, ConversionResult]],
    *,
    dbt_dir: Path | None = None,
) -> tuple[list[GeneratedFile], list[ConversionDiagnostic], dict[int, tuple[str, ...]]]:
    """Render sources.yml / models.yml deterministically from converted proposals."""
    from odi2dbt.convert.legacy_tests import (
        ModelTargetRef,
        RelationCatalog,
        SourceTableRef,
        apply_fk_specs_to_columns,
        ref_call,
        source_call,
        strip_relationships_tests,
    )

    diags: list[ConversionDiagnostic] = []
    affected: dict[int, tuple[str, ...]] = {}
    sources: dict[str, dict[str, Any]] = {}
    tables: dict[tuple[str, str], tuple[str, dict[str, Any], list[dict[str, Any]]]] = {}
    models: dict[str, dict[str, tuple[str, dict[str, Any]]]] = {}
    seeds: dict[str, dict[str, tuple[str, dict[str, Any]]]] = {}
    seed_global_owners: dict[str, tuple[str, str, dict[str, Any]]] = {}
    source_fk_meta: dict[tuple[str, str], dict[str, Any]] = {}
    model_fk_meta: dict[tuple[str, str], dict[str, Any]] = {}
    ordered = sorted(results, key=lambda item: (item[1].artifact_id, item[0].proposal_id))
    for _prop, m, res in ordered:
        fk_reg = res.shared.get("fk_registry") or {}
        src_fk_reg = fk_reg.get("sources") or {}
        mod_fk_reg = fk_reg.get("models") or {}
        for schema, sdata in sorted((res.shared.get("sources") or {}).items()):
            label = str(sdata.get("source_model_label") or schema)
            entry = sources.setdefault(
                schema, {"source_schema": schema, "source_model_label": label, "tables": []}
            )
            if label and (not entry["source_model_label"] or label < entry["source_model_label"]):
                entry["source_model_label"] = label
            for tbl in sorted(sdata["tables"], key=lambda t: str(t["name"])):
                key = (schema, tbl["name"])
                canonical_tbl = {**tbl, "columns": strip_relationships_tests(tbl.get("columns") or [])}
                raw_fks = list((src_fk_reg.get(key) or {}).get("fk_specs") or [])
                if key in tables:
                    owner, seen_canonical, seen_fks = tables[key]
                    if seen_canonical != canonical_tbl or seen_fks != raw_fks:
                        diag = ConversionDiagnostic.from_code(
                            "ODI-GEN-008",
                            source_artifact=m.artifact_id,
                            component_name=tbl["name"],
                            message=(
                                f"Source table {schema}.{tbl['name']} has different columns in "
                                f"{owner} and {m.artifact_id}; re-export both mappings from one repository."
                            ),
                        )
                        diags.append(diag)
                        affected[id(diag)] = (owner, m.artifact_id)
                    continue
                tables[key] = (m.artifact_id, canonical_tbl, raw_fks)
                if key in src_fk_reg:
                    source_fk_meta[key] = src_fk_reg[key]
                entry["tables"].append(canonical_tbl)
        for folder, entries in sorted((res.shared.get("models") or {}).items()):
            bucket = models.setdefault(folder, {})
            for e in sorted(entries, key=lambda item: str(item["name"])):
                canonical_model = {**e, "columns": strip_relationships_tests(e.get("columns") or [])}
                if e["name"] in bucket and bucket[e["name"]][1] != canonical_model:
                    owner = bucket[e["name"]][0]
                    diag = ConversionDiagnostic.from_code(
                        "ODI-GEN-008",
                        source_artifact=m.artifact_id,
                        component_name=e["name"],
                        message=(
                            f"Model {e['name']} is loaded by {owner} and {m.artifact_id}; "
                            "rename one with model_name_overrides or merge the loads by hand."
                        ),
                    )
                    diags.append(diag)
                    affected[id(diag)] = (owner, m.artifact_id)
                    continue
                bucket[e["name"]] = (m.artifact_id, canonical_model)
                mkey = (folder, e["name"])
                if mkey in mod_fk_reg:
                    model_fk_meta[mkey] = mod_fk_reg[mkey]
        for folder, seed_entries in sorted((res.shared.get("seeds") or {}).items()):
            sbucket = seeds.setdefault(folder, {})
            for se in sorted(seed_entries, key=lambda item: str(item["name"])):
                sname = str(se["name"])
                sig = {
                    "delimiter": str(se.get("delimiter") or ","),
                    "columns": list(se.get("columns") or []),
                }
                prev_global = seed_global_owners.get(sname)
                if prev_global is not None:
                    prev_owner, prev_folder, prev_sig = prev_global
                    if prev_folder != folder or prev_sig != sig:
                        diag = ConversionDiagnostic.from_code(
                            "ODI-GEN-008",
                            source_artifact=m.artifact_id,
                            component_name=sname,
                            message=(
                                f"Seed {sname} has conflicting definitions in {prev_owner} "
                                f"(seeds/{prev_folder}/) and {m.artifact_id} (seeds/{folder}/)."
                            ),
                        )
                        diags.append(diag)
                        affected[id(diag)] = (prev_owner, m.artifact_id)
                    continue
                seed_global_owners[sname] = (m.artifact_id, folder, sig)
                sbucket[sname] = (m.artifact_id, se)

    merged_catalog = RelationCatalog()
    for (schema, tname), meta in sorted(source_fk_meta.items()):
        merged_catalog.add_source(
            SourceTableRef(
                source_schema=schema,
                table_name=tname,
                identifier=str(meta.get("identifier") or tname),
                comp_name=str(meta.get("comp_name") or tname),
                columns=tuple(str(c) for c in (meta.get("columns") or [])),
            )
        )
    for schema, sdata in sorted(sources.items()):
        for tbl in sdata["tables"]:
            merged_catalog.add_source(
                SourceTableRef(
                    source_schema=schema,
                    table_name=str(tbl["name"]),
                    identifier=str(tbl.get("identifier") or tbl["name"]),
                    comp_name=str(tbl.get("identifier") or tbl["name"]),
                    columns=tuple(str(c["name"]) for c in (tbl.get("columns") or [])),
                )
            )
    for (_folder, mname), meta in sorted(model_fk_meta.items()):
        merged_catalog.add_model(
            ModelTargetRef(
                model_name=mname,
                table_name=str(meta.get("table_name") or mname),
                comp_name=str(meta.get("comp_name") or mname),
                model_schema=meta.get("model_schema"),
                columns=tuple(str(c) for c in (meta.get("columns") or [])),
            )
        )
    for folder, bucket in sorted(models.items()):
        for mname, (_, entry) in sorted(bucket.items()):
            merged_catalog.add_model(
                ModelTargetRef(
                    model_name=mname,
                    table_name=mname,
                    comp_name=mname,
                    model_schema=folder,
                    columns=tuple(str(c["name"]) for c in (entry.get("columns") or [])),
                )
            )
    if dbt_dir is not None and dbt_dir.is_dir():
        merged_catalog.extend_from_dbt_dir(dbt_dir)

    extra_test_files: dict[Path, GeneratedFile] = {}
    files: list[GeneratedFile] = []
    for schema, sdata in sorted(sources.items()):
        resolved_tables: list[dict[str, Any]] = []
        for tbl in sorted(sdata["tables"], key=lambda t: t["name"]):
            meta = source_fk_meta.get((schema, tbl["name"]))
            if meta and meta.get("fk_specs"):
                cols, singular = apply_fk_specs_to_columns(
                    tbl.get("columns") or [],
                    meta["fk_specs"],
                    catalog=merged_catalog,
                    is_target=False,
                    owner_label=f"src_{schema}_{tbl['name']}",
                    owner_jinja="{{ " + source_call(schema, str(tbl["name"])) + " }}",
                    target_dialect=str(meta.get("target_dialect") or "oracle"),
                    provenance_header=str(meta.get("provenance_header") or ""),
                    preferred_source_schema=schema,
                )
                tbl = {**tbl, "columns": cols}
                for sf in singular:
                    extra_test_files.setdefault(Path(sf.relative_path), sf)
            resolved_tables.append(tbl)
        sdata["tables"] = resolved_tables
        files.append(
            GeneratedFile(
                relative_path=Path(f"models/staging/{schema}/_{schema}__sources.yml"),
                content=render_template("sources.yml.j2", **sdata),
                file_kind="source_yml",
            )
        )
    for folder, bucket in sorted(models.items()):
        if not bucket:
            continue
        resolved_models: list[dict[str, Any]] = []
        for mname, (_, e) in sorted(bucket.items()):
            meta = model_fk_meta.get((folder, mname))
            if meta and meta.get("fk_specs"):
                cols, singular = apply_fk_specs_to_columns(
                    e.get("columns") or [],
                    meta["fk_specs"],
                    catalog=merged_catalog,
                    is_target=True,
                    owner_label=mname,
                    owner_jinja="{{ " + ref_call(mname) + " }}",
                    target_dialect=str(meta.get("target_dialect") or "oracle"),
                    provenance_header=str(meta.get("provenance_header") or ""),
                )
                e = {**e, "columns": cols}
                for sf in singular:
                    extra_test_files.setdefault(Path(sf.relative_path), sf)
            resolved_models.append(e)
        files.append(
            GeneratedFile(
                relative_path=Path(f"models/marts/{folder}/_{folder}__models.yml"),
                content=render_template("models.yml.j2", models=resolved_models),
                file_kind="schema_yml",
            )
        )
    for folder, sbucket in sorted(seeds.items()):
        if not sbucket:
            continue
        files.append(
            GeneratedFile(
                relative_path=Path(f"seeds/{folder}/_seeds.yml"),
                content=render_template(
                    "seeds.yml.j2",
                    seeds=[sbucket[k][1] for k in sorted(sbucket)],
                ),
                file_kind="seeds_yml",
            )
        )
    for path in sorted(extra_test_files):
        files.append(extra_test_files[path])
    return files, diags, affected


def _merge_vars(
    results: list[tuple[HierarchyProposal, MappingIR, ConversionResult]],
) -> tuple[dict[str, str], list[ConversionDiagnostic], dict[int, tuple[str, ...]]]:
    from odi2dbt.convert.expr_translator import odi_var_name

    merged: dict[str, tuple[str, str]] = {}
    diags: list[ConversionDiagnostic] = []
    affected: dict[int, tuple[str, ...]] = {}
    ordered = sorted(results, key=lambda item: (item[1].artifact_id, item[0].proposal_id))
    for _prop, m, res in ordered:
        var_items: list[tuple[str, str]] = [
            *sorted(m.resolved_vars.items()),
            *sorted((res.shared.get("extra_vars") or {}).items()),
        ]
        for token, value in var_items:
            name = odi_var_name(token)
            if not name:
                continue
            if name in merged and merged[name][1] != value:
                owner = merged[name][0]
                diag = ConversionDiagnostic.from_code(
                    "ODI-GEN-012",
                    source_artifact=m.artifact_id,
                    component_name=token,
                    message=(
                        f"dbt var '{name}' is '{merged[name][1]}' in {owner} and '{value}' in "
                        f"{m.artifact_id}; set one value with var_defaults in overrides.yml."
                    ),
                )
                diags.append(diag)
                affected[id(diag)] = (owner, m.artifact_id)
                continue
            merged.setdefault(name, (m.artifact_id, value))
    return {k: v for k, (_, v) in sorted(merged.items())}, diags, affected


def _check_packages_mode(args: argparse.Namespace) -> None:
    """Hub packages are downloaded at `dbt deps`; refuse them unless egress is allowed."""
    if args.packages_mode == "hub" and not args.allow_external_egress:
        raise ValueError(
            "--packages-mode hub downloads packages from hub.getdbt.com and does not work air-gapped; "
            "use --packages-mode local (default) or pass --allow-external-egress (development only)."
        )


def _fixable_errors(
    diagnostics: list[ConversionDiagnostic],
    *,
    dbt_dir: Path,
    files: list[GeneratedFile],
    artifact_id: str,
) -> list[ConversionDiagnostic]:
    """The ERROR diagnostics a fix of this mapping's LLM-editable files can resolve.

    Problems in other files (packages.yml, shared YAML, other mappings' models) are not
    sent to the LLM: it can rewrite only this mapping's models and snapshots, so a retry
    cannot help. `validate` still reports them.
    """
    from odi2dbt.convert.llm_engine import LLM_EDITABLE_KINDS, has_llm_fixable_todo

    own = {
        (dbt_dir / Path(f.relative_path)).resolve(): f.content
        for f in files
        if f.file_kind in LLM_EDITABLE_KINDS
    }
    out: list[ConversionDiagnostic] = []
    for d in diagnostics:
        if d.severity != ErrorSeverity.ERROR:
            continue
        if d.target_path is None:
            if d.fixable_by_regeneration and d.source_artifact == artifact_id:
                out.append(d)
            continue
        path = (Path(d.target_path) if Path(d.target_path).is_absolute() else dbt_dir / d.target_path).resolve()
        if path not in own:
            continue
        if d.code == "ODI-VAL-004" and not has_llm_fixable_todo(own[path]):
            continue
        out.append(d)
    return out


def _dbt_compile_fix_errors(
    dbt_dir: Path,
    *,
    files: list[GeneratedFile],
    single_mapping: bool,
) -> list[ConversionDiagnostic]:
    """Run offline dbt compile scoped to `files` (+ upstream refs) and return ODI-VAL-003 errors."""
    from odi2dbt.convert.llm_engine import LLM_EDITABLE_KINDS
    from odi2dbt.validate.dbt_jinja import snapshot_name

    own_files = [f for f in files if f.file_kind in LLM_EDITABLE_KINDS]
    if not own_files:
        return []
    select_nodes = sorted(
        {
            f"+{(snapshot_name(f.content) or Path(f.relative_path).stem) if f.file_kind == 'snapshot' else Path(f.relative_path).stem}"
            for f in own_files
        }
    )
    comp_rep = _lazy("validate_dbt_compile")(
        dbt_dir,
        offline_stubs=True,
        command="compile",
        select=select_nodes,
    )
    if comp_rep.status in ("PASS", "NOT_RUN"):
        return []
    compile_errs = [
        d for d in comp_rep.diagnostics if d.severity == ErrorSeverity.ERROR and d.code == "ODI-VAL-003"
    ]
    if single_mapping:
        return compile_errs
    return [
        d
        for d in compile_errs
        if any(
            Path(f.relative_path).as_posix() in d.message or Path(f.relative_path).stem.lower() in d.message.lower()
            for f in own_files
        )
    ]


def _cmd_convert(args: argparse.Namespace) -> int:
    from odi2dbt.convert.blocking import enforce_blocking_markers
    from odi2dbt.convert.dbt_emitter import _resolve_templates_dir
    from odi2dbt.convert.deterministic import DeterministicOdiEngine
    from odi2dbt.convert.expr_translator import odi_var_name, use_run_id_var
    from odi2dbt.convert.result_codec import decode_result, encode_result
    from odi2dbt.core.result_store import ResultStore, input_key, tool_fingerprint

    t0 = time.monotonic()
    jobs = resolve_jobs(args.jobs)
    schema_freeze = _coerce_bool_flag(args.schema_freeze, flag="--schema-freeze")
    target_dialect = normalize_dialect(args.target_dialect)
    proposal_arg = Path(args.proposal).expanduser().resolve()
    proposal_files = _proposal_files(proposal_arg)
    if not proposal_files:
        raise FileNotFoundError(f"No proposal YAML files found at: {proposal_arg}")
    if args.mode == "hybrid" and args.max_fix_attempts > 0 and args.force:
        raise ValueError("--force cannot be combined with the hybrid auto-fix loop; fix human-edited files first.")
    _check_packages_mode(args)

    ir_dir = Path(args.ir_dir).expanduser().resolve()
    dbt_dir = Path(args.dbt_dir).expanduser().resolve()
    dags_root = Path(args.airflow_dags_dir).expanduser().resolve() if args.airflow_dags_dir else dbt_dir
    overrides = OverridesConfig.load(Path(args.overrides) if args.overrides else None, required=bool(args.overrides))

    requested_files = sorted({p.resolve() for p in proposal_files})
    loaded_proposals = [(pf, HierarchyProposal.from_yaml(pf)) for pf in requested_files]
    proposal_artifact_registry = NameRegistry(case_insensitive=True)
    for pf, prop in loaded_proposals:
        proposal_artifact_registry.register(prop.artifact_id, pf.name)
    needed_artifact_ids = {prop.artifact_id for _pf, prop in loaded_proposals}
    reusables = _load_reusable_mappings(ir_dir)
    if _overrides_have_entries(overrides):
        corpus_mappings, packages = _load_mappings_and_packages(ir_dir)
        _validate_overrides_against_corpus(overrides, corpus_mappings, reusables=reusables)
        mappings = [m for m in corpus_mappings if m.artifact_id in needed_artifact_ids]
        wanted_map_keys = {mapping_package_key(m) for m in mappings}
        packages = [
            p for p in packages if not wanted_map_keys.isdisjoint(package_mapping_keys(p))
        ]
    else:
        mappings, packages = _load_mappings_and_packages(ir_dir, artifact_ids=needed_artifact_ids)
    maps_by_id = {m.artifact_id: m for m in mappings}
    pkg_by_key = {
        (
            package_mapping_key(p)[0],
            (p.package_name or "").strip().lower(),
            p.mapping_name.strip().lower(),
        ): p
        for p in packages
        if not p.multi_mapping
    }
    pkg_by_map = build_pkg_by_map(packages)

    cfg = ProjectConfig(
        target_dialect=target_dialect,
        schema_freeze=schema_freeze,
        packages_mode=args.packages_mode,
        max_fix_attempts=args.max_fix_attempts,
        state_db=Path(args.state_db),
        overrides=overrides,
    )
    allowed_hosts = [h.strip() for h in (args.allowed_api_hosts or "").split(",") if h.strip()]
    deterministic = DeterministicOdiEngine(reusable_mappings=reusables)
    if args.mode == "hybrid":
        llm_kwargs: dict[str, Any] = {
            "base_url": args.llm_base_url,
            "model": args.llm_model,
            "allowed_hosts": allowed_hosts or None,
            "allow_external_egress": args.allow_external_egress,
            "ca_bundle": args.ca_bundle,
            "timeout": args.llm_timeout,
            "redact_literals": args.redact_literals,
        }
        if reusables:
            llm_kwargs["reusable_mappings"] = reusables
        engine: Any = _lazy("HybridLlmEngine")(**llm_kwargs)
    else:
        engine = deterministic

    all_diags: list[ConversionDiagnostic] = []
    approved: list[tuple[Path, HierarchyProposal, MappingIR]] = []
    verified_by_file: dict[Path, VerifiedApproval] = {}
    rejected: list[dict[str, object]] = []
    anchor: TrustAnchor | None = None
    anchor_error = ""
    try:
        anchor = load_trust_anchor()
    except SignatureError as exc:
        anchor_error = f"approval signatures cannot be verified: {exc}"
    with StateLedger(Path(args.state_db)) as chain_ledger:
        chain_problems = chain_ledger.decision_chain_problems()
    for prop_file, prop in loaded_proposals:
        m = maps_by_id.get(prop.artifact_id)
        if m is None:
            raise FileNotFoundError(
                f"Mapping IR '{prop.artifact_id}' referenced by '{prop_file.name}' not found in '{ir_dir}'."
            )
        problem, verified = _approval_problem(
            prop,
            m,
            packages=packages,
            reusables=reusables,
            anchor=anchor,
            anchor_error=anchor_error,
            target_dialect=target_dialect,
            overrides=overrides,
        )
        if problem is None and chain_problems:
            problem = chain_problems[0]
        if problem or verified is None:
            problem = problem or "approval could not be verified"
            all_diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-GEN-010", source_artifact=m.artifact_id, message=f"{prop_file.name}: {problem}."
                )
            )
            rejected.append({"artifact_id": m.artifact_id, "status": "NOT_APPROVED", "reason": problem})
            continue
        verified_by_file[prop_file] = verified
        approved.append((prop_file, prop, m))

    skipped_approved = [item for item in approved if item[1].skip]
    approved = [item for item in approved if not item[1].skip]

    path_registry = NameRegistry(case_insensitive=True)
    model_name_registry = NameRegistry(case_insensitive=True)
    selector_registry = NameRegistry(case_insensitive=True)
    model_path_by_name: dict[str, str] = {}
    contested: set[str] = set()
    contested_selectors: set[str] = set()
    contested_diags_by_artifact: dict[str, list[ConversionDiagnostic]] = {}
    shared_rm_paths: set[str] = set()
    shared_staging_paths: set[str] = set()
    for _f, prop, m in approved:
        for pm in prop.models:
            norm_pm_path = Path(pm.relative_path).as_posix()
            if pm.layer == "staging":
                shared_staging_paths.add(norm_pm_path.lower())
            elif pm.layer == "intermediate" and pm.reusable_mapping:
                shared_rm_paths.add(norm_pm_path.lower())

        exclusive_paths = [
            Path(pm.relative_path).as_posix()
            for pm in prop.models
            if pm.layer != "staging" and not pm.reusable_mapping
        ]
        exclusive_paths += [Path(s.relative_path).as_posix() for s in prop.snapshots]
        exclusive_paths += [Path(o.manifest_path).as_posix() for o in prop.offload_tasks]
        exclusive_paths.append(Path(prop.cosmos_dag_path).as_posix())
        for norm_p in exclusive_paths:
            try:
                path_registry.register(norm_p, m.artifact_id)
            except NameCollisionError as exc:
                prev_owner = path_registry.owner_of(norm_p) or "unknown"
                contested.add(norm_p.lower())
                diag = ConversionDiagnostic.from_code(
                    "ODI-GEN-008",
                    source_artifact=m.artifact_id,
                    target_path=norm_p,
                    message=f"{exc} Nothing is written to '{norm_p}'.",
                )
                all_diags.append(diag)
                contested_diags_by_artifact.setdefault(prev_owner, []).append(diag)
                contested_diags_by_artifact.setdefault(m.artifact_id, []).append(diag)

        exclusive_named = [
            (pm.model_name, Path(pm.relative_path).as_posix())
            for pm in prop.models
            if pm.layer != "staging" and not pm.reusable_mapping
        ] + [(s.snapshot_name, Path(s.relative_path).as_posix()) for s in prop.snapshots]
        for obj_name, norm_p in exclusive_named:
            key_low = obj_name.strip().lower()
            try:
                model_name_registry.register(obj_name, m.artifact_id)
                model_path_by_name.setdefault(key_low, norm_p.lower())
            except NameCollisionError as exc:
                prev_owner = model_name_registry.owner_of(obj_name) or "unknown"
                prev_path = model_path_by_name.get(key_low)
                if prev_path:
                    contested.add(prev_path)
                already_flagged = norm_p.lower() in contested
                contested.add(norm_p.lower())
                if not already_flagged:
                    diag = ConversionDiagnostic.from_code(
                        "ODI-GEN-008",
                        source_artifact=m.artifact_id,
                        target_path=norm_p,
                        message=f"{exc} dbt model/snapshot names must be globally unique; nothing is written.",
                    )
                    all_diags.append(diag)
                    contested_diags_by_artifact.setdefault(prev_owner, []).append(diag)
                    contested_diags_by_artifact.setdefault(m.artifact_id, []).append(diag)

        for sel in prop.selectors:
            try:
                selector_registry.register(sel.name, m.artifact_id)
            except NameCollisionError as exc:
                prev_owner = selector_registry.owner_of(sel.name) or "unknown"
                contested_selectors.add(sel.name.strip().lower())
                diag = ConversionDiagnostic.from_code(
                    "ODI-GEN-008",
                    source_artifact=m.artifact_id,
                    target_path="selectors.yml",
                    message=f"{exc} Contested selector '{sel.name}' is omitted from selectors.yml.",
                )
                all_diags.append(diag)
                contested_diags_by_artifact.setdefault(prev_owner, []).append(diag)
                contested_diags_by_artifact.setdefault(m.artifact_id, []).append(diag)

    contested_packages: set[str] = set()
    for multi_pkg in (p for p in packages if p.multi_mapping):
        pkg_dag = package_dag_path(multi_pkg)
        owner = f"package {multi_pkg.artifact_id}"
        try:
            path_registry.register(pkg_dag, owner)
        except NameCollisionError as exc:
            contested_packages |= {owner, path_registry.owner_of(pkg_dag) or "unknown"}
            all_diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-GEN-008",
                    source_artifact=multi_pkg.artifact_id,
                    target_path=pkg_dag,
                    message=f"{exc} The package DAG is not written; rename one of them in ODI.",
                )
            )

    for diag, artifacts in _shared_task_model_diagnostics(
        [(m.artifact_id, prop) for _f, prop, m in approved]
    ):
        all_diags.append(diag)
        for aid in artifacts:
            contested_diags_by_artifact.setdefault(aid, []).append(diag)

    total_written = 0
    total_unchanged = 0
    skipped_human: list[str] = []
    cosmos_emitted = 0
    mappings_reused = 0
    reused_by_artifact: dict[str, bool] = {}
    conv_rows: list[dict[str, object]] = list(rejected)
    statuses: list[str] = []
    orphans: list[Path] = []
    run_log_path: Path | None = None

    default_prompt_ver, default_prompt_hash = prompt_pack_metadata()
    run_dbt_version = detect_dbt_version()
    state_db = Path(args.state_db)
    lock_timeout = _resolve_lock_timeout(getattr(args, "lock_timeout", None))
    lock_paths = [_state_lock_path(state_db)]
    if approved or dbt_dir.exists():
        lock_paths.append(_dbt_lock_path(dbt_dir))

    with (
        _acquire_workspace_locks(lock_paths, timeout_s=lock_timeout),
        StateLedger(state_db) as ledger,
        use_run_id_var(overrides.run_id_var),
    ):
        run_id = ledger.start_run(
            "convert",
            target_dialect=target_dialect,
            args={
                "proposal": str(proposal_arg),
                "dbt_dir": str(dbt_dir),
                "mode": args.mode,
                "schema_freeze": schema_freeze,
                "packages_mode": args.packages_mode,
            },
            dbt_version=run_dbt_version,
            prompt_version=default_prompt_ver,
            prompt_hash=default_prompt_hash,
        )
        approval_sha_by_artifact: dict[str, str] = {}
        for prop_file, prop, _m in [*skipped_approved, *approved]:
            verified = verified_by_file[prop_file]
            approval_sha_by_artifact[prop.artifact_id] = ledger.record_approval_decision(
                proposal_id=prop.proposal_id,
                payload=verified.request.text,
                signature=verified.signature,
                run_id=run_id,
            )
        run_log_path = _resolve_run_log_path(
            getattr(args, "run_log", None),
            run_id=run_id,
            dbt_dir=dbt_dir,
            state_db=state_db,
            allow_create_dbt_dir=bool(approved),
        )
        with RunLogger(run_log_path, run_id=run_id, command="convert") as run_logger:
            run_logger.log(
                "run_started",
                target_dialect=target_dialect,
                dbt_dir=str(dbt_dir),
                mode=args.mode,
                proposals_total=len(loaded_proposals),
                proposals_approved=len(approved),
                proposals_skipped=len(skipped_approved),
                proposals_rejected=len(rejected),
            )
            for rej in rejected:
                run_logger.log(
                    "proposal_rejected",
                    level="ERROR",
                    artifact_id=rej["artifact_id"],
                    reason=rej["reason"],
                )

            def _record_mapping_failure(
                m_item: MappingIR,
                exc: Exception,
                *,
                phase: str,
                engine_name: str,
                attempt: int = 1,
                latency_ms: int = 0,
                emitted_files: list[str] | None = None,
                prompt_tokens: int = 0,
                completion_tokens: int = 0,
                model_name: str | None = None,
                pver: str | None = None,
                phash: str | None = None,
                prior_diags: Sequence[ConversionDiagnostic] = (),
            ) -> None:
                if isinstance(exc, EgressBlockedError):
                    diag = exc.diagnostic
                    if diag.source_artifact != m_item.artifact_id:
                        diag = diag.model_copy(update={"source_artifact": m_item.artifact_id})
                elif isinstance(exc, NameCollisionError):
                    safe_msg = sanitize_diagnostic_text(str(exc)) or type(exc).__name__
                    diag = ConversionDiagnostic.from_code(
                        "ODI-GEN-008",
                        source_artifact=m_item.artifact_id,
                        message=safe_msg,
                    )
                else:
                    safe_msg = sanitize_diagnostic_text(str(exc)) or type(exc).__name__
                    diag = ConversionDiagnostic.from_code(
                        "ODI-INT-001",
                        source_artifact=m_item.artifact_id,
                        message=f"Internal conversion error in {phase} ({type(exc).__name__}): {safe_msg}",
                    )
                item_diags = [*prior_diags, diag]
                all_diags.extend(item_diags)
                statuses.append("FAILED")
                ledger.record_conversion(
                    run_id,
                    artifact_id=m_item.artifact_id,
                    attempt=attempt,
                    engine_name=engine_name,
                    status="FAILED",
                    files=list(emitted_files or []),
                    prompt_tokens=prompt_tokens,
                    completion_tokens=completion_tokens,
                    latency_ms=latency_ms,
                    model_name=model_name,
                    prompt_version=pver if pver is not None else default_prompt_ver,
                    prompt_hash=phash if phash is not None else default_prompt_hash,
                    dbt_dir=dbt_dir,
                    approval_sha256=approval_sha_by_artifact.get(m_item.artifact_id),
                )
                conv_rows.append(
                    {
                        "artifact_id": m_item.artifact_id,
                        "engine": engine_name,
                        "status": "FAILED",
                        "files_emitted": len(emitted_files or []),
                        "diagnostics": len(item_diags),
                    }
                )
                run_logger.log(
                    "mapping_failed",
                    level="ERROR",
                    artifact_id=m_item.artifact_id,
                    phase=phase,
                    engine=engine_name,
                    attempt=attempt,
                    error_type=type(exc).__name__,
                    diagnostic_code=diag.code,
                    message=diag.message,
                    latency_ms=latency_ms,
                    reused=False,
                )

            pre_items = [*skipped_approved, *approved]
            # Without an approved mapping, convert does not create the dbt folder.
            fingerprint = (
                tool_fingerprint([Path(__file__).resolve().parent, _resolve_templates_dir()])
                if args.reuse_results and pre_items and (approved or dbt_dir.exists())
                else ""
            )
            store = ResultStore(dbt_dir / ".odi2dbt" / "results")
            store_keys: dict[int, tuple[str, str]] = {}
            # (result or error, latency, reused) for each entry of pre_items
            pre_by_idx: dict[int, tuple[ConversionResult | Exception, int, bool]] = {}
            if fingerprint:
                run_key = [
                    fingerprint,
                    deterministic.name,
                    target_dialect,
                    input_key([cfg.model_dump(mode="json")]),
                    input_key([r.model_dump(mode="json") for r in reusables]),
                ]
                prop_keys: dict[Path, str] = {}
                for i, (prop_file, prop, m) in enumerate(pre_items):
                    if prop_file not in prop_keys:
                        prop_keys[prop_file] = input_key([prop.model_dump(mode="json")])
                    store_keys[i] = (
                        m.artifact_id,
                        input_key([*run_key, prop_keys[prop_file], m.model_dump(mode="json")]),
                    )
                    stored = decode_result(store.load(*store_keys[i]), m.artifact_id)
                    if stored is not None:
                        pre_by_idx[i] = (stored, 0, True)

            main_pid = os.getpid()

            def _precompute_det(
                item: tuple[Path, HierarchyProposal, MappingIR],
            ) -> tuple[ConversionResult | Exception, int]:
                _pf, p_item, m_item = item
                det_t0 = time.monotonic()
                try:
                    return deterministic.convert(m_item, p_item, cfg), _elapsed_ms(det_t0)
                except Exception as exc:
                    if os.getpid() != main_pid:
                        raise  # map_ordered runs the item again in the main process
                    return exc, _elapsed_ms(det_t0)

            to_convert = [i for i in range(len(pre_items)) if i not in pre_by_idx]
            converted = map_ordered(_precompute_det, [pre_items[i] for i in to_convert], jobs=jobs)
            for i, (pre_res, pre_ms) in zip(to_convert, converted, strict=True):
                pre_by_idx[i] = (pre_res, pre_ms, False)
                if (
                    i in store_keys
                    and not isinstance(pre_res, Exception)
                    and (payload := encode_result(pre_res)) is not None
                ):
                    store.save(*store_keys[i], payload)
            precomputed = [pre_by_idx[i] for i in range(len(pre_items))]
            precomputed_skipped = precomputed[: len(skipped_approved)]
            precomputed_approved = precomputed[len(skipped_approved) :]

            for (prop_file, prop, m), (pre_res, pre_ms, pre_reused) in zip(
                skipped_approved, precomputed_skipped, strict=True
            ):
                ledger.record_proposal_approval(
                    prop.proposal_id,
                    status=prop.status,
                    approved_by=verified_by_file[prop_file].principal,
                    approved_at=prop.approved_at,
                    approval_note=prop.approval_note,
                    approval_run_id=run_id,
                    artifact_id=prop.artifact_id,
                    proposal_path=str(prop_file),
                    preserve_existing_approver=True,
                )
                if isinstance(pre_res, Exception):
                    _record_mapping_failure(
                        m,
                        pre_res,
                        phase="convert",
                        engine_name=deterministic.name,
                        latency_ms=pre_ms,
                    )
                    continue
                skip_res, skip_ms = pre_res, pre_ms
                all_diags.extend(skip_res.diagnostics)
                statuses.append(skip_res.status)
                ledger.record_conversion(
                    run_id,
                    artifact_id=m.artifact_id,
                    attempt=1,
                    engine_name=skip_res.engine_name,
                    status=skip_res.status,
                    files=[],
                    prompt_tokens=0,
                    completion_tokens=0,
                    latency_ms=skip_ms,
                    model_name=None,
                    prompt_version=default_prompt_ver,
                    prompt_hash=default_prompt_hash,
                    dbt_dir=dbt_dir,
                    approval_sha256=approval_sha_by_artifact.get(m.artifact_id),
                )
                conv_rows.append(
                    {
                        "artifact_id": m.artifact_id,
                        "engine": skip_res.engine_name,
                        "status": skip_res.status,
                        "files_emitted": 0,
                        "diagnostics": len(skip_res.diagnostics),
                    }
                )
                mappings_reused += int(pre_reused)
                run_logger.log(
                    "mapping_skipped",
                    artifact_id=m.artifact_id,
                    engine=skip_res.engine_name,
                    status=skip_res.status,
                    latency_ms=skip_ms,
                    reused=pre_reused,
                )

            raw_runs: list[
                tuple[HierarchyProposal, MappingIR, ConversionResult, ConversionResult, bool, int]
            ] = []
            shared_rm_content: dict[str, tuple[str, str]] = {}
            shared_staging_content: dict[str, tuple[str, str]] = {}
            for (prop_file, prop, m), (pre_res, pre_ms, pre_reused) in zip(
                approved, precomputed_approved, strict=True
            ):
                ledger.record_proposal_approval(
                    prop.proposal_id,
                    status=prop.status,
                    approved_by=verified_by_file[prop_file].principal,
                    approved_at=prop.approved_at,
                    approval_note=prop.approval_note,
                    approval_run_id=run_id,
                    artifact_id=prop.artifact_id,
                    proposal_path=str(prop_file),
                    preserve_existing_approver=True,
                )
                item_t0 = time.monotonic() - pre_ms / 1000
                cur_engine_name = deterministic.name
                cur_model: str | None = None
                try:
                    if isinstance(pre_res, Exception):
                        raise pre_res
                    det_result, det_ms = pre_res, pre_ms
                    use_hybrid = False
                    if args.mode == "hybrid":
                        from odi2dbt.convert.llm_engine import has_sql_fixable_blocker

                        rec = assess_mapping(m, reusable_mappings=reusables)
                        route = rec.active_route or rec.route
                        use_hybrid = route == "HYBRID_LLM" or has_sql_fixable_blocker(det_result)
                    if use_hybrid:
                        cur_engine_name = getattr(engine, "name", "hybrid-llm")
                        cur_model = (
                            getattr(engine, "model", None)
                            or args.llm_model
                            or os.environ.get("LLM_MODEL")
                        )
                        hyb_t0 = time.monotonic()
                        result = engine.convert(m, prop, cfg)
                        conv_ms = _elapsed_ms(hyb_t0)
                    else:
                        result = det_result
                        conv_ms = det_ms
                    reused_by_artifact[m.artifact_id] = pre_reused and not use_hybrid
                    if args.mode == "agent-native":
                        result.engine_name = "agent-native-draft"
                    for gf in result.files:
                        rel_posix = Path(gf.relative_path).as_posix()
                        rel_low = rel_posix.lower()
                        if rel_low in shared_rm_paths:
                            prev = shared_rm_content.get(rel_low)
                            if prev is not None and prev[1] != gf.content:
                                contested.add(rel_low)
                                diag = ConversionDiagnostic.from_code(
                                    "ODI-GEN-008",
                                    source_artifact=m.artifact_id,
                                    target_path=rel_posix,
                                    message=(
                                        f"Shared reusable model {rel_posix} has different SQL in {prev[0]} "
                                        f"and {m.artifact_id}; nothing is written to it."
                                    ),
                                )
                                all_diags.append(diag)
                                contested_diags_by_artifact.setdefault(prev[0], []).append(diag)
                                contested_diags_by_artifact.setdefault(m.artifact_id, []).append(diag)
                            else:
                                shared_rm_content.setdefault(rel_low, (m.artifact_id, gf.content))
                        elif rel_low in shared_staging_paths:
                            prev = shared_staging_content.get(rel_low)
                            if prev is not None and prev[1] != gf.content:
                                contested.add(rel_low)
                                diag = ConversionDiagnostic.from_code(
                                    "ODI-GEN-008",
                                    source_artifact=m.artifact_id,
                                    target_path=rel_posix,
                                    message=(
                                        f"Shared staging model {rel_posix} has different SQL in {prev[0]} "
                                        f"and {m.artifact_id}; nothing is written to it."
                                    ),
                                )
                                all_diags.append(diag)
                                contested_diags_by_artifact.setdefault(prev[0], []).append(diag)
                                contested_diags_by_artifact.setdefault(m.artifact_id, []).append(diag)
                            else:
                                shared_staging_content.setdefault(rel_low, (m.artifact_id, gf.content))
                        elif gf.file_kind == "seed_csv":
                            prev = shared_staging_content.get(rel_low)
                            if prev is not None and prev[1] != gf.content:
                                contested.add(rel_low)
                                diag = ConversionDiagnostic.from_code(
                                    "ODI-GEN-008",
                                    source_artifact=m.artifact_id,
                                    target_path=rel_posix,
                                    message=(
                                        f"Shared seed CSV {rel_posix} has different columns in {prev[0]} "
                                        f"and {m.artifact_id}; nothing is written to it."
                                    ),
                                )
                                all_diags.append(diag)
                                contested_diags_by_artifact.setdefault(prev[0], []).append(diag)
                                contested_diags_by_artifact.setdefault(m.artifact_id, []).append(diag)
                            else:
                                shared_staging_content.setdefault(rel_low, (m.artifact_id, gf.content))
                except Exception as exc:
                    _record_mapping_failure(
                        m,
                        exc,
                        phase="convert",
                        engine_name=cur_engine_name,
                        attempt=1,
                        latency_ms=_elapsed_ms(item_t0),
                        model_name=cur_model,
                    )
                    continue
                raw_runs.append((prop, m, result, det_result, use_hybrid, conv_ms))

            emitted_model_registry = NameRegistry(case_insensitive=True)
            emitted_dag_registry = (
                emitted_model_registry
                if dags_root == dbt_dir
                else NameRegistry(case_insensitive=True)
            )

            def _is_shared_generated_file(gf: GeneratedFile) -> bool:
                rel_low = Path(gf.relative_path).as_posix().lower()
                if gf.file_kind == "seed_csv":
                    return True
                if rel_low in shared_staging_paths or rel_low in shared_rm_paths:
                    return True
                return gf.file_kind == "data_test" and Path(gf.relative_path).name.lower().startswith(
                    "fk_src_"
                )

            def _emit_mapping_files(
                res: ConversionResult, *, proposal: HierarchyProposal, artifact_id: str
            ) -> EmitSummary:
                enforce_blocking_markers(res, proposal)
                allowed = [
                    f
                    for f in res.files
                    if Path(f.relative_path).as_posix().lower() not in contested
                ]
                exclusive = [f for f in allowed if not _is_shared_generated_file(f)]
                shared = [f for f in allowed if _is_shared_generated_file(f)]
                combined = emit_files(
                    dbt_dir,
                    exclusive,
                    force=args.force,
                    source_artifact=artifact_id,
                    name_registry=emitted_model_registry,
                )
                if shared:
                    shared_sum = emit_files(
                        dbt_dir,
                        shared,
                        force=args.force,
                        source_artifact=artifact_id,
                    )
                    combined.files_written.extend(shared_sum.files_written)
                    combined.files_unchanged.extend(shared_sum.files_unchanged)
                    combined.files_skipped_human_edit.extend(shared_sum.files_skipped_human_edit)
                    combined.files_preserved_seeds.extend(shared_sum.files_preserved_seeds)
                    combined.diagnostics.extend(shared_sum.diagnostics)
                return combined

            requested_runs: list[
                tuple[HierarchyProposal, MappingIR, ConversionResult, ConversionResult, EmitSummary, bool, int]
            ] = []
            for prop, m, result, det_result, use_hybrid, conv_ms in raw_runs:
                emit_t0 = time.monotonic()
                try:
                    dbt_summary = _emit_mapping_files(result, proposal=prop, artifact_id=m.artifact_id)
                except Exception as exc:
                    _record_mapping_failure(
                        m,
                        exc,
                        phase="emit",
                        engine_name=result.engine_name,
                        attempt=1,
                        latency_ms=conv_ms + _elapsed_ms(emit_t0),
                        prompt_tokens=result.prompt_tokens,
                        completion_tokens=result.completion_tokens,
                        prior_diags=result.diagnostics,
                    )
                    continue
                requested_runs.append((prop, m, result, det_result, dbt_summary, use_hybrid, conv_ms))

            pre_shared_inputs = [
                (prop, m, result if result.shared else det_result)
                for prop, m, result, det_result, _dbt_summary, _use_h, _ms in requested_runs
            ]
            pre_written: set[Path] = set()
            if (
                pre_shared_inputs
                and any(use_h for *_rest, use_h, _ms in requested_runs)
                and cfg.max_fix_attempts > 0
            ):
                pre_shared_files, _, _ = _merge_shared_yaml(pre_shared_inputs, dbt_dir=dbt_dir)
                pre_vars, _, _ = _merge_vars(pre_shared_inputs)
                pre_vars.update({odi_var_name(k): v for k, v in overrides.var_defaults.items()})
                if overrides.run_id_var:
                    pre_vars.setdefault(overrides.run_id_var, 0)
                pre_scaffold = build_dbt_project_scaffold_files(
                    [p for p, _, _ in pre_shared_inputs],
                    packages_mode=args.packages_mode,
                    vars_dict=pre_vars,
                    skip_selectors=contested_selectors,
                )
                pre_candidates = [
                    sf
                    for sf in (pre_scaffold + pre_shared_files)
                    if Path(sf.relative_path) != Path("packages.yml") or not (dbt_dir / Path(sf.relative_path)).exists()
                ]
                pre_merged, _ = merge_with_existing_project_files(dbt_dir, pre_candidates, force=False)
                if pre_merged:
                    pre_summary = emit_files(dbt_dir, pre_merged, force=False, source_artifact="project")
                    pre_written.update(pre_summary.files_written)
                    total_written += len(pre_summary.files_written)
                if args.packages_mode == "local":
                    install_vendored_packages(dbt_dir)

            single_requested = len(requested_runs) == 1
            completed_runs: list[
                tuple[HierarchyProposal, MappingIR, ConversionResult, ConversionResult, EmitSummary, int, bool, int]
            ] = []
            for prop, m, result, det_result, dbt_summary, use_hybrid, conv_ms in requested_runs:
                attempt = 1
                try:
                    if (
                        use_hybrid
                        and cfg.max_fix_attempts > 0
                        and not any(d.code == "ODI-SEC-007" for d in result.diagnostics)
                    ):
                        while True:
                            own_files = [
                                f
                                for f in result.files
                                if Path(f.relative_path).as_posix().lower() not in contested
                            ]
                            static_rep = _lazy("validate_dbt_project_static")(
                                dbt_dir,
                                target_dialect=target_dialect,
                                mappings=[m],
                                schema_freeze=schema_freeze,
                                packages_mode=args.packages_mode,
                                only_files=[Path(f.relative_path) for f in own_files],
                            )
                            fixable = _fixable_errors(
                                static_rep.diagnostics,
                                dbt_dir=dbt_dir,
                                files=own_files,
                                artifact_id=m.artifact_id,
                            )
                            dbt_fixable: list[ConversionDiagnostic] = []
                            pkg_bad = any(
                                d.code == "ODI-VAL-007"
                                and d.target_path is not None
                                and Path(d.target_path).name in ("packages.yml", "dependencies.yml")
                                for d in static_rep.diagnostics
                            )
                            unfixable_ir_err = any(
                                d.severity == ErrorSeverity.ERROR
                                and d.target_path is None
                                and not d.fixable_by_regeneration
                                and d.source_artifact == m.artifact_id
                                for d in static_rep.diagnostics
                            )
                            if (
                                not fixable
                                and not pkg_bad
                                and not unfixable_ir_err
                                and _lazy("find_dbt_executable")() is not None
                            ):
                                dbt_fixable = _dbt_compile_fix_errors(
                                    dbt_dir, files=own_files, single_mapping=single_requested
                                )
                                fixable = dbt_fixable
                            if not fixable:
                                break
                            if attempt > cfg.max_fix_attempts:
                                if dbt_fixable:
                                    result.diagnostics.extend(dbt_fixable)
                                    result.status = "PARTIAL"
                                break
                            attempt += 1
                            fix_t0 = time.monotonic()
                            result = engine.fix(m, result, fixable, cfg)
                            conv_ms += _elapsed_ms(fix_t0)
                            dbt_summary = _emit_mapping_files(result, proposal=prop, artifact_id=m.artifact_id)
                            if any(d.code == "ODI-SEC-007" for d in result.diagnostics):
                                break
                except Exception as exc:
                    fix_model = (
                        getattr(engine, "model", None)
                        or args.llm_model
                        or os.environ.get("LLM_MODEL")
                        if use_hybrid
                        else None
                    )
                    _record_mapping_failure(
                        m,
                        exc,
                        phase="fix",
                        engine_name=result.engine_name,
                        attempt=attempt,
                        latency_ms=conv_ms,
                        emitted_files=[str(p) for p in dbt_summary.files_written],
                        prompt_tokens=result.prompt_tokens,
                        completion_tokens=result.completion_tokens,
                        model_name=fix_model,
                        prior_diags=result.diagnostics + dbt_summary.diagnostics,
                    )
                    continue

                completed_runs.append((prop, m, result, det_result, dbt_summary, attempt, use_hybrid, conv_ms))

            shared_inputs = [
                (prop, m, result if result.shared else det_result)
                for prop, m, result, det_result, _dbt_summary, _attempt, _use_h, _ms in completed_runs
            ]
            extra_errors_by_artifact: dict[str, list[ConversionDiagnostic]] = {
                aid: list(ds) for aid, ds in contested_diags_by_artifact.items()
            }
            project_errors: list[ConversionDiagnostic] = []
            project_diags: list[ConversionDiagnostic] = []
            final_project_files: list[GeneratedFile] = []
            if shared_inputs:
                shared_files, shared_diags, shared_affected = _merge_shared_yaml(shared_inputs, dbt_dir=dbt_dir)
                vars_dict, var_diags, var_affected = _merge_vars(shared_inputs)
                vars_dict.update({odi_var_name(k): v for k, v in overrides.var_defaults.items()})
                if overrides.run_id_var:
                    vars_dict.setdefault(overrides.run_id_var, 0)
                scaffold = build_dbt_project_scaffold_files(
                    [p for p, _, _ in shared_inputs],
                    packages_mode=args.packages_mode,
                    vars_dict=vars_dict,
                    skip_selectors=contested_selectors,
                )
                merged_project_files, merge_diags = merge_with_existing_project_files(
                    dbt_dir,
                    scaffold + shared_files,
                    force=args.force,
                )
                final_project_files = merged_project_files
                summary = emit_files(dbt_dir, merged_project_files, force=args.force, source_artifact="project")
                pkg_diags = install_vendored_packages(dbt_dir) if args.packages_mode == "local" else []
                project_diags.extend(shared_diags + var_diags + merge_diags + summary.diagnostics + pkg_diags)
                total_written += sum(1 for p in summary.files_written if p not in pre_written)
                total_unchanged += sum(1 for p in summary.files_unchanged if p not in pre_written)
                skipped_human += [str(p) for p in summary.files_skipped_human_edit]
                for diag in shared_diags:
                    if diag.severity == ErrorSeverity.ERROR:
                        for aid in shared_affected.get(id(diag), (diag.source_artifact,)):
                            extra_errors_by_artifact.setdefault(aid, []).append(diag)
                for diag in var_diags:
                    if diag.severity == ErrorSeverity.ERROR:
                        for aid in var_affected.get(id(diag), (diag.source_artifact,)):
                            extra_errors_by_artifact.setdefault(aid, []).append(diag)
                project_errors.extend(
                    d for d in (*summary.diagnostics, *pkg_diags) if d.severity == ErrorSeverity.ERROR
                )
                sec_diags = escaped_jinja_diagnostics(merged_project_files, source_artifact="project")
                project_diags.extend(sec_diags)
                project_errors.extend(sec_diags)

            staging_dag_paths: list[str] = []
            if any(dbt_group_slice(run[0])[1] for run in completed_runs):
                staging_dag = build_shared_staging_dag_file(
                    _shared_staging_dag_rel_path(separate_dags_dir=dags_root != dbt_dir),
                    **_dag_deployment_kwargs(args),
                )
                staging_summary = emit_files(
                    dags_root,
                    [staging_dag],
                    force=args.force,
                    source_artifact="shared_staging",
                    name_registry=emitted_dag_registry,
                )
                project_diags.extend(staging_summary.diagnostics)
                total_written += len(staging_summary.files_written)
                total_unchanged += len(staging_summary.files_unchanged)
                skipped_human += [str(p) for p in staging_summary.files_skipped_human_edit]
                staging_dag_paths = [str(p) for p in staging_summary.files_written]

            package_dag_files, package_dag_diags = _build_package_dags(
                [
                    p
                    for p in packages
                    if p.multi_mapping and f"package {p.artifact_id}" not in contested_packages
                ],
                converted={
                    run[1].artifact_id: run[0]
                    for run in completed_runs
                    if Path(run[0].cosmos_dag_path).as_posix().lower() not in contested
                },
                loaded=[prop for _pf, prop in loaded_proposals],
                sibling_dir=proposal_arg.parent if proposal_arg.is_file() else None,
                dags_root=dags_root,
                separate_dags_dir=dags_root != dbt_dir,
                run_id_var=overrides.run_id_var,
            )
            project_diags.extend(package_dag_diags)
            package_dag_paths: dict[tuple[str, str], list[str]] = {}
            for multi_pkg, pkg_dag_file in package_dag_files:
                pkg_summary = emit_files(
                    dags_root,
                    [pkg_dag_file],
                    force=args.force,
                    source_artifact=multi_pkg.artifact_id,
                    name_registry=emitted_dag_registry,
                )
                project_diags.extend(pkg_summary.diagnostics)
                total_written += len(pkg_summary.files_written)
                total_unchanged += len(pkg_summary.files_unchanged)
                skipped_human += [str(p) for p in pkg_summary.files_skipped_human_edit]
                cosmos_emitted += len(pkg_summary.files_written) + len(pkg_summary.files_unchanged)
                for key in package_mapping_keys(multi_pkg):
                    package_dag_paths[key] = [str(p) for p in pkg_summary.files_written]

            used_hybrid_packs: set[str] = set()
            used_models: list[str] = []
            total_in_tokens = 0
            total_out_tokens = 0
            for prop, m, result, _det_result, dbt_summary, attempt, use_hybrid, conv_ms in completed_runs:
                if use_hybrid:
                    item_packs = ["convert_hybrid.yml"]
                    if attempt > 1:
                        item_packs.append("fix_dbt_errors.yml")
                    used_hybrid_packs.update(item_packs)
                    item_pver, item_phash = prompt_pack_metadata(item_packs)
                    item_model: str | None = (
                        getattr(engine, "model", None)
                        or args.llm_model
                        or os.environ.get("LLM_MODEL")
                    )
                    if item_model:
                        used_models.append(item_model)
                else:
                    item_pver, item_phash = default_prompt_ver, default_prompt_hash
                    item_model = None
                total_in_tokens += max(0, int(result.prompt_tokens))
                total_out_tokens += max(0, int(result.completion_tokens))

                dag_t0 = time.monotonic()
                try:
                    folder_key = mapping_folder_key(m)
                    pkg_name_key = (prop.package_name or m.package_name or "").strip().lower()
                    pkg = pkg_by_key.get((folder_key, pkg_name_key, m.mapping_name.strip().lower())) or (
                        pkg_by_map.get(mapping_package_key(m)) if pkg_name_key else None
                    )
                    dag_diags = [
                        *result.diagnostics,
                        *dbt_summary.diagnostics,
                        *extra_errors_by_artifact.get(m.artifact_id, ()),
                        *project_errors,
                    ]
                    dag_norm = Path(prop.cosmos_dag_path).as_posix().lower()
                    pkg_dag_diags = cosmos_dag_diagnostics(
                        m,
                        prop,
                        package=pkg,
                        conversion_status=result.status,
                        diagnostics=dag_diags,
                    )
                    if dag_norm not in contested:
                        dag_file = build_cosmos_dag_file(
                            m,
                            prop,
                            package=pkg,
                            **_dag_deployment_kwargs(args),
                            conversion_status=result.status,
                            diagnostics=dag_diags,
                            run_id_var=overrides.run_id_var,
                            name_registry=emitted_dag_registry,
                        )
                        if dags_root != dbt_dir:
                            dag_file = GeneratedFile(
                                relative_path=_dag_out_rel_path(prop, separate_dags_dir=True),
                                content=dag_file.content,
                                file_kind=dag_file.file_kind,
                            )
                        dag_summary = emit_files(
                            dags_root,
                            [dag_file],
                            force=args.force,
                            source_artifact=m.artifact_id,
                            name_registry=emitted_dag_registry,
                        )
                    else:
                        dag_summary = EmitSummary()
                except Exception as exc:
                    _record_mapping_failure(
                        m,
                        exc,
                        phase="cosmos_dag",
                        engine_name=result.engine_name,
                        attempt=attempt,
                        latency_ms=conv_ms + _elapsed_ms(dag_t0),
                        emitted_files=[str(p) for p in dbt_summary.files_written],
                        prompt_tokens=result.prompt_tokens,
                        completion_tokens=result.completion_tokens,
                        model_name=item_model,
                        pver=item_pver,
                        phash=item_phash,
                        prior_diags=result.diagnostics + dbt_summary.diagnostics,
                    )
                    continue

                diags = (
                    result.diagnostics
                    + dbt_summary.diagnostics
                    + pkg_dag_diags
                    + dag_summary.diagnostics
                )
                all_diags.extend(diags)
                statuses.append(result.status)
                total_written += len(dbt_summary.files_written) + len(dag_summary.files_written)
                total_unchanged += len(dbt_summary.files_unchanged) + len(dag_summary.files_unchanged)
                skipped_human += [str(p) for p in dbt_summary.files_skipped_human_edit + dag_summary.files_skipped_human_edit]
                cosmos_emitted += len(dag_summary.files_written) + len(dag_summary.files_unchanged)

                emitted_paths = [
                    str(p)
                    for p in (
                        dbt_summary.files_written
                        + dbt_summary.files_preserved_seeds
                        + dag_summary.files_written
                    )
                ]
                if dbt_group_slice(prop)[1]:
                    emitted_paths += staging_dag_paths
                emitted_paths += package_dag_paths.get(mapping_package_key(m), [])
                ledger.record_conversion(
                    run_id,
                    artifact_id=m.artifact_id,
                    attempt=attempt,
                    engine_name=result.engine_name,
                    status=result.status,
                    files=emitted_paths,
                    prompt_tokens=result.prompt_tokens,
                    completion_tokens=result.completion_tokens,
                    latency_ms=conv_ms,
                    model_name=item_model,
                    prompt_version=item_pver,
                    prompt_hash=item_phash,
                    dbt_dir=dbt_dir,
                    approval_sha256=approval_sha_by_artifact.get(m.artifact_id),
                )
                conv_rows.append(
                    {
                        "artifact_id": m.artifact_id,
                        "engine": result.engine_name,
                        "status": result.status,
                        "files_emitted": len(result.files),
                        "diagnostics": len(diags),
                    }
                )
                was_reused = reused_by_artifact.get(m.artifact_id, False)
                mappings_reused += int(was_reused)
                run_logger.log(
                    "mapping_converted",
                    level="INFO" if result.status == "CONVERTED" else "WARNING",
                    artifact_id=m.artifact_id,
                    engine=result.engine_name,
                    status=result.status,
                    attempt=attempt,
                    files_written=len(dbt_summary.files_written) + len(dag_summary.files_written),
                    files_unchanged=len(dbt_summary.files_unchanged) + len(dag_summary.files_unchanged),
                    files_skipped_human_edit=len(
                        dbt_summary.files_skipped_human_edit + dag_summary.files_skipped_human_edit
                    ),
                    diagnostics_count=len(diags),
                    latency_ms=conv_ms,
                    reused=was_reused,
                )

            all_diags.extend(project_diags)

            if (approved or skipped_approved) and dbt_dir.is_dir():
                expected_rel_paths: set[Path] = set()
                for prop, _m, result, _det, _dbt_sum, _att, _use_h, _ms in completed_runs:
                    for gf in result.files:
                        expected_rel_paths.add(Path(gf.relative_path))
                    if dags_root == dbt_dir:
                        expected_rel_paths.update(_dag_paths(prop))
                staging_rel = _shared_staging_dag_rel_path(separate_dags_dir=dags_root != dbt_dir)
                if dags_root == dbt_dir:
                    expected_rel_paths.add(staging_rel)
                elif dags_root.is_relative_to(dbt_dir):
                    expected_rel_paths.add((dags_root / staging_rel).relative_to(dbt_dir))
                for gf in final_project_files:
                    expected_rel_paths.add(Path(gf.relative_path))
                for _pf, prop in loaded_proposals:
                    expected_rel_paths.update(
                        _expected_paths_for_proposal(
                            prop,
                            include_dag=(dags_root == dbt_dir),
                            include_skipped=False,
                        )
                    )
                expected_rel_paths.update(
                    _external_dag_paths_under_dbt_dir(
                        [prop for _pf, prop in loaded_proposals], dbt_dir=dbt_dir, dags_root=dags_root
                    )
                )
                if proposal_arg.is_file():
                    skipped_ids = {m_item.artifact_id for _, _, m_item in skipped_approved}
                    for sib in sorted(proposal_arg.parent.glob("*.yml")):
                        if sib.resolve() == proposal_arg or not sib.is_file():
                            continue
                        try:
                            sib_prop = HierarchyProposal.from_yaml(sib)
                        except Exception:
                            continue
                        expected_rel_paths.update(
                            _expected_paths_for_proposal(
                                sib_prop,
                                include_dag=(dags_root == dbt_dir),
                                include_skipped=False,
                            )
                        )
                        expected_rel_paths.update(
                            _external_dag_paths_under_dbt_dir([sib_prop], dbt_dir=dbt_dir, dags_root=dags_root)
                        )
                    for aid, rel_paths in ledger.latest_conversion_files().items():
                        if aid in skipped_ids:
                            continue
                        root_resolved = dbt_dir.expanduser().resolve()
                        for raw in rel_paths:
                            p = Path(raw)
                            if p.is_absolute():
                                try:
                                    rel = p.resolve().relative_to(root_resolved)
                                except ValueError:
                                    continue
                            else:
                                rel = p
                            expected_rel_paths.add(rel)
                orphans = find_orphaned_files(dbt_dir, expected_rel_paths)
                if orphans:
                    all_diags.extend(_orphan_diagnostics(dbt_dir, orphans))
                    run_logger.log(
                        "orphaned_files_detected",
                        level="WARNING",
                        count=len(orphans),
                        paths=[p.as_posix() for p in orphans],
                    )

            ledger.record_diagnostics(run_id, all_diags)
            errors = [d for d in all_diags if d.severity.value == "ERROR"]
            ok = (
                not errors
                and not skipped_human
                and not rejected
                and all(s in ("CONVERTED", "SKIPPED") for s in statuses)
            )
            if used_hybrid_packs:
                run_pver, run_phash = prompt_pack_metadata(sorted(used_hybrid_packs))
            else:
                run_pver, run_phash = default_prompt_ver, default_prompt_hash
            latency_ms = _elapsed_ms(t0)
            ledger.finish_run(
                run_id,
                status="COMPLETED" if ok else "FAILED",
                dbt_version=run_dbt_version,
                prompt_version=run_pver,
                prompt_hash=run_phash,
                model_name=used_models[0] if used_models else None,
                input_tokens=total_in_tokens,
                output_tokens=total_out_tokens,
                latency_ms=latency_ms,
            )
            run_logger.log(
                "run_finished",
                level="INFO" if ok else "ERROR",
                status="COMPLETED" if ok else "FAILED",
                result="OK" if ok else "FAILED",
                files_written=total_written,
                files_unchanged=total_unchanged,
                files_skipped_human_edit=len(skipped_human),
                orphaned_files_count=len(orphans),
                errors_count=len(errors),
                latency_ms=latency_ms,
                exit_code=0 if ok else 1,
            )
    payload = {
        "run_id": run_id,
        "result": "OK" if ok else "FAILED",
        "dbt_dir": str(dbt_dir),
        "run_log": str(run_log_path) if run_log_path is not None else "-",
        "target_dialect": target_dialect,
        "schema_freeze": schema_freeze,
        "packages_mode": args.packages_mode,
        "files_written": total_written,
        "files_unchanged": total_unchanged,
        "files_skipped_human_edit": len(skipped_human),
        "skipped_human_edit_paths": "|".join(skipped_human),
        "cosmos_dags_emitted": cosmos_emitted,
        "mappings_reused": mappings_reused,
        "orphaned_files_count": len(orphans),
        "orphaned_files": [p.as_posix() for p in orphans],
        "conversions": conv_rows,
        "diagnostics": [d.to_row() for d in all_diags],
    }
    if args.mode == "agent-native":
        payload["next_step"] = (
            "Refine every TODO(odi2dbt) block with `odi2dbt inspect --mapping <name>`, then run validate."
        )
    print(
        format_output(
            payload,
            args.format,
            fields=_parse_fields(args.fields),
            list_keys=("conversions", "diagnostics"),
        )
    )
    return 0 if ok else 1


def _cmd_inspect(args: argparse.Namespace) -> int:
    ir_dir = Path(args.ir_dir).expanduser().resolve()
    mappings, _ = _load_mappings_and_packages(ir_dir)
    reusables = _load_reusable_mappings(ir_dir)
    want = args.mapping.strip().lower()
    target = next(
        (
            m
            for m in mappings
            if m.artifact_id.strip().lower() == want or m.mapping_name.strip().lower() == want
        ),
        None,
    )
    if target is None:
        raise FileNotFoundError(f"Mapping '{args.mapping}' not found in '{ir_dir}'.")

    redactor = LiteralRedactor() if args.redact_literals else None
    chunked = chunk_mapping_ir(target, max_input_tokens=args.max_input_tokens, redactor=redactor)
    graph = build_component_graph(target)
    rec = assess_mapping(target, reusable_mappings=reusables)
    payload = {
        "mapping": target.mapping_name,
        "package": target.package_name or "-",
        "folder": target.folder_name or target.project_name or "DEFAULT",
        "complexity_tier": rec.complexity_tier,
        "route": rec.route,
        "estimated_tokens": chunked.estimated_tokens,
        "chunks_count": len(chunked.chunks),
        "redacted_literals": redactor.mapping_count if redactor else 0,
        "topo_order": graph.topo_order,
        "fanout_components": graph.fanout_components,
        "kms": rec.kms,
        "pruned_ir": chunked.chunks[0],
        "diagnostics": [d.to_row() for d in chunked.diagnostics],
    }
    print(format_output(payload, args.format, fields=_parse_fields(args.fields)))
    return 0


def _cmd_validate(args: argparse.Namespace) -> int:
    t0 = time.monotonic()
    jobs = resolve_jobs(args.jobs)
    schema_freeze = _coerce_bool_flag(args.schema_freeze, flag="--schema-freeze")
    target_dialect = normalize_dialect(args.target_dialect)
    _check_packages_mode(args)
    dbt_dir = Path(args.dbt_dir).expanduser().resolve()
    profiles_dir = Path(args.profiles_dir).expanduser().resolve() if args.profiles_dir else None
    airflow_dags_dir = (
        Path(args.airflow_dags_dir).expanduser().resolve() if args.airflow_dags_dir else None
    )
    if airflow_dags_dir is not None and not airflow_dags_dir.is_dir():
        raise FileNotFoundError(f"Airflow DAG directory not found: {args.airflow_dags_dir}")
    state_db = Path(args.state_db)
    mappings: list[MappingIR] = []
    packages: list[PackageIR] = []
    reusables: list[MappingIR] = []
    ir_dir = Path(args.ir_dir).expanduser().resolve() if args.ir_dir else None
    if ir_dir is not None and (ir_dir / "mappings").is_dir():
        mappings, packages = _load_mappings_and_packages(ir_dir)
        reusables = _load_reusable_mappings(ir_dir)
    overrides = OverridesConfig.load(
        Path(args.overrides) if args.overrides else None, required=bool(args.overrides)
    )
    ambiguous_fc: set[str] = set()
    if mappings and _overrides_have_entries(overrides):
        ambiguous_fc = _validate_overrides_against_corpus(overrides, mappings, reusables=reusables)

    lock_timeout = _resolve_lock_timeout(getattr(args, "lock_timeout", None))
    lock_paths = [_state_lock_path(state_db)]
    if dbt_dir.is_dir():
        lock_paths.append(_dbt_lock_path(dbt_dir))

    orphans: list[Path] = []
    run_log_path: Path | None = None
    with (
        _acquire_workspace_locks(lock_paths, timeout_s=lock_timeout),
        StateLedger(state_db) as ledger,
    ):
        prompt_ver, prompt_hash = prompt_pack_metadata()
        run_id = ledger.start_run(
            "validate",
            target_dialect=target_dialect,
            args={
                "dbt_dir": str(dbt_dir),
                "airflow_dags_dir": str(airflow_dags_dir) if airflow_dags_dir is not None else None,
                "offline_stubs": args.offline_stubs,
                "profiles_dir": str(profiles_dir) if profiles_dir else None,
                "dbt_compile": args.dbt_compile,
                "recce": args.recce,
            },
            dbt_version=detect_dbt_version(args.dbt_executable),
            prompt_version=prompt_ver,
            prompt_hash=prompt_hash,
        )
        run_log_path = _resolve_run_log_path(
            getattr(args, "run_log", None),
            run_id=run_id,
            dbt_dir=dbt_dir if dbt_dir.is_dir() else None,
            state_db=state_db,
            allow_create_dbt_dir=False,
        )
        with RunLogger(run_log_path, run_id=run_id, command="validate") as run_logger:
            run_logger.log(
                "run_started",
                target_dialect=target_dialect,
                dbt_dir=str(dbt_dir),
                airflow_dags_dir=str(airflow_dags_dir) if airflow_dags_dir is not None else None,
                offline_stubs=args.offline_stubs,
                profiles_dir=str(profiles_dir) if profiles_dir else None,
                dbt_compile=args.dbt_compile,
                recce=args.recce,
                schema_freeze=schema_freeze,
            )
            static_rep = _lazy("validate_dbt_project_static")(
                dbt_dir,
                target_dialect=target_dialect,
                mappings=mappings or None,
                schema_freeze=schema_freeze,
                model_name_overrides=dict(overrides.model_name_overrides),
                packages_mode=args.packages_mode,
                airflow_dags_dir=airflow_dags_dir,
                jobs=jobs,
            )
            dbt_rep = _lazy("validate_dbt_compile")(
                dbt_dir,
                offline_stubs=args.offline_stubs,
                profiles_dir=profiles_dir,
                dbt_executable=args.dbt_executable,
                command="parse",
                timeout_s=args.timeout,
            )
            compile_rep = (
                _lazy("validate_dbt_compile")(
                    dbt_dir,
                    offline_stubs=args.offline_stubs,
                    profiles_dir=profiles_dir,
                    dbt_executable=args.dbt_executable,
                    command="compile",
                    timeout_s=args.timeout,
                )
                if args.dbt_compile and dbt_rep.passed
                else None
            )
            if args.recce:
                from odi2dbt.validate.recce_runner import run_recce_checks

                recce_rep = run_recce_checks(dbt_dir, timeout_s=args.timeout)
            else:
                recce_rep = None

            gates: dict[str, str] = {
                "static": static_rep.static_status,
                "schema_freeze": static_rep.schema_freeze_status,
                "dbt_parse": dbt_rep.status,
                "dbt_compile": "SKIPPED",
            }
            all_diags: list[ConversionDiagnostic] = list(static_rep.diagnostics) + list(dbt_rep.diagnostics)
            if args.dbt_compile:
                if compile_rep is None:
                    gates["dbt_compile"] = "NOT_RUN"
                    all_diags.append(
                        ConversionDiagnostic.from_code(
                            "ODI-VAL-005",
                            source_artifact=str(dbt_dir),
                            message="NOT_RUN: dbt compile was requested but dbt parse did not pass.",
                        )
                    )
                else:
                    gates["dbt_compile"] = compile_rep.status
                    all_diags.extend(compile_rep.diagnostics)
            if recce_rep is not None:
                gates["recce"] = recce_rep.status
                all_diags.extend(recce_rep.diagnostics)

            provenance_roots = [dbt_dir]
            if airflow_dags_dir is not None and not airflow_dags_dir.is_relative_to(dbt_dir):
                provenance_roots.append(airflow_dags_dir)
            provenance_diags = [d for r in provenance_roots for d in check_provenance_hashes(r)[1]]
            all_diags.extend(provenance_diags)
            gates["provenance"] = "FAIL" if provenance_diags else "PASS"

            if dag_manifests.collect_dag_files(dbt_dir, airflow_dags_dir):
                if dbt_rep.passed:
                    slice_diags = _dag_slice_diagnostics(dbt_dir, airflow_dags_dir)
                    all_diags.extend(slice_diags)
                    gates["dag_manifests"] = "FAIL" if slice_diags else "PASS"
                else:
                    gates["dag_manifests"] = "NOT_RUN"

            if dbt_dir.is_dir():
                expected_rel_paths: set[Path] | None = None
                if mappings:
                    expected_rel_paths = {
                        Path("dbt_project.yml"),
                        Path("packages.yml"),
                        Path("selectors.yml"),
                    }
                    pkg_by_map = build_pkg_by_map(packages)
                    reusable_usage_counts = count_reusable_callers(
                        mappings, ReusableMappingIndex(reusables)
                    )
                    for m in mappings:
                        pkg = pkg_by_map.get(mapping_package_key(m))
                        try:
                            prop = build_hierarchy_proposal(
                                m,
                                package=pkg,
                                target_dialect=target_dialect,
                                schema_freeze=schema_freeze,
                                overrides=overrides,
                                reusable_mappings=reusables,
                                reusable_usage_counts=reusable_usage_counts,
                                ambiguous_flow_control_components=ambiguous_fc,
                            )
                        except Exception:
                            continue
                        expected_rel_paths.update(
                            _expected_paths_for_proposal(
                                prop,
                                include_dag=True,
                                include_skipped=True,
                            )
                        )
                        for seed_spec in mapping_lookup_seeds(m).values():
                            expected_rel_paths.add(seed_spec.seed_rel_path)
                            expected_rel_paths.add(seed_spec.seeds_yml_rel_path)
                    expected_rel_paths.update(
                        _collect_ledger_rel_paths(
                            ledger,
                            dbt_dir,
                            artifact_ids={m.artifact_id for m in mappings},
                        )
                    )
                    expected_rel_paths.update(
                        _collect_active_test_rel_paths(
                            dbt_dir,
                            {m.mapping_name for m in mappings},
                        )
                    )
                else:
                    ledger_paths = _collect_ledger_rel_paths(ledger, dbt_dir)
                    if ledger_paths:
                        expected_rel_paths = {
                            Path("dbt_project.yml"),
                            Path("packages.yml"),
                            Path("selectors.yml"),
                            *ledger_paths,
                        }
                if expected_rel_paths is not None:
                    expected_rel_paths.add(_shared_staging_dag_rel_path(separate_dags_dir=False))
                    orphans = find_orphaned_files(dbt_dir, expected_rel_paths)
                    if orphans:
                        all_diags.extend(_orphan_diagnostics(dbt_dir, orphans))
                        run_logger.log(
                            "orphaned_files_detected",
                            level="WARNING",
                            count=len(orphans),
                            paths=[p.as_posix() for p in orphans],
                        )

            passed = all(v in ("PASS", "SKIPPED") for v in gates.values()) and not any(
                d.severity.value == "ERROR" for d in all_diags
            )
            overall = "PASS" if passed else ("NOT_RUN" if "NOT_RUN" in gates.values() else "FAIL")
            dbt_version = (
                (compile_rep.dbt_version if compile_rep is not None else None)
                or dbt_rep.dbt_version
                or detect_dbt_version(args.dbt_executable)
            )
            for gate, verdict in [*gates.items(), ("overall", overall)]:
                ledger.record_gate_verdict(
                    run_id, command="validate", subject=str(dbt_dir), gate=gate, verdict=verdict
                )
                run_logger.log(
                    "gate_result",
                    level="INFO" if verdict in ("PASS", "SKIPPED") else "ERROR",
                    gate=gate,
                    verdict=verdict,
                )
            ledger.record_run_evidence(
                run_id,
                command="validate",
                dbt_dir=dbt_dir,
                files=hash_relative_files(dbt_dir, ledger.generated_files_for_dbt_dir(dbt_dir)),
            )
            ledger.record_diagnostics(run_id, all_diags)
            latency_ms = _elapsed_ms(t0)
            ledger.finish_run(
                run_id,
                status="COMPLETED" if passed else "FAILED",
                dbt_version=dbt_version,
                latency_ms=latency_ms,
            )
            run_logger.log(
                "run_finished",
                level="INFO" if passed else "ERROR",
                status="COMPLETED" if passed else "FAILED",
                overall=overall,
                passed=passed,
                files_checked=static_rep.files_checked,
                orphaned_files_count=len(orphans),
                errors_count=sum(1 for d in all_diags if d.severity == ErrorSeverity.ERROR),
                latency_ms=latency_ms,
                exit_code=0 if passed else 1,
            )

    payload = {
        "run_id": run_id,
        "dbt_dir": str(dbt_dir),
        "run_log": str(run_log_path) if run_log_path is not None else "-",
        "passed": passed,
        "overall": overall,
        "files_checked": static_rep.files_checked,
        "dag_files_checked": static_rep.dag_files_checked,
        "models_explained": static_rep.models_explained,
        "schema_freeze_checked": static_rep.schema_freeze_checked,
        "static_passed": gates["static"] == "PASS",
        "static_status": gates["static"],
        "schema_freeze_status": gates["schema_freeze"],
        "dbt_parse_status": gates["dbt_parse"],
        "dbt_compile_status": gates.get("dbt_compile", "SKIPPED"),
        "dbt_version": dbt_rep.dbt_version or "-",
        "recce_status": gates.get("recce", "SKIPPED"),
        "orphaned_files_count": len(orphans),
        "orphaned_files": [p.as_posix() for p in orphans],
        "diagnostics_count": len(all_diags),
        "diagnostics": [d.to_row() for d in all_diags],
    }
    print(format_output(payload, args.format, fields=_parse_fields(args.fields), list_keys=("diagnostics",)))
    return 0 if passed else 1


_CYCLE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$")


def _cycle_id_arg(value: str) -> str:
    """argparse type for --cycle-id: a business date or batch id, 1-64 safe characters."""
    text = value.strip()
    if not _CYCLE_ID_RE.match(text):
        raise argparse.ArgumentTypeError(
            "must be a business date or batch id of 1-64 characters "
            "(letters, digits, '.', '_', ':', '-'), for example 2026-12-01"
        )
    return text


def _cmd_reconcile(args: argparse.Namespace) -> int:
    from odi2dbt.convert.egress_guard import sanitize_diagnostic_text
    from odi2dbt.reconcile.query_builder import parse_partition_window
    from odi2dbt.reconcile.runner import ReconcileSuiteConfig, run_reconciliation_suite
    from odi2dbt.state.ledger import mask_samples

    suite, config_digest = ReconcileSuiteConfig.from_yaml_with_digest(
        Path(args.config).expanduser().resolve()
    )
    suite_updates: dict[str, Any] = {}
    if args.engine == "oracle":
        suite_updates["dialect"] = "oracle"
    if args.oracle_dsn:
        suite_updates["oracle_dsn"] = args.oracle_dsn
    if args.parallel is not None:
        if args.parallel < 1 or args.parallel > 128:
            raise ValueError("--parallel must be between 1 and 128.")
        suite_updates["parallel_degree"] = args.parallel
    if args.partition_key:
        suite_updates["partition_key"] = args.partition_key

    cli_window = None
    if args.partition_window:
        cli_window = parse_partition_window(
            args.partition_window, granularity=args.partition_step
        )
        suite_updates["partition_window"] = cli_window
    elif args.partition_step and suite.partition_window is not None:
        suite_updates["partition_window"] = parse_partition_window(
            suite.partition_window, granularity=args.partition_step
        )

    if any(
        x is not None
        for x in (
            args.partition_key,
            args.partition_window,
            args.partition_step,
            args.parallel,
            args.hash_algorithm,
        )
    ):
        updated_tables = []
        for tbl in suite.tables:
            t_upd: dict[str, Any] = {}
            if args.partition_key:
                t_upd["partition_key"] = args.partition_key
            if cli_window is not None:
                t_upd["partition_window"] = cli_window
            elif args.partition_step and tbl.partition_window is not None:
                t_upd["partition_window"] = parse_partition_window(
                    tbl.partition_window, granularity=args.partition_step
                )
            if args.parallel is not None:
                t_upd["parallel_degree"] = args.parallel
            if args.hash_algorithm is not None:
                t_upd["hash_algorithm"] = args.hash_algorithm
            updated_tables.append(tbl.model_copy(update=t_upd) if t_upd else tbl)
        suite_updates["tables"] = updated_tables

    if suite_updates:
        suite = suite.model_copy(update=suite_updates)

    rec_dbt_dir = Path(args.dbt_dir).expanduser().resolve() if args.dbt_dir else None
    if rec_dbt_dir is not None and not rec_dbt_dir.is_dir():
        raise FileNotFoundError(f"dbt project directory not found: {args.dbt_dir}")
    res = run_reconciliation_suite(
        suite,
        engine_override=args.engine,
        tier_override=args.tier,
    )
    cli_args_rec: dict[str, Any] = {
        "config": args.config,
        "engine": res.engine,
        "tier": args.tier or suite.tier,
    }
    if rec_dbt_dir is not None:
        cli_args_rec["dbt_dir"] = str(rec_dbt_dir)
    if args.oracle_dsn:
        cli_args_rec["oracle_dsn"] = sanitize_diagnostic_text(args.oracle_dsn)
    if args.partition_key:
        cli_args_rec["partition_key"] = args.partition_key
    if args.partition_window:
        cli_args_rec["partition_window"] = args.partition_window
    if args.partition_step:
        cli_args_rec["partition_step"] = args.partition_step
    if args.parallel is not None:
        cli_args_rec["parallel"] = args.parallel
    if args.hash_algorithm:
        cli_args_rec["hash_algorithm"] = args.hash_algorithm
    if args.cycle_id:
        cli_args_rec["cycle_id"] = args.cycle_id

    models = list(dict.fromkeys(tr.model_name for tr in res.tier_results))
    for model in models:
        ev = res.evidence.get(model)
        if not args.cycle_id and (ev is None or ev.cycle_window is None):
            res.diagnostics.append(
                ConversionDiagnostic.from_code(
                    "ODI-REC-008",
                    source_artifact=model,
                    message=(
                        f"Reconcile run for '{model}' does not count as a dual-run cycle: pass "
                        "--cycle-id <business date or batch id> or compare a partition window."
                    ),
                )
            )

    state_db = Path(args.state_db)
    lock_timeout = _resolve_lock_timeout(getattr(args, "lock_timeout", None))
    cycles: list[dict[str, Any]] = []
    with (
        _acquire_workspace_locks([_state_lock_path(state_db)], timeout_s=lock_timeout),
        StateLedger(state_db) as ledger,
    ):
        run_id = ledger.start_run("reconcile", args=cli_args_rec)
        ledger.record_reconcile_config(
            run_id,
            config_json=config_digest.canonical_json,
            config_path=str(args.config),
            cycle_id=args.cycle_id,
        )
        if rec_dbt_dir is not None:
            ledger.record_run_evidence(
                run_id,
                command="reconcile",
                dbt_dir=rec_dbt_dir,
                files=hash_relative_files(
                    rec_dbt_dir, ledger.generated_files_for_dbt_dir(rec_dbt_dir)
                ),
            )
        for tr in res.tier_results:
            ev = res.evidence.get(tr.model_name)
            ledger.record_reconciliation(
                run_id,
                model_name=tr.model_name,
                tier=tr.tier,
                verdict=tr.verdict,
                details=tr.details,
                store_raw_samples=args.show_sample_values,
                dual_run_cycles_required=suite.configured_required_cycles_for(tr.model_name),
                cycle_id=args.cycle_id,
                cycle_window=ev.cycle_window if ev else None,
                data_fingerprint=ev.data_fingerprint if ev else None,
                expected_empty=tr.expected_empty,
                evidence={
                    "limits": ev.limits if ev else [],
                    "expected_empty": ev.expected_empty if ev else False,
                },
            )
        ledger.record_diagnostics(run_id, res.diagnostics)
        for model in models:
            ev = res.evidence.get(model)
            cycles.append(
                {
                    "model": model,
                    "cycle_id": args.cycle_id or "-",
                    "cycle_window": (ev.cycle_window if ev else None) or "-",
                    "dual_run_cycles": ledger.consecutive_passing_cycles(model),
                }
            )

    results = []
    windows: list[str] = []
    for tr in res.tier_results:
        row = tr.to_row()
        samples = tr.details.get("samples")
        if samples:
            shown = tr.details if args.show_sample_values else mask_samples(tr.details)
            row["samples"] = shown["samples"]
        for w in tr.details.get("partition_windows", []):
            if w not in windows:
                windows.append(w)
        results.append(row)
    payload: dict[str, Any] = {
        "run_id": run_id,
        "engine": res.engine,
        "passed": res.passed,
        "config_sha256": config_digest.sha256,
        "cycle_id": args.cycle_id or "-",
        "tiers_recorded": len(res.tier_results),
        "samples_masked": not args.show_sample_values,
        "emitted_files": res.emitted_files,
        "diagnostics_count": len(res.diagnostics),
        "results": results,
        "cycles": cycles,
        "diagnostics": [d.to_row() for d in res.diagnostics],
    }
    evidence_rows = [
        {"model": ev.model_name, "kind": lim["kind"], "detail": lim["detail"]}
        for ev in res.evidence.values()
        for lim in ev.limits
    ]
    if evidence_rows:
        payload["evidence"] = evidence_rows
    if windows:
        payload["partition_windows"] = windows
    print(
        format_output(
            payload,
            args.format,
            fields=_parse_fields(args.fields),
            list_keys=("results", "diagnostics"),
        )
    )
    return 0 if res.passed else 1


def _cmd_status(args: argparse.Namespace) -> int:
    with StateLedger(Path(args.state_db)) as ledger:
        summary = ledger.get_status_summary(run_id=args.run_id, wave=args.wave)
    print(
        format_output(
            summary,
            args.format,
            fields=_parse_fields(args.fields),
            list_keys=(
                "failing",
                "coverage_by_folder",
                "recent_runs",
                "proposals",
                "conversions",
                "validation",
                "reconciliation",
                "signoffs",
                "assessments",
                "diagnostics",
            ),
        )
    )
    failing = bool(summary["failing"])
    if args.wave is not None:
        failing = failing or any(s["status"] != "VERIFIED" for s in summary.get("signoffs", []))
    return 1 if failing else 0


def _collect_shared_task_models(
    units: Sequence[tuple[str, HierarchyProposal]],
) -> tuple[dict[str, dict[str, str]], dict[str, dict[str, str]]]:
    tasks: dict[str, dict[str, str]] = {}
    reads: dict[str, dict[str, str]] = {}
    for aid, prop in units:
        models, read_names = dbt_group_slice(prop)
        shared = {
            pm.model_name for pm in prop.models if pm.layer == "staging" or pm.reusable_mapping
        }
        for name in models:
            if name in shared:
                tasks.setdefault(name.lower(), {})[aid] = name
        for name in read_names:
            reads.setdefault(name.lower(), {})[aid] = name
    return tasks, reads


def _shared_task_model_diagnostics(
    units: Sequence[tuple[str, HierarchyProposal]],
) -> list[tuple[ConversionDiagnostic, list[str]]]:
    """ODI-DAG-003 for each model that two DAGs would build (#90), with the artifacts to block.

    Staging and shared reusable-mapping models are in several proposals by design. A staging
    view over sources is built once, by the shared staging DAG; any other such model is a
    task of every DAG that has it, so two DAGs would build the same table. A model that one
    DAG builds and another reads as a shared staging view cannot be built once either.
    `dag-manifests` blocks these DAGs too; convert reports them first and guards the DAGs.
    """
    tasks, reads = _collect_shared_task_models(units)
    out: list[tuple[ConversionDiagnostic, list[str]]] = []
    for key, builders in sorted(tasks.items()):
        readers = sorted(aid for aid in reads.get(key, {}) if aid not in builders)
        if len(builders) < 2 and not readers:
            continue
        name = builders[min(builders)]
        what = f"is built by the DAGs of {', '.join(sorted(builders))}"
        if readers:
            what += f" and read as a shared staging view by the DAGs of {', '.join(readers)}"
        message = (
            f"dbt model {name} {what}: two DAGs must not build the same table or view. Make it a "
            "view over sources, which the shared staging DAG builds once, or ephemeral, in every "
            "proposal that has it; these DAGs fail closed until then."
        )
        for aid in sorted({*builders, *readers}):
            diag = ConversionDiagnostic.from_code(
                "ODI-DAG-003", source_artifact=aid, component_name=name, message=message
            )
            out.append((diag, [aid]))
    return out


def _dag_slice_diagnostics(dbt_dir: Path, airflow_dags_dir: Path | None) -> list[ConversionDiagnostic]:
    """ODI-VAL-010 for each DAG group that would get a blocked manifest slice (#90)."""
    try:
        result = dag_manifests.slice_project(dbt_dir, airflow_dags_dir)
    except ValueError as exc:
        return [ConversionDiagnostic.from_code("ODI-VAL-010", source_artifact=str(dbt_dir), message=str(exc))]
    return [
        ConversionDiagnostic.from_code(
            "ODI-VAL-010",
            source_artifact=p.dag_file,
            component_name=p.group,
            message=f"Airflow DAG '{p.dag_file}' group {p.group or '-'} would not import: {p.message}",
        )
        for p in result.problems
    ]


def _cmd_dag_manifests(args: argparse.Namespace) -> int:
    """Write one dbt manifest slice per Cosmos group and shared_staging.json (#90)."""
    dbt_dir = Path(args.dbt_dir).expanduser().resolve()
    dags_dir = Path(args.airflow_dags_dir).expanduser().resolve() if args.airflow_dags_dir else None
    manifest_path = Path(args.manifest).expanduser().resolve() if args.manifest else None
    if dags_dir is not None and not dags_dir.is_dir():
        print(f"error: Airflow DAG directory not found: {args.airflow_dags_dir}", file=sys.stderr)
        return 2
    try:
        result = dag_manifests.slice_project(dbt_dir, dags_dir, manifest_path)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    slice_dir = dbt_dir / "target" / dag_manifests.SLICE_DIR_NAME
    dag_manifests.write_slices(result.files, slice_dir)
    report = {
        "slice_dir": str(slice_dir),
        "groups": result.groups,
        "blocked_groups": result.blocked_groups,
        "shared_staging_views": result.shared_views,
        "held_back_views": result.held_back_views,
        "problems": [
            {"dag_file": p.dag_file, "group": p.group or "-", "message": p.message}
            for p in result.problems
        ],
    }
    print(format_output(report, args.format, fields=_parse_fields(args.fields), list_keys=("problems",)))
    return 1 if result.problems else 0


def _cmd_verify_drift(args: argparse.Namespace) -> int:
    """Read-only drift audit of generated dbt and Airflow DAG files against headers and IR."""
    dbt_dir = Path(args.dbt_dir).expanduser().resolve()
    if not dbt_dir.is_dir():
        print(f"error: dbt directory not found: {args.dbt_dir}", file=sys.stderr)
        return 2

    dags_dir: Path | None = None
    if args.airflow_dags_dir:
        dags_dir = Path(args.airflow_dags_dir).expanduser().resolve()
        if not dags_dir.is_dir():
            print(
                f"error: Airflow DAG directory not found: {args.airflow_dags_dir}",
                file=sys.stderr,
            )
            return 2

    ir_dir: Path | None = None
    ir_index: IrSourceIndex | None = None
    if args.ir_dir:
        ir_dir = Path(args.ir_dir).expanduser().resolve()
        if not ir_dir.is_dir():
            print(f"error: IR directory not found: {args.ir_dir}", file=sys.stderr)
            return 2
        try:
            mappings, packages = _load_mappings_and_packages(ir_dir)
            reusables = _load_reusable_mappings(ir_dir)
        except (FileNotFoundError, ValueError, OSError) as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 2
        ir_index = IrSourceIndex.from_ir(mappings, reusables, packages)

    report = audit_drift(
        dbt_dir,
        airflow_dags_dir=dags_dir,
        ir_dir=ir_dir,
        ir_index=ir_index,
    )
    counts = report.counts
    payload: dict[str, Any] = {
        "status": "DRIFT" if report.has_drift else "CLEAN",
        "dbt_dir": str(report.dbt_dir),
        "airflow_dags_dir": str(report.airflow_dags_dir) if report.airflow_dags_dir else "-",
        "ir_dir": str(report.ir_dir) if report.ir_dir else "-",
        "total_files": len(report.entries),
        "tracked_files": report.tracked_count,
        "clean": counts[DriftStatus.CLEAN],
        "edited": counts[DriftStatus.EDITED],
        "stale": counts[DriftStatus.STALE],
        "stale_edited": counts[DriftStatus.STALE_EDITED],
        "no_header": counts[DriftStatus.NO_HEADER],
        "files": [entry.to_row() for entry in report.entries],
    }
    print(
        format_output(
            payload,
            args.format,
            fields=_parse_fields(args.fields),
            list_keys=("files",),
        )
    )
    return 1 if report.has_drift else 0


def signoff_request_path(state_db: Path, request_sha256: str) -> Path:
    """Where ``signoff`` writes the request a person signs (signature: ``+ .sig``)."""
    root = state_db.expanduser().resolve().parent / "signoffs"
    return root / f"signoff-{request_sha256[:16]}.json"


def _reconcile_config_where(location: dict[str, Any] | None) -> str:
    """Where sign-off output says the bound reconcile config content is stored (#74, #75)."""
    if not location:
        return "-"
    where = f"{location['state_db']} table {location['table']} (key run_id)"
    paths = location.get("config_paths") or []
    return where + (f"; reconcile --config {', '.join(paths)}" if paths else "")


def _cmd_signoff(args: argparse.Namespace) -> int:
    """Record a person's signed VERIFIED sign-off of models (#72, #75).

    The first run checks every gate, writes the sign-off request (the manifest of files,
    dbt dir, dialect, validate and reconcile runs) under ``<state dir>/signoffs/`` and stops
    with SIGNATURE_REQUIRED. A person reviews it and runs
    ``ssh-keygen -Y sign -n 2dbt-signoff`` on it; the next run with the same arguments
    verifies ``<request>.sig`` and records the sign-off.
    """
    t0 = time.monotonic()
    models = [m for m in (args.model or []) if m and m.strip()]
    state_db = Path(args.state_db)
    lock_timeout = _resolve_lock_timeout(getattr(args, "lock_timeout", None))
    required_cycles_by_model: dict[str, int] | None = None
    if args.config:
        from odi2dbt.reconcile.runner import ReconcileSuiteConfig

        try:
            suite = ReconcileSuiteConfig.from_yaml(Path(args.config).expanduser().resolve())
        except (FileNotFoundError, OSError, ValueError) as exc:
            print(format_output({"signed_off": False, "error": str(exc)}, args.format))
            return 1
        required_cycles_by_model = {}
        for model_name in models:
            cfg_cycles = suite.configured_required_cycles_for(model_name)
            if cfg_cycles is not None:
                required_cycles_by_model[model_name] = cfg_cycles

    signoff_run_id = f"signoff_{uuid.uuid4().hex[:12]}"
    run_log_path = _resolve_run_log_path(
        getattr(args, "run_log", None),
        run_id=signoff_run_id,
        state_db=state_db,
    )
    gate_args: dict[str, Any] = {
        "wave": args.wave,
        "note": args.note,
        "required_cycles": args.required_cycles,
        "required_cycles_by_model": required_cycles_by_model,
    }

    def _finish_refused(run_logger: RunLogger, payload: dict[str, Any]) -> int:
        run_logger.log(
            "run_finished",
            level="ERROR",
            signed_off=False,
            status=payload.get("status", "REFUSED"),
            count=0,
            latency_ms=_elapsed_ms(t0),
            exit_code=1,
        )
        print(
            format_output(
                {"signed_off": False, "run_log": str(run_log_path), **payload},
                args.format,
                fields=_parse_fields(args.fields),
                list_keys=("refused", "models"),
            )
        )
        return 1

    def _refused_checks(run_logger: RunLogger, checks: list[Any]) -> int:
        refused = [
            {"model_name": c.model_name, "reason": "; ".join(c.reasons) or "eligible"}
            for c in checks
        ]
        run_logger.log("signoff_refused", level="ERROR", refused=refused)
        return _finish_refused(run_logger, {"status": "REFUSED", "refused": refused})

    with (
        _acquire_workspace_locks([_state_lock_path(state_db)], timeout_s=lock_timeout),
        RunLogger(run_log_path, run_id=signoff_run_id, command="signoff") as run_logger,
        StateLedger(state_db) as ledger,
    ):
        run_logger.log(
            "run_started",
            models=models,
            wave=args.wave,
            required_cycles=args.required_cycles,
        )
        try:
            request = ledger.prepare_sign_off(models, **gate_args)
        except SignOffRefusedError as exc:
            return _refused_checks(run_logger, exc.checks)
        except ValueError as exc:
            run_logger.log("signoff_error", level="ERROR", error=str(exc))
            return _finish_refused(run_logger, {"status": "ERROR", "error": str(exc)})
        req_path = signoff_request_path(state_db, request.sha256)
        if not req_path.is_file() or req_path.read_text(encoding="utf-8") != request.text:
            atomic_write_text(req_path, request.text, encoding="utf-8")
        sig_path = req_path.with_name(req_path.name + ".sig")
        if not sig_path.is_file():
            run_logger.log("signature_required", level="WARNING", request=str(req_path))
            return _finish_refused(
                run_logger,
                {
                    "status": "SIGNATURE_REQUIRED",
                    "recorded": False,
                    "request": str(req_path),
                    "signature": str(sig_path),
                    "namespace": SIGNOFF_NAMESPACE,
                    "next_step": (
                        "A person reviews the request (files, dbt dir, dialect, validate and "
                        "reconcile runs, reconcile config SHA-256) and signs it with: "
                        + sign_command(req_path, SIGNOFF_NAMESPACE)
                        + "; then run this signoff command again."
                    ),
                    "models": [
                        {
                            "model_name": c.model_name,
                            "dbt_dir": c.dbt_dir or "-",
                            "files": len(c.files),
                            "validation_run_id": c.validation_run_id or "-",
                            "reconcile_run_ids": ",".join(c.reconcile_run_ids),
                            "reconcile_config_sha256": c.reconcile_config_sha256 or "-",
                            "reconcile_config_stored_in": _reconcile_config_where(
                                c.reconcile_config_stored_in
                            ),
                        }
                        for c in request.checks
                    ],
                },
            )
        try:
            rows = ledger.sign_off(
                models,
                signature=sig_path.read_text(encoding="utf-8"),
                run_id=signoff_run_id,
                **gate_args,
            )
        except SignOffRefusedError as exc:
            return _refused_checks(run_logger, exc.checks)
        except (SignatureError, LedgerIntegrityError) as exc:
            run_logger.log("signoff_error", level="ERROR", error=str(exc))
            return _finish_refused(
                run_logger, {"status": "REFUSED", "request": str(req_path), "error": str(exc)}
            )
        for r in rows:
            run_logger.log(
                "signoff_recorded",
                model_name=r["model_name"],
                wave=r["wave"] or "-",
                signed_off_by=r["signed_off_by"],
                reconcile_run_ids=list(r["reconcile_run_ids"]),
            )
        run_logger.log(
            "run_finished",
            signed_off=True,
            count=len(rows),
            latency_ms=_elapsed_ms(t0),
            exit_code=0,
        )
    payload = {
        "signed_off": True,
        "status": "VERIFIED",
        "run_log": str(run_log_path),
        "signoffs": [
            {
                "model_name": r["model_name"],
                "wave": r["wave"] or "-",
                "signed_off_by": r["signed_off_by"],
                "signed_off_at": r["signed_off_at"],
                "reconcile_run_ids": ",".join(r["reconcile_run_ids"]),
                "reconcile_config_sha256": r["manifest"].get("reconcile_config_sha256") or "-",
                "reconcile_config_stored_in": _reconcile_config_where(
                    r["manifest"].get("reconcile_config_stored_in")
                ),
                "validation_run_id": r["validation_run_id"] or "-",
                "files": len(r["manifest"].get("files") or []),
            }
            for r in rows
        ],
    }
    print(format_output(payload, args.format, fields=_parse_fields(args.fields), list_keys=("signoffs",)))
    return 0


def _dag_deployment_kwargs(args: argparse.Namespace) -> dict[str, str]:
    """Deployment settings of the generated DAGs from `convert` (#88); defaults when absent."""
    return {
        "dbt_project_path": getattr(args, "airflow_dbt_project_path", DEFAULT_DBT_PROJECT_PATH),
        "dbt_executable_path": getattr(args, "airflow_dbt_executable", DEFAULT_DBT_EXECUTABLE_PATH),
        "profiles_yml_path": getattr(args, "airflow_profiles_yml", DEFAULT_PROFILES_YML_PATH),
        "target_name": getattr(args, "airflow_dbt_target", DEFAULT_DBT_TARGET),
    }


def _checked_arg(check: Any) -> Any:
    """Wrap a ``check_*`` validator as an argparse ``type`` with its own error message."""

    def _parse(value: str) -> str:
        try:
            return check(value)
        except ValueError as exc:
            raise argparse.ArgumentTypeError(str(exc)) from None

    return _parse


def _add_dag_deployment_arguments(parser: argparse.ArgumentParser) -> None:
    """Add the flags that say where generated DAGs find dbt on the Airflow workers.

    Same flags and checks in inf2dbt and odi2dbt (#88).
    """
    parser.add_argument(
        "--airflow-dbt-project-path",
        type=_checked_arg(lambda v: check_deployment_path("dbt project path", v)),
        default=DEFAULT_DBT_PROJECT_PATH,
        help="Absolute path of the deployed dbt project on the Airflow workers "
        "(holds dbt_project.yml and target/manifest.json).",
    )
    parser.add_argument(
        "--airflow-dbt-executable",
        type=_checked_arg(lambda v: check_deployment_path("dbt executable path", v)),
        default=DEFAULT_DBT_EXECUTABLE_PATH,
        help="Absolute path of the dbt executable in the dbt-core v1 venv on the Airflow workers.",
    )
    parser.add_argument(
        "--airflow-profiles-yml",
        type=_checked_arg(check_profiles_yml_path),
        default=DEFAULT_PROFILES_YML_PATH,
        help="Absolute path of profiles.yml on the Airflow workers (file name profiles.yml).",
    )
    parser.add_argument(
        "--airflow-dbt-target",
        type=_checked_arg(check_dbt_target),
        default=DEFAULT_DBT_TARGET,
        help="dbt target in profiles.yml that the generated DAGs run.",
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="odi2dbt",
        description="Air-gapped ODI 12c to dbt-core v1 and Airflow Cosmos conversion CLI",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_ing = sub.add_parser("ingest", help="Parse ODI 12c XMLs, enforce single-mapping package guard, emit IR")
    p_ing.add_argument("--input", "-i", nargs="+", required=True, help="ODI 12c XML file(s) or directory")
    p_ing.add_argument("--vars", nargs="*", help="ODI variable file(s) (.yml/.properties/.par)")
    p_ing.add_argument("--exec-logs", nargs="*", help="SNP_SESSION / SNP_SESS_STEP CSV/TSV/Parquet log(s)")
    p_ing.add_argument("--lookback-days", type=int, default=365, help="Activity lookback window (days)")
    p_ing.add_argument(
        "--log-timezone",
        help="IANA time zone for execution log timestamps without offset (default: local time zone of this server)",
    )
    p_ing.add_argument(
        "--max-xml-mb", type=int, default=512, help="Reject ODI XML files larger than this size (MB)"
    )
    p_ing.add_argument("--overrides", help="Optional overrides.yml path")
    p_ing.add_argument("--out-ir", default=".odi2dbt/ir", help="Output directory for canonical IR JSON")
    p_ing.add_argument("--state-db", default=".odi2dbt/state.db", help="SQLite state ledger path")
    p_ing.add_argument("--run-log", help="Optional JSONL structured run log file path")
    p_ing.add_argument(
        "--lock-timeout",
        type=float,
        default=None,
        help="Workspace lock acquisition timeout in seconds (default: $ODI2DBT_LOCK_TIMEOUT_SECONDS or 30)",
    )
    p_ing.add_argument("--format", choices=["toon", "json", "md"], default="toon")
    p_ing.add_argument("--fields", help="Comma-separated fields to project")
    p_ing.set_defaults(func=_cmd_ingest)

    p_ass = sub.add_parser("assess", help="Score ingested ODI mappings and assign migration routes")
    p_ass.add_argument("--ir-dir", default=".odi2dbt/ir", help="IR directory produced by ingest")
    p_ass.add_argument("--state-db", default=".odi2dbt/state.db", help="SQLite state ledger path")
    p_ass.add_argument("--format", choices=["toon", "json", "md"], default="toon")
    p_ass.add_argument("--fields", help="Comma-separated fields to project")
    p_ass.set_defaults(func=_cmd_assess)

    p_prop = sub.add_parser("propose", help="Suggest reviewable dbt-core v1 model hierarchy and Cosmos DAG plan")
    p_prop.add_argument("--ir-dir", default=".odi2dbt/ir", help="IR directory produced by ingest")
    p_prop.add_argument("--mapping", help="Specific ODI mapping name to propose")
    p_prop.add_argument("--package", help="Specific ODI single-mapping package name to propose")
    p_prop.add_argument(
        "--target-dialect",
        required=True,
        type=_dialect_arg,
        choices=TARGET_DIALECTS,
        help="Target SQL dialect",
    )
    p_prop.add_argument(
        "--schema-freeze",
        type=_strict_bool_type("--schema-freeze"),
        default="true",
        help="Enforce 1:1 target column parity (true/false)",
    )
    p_prop.add_argument("--overrides", help="Optional overrides.yml path")
    p_prop.add_argument("--out-proposal", default=".odi2dbt/proposals", help="Directory for proposal YAML files")
    p_prop.add_argument("--force", action="store_true", help="Replace reviewed (APPROVED/MODIFIED) proposals")
    p_prop.add_argument("--state-db", default=".odi2dbt/state.db", help="SQLite state ledger path")
    p_prop.add_argument(
        "--lock-timeout",
        type=float,
        default=None,
        help="Workspace lock acquisition timeout in seconds (default: $ODI2DBT_LOCK_TIMEOUT_SECONDS or 30)",
    )
    p_prop.add_argument("--format", choices=["toon", "json", "md"], default="toon")
    p_prop.add_argument("--fields", help="Comma-separated fields to project")
    p_prop.set_defaults(func=_cmd_propose)

    p_app = sub.add_parser(
        "approve",
        help=(
            "Write approval requests, then record person-signed approvals of proposal YAML "
            "files (or mark MODIFIED pending re-approval)"
        ),
    )
    p_app.add_argument("--proposal", required=True, help="Proposal YAML file or directory")
    p_app.add_argument("--ir-dir", default=".odi2dbt/ir", help="IR directory produced by ingest (the approval seals its content)")
    p_app.add_argument(
        "--status",
        choices=["APPROVED", "MODIFIED"],
        default="APPROVED",
        help=(
            "Status to record: APPROVED (needs a person's SSH signature; seals source/IR/plan/"
            "overrides hashes) or MODIFIED (pending re-approval, clears seals and signature)"
        ),
    )
    p_app.add_argument(
        "--overrides",
        help="Optional overrides.yml path to seal into overrides_sha256 (defaults to empty overrides)",
    )
    p_app.add_argument("--note", default=None, help="Optional approval note")
    p_app.add_argument("--state-db", default=".odi2dbt/state.db", help="SQLite state ledger path")
    p_app.add_argument(
        "--lock-timeout",
        type=float,
        default=None,
        help="Workspace lock acquisition timeout in seconds (default: $ODI2DBT_LOCK_TIMEOUT_SECONDS or 30)",
    )
    p_app.add_argument("--format", choices=["toon", "json", "md"], default="toon")
    p_app.add_argument("--fields", help="Comma-separated fields to project")
    p_app.set_defaults(func=_cmd_approve)

    p_conv = sub.add_parser("convert", help="Generate dbt-core v1 models, snapshots, and Airflow Cosmos DAGs")
    p_conv.add_argument("--proposal", required=True, help="Proposal YAML file or directory")
    p_conv.add_argument("--ir-dir", default=".odi2dbt/ir", help="IR directory produced by ingest")
    p_conv.add_argument(
        "--target-dialect",
        required=True,
        type=_dialect_arg,
        choices=TARGET_DIALECTS,
        help="Target SQL dialect",
    )
    p_conv.add_argument("--dbt-dir", required=True, help="Output dbt-core v1 project directory")
    p_conv.add_argument(
        "--airflow-dags-dir",
        help="Optional separate Airflow DAG output dir (DAG files go straight into it)",
    )
    _add_dag_deployment_arguments(p_conv)
    p_conv.add_argument("--mode", choices=["deterministic", "hybrid", "agent-native"], default="deterministic")
    p_conv.add_argument("--llm-base-url", help="OpenAI-compatible LLM gateway base URL")
    p_conv.add_argument("--llm-model", help="Model served by the OpenAI-compatible gateway")
    p_conv.add_argument(
        "--allowed-api-hosts",
        help="Comma-separated exact gateway hostnames (wildcards refused; e.g. llm-gateway.example.internal)",
    )
    p_conv.add_argument("--ca-bundle", help="Path to internal root CA bundle PEM (defaults to $LLM_CA_BUNDLE/$SSL_CERT_FILE)")
    p_conv.add_argument(
        "--llm-timeout",
        type=float,
        default=None,
        help="LLM request timeout in seconds (default: $LLM_TIMEOUT_SECONDS or 90)",
    )
    p_conv.add_argument("--max-fix-attempts", type=int, default=2, help="Bounded auto-fix loop iterations")
    p_conv.add_argument(
        "--redact-literals",
        action=argparse.BooleanOptionalAction,
        default=True,
        help=(
            "Reversibly redact every data literal before LLM calls (default on). "
            "--no-redact-literals needs the operator setting LLM_ALLOW_UNREDACTED_PROMPTS=1; "
            "credential and PII shapes stay blocked."
        ),
    )
    p_conv.add_argument(
        "--allow-external-egress",
        action="store_true",
        help="Allow external SaaS LLM hosts (dev only); needs the operator setting LLM_ALLOW_EXTERNAL_EGRESS=1",
    )
    p_conv.add_argument("--packages-mode", choices=["local", "hub"], default="local")
    p_conv.add_argument("--overrides", help="Optional overrides.yml path")
    p_conv.add_argument(
        "--schema-freeze",
        type=_strict_bool_type("--schema-freeze"),
        default="true",
        help="Enforce 1:1 target column parity (true/false)",
    )
    p_conv.add_argument(
        "--reuse-results",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Convert again only mappings whose inputs changed.",
    )
    p_conv.add_argument("--force", action="store_true", help="Overwrite human-edited files")
    p_conv.add_argument(
        "--jobs",
        type=int,
        default=resolve_jobs(None),
        help="Number of processes (default: %(default)s; 1 = no parallelism)",
    )
    p_conv.add_argument("--state-db", default=".odi2dbt/state.db", help="SQLite state ledger path")
    p_conv.add_argument("--run-log", help="Optional JSONL structured run log file path")
    p_conv.add_argument(
        "--lock-timeout",
        type=float,
        default=None,
        help="Workspace lock acquisition timeout in seconds (default: $ODI2DBT_LOCK_TIMEOUT_SECONDS or 30)",
    )
    p_conv.add_argument("--format", choices=["toon", "json", "md"], default="toon")
    p_conv.add_argument("--fields", help="Comma-separated fields to project")
    p_conv.set_defaults(func=_cmd_convert)

    p_insp = sub.add_parser("inspect", help="Inspect pruned IR, lineage, and token budget for one mapping")
    p_insp.add_argument("--ir-dir", default=".odi2dbt/ir", help="IR directory produced by ingest")
    p_insp.add_argument("--mapping", required=True, help="ODI mapping name to inspect")
    p_insp.add_argument("--max-input-tokens", type=int, default=12000)
    p_insp.add_argument(
        "--redact-literals",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Show the IR as the LLM would see it, literals redacted (default on)",
    )
    p_insp.add_argument("--format", choices=["toon", "json", "md"], default="toon")
    p_insp.add_argument("--fields", help="Comma-separated fields to project")
    p_insp.set_defaults(func=_cmd_inspect)

    p_val = sub.add_parser(
        "validate",
        help="Run validation gates (static + offline EXPLAIN, schema-freeze, dbt parse/compile, Recce)",
    )
    p_val.add_argument("--dbt-dir", required=True, help="Generated dbt-core v1 project directory")
    p_val.add_argument(
        "--airflow-dags-dir",
        default=None,
        help="Airflow DAG directory given to convert, when DAGs live outside --dbt-dir",
    )
    p_val.add_argument("--ir-dir", default=".odi2dbt/ir", help="IR directory (required for the schema-freeze gate)")
    p_val.add_argument("--overrides", help="Optional overrides.yml path (model_name_overrides)")
    p_val.add_argument(
        "--target-dialect",
        required=True,
        type=_dialect_arg,
        choices=TARGET_DIALECTS,
        help="Target SQL dialect",
    )
    p_val.add_argument(
        "--schema-freeze",
        type=_strict_bool_type("--schema-freeze"),
        default="true",
        help="Enforce 1:1 target column parity (true/false)",
    )
    profile_source = p_val.add_mutually_exclusive_group()
    profile_source.add_argument(
        "--offline-stubs", action="store_true", help="Run dbt against an offline DuckDB stub profile"
    )
    profile_source.add_argument(
        "--profiles-dir",
        help="Directory with the profiles.yml dbt uses (a non-production target); dbt does not run without "
        "this or --offline-stubs",
    )
    p_val.add_argument("--dbt-compile", action="store_true", help="Also run `dbt compile` after `dbt parse`")
    p_val.add_argument("--dbt-executable", help="Path to the dbt-core v1 executable (default: $DBT_EXECUTABLE or PATH)")
    p_val.add_argument("--timeout", type=float, help="Timeout seconds for each dbt/recce subprocess (default 900)")
    p_val.add_argument("--recce", action="store_true", help="Run Gate 4 Recce diff checks (NOT_RUN fails)")
    p_val.add_argument(
        "--packages-mode",
        choices=["local", "hub"],
        default="local",
        help="dbt package source the project uses: local vendored packages (default) or dbt Hub",
    )
    p_val.add_argument(
        "--allow-external-egress",
        action="store_true",
        help=(
            "Allow --packages-mode hub in an approved sandbox (development only); needs the "
            "operator setting LLM_ALLOW_EXTERNAL_EGRESS=1"
        ),
    )
    p_val.add_argument(
        "--jobs",
        type=int,
        default=resolve_jobs(None),
        help="Number of processes (default: %(default)s; 1 = no parallelism)",
    )
    p_val.add_argument("--state-db", default=".odi2dbt/state.db", help="SQLite state ledger path")
    p_val.add_argument("--run-log", help="Optional JSONL structured run log file path")
    p_val.add_argument(
        "--lock-timeout",
        type=float,
        default=None,
        help="Workspace lock acquisition timeout in seconds (default: $ODI2DBT_LOCK_TIMEOUT_SECONDS or 30)",
    )
    p_val.add_argument("--format", choices=["toon", "json", "md"], default="toon")
    p_val.add_argument("--fields", help="Comma-separated fields to project")
    p_val.set_defaults(func=_cmd_validate)

    p_rec = sub.add_parser("reconcile", help="Run hardened 4-tier parity checks (schema/count/row/data)")
    p_rec.add_argument("--config", required=True, help="Reconciliation suite YAML config path")
    p_rec.add_argument(
        "--dbt-dir",
        help=(
            "dbt project that built the compared tables; records its file hashes so the run "
            "counts toward sign-off (a run without it never counts)"
        ),
    )
    p_rec.add_argument(
        "--engine",
        choices=["duckdb", "audit-helper", "reladiff", "oracle"],
        help="Override engine",
    )
    p_rec.add_argument("--tier", choices=["schema", "count", "row", "data", "all"], help="Override tier")
    p_rec.add_argument(
        "--oracle-dsn",
        help=(
            "Oracle Exadata 19c DSN (host:1521/service or TNS alias; supply credentials via "
            "$ORACLE_USER/$ORACLE_PASSWORD or Oracle Wallet, never on argv)"
        ),
    )
    p_rec.add_argument(
        "--partition-key",
        help="Plain partition column name override for sargable partition pruning",
    )
    p_rec.add_argument(
        "--partition-window",
        help=(
            "Half-open partition range override 'START..END' or single ISO date 'YYYY-MM-DD' "
            "(for example '2026-04-01..2026-04-08')"
        ),
    )
    p_rec.add_argument(
        "--partition-step",
        choices=["none", "hour", "day", "week", "month"],
        help="Slice --partition-window into sequential per-partition passes (bounds PGA/TEMP)",
    )
    p_rec.add_argument(
        "--parallel",
        type=int,
        help="Oracle Exadata parallel query degree for /*+ PARALLEL(n) */ hint (1-128)",
    )
    p_rec.add_argument(
        "--hash-algorithm",
        choices=["sha256", "md5", "ora_hash"],
        help="Row-hash algorithm override (sha256/md5 via STANDARD_HASH, or Oracle ora_hash)",
    )
    p_rec.add_argument(
        "--cycle-id",
        type=_cycle_id_arg,
        default=None,
        help=(
            "Business date or batch id of the dual-run cycle this run checks (for example "
            "2026-12-01). Sign-off counts each distinct cycle once; a run without --cycle-id "
            "or a partition window counts as no cycle."
        ),
    )
    p_rec.add_argument(
        "--show-sample-values",
        action="store_true",
        help="Print and store raw mismatch sample values (default: keyed hashes; samples may hold PII)",
    )
    p_rec.add_argument("--state-db", default=".odi2dbt/state.db", help="SQLite state ledger path")
    p_rec.add_argument(
        "--lock-timeout",
        type=float,
        default=None,
        help="Workspace lock acquisition timeout in seconds (default: $ODI2DBT_LOCK_TIMEOUT_SECONDS or 30)",
    )
    p_rec.add_argument("--format", choices=["toon", "json", "md"], default="toon")
    p_rec.add_argument("--fields", help="Comma-separated fields to project")
    p_rec.set_defaults(func=_cmd_reconcile)

    p_st = sub.add_parser(
        "status", help="Show latest validate/reconcile verdicts; exit 1 when any is FAIL or NOT_RUN"
    )
    p_st.add_argument("--state-db", default=".odi2dbt/state.db", help="SQLite state ledger path")
    p_st.add_argument("--run-id", help="Optional specific run_id to inspect")
    p_st.add_argument("--wave", help="Show sign-off state of the models signed off in this wave")
    p_st.add_argument("--format", choices=["toon", "json", "md"], default="toon")
    p_st.add_argument("--fields", help="Comma-separated fields to project")
    p_st.set_defaults(func=_cmd_status)

    p_dm = sub.add_parser(
        "dag-manifests",
        help=(
            "After dbt parse: write one small dbt manifest per Cosmos group of the generated DAGs "
            "and the shared staging view list into <dbt-dir>/target/dag_manifests; exit 1 when a "
            "group is blocked"
        ),
    )
    p_dm.add_argument("--dbt-dir", required=True, help="dbt project folder with target/manifest.json")
    p_dm.add_argument(
        "--airflow-dags-dir",
        default=None,
        help="Folder of the generated DAG files (default: <dbt-dir>/airflow/dags)",
    )
    p_dm.add_argument("--manifest", default=None, help="manifest.json (default: <dbt-dir>/target/manifest.json)")
    p_dm.add_argument("--format", choices=["toon", "json", "md"], default="toon")
    p_dm.add_argument("--fields", help="Comma-separated fields to project")
    p_dm.set_defaults(func=_cmd_dag_manifests)

    p_vd = sub.add_parser(
        "verify-drift",
        help=(
            "Read-only audit of generated .sql/.yml/.py files for manual edits and IR "
            "source_sha256 staleness; exits 0 only when all tracked files are clean"
        ),
    )
    p_vd.add_argument("--dbt-dir", required=True, help="Generated dbt-core v1 project directory")
    p_vd.add_argument(
        "--airflow-dags-dir",
        default=None,
        help="Optional separate Airflow DAG directory",
    )
    p_vd.add_argument(
        "--ir-dir",
        default=None,
        help="Optional normalized IR directory to check source_sha256 staleness",
    )
    p_vd.add_argument("--format", choices=["toon", "json", "md"], default="toon")
    p_vd.add_argument("--fields", help="Comma-separated fields to project")
    p_vd.set_defaults(func=_cmd_verify_drift)

    p_so = sub.add_parser(
        "signoff",
        help=(
            "Prepare a sign-off request, then record a person-signed VERIFIED sign-off; refused "
            "unless all gates and N consecutive reconcile cycles pass"
        ),
    )
    p_so.add_argument("--model", action="append", required=True, help="Model to sign off (repeatable)")
    p_so.add_argument("--wave", help="Migration wave label")
    p_so.add_argument("--note", help="Free-text note")
    p_so.add_argument(
        "--config",
        default=None,
        help="Optional reconcile_config.yml path to enforce configured dual_run_cycles_required",
    )
    p_so.add_argument(
        "--required-cycles",
        type=int,
        default=None,
        help=(
            "Raise the number of distinct passing dual-run cycles required; it never lowers "
            "the configured dual_run_cycles_required (default 2)."
        ),
    )
    p_so.add_argument("--state-db", default=".odi2dbt/state.db", help="SQLite state ledger path")
    p_so.add_argument("--run-log", help="Optional JSONL structured run log file path")
    p_so.add_argument(
        "--lock-timeout",
        type=float,
        default=None,
        help="Workspace lock acquisition timeout in seconds (default: $ODI2DBT_LOCK_TIMEOUT_SECONDS or 30)",
    )
    p_so.add_argument("--format", choices=["toon", "json", "md"], default="toon")
    p_so.add_argument("--fields", help="Comma-separated fields to project")
    p_so.set_defaults(func=_cmd_signoff)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    fmt: OutputFormat = args.format
    args.format = fmt
    gate = operator_gate_problem(
        redact_literals=bool(getattr(args, "redact_literals", True)) if args.command == "convert" else True,
        allow_external_egress=bool(getattr(args, "allow_external_egress", False)),
    )
    if gate:
        print(f"error: {gate}", file=sys.stderr)
        return 2
    try:
        return int(args.func(args))
    except WorkspaceLockError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
