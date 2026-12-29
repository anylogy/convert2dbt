"""Unified CLI entry point for inf2dbt."""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import re
import sys
import time
import uuid
from collections import Counter
from collections.abc import Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from importlib import import_module
from pathlib import Path
from typing import Any

from inf2dbt.analyze.complexity import assess_corpus, estimate_pruned_tokens, summarize_corpus
from inf2dbt.analyze.fixed_width import split_fixed_width_sources
from inf2dbt.analyze.graph import detect_stateful_local_variables
from inf2dbt.analyze.lookup_seeds import assess_flatfile_lookup
from inf2dbt.analyze.scd2 import apply_scd2_targets
from inf2dbt.analyze.token_budget import LiteralRedactor, chunk_mapping_ir, prune_mapping_ir
from inf2dbt.convert.cosmos_emitter import (
    DEFAULT_DBT_EXECUTABLE_PATH,
    DEFAULT_DBT_PROJECT_PATH,
    DEFAULT_DBT_TARGET,
    DEFAULT_PROFILES_YML_PATH,
    SHARED_STAGING_DAG_FILE,
    check_dbt_target,
    check_deployment_path,
    check_profiles_yml_path,
    cosmos_dag_diagnostics,
    dag_manifest_slices,
    dag_subpath_from_relpath,
    emit_cosmos_dag,
    emit_shared_staging_dag,
    proposal_reads_shared_staging,
    resolve_cosmos_dag_id,
    resolve_cosmos_dag_path,
)
from inf2dbt.convert.dbt_emitter import (
    escaped_jinja_diagnostics,
    merge_equivalent_files,
    merge_with_existing_project_files,
    render_template,
    with_provenance_lines,
    write_emitted_files,
)
from inf2dbt.convert.dbt_packages import install_vendored_packages
from inf2dbt.convert.egress_guard import (
    EgressBlockedError,
    load_env_allowed_hosts,
    parse_allowed_hosts,
    sanitize_diagnostic_text,
)
from inf2dbt.core import dag_manifests
from inf2dbt.core.approval import (
    ApprovalRefusedError,
    ApprovalRequest,
    VerifiedApproval,
    apply_signed_approval,
    approval_request_path,
    build_approval_request,
    find_workflow_for_proposal,
    index_workflows_by_key,
    mark_proposal_modified,
    proposal_identity,
    proposal_ir_binding,
    reset_proposal_approval,
    verify_approval,
    verify_signed_approval,
    write_approved_proposal,
    write_proposal_guarded,
)
from inf2dbt.core.human_signature import (
    APPROVAL_NAMESPACE,
    SIGNOFF_NAMESPACE,
    SignatureError,
    TrustAnchor,
    load_trust_anchor,
    sign_command,
    verify_signature,
)
from inf2dbt.core.io_safety import (
    RunLogger,
    atomic_write_text,
    find_orphaned_files,
    workspace_lock,
)
from inf2dbt.core.naming import NameRegistry
from inf2dbt.core.parallel import map_ordered, resolve_jobs
from inf2dbt.core.redaction import operator_gate_problem
from inf2dbt.core.strict_yaml import (
    TARGET_DIALECTS,
    load_yaml_strict,
    parse_strict_bool,
    validate_override_usage,
)
from inf2dbt.ingest.exec_log_loader import ExecutionLogIndex
from inf2dbt.ingest.normalizer import normalize_bundles
from inf2dbt.ingest.param_parser import ParameterStore
from inf2dbt.ingest.splitter import (
    load_ir_directory,
    load_ir_mapplets,
    split_xml_files,
    write_ir_directory,
)
from inf2dbt.ingest.xml_loader import discover_xml_files
from inf2dbt.models.config import LlmGatewayConfig, OverridesConfig, ProjectConfig
from inf2dbt.models.diagnostics import (
    ConversionDiagnostic,
    ConversionResult,
    EmittedFile,
    ErrorSeverity,
)
from inf2dbt.models.ir import ComplexityAssessment, MappingIR, MappletIR, WorkflowIR
from inf2dbt.models.proposal import HierarchyProposal
from inf2dbt.output.formatter import OutputFormat, format_output, parse_fields, project_rows
from inf2dbt.propose.hierarchy_planner import (
    collect_override_targets,
    command_override_errors,
    load_overrides,
    load_proposals,
    needs_deterministic_engine,
    plan_corpus_hierarchies,
    proposal_target_path,
    render_proposal_markdown_tree,
    row_order_errors,
)
from inf2dbt.state.ledger import (
    LedgerIntegrityError,
    SignOffRefusedError,
    StateLedger,
    detect_dbt_version,
    hash_relative_files,
    mask_sample_diffs,
    prompt_pack_metadata,
)
from inf2dbt.validate.provenance_check import (
    DriftStatus,
    IrSourceIndex,
    audit_drift,
    check_provenance_hashes,
)

_LAZY_EXPORTS: dict[str, str] = {
    "DeterministicConversionEngine": "inf2dbt.convert.deterministic",
    "HybridLlmEngine": "inf2dbt.convert.llm_engine",
    "find_dbt_executable": "inf2dbt.validate.dbt_validator",
    "run_dbt_compile": "inf2dbt.validate.dbt_validator",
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

_DEFAULT_INGEST_FIELDS = [
    "mapping",
    "folder",
    "encoding",
    "sources",
    "targets",
    "nodes",
    "activity",
]

_DEFAULT_ASSESS_FIELDS = [
    "mapping",
    "folder",
    "activity",
    "complexity",
    "route",
    "tokens",
    "triggers",
]

_DEFAULT_PROPOSE_FIELDS = [
    "layer",
    "model_name",
    "materialization",
    "upstream_refs",
    "rationale",
]

_DEFAULT_DIAG_FIELDS = [
    "code",
    "severity",
    "artifact",
    "node",
    "target_path",
    "message",
]

_DEFAULT_RECONCILE_FIELDS = [
    "model",
    "tier",
    "verdict",
    "schema_match",
    "source_rows",
    "target_rows",
    "mismatches",
]

_DEFAULT_DRIFT_FIELDS = [
    "path",
    "status",
    "root",
    "source_artifact",
    "header_source_sha256",
    "ir_source_sha256",
    "reason",
]


def _parse_bool(val: str) -> bool:
    try:
        return parse_strict_bool(val, flag="--schema-freeze")
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc


def _diagnostic_to_row(diag: ConversionDiagnostic) -> dict[str, Any]:
    return {
        "code": diag.code,
        "severity": diag.severity.value,
        "artifact": diag.source_artifact,
        "node": diag.node_name or "-",
        "target_path": str(diag.target_path) if diag.target_path else "-",
        "message": diag.message,
    }


def _assessment_to_row(assessment: ComplexityAssessment) -> dict[str, Any]:
    display_name = (
        f"{assessment.mapping_name}@{assessment.session_name}"
        if assessment.session_name
        else assessment.mapping_name
    )
    return {
        "mapping": display_name,
        "folder": assessment.folder_name,
        "activity": assessment.activity_status,
        "complexity": assessment.complexity,
        "route": assessment.route,
        "triggers": "|".join(assessment.triggers) if assessment.triggers else "-",
        "tokens": assessment.token_estimate,
        "nodes": assessment.metrics.transformation_count,
        "sources": assessment.metrics.source_count,
        "targets": assessment.metrics.target_count,
        "lookups": assessment.metrics.lookup_count,
        "joiners": assessment.metrics.joiner_count,
        "exec_count_12m": (
            assessment.execution_count_12m
            if assessment.execution_count_12m is not None
            else "-"
        ),
    }


def _proposal_model_rows(proposal: HierarchyProposal) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for m in proposal.models:
        rows.append(
            {
                "layer": m.layer,
                "model_name": m.model_name,
                "materialization": m.materialization,
                "relative_path": str(m.relative_path),
                "source_mapping": m.source_mapping,
                "upstream_refs": "|".join(m.upstream_refs) if m.upstream_refs else "-",
                "rationale": m.rationale,
            }
        )
    return rows


DEFAULT_LOCK_TIMEOUT_S: float = 30.0
LOCK_TIMEOUT_ENV = "INF2DBT_LOCK_TIMEOUT"
EMITTED_FILES_MANIFEST = Path(".inf2dbt") / "emitted_files.json"
_PROVENANCE_FOLDER_RE = re.compile(r"folder=([^\s|]+)")
_PROVENANCE_MAPPING_RE = re.compile(r"mapping=([^\s|]+)")
_PROVENANCE_WORKFLOW_RE = re.compile(r"workflow=([^\s|]+)")


def _proposal_fallback_id(prop: HierarchyProposal) -> str:
    return proposal_identity(prop)


def _elapsed_ms(start_mono: float) -> int:
    return max(0, int((time.monotonic() - start_mono) * 1000))


def _new_run_id(prefix: str = "run") -> str:
    return f"{prefix}_{uuid.uuid4().hex[:12]}"


def _lock_timeout_s() -> float:
    raw = os.environ.get(LOCK_TIMEOUT_ENV)
    if raw is None or not raw.strip():
        return DEFAULT_LOCK_TIMEOUT_S
    try:
        value = float(raw.strip())
    except ValueError as exc:
        raise ValueError(f"{LOCK_TIMEOUT_ENV} must be a non-negative number, got {raw!r}.") from exc
    if value < 0:
        raise ValueError(f"{LOCK_TIMEOUT_ENV} must be >= 0, got {value!r}.")
    return value


def dbt_workspace_lock_path(dbt_dir: Path) -> Path:
    """Return the exclusive lockfile path guarding mutations under ``dbt_dir``."""
    return dbt_dir.expanduser().resolve() / ".inf2dbt" / "workspace.lock"


def state_db_lock_path(state_db: Path) -> Path:
    """Return the exclusive lockfile path guarding mutations to ``state_db``."""
    resolved = state_db.expanduser().resolve()
    return resolved.with_name(f"{resolved.name}.lock")


@contextlib.contextmanager
def _acquire_workspace_locks(
    *lock_paths: Path,
    timeout_s: float | None = None,
) -> Iterator[None]:
    """Acquire one or more workspace locks in deterministic sorted order to prevent deadlocks."""
    eff_timeout = _lock_timeout_s() if timeout_s is None else timeout_s
    ordered = sorted(
        {p.expanduser().resolve() for p in lock_paths},
        key=lambda p: p.as_posix(),
    )
    with contextlib.ExitStack() as stack:
        for lp in ordered:
            stack.enter_context(workspace_lock(lp, timeout_s=eff_timeout))
        yield


def _resolve_run_log_path(explicit: str | None, *, base_dir: Path, run_id: str) -> Path:
    if explicit:
        return Path(explicit).expanduser().resolve()
    return base_dir.expanduser().resolve() / "runs" / f"{run_id}.jsonl"


def _write_emitted_files_manifest(
    dbt_dir: Path,
    expected_dbt_rel_paths: set[Path],
    *,
    run_id: str,
    airflow_dags_dir: Path | None = None,
    airflow_dag_rel_paths: set[Path] | None = None,
) -> Path:
    manifest_path = dbt_dir.expanduser().resolve() / EMITTED_FILES_MANIFEST
    payload: dict[str, Any] = {
        "version": "1.0",
        "run_id": run_id,
        "files": sorted({p.as_posix() for p in expected_dbt_rel_paths}),
    }
    if airflow_dags_dir is not None and airflow_dag_rel_paths is not None:
        payload["airflow_dags_dir"] = str(airflow_dags_dir.expanduser().resolve())
        payload["airflow_dag_files"] = sorted({p.as_posix() for p in airflow_dag_rel_paths})
    atomic_write_text(
        manifest_path,
        json.dumps(payload, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    return manifest_path


def _load_emitted_files_manifest(dbt_dir: Path) -> dict[str, Any] | None:
    manifest_path = dbt_dir.expanduser().resolve() / EMITTED_FILES_MANIFEST
    if not manifest_path.is_file():
        return None
    try:
        raw = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    if not isinstance(raw, dict) or not isinstance(raw.get("files"), list):
        return None
    return raw


def _orphan_diagnostics(orphans: list[Path]) -> list[ConversionDiagnostic]:
    return [
        ConversionDiagnostic.from_code(
            "INF-GEN-008",
            source_artifact=rel.as_posix(),
            target_path=rel,
            message=(
                f"Orphaned generator-owned file '{rel.as_posix()}' is not produced by the "
                "current proposal/corpus; review and remove if obsolete."
            ),
        )
        for rel in orphans
    ]


def _expected_paths_from_proposals(
    dbt_dir: Path,
    proposals: Sequence[HierarchyProposal],
    *,
    airflow_dags_dir: Path | None,
) -> set[Path]:
    root = dbt_dir.expanduser().resolve()
    expected: set[Path] = {
        Path("dbt_project.yml"),
        Path("packages.yml"),
        Path("selectors.yml"),
    }
    staging_rel = Path("airflow") / "dags" / SHARED_STAGING_DAG_FILE
    if airflow_dags_dir is None:
        expected.add(staging_rel)
    else:
        staging_abs = airflow_dags_dir.expanduser().resolve() / SHARED_STAGING_DAG_FILE
        if staging_abs.is_relative_to(root):
            expected.add(staging_abs.relative_to(root))
    model_dirs: set[Path] = set()
    source_dirs: set[Path] = set()
    for prop in proposals:
        for pm in prop.models:
            expected.add(pm.relative_path)
            if pm.relative_path.parent != Path("."):
                model_dirs.add(pm.relative_path.parent)
            if pm.layer == "staging" and pm.relative_path.parent != Path("."):
                source_dirs.add(pm.relative_path.parent)
        for spec in prop.offload_specs:
            expected.add(spec.manifest_path)
        if prop.cosmos_dag_path is not None:
            if airflow_dags_dir is None:
                expected.add(prop.cosmos_dag_path)
            else:
                dag_abs = (
                    airflow_dags_dir.expanduser().resolve()
                    / dag_subpath_from_relpath(prop.cosmos_dag_path)
                )
                if dag_abs.is_relative_to(root):
                    expected.add(dag_abs.relative_to(root))
    for d in model_dirs:
        expected.add(d / f"_{d.name}__models.yml")
    for d in source_dirs:
        expected.add(d / f"_{d.name}__sources.yml")
    return expected


def _find_validate_orphans(
    dbt_dir: Path,
    *,
    airflow_dags_dir: Path | None = None,
    proposals: Sequence[HierarchyProposal] | None = None,
    mappings: Sequence[MappingIR] | None = None,
    workflows: Sequence[WorkflowIR] | None = None,
) -> list[Path]:
    root = dbt_dir.expanduser().resolve()
    orphans: list[Path] = []
    if proposals:
        expected = _expected_paths_from_proposals(
            root, proposals, airflow_dags_dir=airflow_dags_dir
        )
        for m in mappings or ():
            for n in m.nodes:
                ff = assess_flatfile_lookup(m, n)
                if ff.eligible_for_seed and ff.seed_rel_path and ff.seeds_yml_rel_path:
                    expected.add(ff.seed_rel_path)
                    expected.add(ff.seeds_yml_rel_path)
        orphans.extend(find_orphaned_files(root, expected))
        if airflow_dags_dir is not None:
            dags_root = airflow_dags_dir.expanduser().resolve()
            if not dags_root.is_relative_to(root):
                expected_dags = {
                    dag_subpath_from_relpath(p.cosmos_dag_path)
                    for p in proposals
                    if p.cosmos_dag_path is not None
                } | {Path(SHARED_STAGING_DAG_FILE)}
                for dag_orphan in find_orphaned_files(dags_root, expected_dags):
                    orphans.append(Path("airflow_dags") / dag_orphan)
        return orphans

    manifest = _load_emitted_files_manifest(root)
    if manifest is not None:
        expected = {Path(str(p)) for p in manifest.get("files", []) if str(p)}
        orphans.extend(find_orphaned_files(root, expected))
        if airflow_dags_dir is not None:
            dags_root = airflow_dags_dir.expanduser().resolve()
            if (
                not dags_root.is_relative_to(root)
                and manifest.get("airflow_dags_dir") == str(dags_root)
                and isinstance(manifest.get("airflow_dag_files"), list)
            ):
                expected_dags = {
                    Path(str(p)) for p in manifest["airflow_dag_files"] if str(p)
                }
                for dag_orphan in find_orphaned_files(dags_root, expected_dags):
                    orphans.append(Path("airflow_dags") / dag_orphan)
        return orphans

    if mappings is not None:
        known_mappings = {m.mapping_name.lower() for m in mappings} | {
            m.artifact_id.lower() for m in mappings
        }
        known_folder_mappings = {
            (m.folder_name.lower(), m.mapping_name.lower()) for m in mappings
        }
        known_folder_workflows = {
            (w.folder_name.lower(), w.workflow_name.lower()) for w in (workflows or ())
        }
        known_workflows = {w.workflow_name.lower() for w in (workflows or ())}
        candidates = find_orphaned_files(root, set())
        expected_from_ir: set[Path] = set()
        for rel in candidates:
            if rel.name in ("dbt_project.yml", "packages.yml", "selectors.yml") or (
                rel.name.endswith(("__sources.yml", "__models.yml"))
                or (rel.name == SHARED_STAGING_DAG_FILE and "dags" in rel.parts)
            ):
                expected_from_ir.add(rel)
                continue
            try:
                head = "\n".join(
                    (root / rel).read_text(encoding="utf-8", errors="ignore").splitlines()[:5]
                )
            except OSError:
                continue
            f_match = _PROVENANCE_FOLDER_RE.search(head)
            folder_val = f_match.group(1).strip().lower() if f_match else ""
            m_match = _PROVENANCE_MAPPING_RE.search(head)
            if m_match:
                m_val = m_match.group(1).strip().lower()
                if folder_val and folder_val != "shared":
                    if (folder_val, m_val) in known_folder_mappings or m_val in known_mappings:
                        if (folder_val, m_val) in known_folder_mappings or "/" in m_val:
                            expected_from_ir.add(rel)
                            continue
                elif m_val in known_mappings:
                    expected_from_ir.add(rel)
                    continue
            if rel.suffix.lower() == ".py" and "dags" in rel.parts:
                w_match = _PROVENANCE_WORKFLOW_RE.search(head)
                if w_match:
                    w_val = w_match.group(1).strip().lower()
                    if folder_val and folder_val != "shared":
                        if (folder_val, w_val) in known_folder_workflows:
                            expected_from_ir.add(rel)
                    elif w_val in known_workflows:
                        expected_from_ir.add(rel)
        return find_orphaned_files(root, expected_from_ir)

    return []


def _proposal_yaml_files(proposal_path: Path) -> list[Path]:
    path = proposal_path.expanduser().resolve()
    if not path.exists():
        raise FileNotFoundError(f"Proposal path does not exist: {proposal_path}")
    files = (
        [path]
        if path.is_file()
        else sorted(p for p in path.glob("*.y*ml") if p.is_file())
    )
    if not files:
        raise FileNotFoundError(f"No proposal YAML files found under: {proposal_path}")
    return files


def _cmd_ingest(args: argparse.Namespace) -> int:
    t0 = time.monotonic()
    input_paths = [Path(p) for p in args.input]
    xml_files = discover_xml_files(input_paths)
    if not xml_files:
        raise FileNotFoundError(f"No XML files discovered under: {args.input}")

    param_store: ParameterStore | None = None
    if args.params:
        param_store = ParameterStore()
        param_store.load_paths([Path(p) for p in args.params])

    exec_logs: ExecutionLogIndex | None = None
    if args.exec_logs:
        exec_logs = ExecutionLogIndex(lookback_days=args.lookback_days)
        exec_logs.load_paths([Path(p) for p in args.exec_logs])

    split_res = split_xml_files(xml_files)
    encoding_by_file = split_res.encoding_by_file
    corpus = normalize_bundles(
        split_res.bundles,
        param_store=param_store,
        exec_logs=exec_logs,
    )
    all_diagnostics = [*split_res.diagnostics, *corpus.diagnostics]
    error_count = sum(1 for d in all_diagnostics if d.severity == ErrorSeverity.ERROR)
    ingest_ok = error_count == 0 and split_res.files_rejected == 0

    out_ir = Path(args.out_ir).expanduser().resolve()
    state_db = Path(args.state_db)
    run_id = _new_run_id()
    run_log_path = _resolve_run_log_path(
        getattr(args, "run_log", None),
        base_dir=state_db.expanduser().resolve().parent,
        run_id=run_id,
    )

    dbt_ver = detect_dbt_version()
    prompt_ver, prompt_hash = prompt_pack_metadata()
    with (
        _acquire_workspace_locks(
            out_ir / ".inf2dbt" / "workspace.lock",
            state_db_lock_path(state_db),
        ),
        RunLogger(run_log_path, run_id=run_id, command="ingest") as run_logger,
    ):
        run_logger.log(
            "run.start",
            out_ir=str(out_ir),
            input_files=len(xml_files),
        )
        for diag in split_res.diagnostics:
            if diag.severity == ErrorSeverity.ERROR:
                run_logger.log(
                    "ingest.file_rejected",
                    level="ERROR",
                    source_artifact=diag.source_artifact,
                    code=diag.code,
                    message=diag.message,
                )

        written_paths = write_ir_directory(
            out_ir,
            corpus.mappings,
            corpus.workflows,
            corpus.mapplets,
            run_id=run_id,
            files_parsed=split_res.files_parsed,
            files_rejected=split_res.files_rejected,
        )

        with StateLedger(state_db) as ledger:
            ledger.start_run(
                "ingest",
                run_id=run_id,
                cli_args={
                    "input": [str(p) for p in input_paths],
                    "params": args.params or [],
                    "exec_logs": args.exec_logs or [],
                    "lookback_days": args.lookback_days,
                    "out_ir": str(out_ir),
                },
                dbt_version=dbt_ver,
                prompt_version=prompt_ver,
                prompt_hash=prompt_hash,
            )
            for mapping in corpus.mappings:
                ledger.record_source_artifact(
                    run_id,
                    artifact_id=mapping.artifact_id,
                    source_path=mapping.source_file,
                    sha256=mapping.source_sha256,
                    detected_encoding=encoding_by_file.get(mapping.source_file, "UTF-8"),
                    object_type="MAPPING",
                    folder_name=mapping.folder_name,
                    object_name=mapping.mapping_name,
                    ir_path=str(written_paths.get(mapping.artifact_id, "")),
                    token_estimate=estimate_pruned_tokens(mapping),
                )
            for wf in corpus.workflows:
                ledger.record_source_artifact(
                    run_id,
                    artifact_id=wf.artifact_id,
                    source_path=wf.source_file,
                    sha256=wf.source_sha256,
                    detected_encoding=encoding_by_file.get(wf.source_file, "UTF-8"),
                    object_type="WORKFLOW",
                    folder_name=wf.folder_name,
                    object_name=wf.workflow_name,
                    ir_path=str(written_paths.get(wf.artifact_id, "")),
                    token_estimate=0,
                )
            ledger.record_diagnostics(run_id, all_diagnostics)
            ledger.finish_run(
                run_id,
                status="COMPLETED" if ingest_ok else "FAILED",
                latency_ms=_elapsed_ms(t0),
            )
        run_logger.log(
            "run.finish",
            level="INFO" if ingest_ok else "ERROR",
            status="COMPLETED" if ingest_ok else "FAILED",
            files_parsed=split_res.files_parsed,
            files_rejected=split_res.files_rejected,
            mappings_count=len(corpus.mappings),
            workflows_count=len(corpus.workflows),
            mapplets_count=len(corpus.mapplets),
            errors=error_count,
            latency_ms=_elapsed_ms(t0),
        )

    mapping_rows: list[dict[str, Any]] = []
    for mapping in corpus.mappings:
        src_cnt = sum(1 for n in mapping.nodes if n.node_type == "Source Definition")
        tgt_cnt = sum(1 for n in mapping.nodes if n.node_type == "Target Definition")
        trans_cnt = len(mapping.nodes) - src_cnt - tgt_cnt
        display_name = (
            f"{mapping.mapping_name}@{mapping.session_name}"
            if mapping.session_name
            else mapping.mapping_name
        )
        mapping_rows.append(
            {
                "mapping": display_name,
                "folder": mapping.folder_name,
                "encoding": encoding_by_file.get(mapping.source_file, "UTF-8"),
                "sources": src_cnt,
                "targets": tgt_cnt,
                "nodes": trans_cnt,
                "activity": mapping.activity_status,
                "ir_path": str(written_paths.get(mapping.artifact_id, "")),
            }
        )

    fields = parse_fields(args.fields) or _DEFAULT_INGEST_FIELDS
    payload: dict[str, Any] = {
        "run_id": run_id,
        "status": "PASS" if ingest_ok else "FAIL",
        "ir_dir": str(out_ir),
        "run_log": str(run_log_path),
        "files_parsed": split_res.files_parsed,
        "files_rejected": split_res.files_rejected,
        "mappings_count": len(corpus.mappings),
        "workflows_count": len(corpus.workflows),
        "mapplets_count": len(corpus.mapplets),
        "diagnostics_count": len(all_diagnostics),
        "errors": error_count,
        "mappings": project_rows(mapping_rows, fields),
    }
    if all_diagnostics:
        payload["diagnostics"] = [_diagnostic_to_row(d) for d in all_diagnostics]

    fmt: OutputFormat = args.format
    print(format_output(payload, fmt=fmt))
    return 0 if ingest_ok else 1


def _cmd_assess(args: argparse.Namespace) -> int:
    t0 = time.monotonic()
    ir_dir = Path(args.ir_dir)
    mappings, workflows = load_ir_directory(ir_dir)
    assessments, mapping_diagnostics = assess_corpus(mappings, max_tokens=args.max_tokens)
    summary, completeness_diagnostics = summarize_corpus(mappings, workflows, assessments)
    diagnostics = [*mapping_diagnostics, *completeness_diagnostics]

    dbt_ver = detect_dbt_version()
    prompt_ver, prompt_hash = prompt_pack_metadata()
    with StateLedger(Path(args.state_db)) as ledger:
        run_id = ledger.start_run(
            "assess",
            cli_args={
                "ir_dir": str(ir_dir),
                "max_tokens": args.max_tokens,
            },
            dbt_version=dbt_ver,
            prompt_version=prompt_ver,
            prompt_hash=prompt_hash,
        )
        for assessment in assessments:
            ledger.record_assessment(run_id, assessment)
        ledger.record_diagnostics(run_id, diagnostics)
        ledger.finish_run(run_id, status="COMPLETED", latency_ms=_elapsed_ms(t0))

    fields = parse_fields(args.fields) or _DEFAULT_ASSESS_FIELDS
    rows = project_rows([_assessment_to_row(a) for a in assessments], fields)

    corpus_summary_dict: dict[str, Any] = {
        "completeness_status": summary.completeness_status,
        "workflows_count": summary.workflows_count,
        "mappings_count": summary.mappings_count,
        "session_tasks_count": summary.session_tasks_count,
        "missing_session_definitions_count": summary.missing_session_definitions_count,
        "missing_mappings_count": summary.missing_mappings_count,
        "missing_references_count": summary.missing_references_count,
        "orphan_mappings_count": summary.orphan_mappings_count,
        "diagnostics_count": len(diagnostics),
        "errors_count": sum(1 for d in diagnostics if d.severity == ErrorSeverity.ERROR),
    }

    payload: dict[str, Any] = {
        "assessments": rows,
        "corpus_summary": corpus_summary_dict,
        "route_summary": summary.route_counts,
        "transformation_types": summary.transformation_type_counts,
    }
    if summary.missing_references:
        payload["missing_references"] = [
            {
                "workflow": ref.workflow_artifact_id,
                "task": ref.task_instance_name,
                "session": ref.session_name or "-",
                "mapping": ref.mapping_name or "-",
                "reason": ref.reason,
            }
            for ref in summary.missing_references
        ]
    if summary.orphan_mappings:
        payload["orphan_mappings"] = [
            {"artifact": art_id} for art_id in summary.orphan_mappings
        ]
    if args.include_diagnostics and diagnostics:
        payload["diagnostics"] = [_diagnostic_to_row(d) for d in diagnostics]
    elif completeness_diagnostics:
        payload["diagnostics"] = [_diagnostic_to_row(d) for d in completeness_diagnostics]

    fmt: OutputFormat = args.format
    print(format_output(payload, fmt=fmt))
    return 0


def _cmd_propose(args: argparse.Namespace) -> int:
    t0 = time.monotonic()
    ir_dir = Path(args.ir_dir)
    mappings, workflows = load_ir_directory(ir_dir)
    mapplets = load_ir_mapplets(ir_dir)
    overrides = load_overrides(Path(args.overrides)) if args.overrides else None

    proposals = plan_corpus_hierarchies(
        mappings,
        workflows,
        workflow_filter=args.workflow,
        overrides=overrides,
        ir_dir=ir_dir,
        mapplets=mapplets,
        trigger_model=args.trigger_model,
        schedule_timezone=args.schedule_timezone,
    )

    out_proposal = Path(args.out_proposal)
    target_paths: list[Path] = []
    registry = NameRegistry(namespace="proposal_file")
    for idx, prop in enumerate(proposals):
        target = proposal_target_path(prop, out_proposal)
        registry.register(str(target), f"{prop.folder_name}/{prop.workflow_name}#{idx}")
        target_paths.append(target)

    saved_paths: list[Path] = []
    effective_proposals: list[HierarchyProposal] = []
    write_outcomes: list[str] = []
    preserved_reviewed: list[tuple[Path, str]] = []
    dbt_ver = detect_dbt_version()
    prompt_ver, prompt_hash = prompt_pack_metadata()
    state_db = Path(args.state_db)
    with _acquire_workspace_locks(state_db_lock_path(state_db)), StateLedger(state_db) as ledger:
        run_id = ledger.start_run(
            "propose",
            cli_args={
                "ir_dir": str(ir_dir),
                "workflow": args.workflow,
                "overrides": args.overrides,
                "out_proposal": str(out_proposal),
                "force": bool(args.force),
            },
            dbt_version=dbt_ver,
            prompt_version=prompt_ver,
            prompt_hash=prompt_hash,
        )
        for prop, target in zip(proposals, target_paths, strict=True):
            outcome = write_proposal_guarded(prop, target, force=bool(args.force))
            saved_paths.append(target)
            write_outcomes.append(outcome)
            if outcome == "PRESERVED_REVIEWED":
                existing_raw = load_yaml_strict(target)
                existing_prop = HierarchyProposal.model_validate(existing_raw)
                effective_proposals.append(existing_prop)
                preserved_reviewed.append((target, existing_prop.approval_status))
                pid = _proposal_fallback_id(existing_prop)
                ledger.record_proposal_approval(
                    pid,
                    approval_status=existing_prop.approval_status,
                    approved_by=existing_prop.approved_by,
                    approved_at=existing_prop.approved_at,
                    approval_note=existing_prop.approval_note,
                    approval_run_id=run_id,
                    proposal=existing_prop,
                    proposal_path=str(target),
                    preserve_existing_approver=True,
                )
            else:
                written_prop = reset_proposal_approval(prop) if args.force else prop
                effective_proposals.append(written_prop)
                ledger.record_proposal(run_id, written_prop, proposal_path=str(target))
        ledger.finish_run(run_id, status="COMPLETED", latency_ms=_elapsed_ms(t0))

    for preserved_path, preserved_status in preserved_reviewed:
        print(
            f"preserved reviewed proposal {preserved_path} "
            f"(approval_status={preserved_status}); pass --force to overwrite and reset "
            "approval to PROPOSED.",
            file=sys.stderr,
        )

    fmt: OutputFormat = args.format
    if fmt == "md":
        print(
            "\n\n---\n\n".join(
                render_proposal_markdown_tree(p, path)
                for p, path in zip(effective_proposals, saved_paths, strict=True)
            )
        )
    else:
        fields = parse_fields(args.fields) or _DEFAULT_PROPOSE_FIELDS
        if len(effective_proposals) == 1:
            prop = effective_proposals[0]
            payload: dict[str, Any] = {
                "workflow": prop.workflow_name,
                "proposal_path": str(saved_paths[0]),
                "write_status": write_outcomes[0],
                "cosmos_dag": str(prop.cosmos_dag_path) if prop.cosmos_dag_path else "-",
                "proposed_models": project_rows(_proposal_model_rows(prop), fields),
            }
            if prop.offload_tasks:
                payload["offload_tasks"] = prop.offload_tasks
            if prop.selectors:
                payload["selectors"] = [s.name for s in prop.selectors]
        else:
            summary_rows = []
            for prop, sp, outcome in zip(
                effective_proposals, saved_paths, write_outcomes, strict=True
            ):
                summary_rows.append(
                    {
                        "workflow": prop.workflow_name,
                        "folder": prop.folder_name,
                        "models": len(prop.models),
                        "offload_tasks": len(prop.offload_tasks),
                        "cosmos_dag": str(prop.cosmos_dag_path or "-"),
                        "write_status": outcome,
                        "proposal_path": str(sp),
                    }
                )
            payload = {
                "run_id": run_id,
                "proposals": summary_rows,
            }
            if preserved_reviewed:
                payload["preserved_reviewed"] = [str(p) for p, _ in preserved_reviewed]

        print(format_output(payload, fmt=fmt))
    return 0


def _signature_path(request_path: Path) -> Path:
    return request_path.with_name(request_path.name + ".sig")


def _read_signature(sig_path: Path) -> str:
    return sig_path.read_text(encoding="utf-8", errors="replace").strip()


def _cmd_approve(args: argparse.Namespace) -> int:
    """Record a person's signed approval (or mark proposals MODIFIED) (#72).

    APPROVED needs a signature: the first run writes ``<proposal>.approval.json`` next to each
    proposal and stops with SIGNATURE_REQUIRED; a person reviews it and runs
    ``ssh-keygen -Y sign -n 2dbt-approval`` on it; the next run verifies ``<request>.sig``
    against the operator's allowed signers and records the approval. Nothing is recorded
    unless every listed proposal verifies.
    """
    t0 = time.monotonic()
    overrides = load_overrides(Path(args.overrides)) if args.overrides else OverridesConfig()
    proposal_files = _proposal_yaml_files(Path(args.proposal))
    loaded: list[tuple[Path, HierarchyProposal]] = []
    for pf in proposal_files:
        raw = load_yaml_strict(pf)
        if not isinstance(raw, dict):
            raise ValueError(f"Proposal YAML '{pf}' must be a mapping.")
        loaded.append((pf, HierarchyProposal.model_validate(raw)))

    now = datetime.now(UTC).isoformat()
    state_db = Path(args.state_db)
    prepared: list[tuple[Path, HierarchyProposal, ApprovalRequest | None, str | None]] = []
    pending: list[dict[str, Any]] = []
    if args.status == "MODIFIED":
        prepared = [
            (pf, mark_proposal_modified(prop, approval_note=args.note), None, None)
            for pf, prop in loaded
        ]
    else:
        ir_cache: dict[Path, tuple[list[MappingIR], list[WorkflowIR], list[MappletIR]]] = {}
        anchor: TrustAnchor | None = None
        anchor_error: str | None = None
        for pf, prop in loaded:
            pid = _proposal_fallback_id(prop)
            row: dict[str, Any] = {"proposal_id": pid, "proposal_path": str(pf)}
            if not (prop.source_sha256 or "").strip():
                pending.append(
                    {
                        **row,
                        "status": "REFUSED",
                        "reason": (
                            "the proposal has no source_sha256, so no export grounds it; "
                            "re-run 'inf2dbt propose'"
                        ),
                    }
                )
                continue
            ir_path = Path(args.ir_dir or prop.ir_dir or ".inf2dbt/ir").expanduser().resolve()
            if ir_path not in ir_cache:
                ir_mappings, ir_workflows = load_ir_directory(ir_path)
                ir_cache[ir_path] = (ir_mappings, ir_workflows, load_ir_mapplets(ir_path))
            binding = proposal_ir_binding(prop, *ir_cache[ir_path])
            if not binding.source_sha256 or not binding.ir_sha256:
                pending.append(
                    {**row, "status": "REFUSED", "reason": f"no IR in {ir_path} backs it"}
                )
                continue
            sealed_src = (prop.source_sha256 or "").strip()
            if sealed_src and sealed_src != binding.source_sha256:
                pending.append(
                    {
                        **row,
                        "status": "REFUSED",
                        "reason": (
                            "the export changed after propose (source_sha256 differs); "
                            "re-run 'inf2dbt propose --force'"
                        ),
                    }
                )
                continue
            request = build_approval_request(
                prop, binding=binding, overrides=overrides, note=args.note
            )
            req_path = approval_request_path(pf)
            if not req_path.is_file() or req_path.read_text(encoding="utf-8") != request.text:
                atomic_write_text(req_path, request.text, encoding="utf-8")
            sig_path = _signature_path(req_path)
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
            signature = _read_signature(sig_path)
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
                            f"{exc}; if the proposal changed, review the new request and "
                            "sign it again (replace the old .sig)"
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
                note=args.note,
            )
            prepared.append((pf, sealed, request, signature))

    if pending:
        waiting = all(p["status"] == "SIGNATURE_REQUIRED" for p in pending)
        refusal: dict[str, Any] = {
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
        print(format_output(refusal, fmt=args.format))
        return 1

    dbt_ver = detect_dbt_version()
    prompt_ver, prompt_hash = prompt_pack_metadata()
    approved_rows: list[dict[str, Any]] = []
    with _acquire_workspace_locks(state_db_lock_path(state_db)):
        with StateLedger(state_db) as ledger:
            problems = ledger.decision_chain_problems()
            if problems:
                raise LedgerIntegrityError(problems[0])
            run_id = ledger.start_run(
                "approve",
                cli_args={
                    "proposal": str(args.proposal),
                    "overrides": args.overrides,
                    "status": args.status,
                    "note": args.note,
                },
                dbt_version=dbt_ver,
                prompt_version=prompt_ver,
                prompt_hash=prompt_hash,
            )
            for pf, updated, request, signature in prepared:
                pid = _proposal_fallback_id(updated)
                if request is not None and signature is not None:
                    ledger.record_approval_decision(
                        proposal_id=pid,
                        payload=request.text,
                        signature=signature,
                        run_id=run_id,
                    )
                write_approved_proposal(updated, pf)
                ledger.record_proposal_approval(
                    pid,
                    approval_status=args.status,
                    approved_by=updated.approved_by,
                    approved_at=updated.approved_at or now,
                    approval_note=args.note,
                    approval_run_id=run_id,
                    proposal=updated,
                    proposal_path=str(pf),
                    require_approver=args.status == "APPROVED",
                )
                approved_rows.append(
                    {
                        "proposal_id": pid,
                        "workflow": updated.workflow_name,
                        "approval_status": args.status,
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

    fields = parse_fields(args.fields)
    signers = sorted({str(r["approved_by"]) for r in approved_rows} - {"-"})
    payload: dict[str, Any] = {
        "run_id": run_id,
        "status": args.status,
        "recorded": True,
        "approved_by": ", ".join(signers) or "-",
        "proposals": project_rows(approved_rows, fields) if fields else approved_rows,
    }
    print(format_output(payload, fmt=args.format))
    return 0


def _find_mapping(mappings: list[MappingIR], query: str) -> MappingIR:
    q = query.strip().lower()
    for m in mappings:
        if m.mapping_name.lower() == q or m.artifact_id.lower() == q:
            return m
    raise ValueError(f"Mapping '{query}' not found in IR directory.")


def _cmd_inspect(args: argparse.Namespace) -> int:
    ir_dir = Path(args.ir_dir)
    mappings, _ = load_ir_directory(ir_dir)
    mapping = _find_mapping(mappings, args.mapping)

    if args.prune:
        budget = chunk_mapping_ir(
            mapping,
            max_input_tokens=args.max_tokens,
            redact_literals=args.redact_literals,
            subgraph=args.subgraph,
        )
        chunk_rows = [
            {
                "chunk_id": ch.chunk_id,
                "tokens": ch.token_count,
                "nodes": "|".join(ch.node_names),
            }
            for ch in budget.chunks
        ]
        payload: dict[str, Any] = {
            "mapping": mapping.mapping_name,
            "folder": mapping.folder_name,
            "pruned": True,
            "redacted_literals_count": budget.redactor.mapping_count,
            "total_tokens": budget.total_tokens,
            "was_chunked": budget.was_chunked,
            "chunks": chunk_rows,
            "ir": (
                budget.chunks[0].pruned_ir
                if len(budget.chunks) == 1
                else [ch.pruned_ir for ch in budget.chunks]
            ),
        }
        if budget.diagnostics:
            payload["diagnostics"] = [_diagnostic_to_row(d) for d in budget.diagnostics]
    else:
        redactor = LiteralRedactor() if args.redact_literals else None
        raw_ir = prune_mapping_ir(
            mapping,
            subgraph=args.subgraph,
            redactor=redactor,
            keep_unconnected_ports=True,
        )
        payload = {
            "mapping": mapping.mapping_name,
            "folder": mapping.folder_name,
            "pruned": False,
            "redacted_literals_count": redactor.mapping_count if redactor else 0,
            "ir": raw_ir,
        }

    fmt: OutputFormat = args.format
    print(format_output(payload, fmt=fmt))
    return 0


_APPROVED_STATUSES = frozenset({"APPROVED"})
_OK_CONVERSION_STATUSES = frozenset({"CONVERTED", "SKIPPED"})


_SOURCE_CALL_RE = re.compile(r"source\(\s*'([^']+)'\s*,\s*'([^']+)'\s*\)")


def _resolve_proposal_mappings(
    folder: str,
    mapping_name: str,
    mappings_by_name: dict[tuple[str, str], list[MappingIR]],
    mappings: list[MappingIR],
    *,
    session_variants: dict[str, str],
) -> tuple[list[MappingIR], list[ConversionDiagnostic]]:
    """Resolve a proposal's mapping name to IR without guessing across folders or sessions."""
    artifact = f"{folder}/{mapping_name}"
    candidates = mappings_by_name.get((folder, mapping_name), [])
    diags: list[ConversionDiagnostic] = []
    if not candidates:
        elsewhere = [m for m in mappings if m.mapping_name == mapping_name]
        folders = sorted({m.folder_name for m in elsewhere})
        if len(folders) != 1:
            reason = (
                f"exists in several folders {folders}; a shortcut target cannot be chosen"
                if folders
                else "is not in the IR directory"
            )
            diags.append(
                ConversionDiagnostic.from_code(
                    "INF-GEN-022",
                    source_artifact=artifact,
                    message=f"Mapping '{mapping_name}' {reason}.",
                )
            )
            return [], diags
        candidates = elsewhere
        diags.append(
            ConversionDiagnostic.from_code(
                "INF-GEN-022",
                source_artifact=artifact,
                severity=ErrorSeverity.WARNING,
                message=(
                    f"Mapping '{mapping_name}' is not in folder '{folder}'; "
                    f"using the only one in the corpus, from folder '{folders[0]}' (shortcut)."
                ),
            )
        )
    if len(candidates) > 1:
        key = f"{candidates[0].folder_name}/{mapping_name}"
        sessions = sorted(m.session_name or "" for m in candidates)
        chosen = session_variants.get(key)
        picked = [m for m in candidates if chosen and m.session_name == chosen]
        if not picked:
            detail = (
                f"session '{chosen}' is not one of {sessions}"
                if chosen
                else f"sessions {sessions} apply conflicting overrides"
            )
            diags.append(
                ConversionDiagnostic.from_code(
                    "INF-GEN-023",
                    source_artifact=key,
                    message=(
                        f"Mapping '{mapping_name}': {detail}. One dbt model can reproduce "
                        f"only one; set overrides.yml session_variants: {{'{key}': <session>}}."
                    ),
                )
            )
            return [], diags
        candidates = picked
    return candidates, diags


def _dedupe_emitted_files(
    files: list[EmittedFile],
) -> tuple[dict[Path, EmittedFile], list[ConversionDiagnostic]]:
    """Keep one file per path; a second, different file for the same path is an error."""
    kept: dict[Path, EmittedFile] = {}
    diags: list[ConversionDiagnostic] = []
    for ef in files:
        prev = kept.get(ef.relative_path)
        if prev is None:
            kept[ef.relative_path] = ef
            continue
        if prev.content == ef.content:
            continue
        merged = merge_equivalent_files(prev, ef)
        if merged is not None:
            kept[ef.relative_path] = merged
        else:
            diags.append(
                ConversionDiagnostic.from_code(
                    "INF-GEN-021",
                    source_artifact=str(ef.relative_path),
                    target_path=ef.relative_path,
                    message=(
                        f"'{ef.relative_path}' is emitted twice with different content; "
                        "the first is kept. Rename one model in the proposal."
                    ),
                )
            )
    return kept, diags


def _mapping_name_from_artifact(artifact_id: str) -> str:
    return artifact_id.split("/", 1)[-1].split("@", 1)[0]


def _collect_dag_blockers(
    proposals: list[HierarchyProposal],
    workflows: list[WorkflowIR],
    conversion_results: list[ConversionResult],
    result_prop_indices: list[int],
    path_to_prop_mappings: dict[Path, set[tuple[int, str]]],
    artifact_to_prop_mappings: dict[str, set[tuple[int, str]]],
    var_conflict_artifacts: dict[str, set[str]],
    all_diagnostics: list[ConversionDiagnostic],
    *,
    workflows_by_key: dict[tuple[str, str], WorkflowIR] | None = None,
) -> tuple[list[list[str]], list[list[str]]]:
    """Build per-proposal blocked mappings and project/workflow blocking errors.

    Evaluated after all conversion, var-conflict (INF-GEN-020), file-clash (INF-GEN-021),
    file-write (INF-SEC-003), vendored-package, and hybrid compile-repair diagnostics are
    collected so no ERROR leaves an unguarded deployable Airflow DAG.
    """
    n_props = len(proposals)
    blocked_sets: list[set[str]] = [set() for _ in range(n_props)]
    error_lists: list[list[str]] = [[] for _ in range(n_props)]

    wf_name_counts = Counter(p.workflow_name for p in proposals)
    workflow_artifact_to_props: dict[str, list[int]] = {}
    mapping_key_to_props: dict[tuple[str, str], list[int]] = {}
    mapping_name_to_props: dict[str, list[int]] = {}
    for idx, prop in enumerate(proposals):
        wf_art = f"{prop.folder_name}/{prop.workflow_name}"
        workflow_artifact_to_props.setdefault(wf_art, []).append(idx)
        if wf_name_counts[prop.workflow_name] == 1:
            workflow_artifact_to_props.setdefault(prop.workflow_name, []).append(idx)
        wf_ir = find_workflow_for_proposal(prop, workflows, workflows_by_key=workflows_by_key)
        owned_names = {pm.source_mapping for pm in prop.models} | set(prop.offload_tasks)
        if wf_ir is not None:
            owned_names.update(
                t.mapping_name
                for t in wf_ir.tasks
                if t.task_type.lower() == "session" and t.mapping_name
            )
        for mname in owned_names:
            mapping_key_to_props.setdefault((prop.folder_name, mname), []).append(idx)
            mapping_name_to_props.setdefault(mname, []).append(idx)

    diag_to_prop_mappings: dict[int, set[tuple[int, str]]] = {}
    for res, prop_idx in zip(conversion_results, result_prop_indices, strict=True):
        mname = _mapping_name_from_artifact(res.artifact_id)
        for diag in res.diagnostics:
            diag_to_prop_mappings.setdefault(id(diag), set()).add((prop_idx, mname))
        has_err = any(d.severity == ErrorSeverity.ERROR for d in res.diagnostics)
        if res.status not in _OK_CONVERSION_STATUSES or has_err:
            blocked_sets[prop_idx].add(mname)

    for diag in all_diagnostics:
        if diag.severity != ErrorSeverity.ERROR:
            continue
        attributed = False

        if id(diag) in diag_to_prop_mappings:
            for prop_idx, mname in diag_to_prop_mappings[id(diag)]:
                blocked_sets[prop_idx].add(mname)
                attributed = True

        if diag.source_artifact in artifact_to_prop_mappings:
            for prop_idx, mname in artifact_to_prop_mappings[diag.source_artifact]:
                blocked_sets[prop_idx].add(mname)
                attributed = True

        if diag.code == "INF-GEN-020" and diag.source_artifact in var_conflict_artifacts:
            for aid in var_conflict_artifacts[diag.source_artifact]:
                targets = artifact_to_prop_mappings.get(aid)
                if targets:
                    for prop_idx, mname in targets:
                        blocked_sets[prop_idx].add(mname)
                        attributed = True
                else:
                    mname = _mapping_name_from_artifact(aid)
                    folder_part = aid.split("/", 1)[0] if "/" in aid else ""
                    prop_indices = (
                        mapping_key_to_props.get((folder_part, mname), ())
                        if folder_part
                        else mapping_name_to_props.get(mname, ())
                    )
                    for prop_idx in prop_indices:
                        blocked_sets[prop_idx].add(mname)
                        attributed = True

        if diag.target_path is not None and diag.target_path in path_to_prop_mappings:
            for prop_idx, mname in path_to_prop_mappings[diag.target_path]:
                blocked_sets[prop_idx].add(mname)
                attributed = True

        if not attributed and diag.source_artifact in workflow_artifact_to_props:
            err_text = f"{diag.code}: {diag.message}"
            for prop_idx in workflow_artifact_to_props[diag.source_artifact]:
                if err_text not in error_lists[prop_idx]:
                    error_lists[prop_idx].append(err_text)
                attributed = True

        if not attributed:
            err_text = f"{diag.code}: {diag.message}"
            for prop_idx in range(n_props):
                if err_text not in error_lists[prop_idx]:
                    error_lists[prop_idx].append(err_text)

    return [sorted(s) for s in blocked_sets], error_lists


def _collect_shared_task_models(
    proposals: list[HierarchyProposal],
    workflows: list[WorkflowIR],
    blocked_by_prop: list[list[str]],
    blocking_errors_by_prop: list[list[str]],
    *,
    workflows_by_key: dict[tuple[str, str], WorkflowIR] | None = None,
) -> tuple[dict[str, dict[int, str]], dict[str, set[int]]]:
    tasks: dict[str, dict[int, str]] = {}
    reads: dict[str, set[int]] = {}
    for idx, prop in enumerate(proposals):
        wf_ir = find_workflow_for_proposal(prop, workflows, workflows_by_key=workflows_by_key)
        slices = dag_manifest_slices(
            prop,
            wf_ir,
            blocked_mappings=blocked_by_prop[idx],
            blocking_errors=blocking_errors_by_prop[idx],
        )
        for group in slices.values():
            for name in group["models"]:
                tasks.setdefault(name.lower(), {})[idx] = name
            for name in group["reads"]:
                reads.setdefault(name.lower(), set()).add(idx)
    return tasks, reads


def _shared_task_model_diagnostics(
    proposals: list[HierarchyProposal],
    workflows: list[WorkflowIR],
    blocked_by_prop: list[list[str]],
    blocking_errors_by_prop: list[list[str]],
    *,
    workflows_by_key: dict[tuple[str, str], WorkflowIR] | None = None,
) -> list[tuple[int, ConversionDiagnostic]]:
    """INF-DAG-009 for each dbt model that two workflow DAGs would build (#90).

    A staging view over sources is built once, by the shared staging DAG; any other model is a
    task of every workflow DAG that has it (one mapping in two workflows, or a shared staging
    model that is not a view), so two DAGs would build the same table. A model that one DAG
    builds and another reads as a shared staging view cannot be built once either.
    `dag-manifests` blocks these DAGs too; convert reports them first and guards the DAGs.
    Returns (proposal index, diagnostic) pairs.
    """
    tasks, reads = _collect_shared_task_models(
        proposals,
        workflows,
        blocked_by_prop,
        blocking_errors_by_prop,
        workflows_by_key=workflows_by_key,
    )

    def _label(idx: int) -> str:
        return f"{proposals[idx].folder_name}/{proposals[idx].workflow_name}"

    out: list[tuple[int, ConversionDiagnostic]] = []
    for key, builders in sorted(tasks.items()):
        readers = sorted(reads.get(key, set()) - set(builders))
        if len(builders) < 2 and not readers:
            continue
        name = builders[min(builders)]
        what = f"is built by the DAGs of {', '.join(sorted(_label(i) for i in builders))}"
        if readers:
            shown = ", ".join(sorted(_label(i) for i in readers))
            what += f" and read as a shared staging view by the DAGs of {shown}"
        message = (
            f"dbt model {name} {what}: two DAGs must not build the same table or view. Run the "
            "mapping in one workflow only, or make the model a view over sources, which the "
            "shared staging DAG builds once; these DAGs fail closed until then."
        )
        for idx in sorted({*builders, *readers}):
            diag = ConversionDiagnostic.from_code(
                "INF-DAG-009", source_artifact=_label(idx), node_name=name, message=message
            )
            out.append((idx, diag))
    return out


def _check_packages_mode(args: argparse.Namespace) -> None:
    """Hub packages are downloaded at `dbt deps`; refuse them unless egress is allowed."""
    if args.packages_mode == "hub" and not args.allow_external_egress:
        raise ValueError(
            "--packages-mode hub downloads packages from hub.getdbt.com and does not work "
            "air-gapped; use --packages-mode local (default) or pass --allow-external-egress "
            "(development only)."
        )


def _ensure_run_id_var_in_project_yml(
    scaffolding: list[EmittedFile],
    run_id_var: str | None,
) -> list[EmittedFile]:
    """Register opt-in run_id_var with a 0 compile-time fallback in dbt_project.yml vars."""
    if not run_id_var:
        return scaffolding
    out: list[EmittedFile] = []
    for ef in scaffolding:
        if ef.relative_path != Path("dbt_project.yml"):
            out.append(ef)
            continue
        doc = load_yaml_strict(ef.content)
        if not isinstance(doc, dict):
            out.append(ef)
            continue
        vars_dict = dict(doc.get("vars") or {}) if isinstance(doc.get("vars"), dict) else {}
        if run_id_var in vars_dict:
            out.append(ef)
            continue
        vars_dict[run_id_var] = 0
        header_lines = [
            line
            for line in ef.content.splitlines()
            if line.startswith("# ") and not line.startswith("# inf2dbt-hash:")
        ]
        body = render_template(
            "dbt_project.yml.j2",
            project_name=str(doc.get("name") or "enterprise_dwh"),
            profile_name=str(doc.get("profile") or "corporate_dwh"),
            dbt_vars=dict(sorted(vars_dict.items())),
        )
        updated = with_provenance_lines(ef.relative_path, header_lines, body)
        out.append(ef.model_copy(update={"content": updated}))
    return out


def _cmd_convert(args: argparse.Namespace) -> int:
    from inf2dbt.convert.dbt_emitter import _TEMPLATES_DIR
    from inf2dbt.convert.deterministic import (
        built_relation_index,
        collect_var_values,
        emit_project_scaffolding,
        find_shared_targets,
        merge_schema_yml_files,
        shared_target_blockers,
        source_relation_index,
        var_conflict_diagnostics,
    )
    from inf2dbt.convert.expr_translator import use_run_id_var, use_session_timezone
    from inf2dbt.convert.llm_engine import resolve_ca_bundle
    from inf2dbt.convert.result_codec import decode_result, encode_result
    from inf2dbt.core.result_store import ResultStore, input_key, tool_fingerprint

    t0 = time.monotonic()
    jobs = resolve_jobs(args.jobs)
    if args.mode == "hybrid" and args.max_fix_attempts > 0 and args.force:
        raise ValueError(
            "--force cannot be combined with the hybrid auto-fix loop; "
            "fix human-edited files first."
        )
    _check_packages_mode(args)
    proposals = load_proposals(Path(args.proposal))
    status_refusal = [
        ConversionDiagnostic.from_code(
            "INF-GEN-007",
            source_artifact=p.workflow_name,
            message=reason,
        )
        for p in proposals
        if p.approval_status not in _APPROVED_STATUSES
        and (reason := verify_approval(p, expected_source_sha256="", overrides=None)) is not None
    ]
    if status_refusal:
        print(
            format_output(
                {
                    "status": "REFUSED",
                    "diagnostics": [_diagnostic_to_row(d) for d in status_refusal],
                },
                fmt=args.format,
            )
        )
        return 1
    ir_dir_str = args.ir_dir or next((p.ir_dir for p in proposals if p.ir_dir), None)
    ir_dir = Path(ir_dir_str) if ir_dir_str else Path(".inf2dbt/ir")

    mappings, workflows = load_ir_directory(ir_dir)
    workflows_by_key = index_workflows_by_key(workflows)
    mapplets = load_ir_mapplets(ir_dir)
    mappings_by_name: dict[tuple[str, str], list[MappingIR]] = {}
    for m in mappings:
        mappings_by_name.setdefault((m.folder_name, m.mapping_name), []).append(m)

    overrides = load_overrides(Path(args.overrides)) if args.overrides else None
    if overrides is not None:
        known_models, known_folders, known_dbdnames, known_components = collect_override_targets(
            mappings,
            workflows,
            overrides=overrides,
            mapplets=mapplets,
            proposals=proposals,
        )
        override_errors = validate_override_usage(
            overrides,
            known_models=known_models,
            known_folders=known_folders,
            known_dbdnames=known_dbdnames,
            known_components=known_components,
        ) + command_override_errors(overrides, workflows) + row_order_errors(overrides, mappings)
        if override_errors:
            raise ValueError(
                "Unmatched override key(s) in overrides.yml:\n- "
                + "\n- ".join(override_errors)
            )

    anchor: TrustAnchor | None = None
    anchor_error = ""
    try:
        anchor = load_trust_anchor()
    except SignatureError as exc:
        anchor_error = f"approval signatures cannot be verified: {exc}"
    verified_approvals: list[VerifiedApproval | None] = []
    refusal: list[ConversionDiagnostic] = []
    for p in proposals:
        try:
            if anchor is None:
                raise ApprovalRefusedError(anchor_error)
            verified_approvals.append(
                verify_signed_approval(
                    p,
                    binding=proposal_ir_binding(p, mappings, workflows, mapplets),
                    overrides=overrides,
                    anchor=anchor,
                )
            )
        except ApprovalRefusedError as exc:
            verified_approvals.append(None)
            refusal.append(
                ConversionDiagnostic.from_code(
                    "INF-GEN-007", source_artifact=p.workflow_name, message=str(exc)
                )
            )
    if not refusal:
        with StateLedger(Path(args.state_db)) as chain_ledger:
            refusal.extend(
                ConversionDiagnostic.from_code(
                    "INF-GEN-007", source_artifact="state-ledger", message=problem
                )
                for problem in chain_ledger.decision_chain_problems()
            )
    if refusal:
        print(
            format_output(
                {
                    "status": "REFUSED",
                    "diagnostics": [_diagnostic_to_row(d) for d in refusal],
                },
                fmt=args.format,
            )
        )
        return 1
    # After the approval check: the signed hash covers the IR as ingest wrote it.
    mappings = apply_scd2_targets(split_fixed_width_sources(mappings, overrides), overrides)
    mappings_by_name = {}
    for m in mappings:
        mappings_by_name.setdefault((m.folder_name, m.mapping_name), []).append(m)
    cli_allowed = parse_allowed_hosts(args.allowed_api_hosts)
    merged_allowed = list(dict.fromkeys([*load_env_allowed_hosts(), *cli_allowed]))
    timeout_val = args.llm_timeout
    if timeout_val is None:
        env_to = os.environ.get("LLM_TIMEOUT_SECONDS")
        timeout_val = float(env_to) if env_to else 120.0
    if args.concurrency < 1:
        raise ValueError("--concurrency must be >= 1.")
    llm_cfg = LlmGatewayConfig(
        base_url=(
            args.llm_base_url
            or os.environ.get("LLM_API_BASE_URL", "")
        ),
        model=(
            args.llm_model
            or os.environ.get("LLM_MODEL")
            or "Qwen3-Coder"
        ),
        allowed_api_hosts=merged_allowed,
        allow_external_egress=args.allow_external_egress,
        ca_bundle=resolve_ca_bundle(args.ca_bundle),
        timeout_seconds=timeout_val,
        max_fix_attempts=args.max_fix_attempts,
        concurrency=args.concurrency,
        redact_literals=args.redact_literals,
    )
    if args.mode == "hybrid" and not args.redact_literals:
        all_diagnostics_pre = [
            ConversionDiagnostic.from_code(
                "INF-SEC-002",
                source_artifact="llm-gateway",
                severity=ErrorSeverity.WARNING,
                message=(
                    "--no-redact-literals: IPs, hosts, IDs and other sensitive literals are "
                    "sent to the LLM gateway in clear text."
                ),
            )
        ]
    else:
        all_diagnostics_pre = []
    project_config = ProjectConfig(
        target_dialect=args.target_dialect,
        schema_freeze=args.schema_freeze,
        packages_mode=args.packages_mode,
        state_db=Path(args.state_db),
        ir_dir=ir_dir,
        overrides=overrides or ProjectConfig().overrides,
        llm=llm_cfg,
        built_relations=built_relation_index(proposals, mappings),
        source_relations={
            k: list(v) for k, v in source_relation_index(mappings, mapplets=mapplets).items()
        },
        mapplets=mapplets,
    )

    dbt_dir = Path(args.dbt_dir).expanduser().resolve()
    airflow_dags_dir = (
        Path(args.airflow_dags_dir).expanduser().resolve()
        if args.airflow_dags_dir
        else None
    )
    preflight_dag_id_reg = NameRegistry(namespace="cosmos_dag_id")
    preflight_dag_path_reg = NameRegistry(namespace="cosmos_dag_file")
    for prop_idx, prop in enumerate(proposals):
        prop_owner = f"{prop.folder_name}/{prop.workflow_name}#{prop_idx}"
        dag_rel = resolve_cosmos_dag_path(prop)
        preflight_dag_id_reg.register(resolve_cosmos_dag_id(prop, dag_rel), prop_owner)
        out_rel = dag_subpath_from_relpath(dag_rel) if airflow_dags_dir is not None else dag_rel
        preflight_dag_path_reg.register(out_rel.as_posix(), prop_owner)
    state_db = Path(args.state_db)
    run_id = _new_run_id()
    run_log_path = _resolve_run_log_path(
        getattr(args, "run_log", None),
        base_dir=dbt_dir / ".inf2dbt",
        run_id=run_id,
    )

    det_engine = _lazy("DeterministicConversionEngine")()
    hybrid_engine = _lazy("HybridLlmEngine")(llm_config=llm_cfg) if args.mode == "hybrid" else None
    assessments, _ = assess_corpus(mappings)
    assess_by_id = {a.artifact_id: a for a in assessments}
    shared_targets = find_shared_targets(mappings)

    all_dbt_files: list[EmittedFile] = []
    all_dag_files: list[EmittedFile] = []
    all_diagnostics: list[ConversionDiagnostic] = list(all_diagnostics_pre)
    conversion_results: list[ConversionResult] = []
    conversion_meta: list[dict[str, Any]] = []
    result_prop_indices: list[int] = []
    converted_mappings: list[MappingIR] = []
    artifact_to_prop_mappings: dict[str, set[tuple[int, str]]] = {}
    path_to_prop_mappings: dict[Path, set[tuple[int, str]]] = {}
    hybrid_entries: list[tuple[int, HierarchyProposal, MappingIR]] = []
    work_items: list[tuple[int, HierarchyProposal, MappingIR, bool]] = []
    failed_entries: list[tuple[int, ConversionResult]] = []
    default_prompt_ver, default_prompt_hash = prompt_pack_metadata()

    with (
        _acquire_workspace_locks(
            dbt_workspace_lock_path(dbt_dir),
            state_db_lock_path(state_db),
        ),
        RunLogger(run_log_path, run_id=run_id, command="convert") as run_logger,
    ):
        run_logger.log(
            "run.start",
            dbt_dir=str(dbt_dir),
            ir_dir=str(ir_dir),
            target_dialect=args.target_dialect,
            mode=args.mode,
            proposals=len(proposals),
        )

        for prop_idx, prop in enumerate(proposals):
            for pm in prop.models:
                path_to_prop_mappings.setdefault(pm.relative_path, set()).add(
                    (prop_idx, pm.source_mapping)
                )
            for spec in prop.offload_specs:
                path_to_prop_mappings.setdefault(spec.manifest_path, set()).add(
                    (prop_idx, spec.mapping_name)
                )
            prop_mapping_names = list(
                dict.fromkeys(
                    [pm.source_mapping for pm in prop.models] + list(prop.offload_tasks)
                )
            )
            for mname in prop_mapping_names:
                candidates, resolve_diags = _resolve_proposal_mappings(
                    prop.folder_name,
                    mname,
                    mappings_by_name,
                    mappings,
                    session_variants=project_config.overrides.session_variants,
                )
                all_diagnostics.extend(resolve_diags)
                if not candidates and any(d.severity.value == "ERROR" for d in resolve_diags):
                    failed_aid = f"{prop.folder_name}/{mname}"
                    artifact_to_prop_mappings.setdefault(failed_aid, set()).add((prop_idx, mname))
                    failed_res = ConversionResult(
                        artifact_id=failed_aid,
                        engine_name="deterministic",
                        status="FAILED",
                        diagnostics=resolve_diags,
                    )
                    failed_entries.append((prop_idx, failed_res))
                    run_logger.log(
                        "mapping.failed",
                        level="ERROR",
                        artifact_id=failed_aid,
                        engine="deterministic",
                        status="FAILED",
                        files_emitted=0,
                        diagnostics_count=len(resolve_diags),
                        error_codes=[
                            d.code for d in resolve_diags if d.severity == ErrorSeverity.ERROR
                        ],
                        reused=False,
                    )
                for mapping_ir in candidates:
                    artifact_to_prop_mappings.setdefault(mapping_ir.artifact_id, set()).add(
                        (prop_idx, mname)
                    )
                    converted_mappings.append(mapping_ir)
                    if mname in prop.offload_tasks:
                        continue
                    assessment = assess_by_id.get(mapping_ir.artifact_id)
                    use_hybrid = (
                        hybrid_engine is not None
                        and assessment is not None
                        and assessment.route == "HYBRID_LLM"
                        and not needs_deterministic_engine(project_config.overrides, mapping_ir)
                    )
                    work_items.append((prop_idx, prop, mapping_ir, use_hybrid))

        hybrid_indices = [i for i, (_pi, _p, _m, is_h) in enumerate(work_items) if is_h]
        use_parallel = (
            hybrid_engine is not None and llm_cfg.concurrency > 1 and len(hybrid_indices) > 1
        )

        def _log_mapping_outcome(
            res: ConversionResult, meta: dict[str, Any]
        ) -> None:
            if res.status == "FAILED":
                event_name, level = "mapping.failed", "ERROR"
            elif res.status == "PARTIAL":
                event_name, level = "mapping.partial", "WARNING"
            else:
                event_name, level = "mapping.converted", "INFO"
            extra: dict[str, Any] = {}
            if meta.get("exception_type"):
                extra["exception_type"] = meta["exception_type"]
            run_logger.log(
                event_name,
                level=level,
                artifact_id=res.artifact_id,
                engine=res.engine_name,
                status=res.status,
                files_emitted=len(res.files),
                diagnostics_count=len(res.diagnostics),
                error_codes=[
                    d.code for d in res.diagnostics if d.severity == ErrorSeverity.ERROR
                ],
                latency_ms=int(meta["latency_ms"]),
                reused=bool(meta.get("reused", False)),
                **extra,
            )

        def _compute_one(
            item: tuple[int, HierarchyProposal, MappingIR, bool],
        ) -> tuple[ConversionResult, dict[str, Any]]:
            _prop_idx, prop_item, m_ir, is_hybrid = item
            item_t0 = time.monotonic()
            engine_label = (
                "hybrid" if (is_hybrid and hybrid_engine is not None) else "deterministic"
            )
            try:
                with (
                    use_run_id_var(project_config.overrides.run_id_var),
                    use_session_timezone(project_config.overrides.session_timezone),
                ):
                    if is_hybrid and hybrid_engine is not None:
                        worker_engine = (
                            _lazy("HybridLlmEngine")(llm_config=llm_cfg)
                            if use_parallel
                            else hybrid_engine
                        )
                        res = worker_engine.convert(
                            m_ir, prop_item, args.target_dialect, project_config
                        )
                        metrics = worker_engine.last_metrics
                        init_pack = (
                            "refactor_stateful_vars.yml"
                            if detect_stateful_local_variables(m_ir)
                            else "convert_hybrid.yml"
                        )
                        packs = [init_pack]
                        if metrics.attempts_used > 1:
                            packs.append("fix_dbt_errors.yml")
                        item_pver, item_phash = prompt_pack_metadata(packs)
                        meta: dict[str, Any] = {
                            "attempt": max(1, metrics.attempts_used),
                            "input_tokens": max(0, int(metrics.input_tokens)),
                            "output_tokens": max(0, int(metrics.output_tokens)),
                            "latency_ms": max(int(metrics.latency_ms), _elapsed_ms(item_t0)),
                            "model_name": llm_cfg.model,
                            "prompt_version": item_pver or metrics.prompt_version,
                            "prompt_hash": item_phash or default_prompt_hash,
                            "packs": packs,
                        }
                    else:
                        res = det_engine.convert(
                            m_ir, prop_item, args.target_dialect, project_config
                        )
                        meta = {
                            "attempt": 1,
                            "input_tokens": 0,
                            "output_tokens": 0,
                            "latency_ms": _elapsed_ms(item_t0),
                            "model_name": None,
                            "prompt_version": default_prompt_ver,
                            "prompt_hash": default_prompt_hash,
                            "packs": [],
                        }
            except EgressBlockedError as exc:
                diag = exc.diagnostic
                if diag.source_artifact in ("", "llm-gateway"):
                    diag = diag.model_copy(update={"source_artifact": m_ir.artifact_id})
                res = ConversionResult(
                    artifact_id=m_ir.artifact_id,
                    engine_name=engine_label,
                    files=[],
                    diagnostics=[diag],
                    status="FAILED",
                )
                meta = {
                    "attempt": 1,
                    "input_tokens": 0,
                    "output_tokens": 0,
                    "latency_ms": _elapsed_ms(item_t0),
                    "model_name": llm_cfg.model if engine_label == "hybrid" else None,
                    "prompt_version": default_prompt_ver,
                    "prompt_hash": default_prompt_hash,
                    "packs": [],
                    "exception_type": type(exc).__name__,
                }
            except Exception as exc:
                safe_msg = sanitize_diagnostic_text(str(exc))
                diag = ConversionDiagnostic.from_code(
                    "INF-INT-001",
                    source_artifact=m_ir.artifact_id,
                    message=(
                        f"Unhandled {type(exc).__name__} while converting "
                        f"'{m_ir.artifact_id}': {safe_msg}"
                    ),
                )
                res = ConversionResult(
                    artifact_id=m_ir.artifact_id,
                    engine_name=engine_label,
                    files=[],
                    diagnostics=[diag],
                    status="FAILED",
                )
                meta = {
                    "attempt": 1,
                    "input_tokens": 0,
                    "output_tokens": 0,
                    "latency_ms": _elapsed_ms(item_t0),
                    "model_name": llm_cfg.model if engine_label == "hybrid" else None,
                    "prompt_version": default_prompt_ver,
                    "prompt_hash": default_prompt_hash,
                    "packs": [],
                    "exception_type": type(exc).__name__,
                }

            return res, meta

        def _apply_blockers(
            m_ir: MappingIR, res: ConversionResult, meta: dict[str, Any]
        ) -> ConversionResult:
            if meta.get("exception_type"):
                return res
            shared_diags = shared_target_blockers(m_ir, shared_targets)
            if not shared_diags:
                return res
            return res.model_copy(
                update={
                    "diagnostics": [*res.diagnostics, *shared_diags],
                    "status": "PARTIAL" if res.files else "FAILED",
                }
            )

        det_indices = [i for i, (_pi, _p, _m, is_h) in enumerate(work_items) if not is_h]
        # The engine reads mapplet files itself when none were loaded; do not reuse in that case.
        mapplet_dir = ir_dir / "mapplets"
        unloaded_mapplets = not mapplets and mapplet_dir.is_dir() and any(mapplet_dir.iterdir())
        fingerprint = (
            tool_fingerprint([Path(__file__).resolve().parent, _TEMPLATES_DIR])
            if args.reuse_results and det_indices and not unloaded_mapplets
            else ""
        )
        store = ResultStore(dbt_dir / ".inf2dbt" / "results")
        store_keys: dict[int, tuple[str, str]] = {}
        det_by_idx: dict[int, tuple[ConversionResult, dict[str, Any]]] = {}
        if fingerprint:
            run_key = [
                fingerprint,
                det_engine.name,
                args.target_dialect,
                input_key([project_config.model_dump(mode="json")]),
            ]
            prop_keys: dict[int, str] = {}
            for i in det_indices:
                p_idx, prop, m_ir, _is_h = work_items[i]
                if p_idx not in prop_keys:
                    prop_keys[p_idx] = input_key([prop.model_dump(mode="json")])
                store_keys[i] = (
                    f"{prop.folder_name}/{prop.workflow_name}:{m_ir.artifact_id}",
                    input_key([*run_key, prop_keys[p_idx], m_ir.model_dump(mode="json")]),
                )
                stored = decode_result(store.load(*store_keys[i]), m_ir.artifact_id)
                if stored is not None:
                    meta = {
                        "attempt": 1,
                        "input_tokens": 0,
                        "output_tokens": 0,
                        "latency_ms": 0,
                        "model_name": None,
                        "prompt_version": default_prompt_ver,
                        "prompt_hash": default_prompt_hash,
                        "packs": [],
                        "reused": True,
                    }
                    det_by_idx[i] = (stored, meta)

        to_convert = [i for i in det_indices if i not in det_by_idx]
        converted = map_ordered(_compute_one, [work_items[i] for i in to_convert], jobs=jobs)
        for i, (res, meta) in zip(to_convert, converted, strict=True):
            det_by_idx[i] = (res, meta)
            if i in store_keys and (payload := encode_result(res)) is not None:
                store.save(*store_keys[i], payload)
        for i, (res, meta) in det_by_idx.items():
            det_by_idx[i] = (_apply_blockers(work_items[i][2], res, meta), meta)

        results_by_idx: dict[int, tuple[ConversionResult, dict[str, Any]]] = {}
        if use_parallel:
            with ThreadPoolExecutor(max_workers=llm_cfg.concurrency) as pool:
                futures = {
                    idx: pool.submit(_compute_one, work_items[idx]) for idx in hybrid_indices
                }
                for idx in det_indices:
                    res, meta = det_by_idx[idx]
                    _log_mapping_outcome(res, meta)
                    results_by_idx[idx] = (res, meta)
                for idx, fut in futures.items():
                    res, meta = fut.result()
                    res = _apply_blockers(work_items[idx][2], res, meta)
                    _log_mapping_outcome(res, meta)
                    results_by_idx[idx] = (res, meta)
        else:
            for idx, item in enumerate(work_items):
                res, meta = det_by_idx[idx] if idx in det_by_idx else _compute_one(item)
                if idx not in det_by_idx:
                    res = _apply_blockers(item[2], res, meta)
                _log_mapping_outcome(res, meta)
                results_by_idx[idx] = (res, meta)

        for prop_idx, failed_res in failed_entries:
            conversion_results.append(failed_res)
            conversion_meta.append(
                {
                    "attempt": 1,
                    "input_tokens": 0,
                    "output_tokens": 0,
                    "latency_ms": 0,
                    "model_name": None,
                    "prompt_version": default_prompt_ver,
                    "prompt_hash": default_prompt_hash,
                    "packs": [],
                }
            )
            result_prop_indices.append(prop_idx)
        for idx, (prop_idx, prop_item, m_ir, is_hybrid) in enumerate(work_items):
            res, meta = results_by_idx[idx]
            res_idx = len(conversion_results)
            conversion_results.append(res)
            conversion_meta.append(meta)
            result_prop_indices.append(prop_idx)
            mname = _mapping_name_from_artifact(res.artifact_id)
            for ef in res.files:
                path_to_prop_mappings.setdefault(ef.relative_path, set()).add((prop_idx, mname))
            all_dbt_files.extend(res.files)
            all_diagnostics.extend(res.diagnostics)
            if is_hybrid and res.status == "CONVERTED":
                hybrid_entries.append((res_idx, prop_item, m_ir))

        referenced_sources = {
            (m.group(1), m.group(2))
            for ef in all_dbt_files
            for m in _SOURCE_CALL_RE.finditer(ef.content)
        }
        var_target_mappings = converted_mappings or mappings
        scaffolding = emit_project_scaffolding(
            proposals,
            var_target_mappings,
            target_dialect=args.target_dialect,
            project_config=project_config,
            referenced_sources=referenced_sources,
            mapplets=mapplets,
        )
        scaffolding = _ensure_run_id_var_in_project_yml(
            scaffolding, project_config.overrides.run_id_var
        )
        all_diagnostics.extend(escaped_jinja_diagnostics(scaffolding, source_artifact="project"))
        all_diagnostics.extend(var_conflict_diagnostics(var_target_mappings))
        var_conflict_artifacts: dict[str, set[str]] = {
            f"var:{var_name}": {aid for users in values.values() for aid in users}
            for var_name, values in collect_var_values(var_target_mappings).items()
            if len(values) >= 2
        }
        merged_dbt_files = merge_schema_yml_files(scaffolding + all_dbt_files)

        dedup_dbt, clash_diags = _dedupe_emitted_files(merged_dbt_files)
        all_diagnostics.extend(clash_diags)

        dedup_dbt, wave_merge_diags = merge_with_existing_project_files(
            dbt_dir,
            dedup_dbt,
            force=args.force,
        )
        all_diagnostics.extend(wave_merge_diags)

        dbt_output_registry = NameRegistry(namespace="emitted_file")
        dbt_write_summary = write_emitted_files(
            dbt_dir,
            list(dedup_dbt.values()),
            force=args.force,
            registry=dbt_output_registry,
        )
        all_diagnostics.extend(dbt_write_summary.diagnostics)
        expected_dbt_rel_paths: set[Path] = set(dedup_dbt.keys())
        if args.packages_mode == "local":
            all_diagnostics.extend(install_vendored_packages(dbt_dir))

        compile_dbt_version: str | None = None
        if (
            hybrid_engine is not None
            and hybrid_entries
            and llm_cfg.max_fix_attempts > 0
            and _lazy("find_dbt_executable")() is not None
        ):
            for dbt_attempt in range(1, llm_cfg.max_fix_attempts + 1):
                dbt_rep = _lazy("run_dbt_compile")(dbt_dir, offline_stubs=True)
                if dbt_rep.dbt_version:
                    compile_dbt_version = dbt_rep.dbt_version
                if dbt_rep.passed or not dbt_rep.dbt_available:
                    break
                if any(d.code == "INF-VAL-006" for d in dbt_rep.diagnostics):
                    break
                compile_errors = [
                    d
                    for d in dbt_rep.diagnostics
                    if d.severity == ErrorSeverity.ERROR and d.code == "INF-VAL-003"
                ]
                if not compile_errors:
                    break
                any_repaired = False
                for res_idx, prop_item, m_ir in hybrid_entries:
                    cur_res = conversion_results[res_idx]
                    if not cur_res.files:
                        continue
                    matched = [
                        d
                        for d in compile_errors
                        if len(hybrid_entries) == 1
                        or any(
                            ef.relative_path.as_posix() in d.message
                            or ef.relative_path.stem.lower() in d.message.lower()
                            for ef in cur_res.files
                        )
                    ]
                    if not matched:
                        continue
                    fix_t0 = time.monotonic()
                    try:
                        with (
                            use_run_id_var(project_config.overrides.run_id_var),
                            use_session_timezone(project_config.overrides.session_timezone),
                        ):
                            repaired = hybrid_engine.fix_files(
                                m_ir,
                                prop_item,
                                cur_res.files,
                                matched,
                                target_dialect=args.target_dialect,
                                project_config=project_config,
                                attempt=dbt_attempt,
                            )
                    except EgressBlockedError as exc:
                        diag = exc.diagnostic
                        if diag.source_artifact in ("", "llm-gateway"):
                            diag = diag.model_copy(update={"source_artifact": m_ir.artifact_id})
                        conversion_results[res_idx] = cur_res.model_copy(
                            update={
                                "status": "FAILED",
                                "diagnostics": [*cur_res.diagnostics, diag],
                            }
                        )
                        all_diagnostics.append(diag)
                        run_logger.log(
                            "mapping.repair_failed",
                            level="ERROR",
                            artifact_id=m_ir.artifact_id,
                            attempt=dbt_attempt,
                            code=diag.code,
                            exception_type=type(exc).__name__,
                        )
                        continue
                    except Exception as exc:
                        safe_msg = sanitize_diagnostic_text(str(exc))
                        diag = ConversionDiagnostic.from_code(
                            "INF-INT-001",
                            source_artifact=m_ir.artifact_id,
                            message=(
                                f"Unhandled {type(exc).__name__} during hybrid repair for "
                                f"'{m_ir.artifact_id}': {safe_msg}"
                            ),
                        )
                        conversion_results[res_idx] = cur_res.model_copy(
                            update={
                                "status": "FAILED",
                                "diagnostics": [*cur_res.diagnostics, diag],
                            }
                        )
                        all_diagnostics.append(diag)
                        run_logger.log(
                            "mapping.repair_failed",
                            level="ERROR",
                            artifact_id=m_ir.artifact_id,
                            attempt=dbt_attempt,
                            code=diag.code,
                            exception_type=type(exc).__name__,
                        )
                        continue
                    fix_metrics = hybrid_engine.last_metrics
                    meta = conversion_meta[res_idx]
                    meta["attempt"] = int(meta["attempt"]) + 1
                    meta["input_tokens"] = int(meta["input_tokens"]) + max(
                        0, int(fix_metrics.input_tokens)
                    )
                    meta["output_tokens"] = int(meta["output_tokens"]) + max(
                        0, int(fix_metrics.output_tokens)
                    )
                    meta["latency_ms"] = int(meta["latency_ms"]) + max(
                        int(fix_metrics.latency_ms), _elapsed_ms(fix_t0)
                    )
                    if "fix_dbt_errors.yml" not in meta["packs"]:
                        meta["packs"].append("fix_dbt_errors.yml")
                    pver, phash = prompt_pack_metadata(meta["packs"])
                    if pver:
                        meta["prompt_version"] = pver
                    if phash:
                        meta["prompt_hash"] = phash
                    conversion_results[res_idx] = repaired
                    if repaired.files:
                        ws = write_emitted_files(dbt_dir, repaired.files, force=args.force)
                        all_diagnostics.extend(ws.diagnostics)
                        for ef in repaired.files:
                            expected_dbt_rel_paths.add(ef.relative_path)
                    if any(d.code == "INF-SEC-004" for d in repaired.diagnostics):
                        all_diagnostics.extend(repaired.diagnostics)
                    else:
                        any_repaired = True
                if not any_repaired:
                    break
            else:
                final_dbt = _lazy("run_dbt_compile")(dbt_dir, offline_stubs=True)
                if final_dbt.dbt_version:
                    compile_dbt_version = final_dbt.dbt_version
                if not final_dbt.passed and not any(
                    d.code == "INF-VAL-006" for d in final_dbt.diagnostics
                ):
                    final_errs = [
                        d for d in final_dbt.diagnostics if d.severity == ErrorSeverity.ERROR
                    ]
                    if final_errs:
                        all_diagnostics.extend(final_errs)
                        for res_idx, _p, _m in hybrid_entries:
                            cur = conversion_results[res_idx]
                            conversion_results[res_idx] = cur.model_copy(
                                update={
                                    "status": "PARTIAL" if cur.files else "FAILED",
                                    "diagnostics": [*cur.diagnostics, *final_errs],
                                }
                            )

        for res, prop_idx in zip(conversion_results, result_prop_indices, strict=True):
            mname = _mapping_name_from_artifact(res.artifact_id)
            for ef in res.files:
                path_to_prop_mappings.setdefault(ef.relative_path, set()).add((prop_idx, mname))

        blocked_by_prop, blocking_errors_by_prop = _collect_dag_blockers(
            proposals,
            workflows,
            conversion_results,
            result_prop_indices,
            path_to_prop_mappings,
            artifact_to_prop_mappings,
            var_conflict_artifacts,
            all_diagnostics,
            workflows_by_key=workflows_by_key,
        )
        for prop_idx, diag in _shared_task_model_diagnostics(
            proposals,
            workflows,
            blocked_by_prop,
            blocking_errors_by_prop,
            workflows_by_key=workflows_by_key,
        ):
            all_diagnostics.append(diag)
            blocking_errors_by_prop[prop_idx].append(f"{diag.code}: {diag.message}")

        dag_id_registry = NameRegistry(namespace="cosmos_dag_id")
        dag_path_registry = NameRegistry(namespace="cosmos_dag_file")
        dags_to_write: list[EmittedFile] = []

        for prop_idx, prop in enumerate(proposals):
            wf_ir = find_workflow_for_proposal(
                prop, workflows, workflows_by_key=workflows_by_key
            )
            blocked = blocked_by_prop[prop_idx]
            blocking_errors = blocking_errors_by_prop[prop_idx]
            dag_file = emit_cosmos_dag(
                prop,
                wf_ir,
                **_dag_deployment_kwargs(args),
                hop_project_dir=args.hop_project_dir,
                hop_run_script=args.hop_run_script,
                hop_run_config=args.hop_run_config,
                blocked_mappings=blocked,
                blocking_errors=blocking_errors,
                run_id_var=project_config.overrides.run_id_var,
            )
            prop_owner = f"{prop.folder_name}/{prop.workflow_name}#{prop_idx}"
            dag_id = resolve_cosmos_dag_id(prop, dag_file.relative_path)
            dag_id_registry.register(dag_id, prop_owner)

            if airflow_dags_dir is not None:
                remapped_rel = dag_subpath_from_relpath(dag_file.relative_path)
                dag_path_registry.register(remapped_rel.as_posix(), prop_owner)
                if airflow_dags_dir.is_relative_to(dbt_dir):
                    cand_abs = (airflow_dags_dir / remapped_rel).resolve()
                    if cand_abs.is_relative_to(dbt_dir):
                        dbt_output_registry.register(
                            cand_abs.relative_to(dbt_dir).as_posix(), prop_owner
                        )
                dags_to_write.append(
                    EmittedFile(
                        relative_path=remapped_rel,
                        content=dag_file.content,
                        file_kind=dag_file.file_kind,
                    )
                )
            else:
                dag_path_registry.register(dag_file.relative_path.as_posix(), prop_owner)
                dbt_output_registry.register(dag_file.relative_path.as_posix(), prop_owner)
                dags_to_write.append(dag_file)

            all_dag_files.append(dag_file)
            all_diagnostics.extend(
                cosmos_dag_diagnostics(
                    prop,
                    wf_ir,
                    blocked_mappings=blocked,
                    blocking_errors=blocking_errors,
                )
            )

        if any(proposal_reads_shared_staging(prop) for prop in proposals):
            staging_rel = Path("airflow") / "dags" / SHARED_STAGING_DAG_FILE
            if airflow_dags_dir is not None:
                staging_rel = dag_subpath_from_relpath(staging_rel)
            staging_dag = emit_shared_staging_dag(staging_rel, **_dag_deployment_kwargs(args))
            dag_path_registry.register(staging_rel.as_posix(), "shared_staging")
            if airflow_dags_dir is None:
                dbt_output_registry.register(staging_rel.as_posix(), "shared_staging")
            elif airflow_dags_dir.is_relative_to(dbt_dir):
                cand_abs = (airflow_dags_dir / staging_rel).resolve()
                if cand_abs.is_relative_to(dbt_dir):
                    dbt_output_registry.register(
                        cand_abs.relative_to(dbt_dir).as_posix(), "shared_staging"
                    )
            dags_to_write.append(staging_dag)

        external_dag_rel_paths: set[Path] | None = None
        if airflow_dags_dir is not None:
            dag_write_summary = write_emitted_files(
                airflow_dags_dir,
                dags_to_write,
                force=args.force,
            )
            if airflow_dags_dir.is_relative_to(dbt_dir):
                for df in dags_to_write:
                    expected_dbt_rel_paths.add(
                        (airflow_dags_dir / df.relative_path).relative_to(dbt_dir)
                    )
            else:
                external_dag_rel_paths = {df.relative_path for df in dags_to_write}
        else:
            dag_write_summary = write_emitted_files(
                dbt_dir,
                dags_to_write,
                force=args.force,
            )
            for df in dags_to_write:
                expected_dbt_rel_paths.add(df.relative_path)
        all_diagnostics.extend(dag_write_summary.diagnostics)

        orphaned_files = find_orphaned_files(dbt_dir, expected_dbt_rel_paths)
        if airflow_dags_dir is not None and external_dag_rel_paths is not None:
            for dag_orphan in find_orphaned_files(airflow_dags_dir, external_dag_rel_paths):
                orphaned_files.append(Path("airflow_dags") / dag_orphan)
        _write_emitted_files_manifest(
            dbt_dir,
            expected_dbt_rel_paths,
            run_id=run_id,
            airflow_dags_dir=airflow_dags_dir if external_dag_rel_paths is not None else None,
            airflow_dag_rel_paths=external_dag_rel_paths,
        )
        if orphaned_files:
            all_diagnostics.extend(_orphan_diagnostics(orphaned_files))
            run_logger.log(
                "orphans.detected",
                level="WARNING",
                count=len(orphaned_files),
                files=[p.as_posix() for p in orphaned_files],
            )

        used_packs = sorted({pk for meta in conversion_meta for pk in meta["packs"]})
        if used_packs:
            run_prompt_ver, run_prompt_hash = prompt_pack_metadata(used_packs)
        else:
            run_prompt_ver, run_prompt_hash = default_prompt_ver, default_prompt_hash
        used_models = [
            str(meta["model_name"]) for meta in conversion_meta if meta.get("model_name")
        ]
        run_model_name = used_models[0] if used_models else None
        run_dbt_version = compile_dbt_version or detect_dbt_version()
        total_in_tokens = sum(int(meta["input_tokens"]) for meta in conversion_meta)
        total_out_tokens = sum(int(meta["output_tokens"]) for meta in conversion_meta)

        with StateLedger(state_db) as ledger:
            ledger.start_run(
                "convert",
                run_id=run_id,
                cli_args={
                    "proposal": str(args.proposal),
                    "target_dialect": args.target_dialect,
                    "dbt_dir": str(dbt_dir),
                    "airflow_dags_dir": str(airflow_dags_dir) if airflow_dags_dir else None,
                    "mode": args.mode,
                    "schema_freeze": args.schema_freeze,
                },
                target_dialect=args.target_dialect,
                dbt_version=run_dbt_version,
                prompt_version=run_prompt_ver,
                prompt_hash=run_prompt_hash,
                model_name=run_model_name,
            )
            approval_sha_by_prop: dict[int, str] = {}
            for prop_idx, verified in enumerate(verified_approvals):
                if verified is not None:
                    approval_sha_by_prop[prop_idx] = ledger.record_approval_decision(
                        proposal_id=verified.request.proposal_id,
                        payload=verified.request.text,
                        signature=verified.signature,
                        run_id=run_id,
                    )
                    prop = proposals[prop_idx]
                    ledger.record_proposal_approval(
                        verified.request.proposal_id,
                        approval_status=prop.approval_status,
                        approved_by=verified.principal,
                        approved_at=prop.approved_at,
                        approval_note=prop.approval_note,
                        approval_run_id=run_id,
                        proposal=prop,
                        preserve_existing_approver=True,
                    )
            for res, meta, prop_idx in zip(
                conversion_results, conversion_meta, result_prop_indices, strict=True
            ):
                ledger.record_conversion(
                    run_id,
                    res,
                    attempt=int(meta["attempt"]),
                    input_tokens=int(meta["input_tokens"]),
                    output_tokens=int(meta["output_tokens"]),
                    latency_ms=int(meta["latency_ms"]),
                    model_name=meta.get("model_name"),
                    prompt_version=meta.get("prompt_version"),
                    prompt_hash=meta.get("prompt_hash"),
                    dbt_dir=dbt_dir,
                    approval_sha256=approval_sha_by_prop.get(prop_idx),
                )
            ledger.record_diagnostics(run_id, all_diagnostics)
            error_count = sum(1 for d in all_diagnostics if d.severity.value == "ERROR")
            incomplete = [
                r for r in conversion_results if r.status not in _OK_CONVERSION_STATUSES
            ]
            run_ok = error_count == 0 and not incomplete
            ledger.finish_run(
                run_id,
                status="COMPLETED" if run_ok else "FAILED",
                input_tokens=total_in_tokens,
                output_tokens=total_out_tokens,
                latency_ms=_elapsed_ms(t0),
            )
        run_logger.log(
            "run.finish",
            level="INFO" if run_ok else "ERROR",
            status="COMPLETED" if run_ok else "FAILED",
            errors=error_count,
            incomplete_mappings=len(incomplete),
            files_written=len(dbt_write_summary.written) + len(dag_write_summary.written),
            orphaned_files_count=len(orphaned_files),
            latency_ms=_elapsed_ms(t0),
        )

    result_rows = [
        {
            "artifact_id": res.artifact_id,
            "engine": res.engine_name,
            "status": res.status,
            "files_emitted": len(res.files),
            "diagnostics": len(res.diagnostics),
        }
        for res in conversion_results
    ]
    payload: dict[str, Any] = {
        "run_id": run_id,
        "status": "PASS" if run_ok else "FAIL",
        "errors": error_count,
        "incomplete_mappings": len(incomplete),
        "dbt_dir": str(dbt_dir),
        "run_log": str(run_log_path),
        "target_dialect": args.target_dialect,
        "schema_freeze": args.schema_freeze,
        "files_written": len(dbt_write_summary.written) + len(dag_write_summary.written),
        "files_unchanged": len(dbt_write_summary.unchanged) + len(dag_write_summary.unchanged),
        "files_skipped_human_edit": (
            len(dbt_write_summary.skipped_human_edits)
            + len(dag_write_summary.skipped_human_edits)
        ),
        "orphaned_files_count": len(orphaned_files),
        "cosmos_dags_emitted": len(all_dag_files),
        "mappings_reused": sum(1 for meta in conversion_meta if meta.get("reused")),
        "conversions": result_rows,
    }
    if orphaned_files:
        payload["orphaned_files"] = [p.as_posix() for p in orphaned_files]
    if all_diagnostics:
        payload["diagnostics"] = [_diagnostic_to_row(d) for d in all_diagnostics]

    fmt: OutputFormat = args.format
    print(format_output(payload, fmt=fmt))
    return 0 if run_ok else 1


def _cmd_validate(args: argparse.Namespace) -> int:
    from inf2dbt.validate.dbt_validator import run_offline_duckdb_explain
    from inf2dbt.validate.recce_runner import run_recce_checks
    from inf2dbt.validate.static_validator import validate_project_directory

    t0 = time.monotonic()
    jobs = resolve_jobs(args.jobs)
    _check_packages_mode(args)
    dbt_dir = Path(args.dbt_dir).expanduser().resolve()
    if not dbt_dir.is_dir():
        raise FileNotFoundError(f"dbt project directory not found: {args.dbt_dir}")
    profiles_dir = Path(args.profiles_dir).expanduser().resolve() if args.profiles_dir else None
    airflow_dags_dir = (
        Path(args.airflow_dags_dir).expanduser().resolve() if args.airflow_dags_dir else None
    )
    mappings: list[MappingIR] | None = None
    workflows: list[WorkflowIR] | None = None
    if args.ir_dir:
        mappings, workflows = load_ir_directory(Path(args.ir_dir))
    val_proposals: list[HierarchyProposal] | None = None
    if getattr(args, "proposal", None):
        val_proposals = load_proposals(Path(args.proposal))

    state_db = Path(args.state_db)
    run_id = _new_run_id()
    run_log_path = _resolve_run_log_path(
        getattr(args, "run_log", None),
        base_dir=dbt_dir / ".inf2dbt",
        run_id=run_id,
    )

    with (
        _acquire_workspace_locks(
            dbt_workspace_lock_path(dbt_dir),
            state_db_lock_path(state_db),
        ),
        RunLogger(run_log_path, run_id=run_id, command="validate") as run_logger,
    ):
        run_logger.log(
            "run.start",
            dbt_dir=str(dbt_dir),
            ir_dir=args.ir_dir,
            target_dialect=args.target_dialect,
            schema_freeze=args.schema_freeze,
            offline_stubs=args.offline_stubs,
            profiles_dir=str(profiles_dir) if profiles_dir else None,
            dbt_compile=args.dbt_compile,
            recce=args.recce,
        )

        report = validate_project_directory(
            dbt_dir,
            airflow_dags_dir=airflow_dags_dir,
            mappings=mappings,
            target_dialect=args.target_dialect,
            schema_freeze=args.schema_freeze,
            packages_mode=args.packages_mode,
            jobs=jobs,
        )
        all_diagnostics = list(report.diagnostics)

        provenance_roots = [dbt_dir]
        if airflow_dags_dir is not None and not airflow_dags_dir.is_relative_to(dbt_dir):
            provenance_roots.append(airflow_dags_dir)
        provenance_diags: list[ConversionDiagnostic] = []
        for prov_root in provenance_roots:
            provenance_diags.extend(check_provenance_hashes(prov_root)[1])
        all_diagnostics.extend(provenance_diags)

        orphaned_files = _find_validate_orphans(
            dbt_dir,
            airflow_dags_dir=airflow_dags_dir,
            proposals=val_proposals,
            mappings=mappings,
            workflows=workflows,
        )
        if orphaned_files:
            all_diagnostics.extend(_orphan_diagnostics(orphaned_files))
            run_logger.log(
                "orphans.detected",
                level="WARNING",
                count=len(orphaned_files),
                files=[p.as_posix() for p in orphaned_files],
            )

        stub_tables = 0
        models_explained = 0
        stub_status = "SKIPPED"
        if args.offline_stubs:
            stub_res = run_offline_duckdb_explain(dbt_dir, target_dialect=args.target_dialect)
            stub_tables = stub_res.stub_tables_created
            models_explained = stub_res.models_explained
            all_diagnostics.extend(stub_res.diagnostics)
            stub_status = "PASS" if stub_res.passed else "FAIL"

        dbt_compile_status = "SKIPPED"
        dbt_version: str | None = None
        if args.dbt_compile:
            compile_res = _lazy("run_dbt_compile")(
                dbt_dir,
                offline_stubs=args.offline_stubs,
                profiles_dir=profiles_dir,
                dbt_executable=args.dbt_executable,
                allow_missing_relations=args.allow_missing_relations,
                timeout_s=args.timeout,
            )
            dbt_version = compile_res.dbt_version
            all_diagnostics.extend(compile_res.diagnostics)
            if any(d.code == "INF-VAL-006" for d in compile_res.diagnostics):
                dbt_compile_status = "NOT_RUN"
            elif compile_res.passed:
                dbt_compile_status = "PASS"
            else:
                dbt_compile_status = "FAIL"
        if dbt_version is None:
            dbt_version = detect_dbt_version(args.dbt_executable)

        dag_manifests_status = "SKIPPED"
        if dag_manifests.collect_dag_files(dbt_dir, airflow_dags_dir) and args.dbt_compile:
            if dbt_compile_status == "PASS":
                slice_diags = _dag_slice_diagnostics(dbt_dir, airflow_dags_dir)
                all_diagnostics.extend(slice_diags)
                dag_manifests_status = "FAIL" if slice_diags else "PASS"
            else:
                dag_manifests_status = "NOT_RUN"

        recce_ran = False
        recce_status = "SKIPPED"
        if args.recce:
            recce_res = run_recce_checks(dbt_dir, timeout_s=args.timeout)
            recce_ran = recce_res.recce_available
            all_diagnostics.extend(recce_res.diagnostics)
            if any(d.code == "INF-VAL-006" for d in recce_res.diagnostics):
                recce_status = "NOT_RUN"
            elif recce_res.passed:
                recce_status = "PASS"
            else:
                recce_status = "FAIL"

        static_errors = [
            d
            for d in report.diagnostics
            if d.severity == ErrorSeverity.ERROR and d.code not in ("INF-VAL-002", "INF-VAL-006")
        ]
        if not args.schema_freeze:
            schema_freeze_status = "SKIPPED"
        elif any(d.code == "INF-VAL-006" for d in report.diagnostics):
            schema_freeze_status = "NOT_RUN"
        elif any(
            d.code == "INF-VAL-002" and d.severity == ErrorSeverity.ERROR
            for d in report.diagnostics
        ):
            schema_freeze_status = "FAIL"
        else:
            schema_freeze_status = "PASS"

        error_count = sum(1 for d in all_diagnostics if d.severity.value == "ERROR")
        warning_count = sum(1 for d in all_diagnostics if d.severity.value == "WARNING")
        passed = error_count == 0
        gates: dict[str, str] = {
            "static": "FAIL" if static_errors else "PASS",
            "provenance": "FAIL" if provenance_diags else "PASS",
            "schema_freeze": schema_freeze_status,
            "offline_stubs": stub_status,
            "dbt_compile": dbt_compile_status,
            "dag_manifests": dag_manifests_status,
            "recce": recce_status,
        }
        overall_gate = (
            "PASS" if passed else ("NOT_RUN" if "NOT_RUN" in gates.values() else "FAIL")
        )

        prompt_ver, prompt_hash = prompt_pack_metadata()
        with StateLedger(state_db) as ledger:
            ledger.start_run(
                "validate",
                run_id=run_id,
                cli_args={
                    "dbt_dir": str(dbt_dir),
                    "ir_dir": args.ir_dir,
                    "target_dialect": args.target_dialect,
                    "schema_freeze": args.schema_freeze,
                    "offline_stubs": args.offline_stubs,
                    "profiles_dir": str(profiles_dir) if profiles_dir else None,
                    "dbt_compile": args.dbt_compile,
                    "recce": args.recce,
                },
                target_dialect=args.target_dialect,
                dbt_version=dbt_version,
                prompt_version=prompt_ver,
                prompt_hash=prompt_hash,
            )
            for gate, verdict in [*gates.items(), ("overall", overall_gate)]:
                ledger.record_gate_verdict(
                    run_id, command="validate", subject=str(dbt_dir), gate=gate, verdict=verdict
                )
            ledger.record_run_evidence(
                run_id,
                command="validate",
                dbt_dir=dbt_dir,
                files=hash_relative_files(dbt_dir, ledger.generated_files_for_dbt_dir(dbt_dir)),
            )
            ledger.record_diagnostics(run_id, all_diagnostics)
            ledger.finish_run(
                run_id,
                status="COMPLETED" if passed else "FAILED",
                latency_ms=_elapsed_ms(t0),
            )
        run_logger.log(
            "run.finish",
            level="INFO" if passed else "ERROR",
            status="COMPLETED" if passed else "FAILED",
            errors=error_count,
            warnings=warning_count,
            orphaned_files_count=len(orphaned_files),
            gates=gates,
            latency_ms=_elapsed_ms(t0),
        )

    fields = parse_fields(args.fields) or _DEFAULT_DIAG_FIELDS
    payload: dict[str, Any] = {
        "run_id": run_id,
        "status": "PASS" if passed else "FAIL",
        "run_log": str(run_log_path),
        "files_checked": report.files_checked,
        "sql_files_checked": report.sql_files_checked,
        "yaml_files_checked": report.yaml_files_checked,
        "dag_files_checked": report.dag_files_checked,
        "schema_contracts_checked": report.schema_contracts_checked,
        "offline_stub_tables": stub_tables,
        "models_explained": models_explained,
        "dbt_compile_status": dbt_compile_status,
        "recce_executed": recce_ran,
        "orphaned_files_count": len(orphaned_files),
        "errors": error_count,
        "warnings": warning_count,
    }
    if orphaned_files:
        payload["orphaned_files"] = [p.as_posix() for p in orphaned_files]
    if all_diagnostics:
        payload["diagnostics"] = project_rows(
            [_diagnostic_to_row(d) for d in all_diagnostics],
            fields,
        )

    fmt: OutputFormat = args.format
    print(format_output(payload, fmt=fmt))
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
    from inf2dbt.reconcile.query_builder import (
        load_reconcile_config_with_digest,
        parse_partition_window,
    )
    from inf2dbt.reconcile.runner import execute_reconcile_suite

    suite, config_digest = load_reconcile_config_with_digest(Path(args.config))
    suite_updates: dict[str, Any] = {}
    if args.duckdb_path:
        suite_updates["duckdb_path"] = str(Path(args.duckdb_path).resolve())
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

    effective_engine = args.engine or suite.engine
    effective_tier = args.tier or suite.tier

    result = execute_reconcile_suite(
        suite,
        engine=effective_engine,
        tier=effective_tier,
        show_sample_values=args.show_sample_values,
    )

    emitted_count = 0
    if result.emitted_files and args.out_dir:
        ws = write_emitted_files(Path(args.out_dir), result.emitted_files, force=args.force)
        emitted_count = len(ws.written) + len(ws.unchanged)

    cli_args_rec: dict[str, Any] = {
        "config": str(args.config),
        "engine": effective_engine,
        "tier": effective_tier,
    }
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

    models = list(dict.fromkeys(tr.model_name for tr in result.tier_results))
    for model in models:
        ev = result.evidence.get(model)
        if not args.cycle_id and (ev is None or ev.cycle_window is None):
            result.diagnostics.append(
                ConversionDiagnostic.from_code(
                    "INF-REC-006",
                    source_artifact=model,
                    message=(
                        f"Reconcile run for '{model}' does not count as a dual-run cycle: pass "
                        "--cycle-id <business date or batch id> or compare a partition window."
                    ),
                )
            )

    rec_dbt_dir = Path(args.dbt_dir).expanduser().resolve() if args.dbt_dir else None
    if rec_dbt_dir is not None:
        if not rec_dbt_dir.is_dir():
            raise FileNotFoundError(f"dbt project directory not found: {args.dbt_dir}")
        cli_args_rec["dbt_dir"] = str(rec_dbt_dir)

    state_db = Path(args.state_db)
    cycles: list[dict[str, Any]] = []
    with _acquire_workspace_locks(state_db_lock_path(state_db)), StateLedger(state_db) as ledger:
        run_id = ledger.start_run(
            "reconcile",
            cli_args=cli_args_rec,
        )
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
        for tr in result.tier_results:
            ev = result.evidence.get(tr.model_name)
            ledger.record_reconciliation(
                run_id,
                model_name=tr.model_name,
                tier=tr.tier,
                schema_match=tr.schema_match,
                source_row_count=tr.source_row_count,
                target_row_count=tr.target_row_count,
                hash_mismatch_count=tr.hash_mismatch_count,
                aggregate_deltas=tr.aggregate_deltas,
                verdict=tr.verdict,
                sample_diffs=tr.sample_diffs,
                store_raw_samples=args.show_sample_values,
                samples_masked=tr.samples_masked,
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
        ledger.record_diagnostics(run_id, result.diagnostics)
        ledger.finish_run(run_id, status="COMPLETED" if result.passed else "FAILED")
        for model in models:
            ev = result.evidence.get(model)
            cycles.append(
                {
                    "model": model,
                    "cycle_id": args.cycle_id or "-",
                    "cycle_window": (ev.cycle_window if ev else None) or "-",
                    "dual_run_cycles": ledger.consecutive_passing_cycles(model),
                }
            )

    rows = [
        {
            "model": tr.model_name,
            "tier": tr.tier,
            "verdict": tr.verdict,
            "schema_match": tr.schema_match,
            "source_rows": tr.source_row_count if tr.source_row_count is not None else "-",
            "target_rows": tr.target_row_count if tr.target_row_count is not None else "-",
            "mismatches": tr.hash_mismatch_count,
        }
        for tr in result.tier_results
    ]
    fields = parse_fields(args.fields) or _DEFAULT_RECONCILE_FIELDS
    payload: dict[str, Any] = {
        "run_id": run_id,
        "engine": effective_engine,
        "status": result.status,
        "config_sha256": config_digest.sha256,
        "cycle_id": args.cycle_id or "-",
        "samples_masked": not args.show_sample_values,
        "emitted_files": emitted_count or len(result.emitted_files),
        "reconciliations": project_rows(rows, fields),
        "cycles": cycles,
    }
    evidence_rows = [
        {"model": ev.model_name, "kind": lim["kind"], "detail": lim["detail"]}
        for ev in result.evidence.values()
        for lim in ev.limits
    ]
    if evidence_rows:
        payload["evidence"] = evidence_rows
    windows = list(
        dict.fromkeys(w for tr in result.tier_results for w in tr.partition_windows)
    )
    if windows:
        payload["partition_windows"] = windows
    sample_blocks = [
        {
            "model": tr.model_name,
            "tier": tr.tier,
            "samples": (
                tr.sample_diffs
                if (args.show_sample_values or tr.samples_masked)
                else mask_sample_diffs(tr.sample_diffs)
            ),
        }
        for tr in result.tier_results
        if tr.sample_diffs
    ]
    if sample_blocks:
        payload["sample_diffs"] = sample_blocks
    if result.diagnostics:
        payload["diagnostics"] = [_diagnostic_to_row(d) for d in result.diagnostics]

    fmt: OutputFormat = args.format
    print(format_output(payload, fmt=fmt))
    return 0 if result.passed else 1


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
    required_cycles_by_model: dict[str, int] | None = None
    if args.config:
        from inf2dbt.reconcile.query_builder import load_reconcile_config

        try:
            suite = load_reconcile_config(Path(args.config))
        except (FileNotFoundError, OSError, ValueError) as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 2
        required_cycles_by_model = {}
        for model_name in args.model:
            cfg_cycles = suite.configured_required_cycles_for(model_name)
            if cfg_cycles is not None:
                required_cycles_by_model[model_name] = cfg_cycles

    state_db = Path(args.state_db)
    run_id = _new_run_id("signoff")
    run_log_path = _resolve_run_log_path(
        getattr(args, "run_log", None),
        base_dir=state_db.expanduser().resolve().parent,
        run_id=run_id,
    )
    gate_args: dict[str, Any] = {
        "wave": args.wave,
        "note": args.note,
        "required_cycles": args.required_cycles,
        "required_cycles_by_model": required_cycles_by_model,
    }

    def _refused(checks: list[Any], run_logger: RunLogger) -> int:
        run_logger.log(
            "run.finish",
            level="WARNING",
            status="REFUSED",
            models=[c.model_name for c in checks if not c.eligible],
            latency_ms=_elapsed_ms(t0),
        )
        refused: dict[str, Any] = {
            "status": "REFUSED",
            "run_log": str(run_log_path),
            "models": [
                {
                    "model": c.model_name,
                    "eligible": c.eligible,
                    "reasons": "; ".join(c.reasons) or "-",
                }
                for c in checks
            ],
        }
        print(format_output(refused, fmt=args.format))
        return 1

    with (
        _acquire_workspace_locks(state_db_lock_path(state_db)),
        RunLogger(run_log_path, run_id=run_id, command="signoff") as run_logger,
    ):
        run_logger.log("run.start", models=list(args.model), wave=args.wave)
        with StateLedger(state_db) as ledger:
            try:
                request = ledger.prepare_sign_off(args.model, **gate_args)
            except SignOffRefusedError as exc:
                return _refused(exc.checks, run_logger)
            except ValueError as exc:
                run_logger.log(
                    "run.finish",
                    level="ERROR",
                    status="ERROR",
                    error=sanitize_diagnostic_text(str(exc)),
                    latency_ms=_elapsed_ms(t0),
                )
                print(f"error: {exc}", file=sys.stderr)
                return 2
            req_path = signoff_request_path(state_db, request.sha256)
            if not req_path.is_file() or req_path.read_text(encoding="utf-8") != request.text:
                atomic_write_text(req_path, request.text, encoding="utf-8")
            sig_path = _signature_path(req_path)
            if not sig_path.is_file():
                run_logger.log(
                    "run.finish",
                    level="WARNING",
                    status="SIGNATURE_REQUIRED",
                    request=str(req_path),
                    latency_ms=_elapsed_ms(t0),
                )
                waiting: dict[str, Any] = {
                    "status": "SIGNATURE_REQUIRED",
                    "recorded": False,
                    "run_log": str(run_log_path),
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
                            "model": c.model_name,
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
                }
                print(format_output(waiting, fmt=args.format))
                return 1
            try:
                rows = ledger.sign_off(
                    args.model,
                    signature=_read_signature(sig_path),
                    run_id=run_id,
                    **gate_args,
                )
            except SignOffRefusedError as exc:
                return _refused(exc.checks, run_logger)
            except (SignatureError, LedgerIntegrityError) as exc:
                run_logger.log(
                    "run.finish",
                    level="ERROR",
                    status="REFUSED",
                    error=sanitize_diagnostic_text(str(exc)),
                    latency_ms=_elapsed_ms(t0),
                )
                print(
                    format_output(
                        {
                            "status": "REFUSED",
                            "run_log": str(run_log_path),
                            "request": str(req_path),
                            "error": str(exc),
                        },
                        fmt=args.format,
                    )
                )
                return 1
        run_logger.log(
            "run.finish",
            level="INFO",
            status="VERIFIED",
            models=[r["model_name"] for r in rows],
            signed_off_by=rows[0]["signed_off_by"] if rows else None,
            latency_ms=_elapsed_ms(t0),
        )
    payload: dict[str, Any] = {
        "status": "VERIFIED",
        "run_log": str(run_log_path),
        "signoffs": [
            {
                "model": r["model_name"],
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
    print(format_output(payload, fmt=args.format))
    return 0


def _cmd_status(args: argparse.Namespace) -> int:
    with StateLedger(Path(args.state_db)) as ledger:
        signoff_rows = ledger.list_signoff_status(wave=args.wave)
        ledger_problems = ledger.ledger_problems()
        chain_broken = bool(ledger.decision_chain_problems())
        runs = ledger.list_runs()
        if args.run_id:
            runs = [r for r in runs if r["run_id"] == args.run_id]
        assessments = ledger.list_assessments(run_id=args.run_id)
        proposals = ledger.list_proposals(run_id=args.run_id)
        latest_proposals = ledger.latest_proposals(run_id=args.run_id)
        conversions = ledger.list_conversions(run_id=args.run_id)
        reconciliations = ledger.list_reconciliations(run_id=args.run_id)
        diagnostics = ledger.list_diagnostics(run_id=args.run_id, severity=args.severity)
        # After list_signoff_status, which returns stale VERIFIED conversions to CONVERTED.
        coverage, coverage_by_folder = ledger.coverage()

    run_rows = [
        {
            "run_id": r["run_id"],
            "command": r["command"],
            "status": r["status"],
            "dbt_version": r.get("dbt_version") or "-",
            "prompt_version": r.get("prompt_version") or "-",
            "prompt_hash": r.get("prompt_hash") or "-",
            "model_name": r.get("model_name") or "-",
            "input_tokens": int(r.get("input_tokens") or 0),
            "output_tokens": int(r.get("output_tokens") or 0),
            "latency_ms": int(r.get("latency_ms") or 0),
            "started_at": r["started_at"],
        }
        for r in runs[:10]
    ]
    proposal_rows = [
        {
            "proposal_id": p["proposal_id"],
            "workflow": p["workflow_name"],
            "approval_status": p["approval_status"],
            "approved_by": p.get("approved_by") or "-",
            "approved_at": p.get("approved_at") or "-",
            "updated_at": p["updated_at"],
        }
        for p in latest_proposals
    ]
    conversion_rows = [
        {
            "run_id": c["run_id"],
            "artifact_id": c["artifact_id"],
            "attempt": c["attempt"],
            "engine": c["engine_name"],
            "model_name": c.get("model_name") or "-",
            "prompt_version": c.get("prompt_version") or "-",
            "prompt_hash": c.get("prompt_hash") or "-",
            "input_tokens": int(c.get("input_tokens") or 0),
            "output_tokens": int(c.get("output_tokens") or 0),
            "latency_ms": int(c.get("latency_ms") or 0),
            "status": c["status"],
        }
        for c in conversions
    ]
    diag_rows = [
        {
            "code": d["code"],
            "severity": d["severity"],
            "artifact": d["source_artifact"],
            "node": d["node_name"] or "-",
            "message": d["message"],
        }
        for d in diagnostics
    ]
    fields = parse_fields(args.fields)
    payload: dict[str, Any] = {
        "runs_count": len(runs),
        "assessments_count": len(assessments),
        "proposals_count": len(proposals),
        "conversions_count": len(conversions),
        "reconciliations_count": len(reconciliations),
        "open_diagnostics_count": len(diagnostics),
        "coverage": coverage,
        "coverage_by_folder": coverage_by_folder,
        "recent_runs": run_rows,
        "verified_count": sum(r["status"] == "VERIFIED" for r in signoff_rows),
        "ledger_integrity": "BROKEN" if chain_broken else "OK",
    }
    if ledger_problems:
        payload["ledger_problems"] = ledger_problems
    if proposal_rows:
        payload["proposals"] = proposal_rows
    if conversion_rows:
        payload["conversions"] = conversion_rows
    if signoff_rows:
        payload["signoff_status"] = [
            {
                "model": r["model_name"],
                "status": r["status"],
                "signed_off_by": r["signed_off_by"] or "-",
                "reason": r["reason"],
            }
            for r in signoff_rows
        ]
    if diag_rows:
        payload["diagnostics"] = project_rows(diag_rows, fields) if fields else diag_rows

    fmt: OutputFormat = args.format
    print(format_output(payload, fmt=fmt))
    return 0


def _dag_slice_diagnostics(
    dbt_dir: Path, airflow_dags_dir: Path | None
) -> list[ConversionDiagnostic]:
    """INF-VAL-008 for each DAG group that would get a blocked manifest slice (#90)."""
    try:
        result = dag_manifests.slice_project(dbt_dir, airflow_dags_dir)
    except ValueError as exc:
        return [
            ConversionDiagnostic.from_code(
                "INF-VAL-008", source_artifact=str(dbt_dir), message=str(exc)
            )
        ]
    return [
        ConversionDiagnostic.from_code(
            "INF-VAL-008",
            source_artifact=p.dag_file,
            node_name=p.group,
            message=(
                f"Airflow DAG '{p.dag_file}' group {p.group or '-'} would not import: {p.message}"
            ),
        )
        for p in result.problems
    ]


def _cmd_dag_manifests(args: argparse.Namespace) -> int:
    """Write one dbt manifest slice per Cosmos group and shared_staging.json (#90)."""
    dbt_dir = Path(args.dbt_dir).expanduser().resolve()
    dags_dir = (
        Path(args.airflow_dags_dir).expanduser().resolve() if args.airflow_dags_dir else None
    )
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
    print(format_output(report, fmt=args.format))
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
            mappings, workflows = load_ir_directory(ir_dir)
            mapplets = load_ir_mapplets(ir_dir)
        except (FileNotFoundError, ValueError, OSError) as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 2
        ir_index = IrSourceIndex.from_ir(mappings, workflows, mapplets)

    report = audit_drift(
        dbt_dir,
        airflow_dags_dir=dags_dir,
        ir_dir=ir_dir,
        ir_index=ir_index,
    )
    counts = report.counts
    fields = parse_fields(args.fields) or _DEFAULT_DRIFT_FIELDS
    rows = project_rows([entry.to_row() for entry in report.entries], fields)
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
        "files": rows,
    }
    print(format_output(payload, fmt=args.format))
    return 1 if report.has_drift else 0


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
        prog="inf2dbt",
        description="Air-gapped Informatica PowerCenter to dbt-core v1 migration toolkit.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    p_ingest = subparsers.add_parser(
        "ingest",
        help="Parse PowerCenter workflow XMLs, resolve shortcuts/mapplets/sessions, emit IRs.",
    )
    p_ingest.add_argument("--input", required=True, nargs="+", help="XML files or directories.")
    p_ingest.add_argument("--params", nargs="+", default=None, help="Optional .par/.prm files.")
    p_ingest.add_argument(
        "--exec-logs", nargs="+", default=None, help="Optional execution log CSV/Parquet files."
    )
    p_ingest.add_argument(
        "--lookback-days", type=int, default=365, help="Lookback window in days (default: 365)."
    )
    p_ingest.add_argument("--out-ir", default=".inf2dbt/ir", help="Output IR directory.")
    p_ingest.add_argument("--state-db", default=".inf2dbt/state.db", help="SQLite ledger path.")
    p_ingest.add_argument(
        "--run-log",
        default=None,
        help="Optional path for structured JSONL run log.",
    )
    p_ingest.add_argument(
        "--format", choices=("toon", "json", "md"), default="toon", help="Output format."
    )
    p_ingest.add_argument("--fields", default=None, help="Comma-separated columns to project.")
    p_ingest.set_defaults(handler=_cmd_ingest)

    p_assess = subparsers.add_parser(
        "assess",
        help="Score complexity, prune DORMANT mappings, route OFFLOAD_ETL jobs, estimate tokens.",
    )
    p_assess.add_argument("--ir-dir", default=".inf2dbt/ir", help="Normalized IR directory.")
    p_assess.add_argument(
        "--max-tokens", type=int, default=16000, help="Token budget cap (default: 16000)."
    )
    p_assess.add_argument("--state-db", default=".inf2dbt/state.db", help="SQLite ledger path.")
    p_assess.add_argument(
        "--format", choices=("toon", "json", "md"), default="toon", help="Output format."
    )
    p_assess.add_argument("--fields", default=None, help="Comma-separated columns to project.")
    p_assess.add_argument(
        "--include-diagnostics", action="store_true", help="Include INF-* diagnostics."
    )
    p_assess.set_defaults(handler=_cmd_assess)

    p_propose = subparsers.add_parser(
        "propose",
        help="Suggest dbt-core v1 model hierarchy, selectors.yml, offload tasks, and Cosmos DAGs.",
    )
    p_propose.add_argument("--ir-dir", default=".inf2dbt/ir", help="Normalized IR directory.")
    p_propose.add_argument("--workflow", default=None, help="Optional workflow filter.")
    p_propose.add_argument("--overrides", default=None, help="Optional overrides.yml file.")
    p_propose.add_argument(
        "--out-proposal", default=".inf2dbt/proposals", help="Output proposal YAML file or dir."
    )
    p_propose.add_argument(
        "--force",
        action="store_true",
        help="Overwrite existing APPROVED/MODIFIED proposals and reset approval to PROPOSED.",
    )
    p_propose.add_argument(
        "--trigger-model",
        choices=("external_scheduler", "airflow_schedule"),
        default="external_scheduler",
        help=(
            "Initial trigger.model of every proposal: external_scheduler (Control-M starts "
            "runs; schedule=None) or airflow_schedule (carry the legacy schedule over)."
        ),
    )
    p_propose.add_argument(
        "--schedule-timezone",
        default=None,
        help="IANA time zone of the Integration Service, written to trigger.timezone.",
    )
    p_propose.add_argument("--state-db", default=".inf2dbt/state.db", help="SQLite ledger path.")
    p_propose.add_argument(
        "--format", choices=("toon", "json", "md"), default="toon", help="Output format."
    )
    p_propose.add_argument("--fields", default=None, help="Comma-separated columns to project.")
    p_propose.set_defaults(handler=_cmd_propose)

    p_approve = subparsers.add_parser(
        "approve",
        help=(
            "Record a person's SSH-signed approval of proposal YAML files (first run writes "
            "the <proposal>.approval.json request to sign), or mark them MODIFIED."
        ),
    )
    p_approve.add_argument(
        "--proposal", required=True, help="Proposal YAML file or directory."
    )
    p_approve.add_argument(
        "--overrides",
        default=None,
        help="Optional overrides.yml file sealed into overrides_sha256 (defaults to empty).",
    )
    p_approve.add_argument(
        "--ir-dir",
        default=None,
        help="IR directory the approval seals (defaults to the proposal's ir_dir).",
    )
    p_approve.add_argument(
        "--status",
        choices=("APPROVED", "MODIFIED"),
        default="APPROVED",
        help=(
            "APPROVED records the signed approval and seals source_sha256, ir_sha256, "
            "plan_sha256 and overrides_sha256; MODIFIED marks edited-pending-reapproval "
            "without a seal (refused by convert)."
        ),
    )
    p_approve.add_argument(
        "--note", default=None, help="Optional approval note (part of the signed request)."
    )
    p_approve.add_argument("--state-db", default=".inf2dbt/state.db", help="SQLite ledger path.")
    p_approve.add_argument(
        "--format", choices=("toon", "json", "md"), default="toon", help="Output format."
    )
    p_approve.add_argument("--fields", default=None, help="Comma-separated columns to project.")
    p_approve.set_defaults(handler=_cmd_approve)

    p_inspect = subparsers.add_parser(
        "inspect",
        help="Return a pruned (and optionally literal-redacted) IR slice for one mapping.",
    )
    p_inspect.add_argument("--ir-dir", default=".inf2dbt/ir", help="Normalized IR directory.")
    p_inspect.add_argument("--mapping", required=True, help="Mapping name or folder/mapping.")
    p_inspect.add_argument(
        "--prune",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Prune noise and unconnected ports (default: true).",
    )
    p_inspect.add_argument(
        "--redact-literals",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Show the IR as the LLM gateway sees it: every data literal and credential or "
        "PII shape reversibly masked (default: true).",
    )
    p_inspect.add_argument("--subgraph", default=None, help="Optional target or node name slice.")
    p_inspect.add_argument(
        "--max-tokens", type=int, default=16000, help="Token budget for topological chunking."
    )
    p_inspect.add_argument(
        "--format", choices=("toon", "json", "md"), default="toon", help="Output format."
    )
    p_inspect.set_defaults(handler=_cmd_inspect)

    p_convert = subparsers.add_parser(
        "convert",
        help="Materialize approved proposal into dbt-core v1 models, contracts, and Cosmos DAGs.",
    )
    p_convert.add_argument("--proposal", required=True, help="Proposal YAML file or directory.")
    p_convert.add_argument("--ir-dir", default=None, help="Normalized IR directory.")
    p_convert.add_argument(
        "--target-dialect",
        required=True,
        choices=TARGET_DIALECTS,
        help=f"Target SQL dialect ({', '.join(TARGET_DIALECTS)}).",
    )
    p_convert.add_argument("--dbt-dir", required=True, help="Target dbt-core v1 output dir.")
    p_convert.add_argument("--airflow-dags-dir", default=None, help="Airflow DAG output dir.")
    _add_dag_deployment_arguments(p_convert)
    p_convert.add_argument(
        "--mode", choices=("deterministic", "hybrid"), default="deterministic", help="Engine mode."
    )
    p_convert.add_argument(
        "--hop-project-dir",
        default="/opt/hop/projects/enterprise_dwh",
        help="Absolute Apache Hop project dir on the Airflow workers (default value of the "
        "inf2dbt_hop_project_dir Airflow Variable).",
    )
    p_convert.add_argument(
        "--hop-run-script", default="/opt/hop/hop-run.sh", help="Absolute path to hop-run.sh."
    )
    p_convert.add_argument("--hop-run-config", default="local", help="Hop run configuration.")
    p_convert.add_argument(
        "--llm-base-url", default=None, help="OpenAI-compatible LLM gateway base URL."
    )
    p_convert.add_argument(
        "--llm-model", default=None, help="Model served by the OpenAI-compatible gateway."
    )
    p_convert.add_argument(
        "--allowed-api-hosts",
        default=None,
        help="Comma-separated exact gateway hostnames "
        "(wildcards refused; e.g. llm-gateway.example.internal).",
    )
    p_convert.add_argument(
        "--ca-bundle",
        default=None,
        help="Internal Root CA PEM bundle (defaults to $LLM_CA_BUNDLE/$SSL_CERT_FILE).",
    )
    p_convert.add_argument(
        "--llm-timeout",
        type=float,
        default=None,
        help="LLM request timeout in seconds (default: $LLM_TIMEOUT_SECONDS or 120).",
    )
    p_convert.add_argument(
        "--packages-mode",
        choices=("local", "hub"),
        default="local",
        help="Emit pre-vendored local dbt packages (default: local) or dbt Hub refs.",
    )
    p_convert.add_argument(
        "--max-fix-attempts", type=int, default=2, help="Bounded auto-fix attempts (default: 2)."
    )
    p_convert.add_argument(
        "--concurrency",
        type=int,
        default=1,
        help="Max parallel hybrid gateway calls (default: 1, sequential).",
    )
    p_convert.add_argument(
        "--jobs",
        type=int,
        default=resolve_jobs(None),
        help="Number of processes (default: %(default)s; 1 = no parallelism).",
    )
    p_convert.add_argument(
        "--redact-literals",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Mask every data literal before LLM calls (default: true). "
        "--no-redact-literals needs the operator setting LLM_ALLOW_UNREDACTED_PROMPTS=1; "
        "credential and PII shapes stay blocked.",
    )
    p_convert.add_argument(
        "--allow-external-egress",
        action="store_true",
        help="Allow a non-allowlisted LLM endpoint in an approved sandbox; needs the "
        "operator setting LLM_ALLOW_EXTERNAL_EGRESS=1.",
    )
    p_convert.add_argument("--overrides", default=None, help="Optional overrides.yml file.")
    p_convert.add_argument(
        "--schema-freeze", type=_parse_bool, default=True, help="Enforce <TARGETFIELD> parity."
    )
    p_convert.add_argument(
        "--reuse-results",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Convert again only mappings whose inputs changed.",
    )
    p_convert.add_argument("--force", action="store_true", help="Overwrite human-edited files.")
    p_convert.add_argument("--state-db", default=".inf2dbt/state.db", help="SQLite ledger path.")
    p_convert.add_argument(
        "--run-log",
        default=None,
        help=(
            "Optional path for structured JSONL run log "
            "(default: <dbt-dir>/.inf2dbt/runs/<run_id>.jsonl)."
        ),
    )
    p_convert.add_argument(
        "--format", choices=("toon", "json", "md"), default="toon", help="Output format."
    )
    p_convert.set_defaults(handler=_cmd_convert)

    p_validate = subparsers.add_parser(
        "validate",
        help="Run 4-gate validation: Jinja/YAML/AST, sqlglot, Schema-Freeze, dbt-core v1, Recce.",
    )
    p_validate.add_argument("--dbt-dir", required=True, help="Generated dbt project directory.")
    p_validate.add_argument("--airflow-dags-dir", default=None, help="Airflow DAG directory.")
    p_validate.add_argument(
        "--ir-dir", default=None, help="IR directory for Gate 3 Schema-Freeze contract checks."
    )
    p_validate.add_argument(
        "--proposal",
        default=None,
        help="Optional proposal YAML file or dir for orphaned-file checks.",
    )
    p_validate.add_argument(
        "--target-dialect",
        required=True,
        choices=TARGET_DIALECTS,
        help=f"Target SQL dialect ({', '.join(TARGET_DIALECTS)}).",
    )
    p_validate.add_argument(
        "--schema-freeze", type=_parse_bool, default=True, help="Enforce <TARGETFIELD> parity."
    )
    profile_source = p_validate.add_mutually_exclusive_group()
    profile_source.add_argument(
        "--offline-stubs",
        action="store_true",
        help="Materialize empty DuckDB source stubs from _sources.yml, run offline EXPLAIN, and "
        "run dbt compile against that stub profile.",
    )
    profile_source.add_argument(
        "--profiles-dir",
        default=None,
        help="Directory with the profiles.yml dbt compile uses (a non-production target); "
        "dbt does not run without this or --offline-stubs.",
    )
    p_validate.add_argument(
        "--dbt-compile", action="store_true", help="Run dbt-core v1 compile check."
    )
    p_validate.add_argument("--recce", action="store_true", help="Run Recce CI checks.")
    p_validate.add_argument(
        "--timeout",
        type=float,
        default=None,
        help="Seconds per dbt/Recce subprocess (default: $INF2DBT_SUBPROCESS_TIMEOUT or 900).",
    )
    p_validate.add_argument("--dbt-executable", default=None, help="Path to the dbt binary.")
    p_validate.add_argument(
        "--allow-missing-relations",
        action="store_true",
        help="With --offline-stubs, report missing-relation compile errors as warnings.",
    )
    p_validate.add_argument(
        "--packages-mode",
        choices=("local", "hub"),
        default="local",
        help="dbt package source the project uses: local vendored packages (default) or "
        "dbt Hub (needs --allow-external-egress).",
    )
    p_validate.add_argument(
        "--allow-external-egress",
        action="store_true",
        help="Allow --packages-mode hub in an approved sandbox (development only); needs "
        "the operator setting LLM_ALLOW_EXTERNAL_EGRESS=1.",
    )
    p_validate.add_argument(
        "--jobs",
        type=int,
        default=resolve_jobs(None),
        help="Number of processes (default: %(default)s; 1 = no parallelism).",
    )
    p_validate.add_argument("--state-db", default=".inf2dbt/state.db", help="SQLite ledger path.")
    p_validate.add_argument(
        "--run-log",
        default=None,
        help=(
            "Optional path for structured JSONL run log "
            "(default: <dbt-dir>/.inf2dbt/runs/<run_id>.jsonl)."
        ),
    )
    p_validate.add_argument(
        "--format", choices=("toon", "json", "md"), default="toon", help="Output format."
    )
    p_validate.add_argument("--fields", default=None, help="Comma-separated diagnostic columns.")
    p_validate.set_defaults(handler=_cmd_validate)

    p_reconcile = subparsers.add_parser(
        "reconcile",
        help=(
            "Execute 4-tier parity checks via Oracle Exadata pushdown, dbt-audit-helper-ext, "
            "reladiff, or DuckDB."
        ),
    )
    p_reconcile.add_argument(
        "--config", required=True, help="Path to reconcile_config.yml specification."
    )
    p_reconcile.add_argument(
        "--engine",
        choices=("audit-helper-ext", "reladiff", "duckdb", "oracle"),
        default=None,
        help="Reconciliation engine override (defaults to config engine).",
    )
    p_reconcile.add_argument(
        "--tier",
        choices=("all", "schema", "count", "row", "data"),
        default=None,
        help="Progressive tier override (defaults to config tier).",
    )
    p_reconcile.add_argument(
        "--duckdb-path", default=None, help="Optional DuckDB file path override."
    )
    p_reconcile.add_argument(
        "--oracle-dsn",
        default=None,
        help=(
            "Oracle Exadata 19c DSN (host:1521/service or TNS alias; supply credentials via "
            "$ORACLE_USER/$ORACLE_PASSWORD or Oracle Wallet, never on argv)."
        ),
    )
    p_reconcile.add_argument(
        "--partition-key",
        default=None,
        help="Plain partition column name override for sargable partition pruning.",
    )
    p_reconcile.add_argument(
        "--partition-window",
        default=None,
        help=(
            "Half-open partition range override 'START..END' or single ISO date 'YYYY-MM-DD' "
            "(for example '2026-04-01..2026-04-08')."
        ),
    )
    p_reconcile.add_argument(
        "--partition-step",
        choices=("none", "hour", "day", "week", "month"),
        default=None,
        help="Slice --partition-window into sequential per-partition passes (bounds PGA/TEMP).",
    )
    p_reconcile.add_argument(
        "--parallel",
        type=int,
        default=None,
        help="Oracle Exadata parallel query degree for /*+ PARALLEL(n) */ hint (1-128).",
    )
    p_reconcile.add_argument(
        "--hash-algorithm",
        choices=("sha256", "md5", "ora_hash"),
        default=None,
        help="Row-hash algorithm override (sha256/md5 via STANDARD_HASH, or Oracle ora_hash).",
    )
    p_reconcile.add_argument(
        "--cycle-id",
        type=_cycle_id_arg,
        default=None,
        help=(
            "Business date or batch id of the dual-run cycle this run checks (for example "
            "2026-12-01). Sign-off counts each distinct cycle once; a run without --cycle-id "
            "or a partition window counts as no cycle."
        ),
    )
    p_reconcile.add_argument(
        "--out-dir",
        default=None,
        help="Output directory for Mode A generated dbt-audit-helper-ext SQL files.",
    )
    p_reconcile.add_argument(
        "--show-sample-values",
        action="store_true",
        help=(
            "Print and store raw mismatch sample values "
            "(default: keyed hashes; samples may hold PII)."
        ),
    )
    p_reconcile.add_argument(
        "--dbt-dir",
        default=None,
        help=(
            "dbt project the reconciled tables were built from; records its file hashes so "
            "the run can count toward sign-off (required for sign-off)."
        ),
    )
    p_reconcile.add_argument("--force", action="store_true", help="Overwrite human-edited files.")
    p_reconcile.add_argument("--state-db", default=".inf2dbt/state.db", help="SQLite ledger path.")
    p_reconcile.add_argument(
        "--format", choices=("toon", "json", "md"), default="toon", help="Output format."
    )
    p_reconcile.add_argument("--fields", default=None, help="Comma-separated columns to project.")
    p_reconcile.set_defaults(handler=_cmd_reconcile)

    p_signoff = subparsers.add_parser(
        "signoff",
        help=(
            "Record a person's SSH-signed VERIFIED cutover sign-off once validation and all 4 "
            "reconcile tiers pass (first run writes the signoff request to sign)."
        ),
    )
    p_signoff.add_argument(
        "--model", action="append", required=True, help="Model to sign off; repeat for a wave."
    )
    p_signoff.add_argument(
        "--wave", default=None, help="Migration wave label (part of the signed request)."
    )
    p_signoff.add_argument(
        "--note", default=None, help="Free-text sign-off note (part of the signed request)."
    )
    p_signoff.add_argument(
        "--config",
        default=None,
        help="Optional reconcile_config.yml path to enforce configured dual_run_cycles_required.",
    )
    p_signoff.add_argument(
        "--required-cycles",
        type=int,
        default=None,
        help=(
            "Raise the number of distinct passing dual-run cycles required; it never lowers "
            "the configured dual_run_cycles_required (default 2)."
        ),
    )
    p_signoff.add_argument("--state-db", default=".inf2dbt/state.db", help="SQLite ledger path.")
    p_signoff.add_argument(
        "--run-log",
        default=None,
        help="Optional path for structured JSONL run log.",
    )
    p_signoff.add_argument(
        "--format", choices=("toon", "json", "md"), default="toon", help="Output format."
    )
    p_signoff.set_defaults(handler=_cmd_signoff)

    p_status = subparsers.add_parser(
        "status",
        help="Query .inf2dbt/state.db for wave progress, diagnostics, and parity sign-off.",
    )
    p_status.add_argument("--run-id", default=None, help="Filter by specific run_id.")
    p_status.add_argument("--wave", default=None, help="Limit sign-off status to a wave.")
    p_status.add_argument(
        "--severity",
        choices=("INFO", "WARNING", "ERROR"),
        default=None,
        help="Filter diagnostics by severity.",
    )
    p_status.add_argument("--state-db", default=".inf2dbt/state.db", help="SQLite ledger path.")
    p_status.add_argument(
        "--format", choices=("toon", "json", "md"), default="toon", help="Output format."
    )
    p_status.add_argument("--fields", default=None, help="Comma-separated diagnostic columns.")
    p_status.set_defaults(handler=_cmd_status)

    p_dm = subparsers.add_parser(
        "dag-manifests",
        help=(
            "After dbt parse: write one small dbt manifest per Cosmos group of the generated "
            "DAGs and the shared staging view list into <dbt-dir>/target/dag_manifests; exit 1 "
            "when a group is blocked."
        ),
    )
    p_dm.add_argument(
        "--dbt-dir", required=True, help="dbt project folder with target/manifest.json."
    )
    p_dm.add_argument(
        "--airflow-dags-dir",
        default=None,
        help="Folder of the generated DAG files (default: <dbt-dir>/airflow/dags).",
    )
    p_dm.add_argument(
        "--manifest", default=None, help="manifest.json (default: <dbt-dir>/target/manifest.json)."
    )
    p_dm.add_argument(
        "--format", choices=("toon", "json", "md"), default="toon", help="Output format."
    )
    p_dm.set_defaults(handler=_cmd_dag_manifests)

    p_vd = subparsers.add_parser(
        "verify-drift",
        help=(
            "Read-only audit of generated .sql/.yml/.py files for manual edits and IR "
            "source_sha256 staleness; exits 0 only when all tracked files are clean."
        ),
    )
    p_vd.add_argument("--dbt-dir", required=True, help="Generated dbt project directory.")
    p_vd.add_argument(
        "--airflow-dags-dir",
        default=None,
        help="Optional separate Airflow DAG directory.",
    )
    p_vd.add_argument(
        "--ir-dir",
        default=None,
        help="Optional normalized IR directory to check Source SHA256 staleness.",
    )
    p_vd.add_argument(
        "--format", choices=("toon", "json", "md"), default="toon", help="Output format."
    )
    p_vd.add_argument("--fields", default=None, help="Comma-separated columns to project.")
    p_vd.set_defaults(handler=_cmd_verify_drift)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    gate = operator_gate_problem(
        redact_literals=bool(getattr(args, "redact_literals", True))
        if args.command == "convert"
        else True,
        allow_external_egress=bool(getattr(args, "allow_external_egress", False)),
    )
    if gate:
        print(f"error: {gate}", file=sys.stderr)
        return 2
    try:
        return int(args.handler(args))
    except Exception as exc:
        print(f"error: {sanitize_diagnostic_text(str(exc))}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
