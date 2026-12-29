from __future__ import annotations

import difflib
import io
import json
import os
import re
from collections import Counter
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Any

import pytest
from signing_helpers import sign_proposal

from odi2dbt.cli import main
from odi2dbt.convert.blocking import todo_codes
from odi2dbt.core.coverage import summarize_coverage
from odi2dbt.models.proposal import HierarchyProposal
from odi2dbt.validate.dag_gate import collect_dag_paths, inspect_dags, provenance_unit

DIALECTS: tuple[str, ...] = ("duckdb", "oracle")
SNAPSHOT_PATH = Path(__file__).resolve().parent / "snapshots" / "corpus_snapshot.json"
UPDATE_ENV_VAR = "UPDATE_SNAPSHOTS"
_RUN_ID_RE = re.compile(r"\brun_[0-9a-f]{8,}\b")


def _run_cli_json(argv: list[str]) -> tuple[int, dict[str, Any]]:
    stdout_buf = io.StringIO()
    stderr_buf = io.StringIO()
    with redirect_stdout(stdout_buf), redirect_stderr(stderr_buf):
        rc = main(argv)
    raw = stdout_buf.getvalue().strip()
    if not raw:
        return rc, {}
    return rc, json.loads(raw)


def _sanitize_artifact(artifact: str, *, fixture_path: Path, work_dir: Path) -> str:
    clean = artifact
    for target, replacement in (
        (str(fixture_path.resolve()), fixture_path.name),
        (str(fixture_path), fixture_path.name),
        (str(work_dir.resolve()), "<work_dir>"),
        (str(work_dir), "<work_dir>"),
    ):
        if target:
            clean = clean.replace(target, replacement)
    return clean


def _count_diagnostics_by_artifact(
    diagnostics: list[dict[str, Any]],
    *,
    fixture_path: Path,
    work_dir: Path,
) -> dict[str, dict[str, int]]:
    buckets: dict[str, Counter[str]] = {}
    for diag in diagnostics:
        artifact = _sanitize_artifact(
            str(diag.get("artifact", "")),
            fixture_path=fixture_path,
            work_dir=work_dir,
        )
        key = f"{diag['code']}:{diag['severity']}"
        buckets.setdefault(artifact, Counter())[key] += 1
    return {
        artifact: dict(sorted(counts.items()))
        for artifact, counts in sorted(buckets.items())
    }


def _approve_proposals(prop_dir: Path, ir_dir: Path) -> list[str]:
    offload_tasks: list[str] = []
    for prop_file in sorted(prop_dir.glob("*.yml")):
        prop = HierarchyProposal.from_yaml(prop_file)
        sealed = sign_proposal(prop, ir_dir=ir_dir)
        prop_file.write_text(sealed.to_yaml(), encoding="utf-8")
        for task in sealed.offload_tasks:
            if task.task_name:
                offload_tasks.append(str(task.task_name))
    return sorted(set(offload_tasks))


def _blocking_state(dbt_dir: Path) -> dict[tuple[str, str], dict[str, Any]]:
    state: dict[tuple[str, str], dict[str, Any]] = {}
    for sub in ("models", "snapshots"):
        for sql in sorted((dbt_dir / sub).rglob("*.sql")) if (dbt_dir / sub).is_dir() else []:
            content = sql.read_text(encoding="utf-8")
            unit = provenance_unit(content)
            if unit is not None:
                entry = state.setdefault(unit, {"todo_codes": set(), "dag_fail_closed": False})
                entry["todo_codes"] |= todo_codes(content)
    dags, _ = inspect_dags(collect_dag_paths(dbt_dir, None))
    for dag in dags:
        if dag.unit is not None:
            entry = state.setdefault(dag.unit, {"todo_codes": set(), "dag_fail_closed": False})
            entry["dag_fail_closed"] = entry["dag_fail_closed"] or dag.has_guard
    return state


def _ingest_status(rc: int, files_parsed: int, files_rejected: int) -> str:
    if files_rejected > 0 and files_rejected >= files_parsed:
        return "REJECTED"
    if files_rejected > 0:
        return "PARTIAL"
    return "OK" if rc == 0 else "ERROR"


def _snapshot_fixture(xml_path: Path, work_dir: Path) -> dict[str, Any]:
    ir_dir = work_dir / "ir"
    ingest_db = work_dir / "ingest.db"

    rc_ingest, ing = _run_cli_json(
        [
            "ingest",
            "--input",
            str(xml_path),
            "--out-ir",
            str(ir_dir),
            "--state-db",
            str(ingest_db),
            "--format",
            "json",
        ]
    )
    files_parsed = int(ing.get("files_parsed", 0))
    files_rejected = int(ing.get("files_rejected", 0))
    rejected_files = [xml_path.name] if files_rejected > 0 else []
    mappings_count = int(ing.get("mappings_count", 0))

    ingest_entry: dict[str, Any] = {
        "diagnostics": _count_diagnostics_by_artifact(
            ing.get("diagnostics", []),
            fixture_path=xml_path,
            work_dir=work_dir,
        ),
        "exit_code": rc_ingest,
        "files_parsed": files_parsed,
        "files_rejected": files_rejected,
        "mappings_count": mappings_count,
        "packages_count": int(ing.get("packages_count", 0)),
        "rejected_files": rejected_files,
        "reusable_mappings_count": int(ing.get("reusable_mappings_count", 0)),
        "status": _ingest_status(rc_ingest, files_parsed, files_rejected),
    }

    dialects_entry: dict[str, Any] = {}
    if mappings_count == 0:
        for dialect in DIALECTS:
            dialects_entry[dialect] = {
                "convert_status": "SKIPPED",
                "mappings": {},
                "offload_tasks": [],
                "project_diagnostics": {},
            }
        return {"dialects": dialects_entry, "ingest": ingest_entry}

    for dialect in DIALECTS:
        prop_dir = work_dir / f"proposals_{dialect}"
        dbt_dir = work_dir / f"dbt_{dialect}"
        dialect_db = work_dir / f"state_{dialect}.db"
        rc_propose, _ = _run_cli_json(
            [
                "propose",
                "--ir-dir",
                str(ir_dir),
                "--out-proposal",
                str(prop_dir),
                "--target-dialect",
                dialect,
                "--schema-freeze",
                "true",
                "--state-db",
                str(dialect_db),
                "--format",
                "json",
            ]
        )
        assert rc_propose == 0, (
            f"propose failed for {xml_path.name} [{dialect}] (rc={rc_propose})"
        )
        offload_tasks = _approve_proposals(prop_dir, ir_dir)
        _, conv = _run_cli_json(
            [
                "convert",
                "--proposal",
                str(prop_dir),
                "--ir-dir",
                str(ir_dir),
                "--target-dialect",
                dialect,
                "--dbt-dir",
                str(dbt_dir),
                "--mode",
                "deterministic",
                "--schema-freeze",
                "true",
                "--packages-mode",
                "local",
                "--state-db",
                str(dialect_db),
                "--format",
                "json",
            ]
        )
        diag_by_artifact = _count_diagnostics_by_artifact(
            conv.get("diagnostics", []),
            fixture_path=xml_path,
            work_dir=work_dir,
        )
        blocking = _blocking_state(dbt_dir)
        mappings: dict[str, Any] = {}
        for row in sorted(conv.get("conversions", []), key=lambda r: str(r["artifact_id"])):
            artifact_id = _sanitize_artifact(
                str(row["artifact_id"]),
                fixture_path=xml_path,
                work_dir=work_dir,
            )
            folder, _, mapping_name = artifact_id.rpartition("/")
            unit = (folder.strip().lower(), mapping_name.strip().lower())
            unit_state = blocking.get(unit, {"todo_codes": set(), "dag_fail_closed": False})
            mappings[artifact_id] = {
                "dag_fail_closed": bool(unit_state["dag_fail_closed"]),
                "diagnostics": diag_by_artifact.pop(artifact_id, {}),
                "status": str(row["status"]),
                "todo_codes": sorted(unit_state["todo_codes"]),
            }
        dialects_entry[dialect] = {
            "convert_status": str(conv.get("result", "FAILED")),
            "mappings": mappings,
            "offload_tasks": offload_tasks,
            "project_diagnostics": diag_by_artifact,
        }

    return {"dialects": dialects_entry, "ingest": ingest_entry}


def _corpus_coverage(fixtures: dict[str, Any]) -> dict[str, Any]:
    """Coverage per dialect over the whole corpus, so a diff shows how the yield changed."""
    out: dict[str, Any] = {}
    for dialect in DIALECTS:
        conversions: dict[str, str] = {}
        for fname, fixture in fixtures.items():
            entry = fixture["dialects"][dialect]
            for aid, row in entry["mappings"].items():
                conversions[f"{fname}/{aid}"] = row["status"]
        out[dialect], _ = summarize_coverage(
            conversions, conversions=conversions, routes={}
        )
    return out


def _build_corpus_snapshot(odi_fixtures_dir: Path, tmp_path: Path) -> dict[str, Any]:
    xml_files = sorted(
        (p for p in odi_fixtures_dir.iterdir() if p.is_file() and p.suffix.lower() == ".xml"),
        key=lambda p: p.name,
    )
    assert xml_files, f"No XML fixtures found under {odi_fixtures_dir}"
    fixtures: dict[str, Any] = {}
    for idx, xml_path in enumerate(xml_files):
        fixtures[xml_path.name] = _snapshot_fixture(xml_path, tmp_path / f"fixture_{idx}")
    return {
        "coverage": _corpus_coverage(fixtures),
        "dialects": list(DIALECTS),
        "fixtures": fixtures,
    }


def _format_snapshot(snapshot: dict[str, Any]) -> str:
    return json.dumps(snapshot, indent=2, sort_keys=True) + "\n"


def _write_snapshot_atomic(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_file = path.with_suffix(f"{path.suffix}.tmp")
    tmp_file.write_text(content, encoding="utf-8")
    os.replace(tmp_file, path)


def _diff_diag_counts(
    prefix: str,
    exp_diags: dict[str, int],
    act_diags: dict[str, int],
) -> list[str]:
    changes: list[str] = []
    for code in sorted(set(exp_diags) | set(act_diags)):
        old = exp_diags.get(code)
        new = act_diags.get(code)
        if old != new:
            changes.append(f"  {prefix} diagnostic {code}: {old} -> {new}")
    return changes


def _format_snapshot_diff(expected: dict[str, Any], actual: dict[str, Any]) -> str:
    summary: list[str] = []
    exp_cov, act_cov = expected.get("coverage", {}), actual.get("coverage", {})
    for dialect in sorted(set(exp_cov) | set(act_cov)):
        old, new = exp_cov.get(dialect, {}), act_cov.get(dialect, {})
        for key in sorted(set(old) | set(new)):
            if old.get(key) != new.get(key):
                summary.append(f"~ coverage [{dialect}] {key}: {old.get(key)} -> {new.get(key)}")
    exp_fixtures = expected.get("fixtures", {})
    act_fixtures = actual.get("fixtures", {})

    for fname in sorted(set(exp_fixtures) | set(act_fixtures)):
        if fname not in exp_fixtures:
            summary.append(f"+ fixture {fname}")
            continue
        if fname not in act_fixtures:
            summary.append(f"- fixture {fname}")
            continue
        ef = exp_fixtures[fname]
        af = act_fixtures[fname]
        ei, ai = ef.get("ingest", {}), af.get("ingest", {})
        if ei.get("status") != ai.get("status"):
            summary.append(f"~ {fname} ingest status: {ei.get('status')} -> {ai.get('status')}")
        if ei.get("rejected_files") != ai.get("rejected_files"):
            summary.append(
                f"~ {fname} ingest rejected_files: "
                f"{ei.get('rejected_files')} -> {ai.get('rejected_files')}"
            )
        ei_d, ai_d = ei.get("diagnostics", {}), ai.get("diagnostics", {})
        for art in sorted(set(ei_d) | set(ai_d)):
            summary.extend(
                _diff_diag_counts(f"{fname} ingest {art}", ei_d.get(art, {}), ai_d.get(art, {}))
            )

        ed_all, ad_all = ef.get("dialects", {}), af.get("dialects", {})
        for dialect in sorted(set(ed_all) | set(ad_all)):
            ed, ad = ed_all.get(dialect, {}), ad_all.get(dialect, {})
            if ed.get("convert_status") != ad.get("convert_status"):
                summary.append(
                    f"~ {fname} [{dialect}] convert_status: "
                    f"{ed.get('convert_status')} -> {ad.get('convert_status')}"
                )
            if ed.get("offload_tasks") != ad.get("offload_tasks"):
                summary.append(
                    f"~ {fname} [{dialect}] offload_tasks: "
                    f"{ed.get('offload_tasks')} -> {ad.get('offload_tasks')}"
                )
            em, am = ed.get("mappings", {}), ad.get("mappings", {})
            for mid in sorted(set(em) | set(am)):
                if mid not in em:
                    summary.append(f"+ {fname} [{dialect}] mapping {mid}: {am[mid]['status']}")
                    continue
                if mid not in am:
                    summary.append(f"- {fname} [{dialect}] mapping {mid}: {em[mid]['status']}")
                    continue
                for key in ("status", "todo_codes", "dag_fail_closed"):
                    if em[mid].get(key) != am[mid].get(key):
                        summary.append(
                            f"~ {fname} [{dialect}] {mid} {key}: "
                            f"{em[mid].get(key)} -> {am[mid].get(key)}"
                        )
                summary.extend(
                    _diff_diag_counts(
                        f"{fname} [{dialect}] {mid}",
                        em[mid].get("diagnostics", {}),
                        am[mid].get("diagnostics", {}),
                    )
                )
            ep, ap = ed.get("project_diagnostics", {}), ad.get("project_diagnostics", {})
            for art in sorted(set(ep) | set(ap)):
                summary.extend(
                    _diff_diag_counts(
                        f"{fname} [{dialect}] project {art}",
                        ep.get(art, {}),
                        ap.get(art, {}),
                    )
                )

    unified = "".join(
        difflib.unified_diff(
            _format_snapshot(expected).splitlines(keepends=True),
            _format_snapshot(actual).splitlines(keepends=True),
            fromfile=f"{SNAPSHOT_PATH.name} (expected)",
            tofile=f"{SNAPSHOT_PATH.name} (actual)",
        )
    )
    lines = ["Corpus snapshot mismatch (run `make snapshot` to update if intentional):"]
    if summary:
        lines.extend(summary)
    if unified:
        lines.append("")
        lines.append(unified.rstrip())
    return "\n".join(lines)


def test_corpus_regression_snapshot(odi_fixtures_dir: Path, tmp_path: Path) -> None:
    actual = _build_corpus_snapshot(odi_fixtures_dir, tmp_path)
    serialized = _format_snapshot(actual)

    assert str(tmp_path) not in serialized
    assert str(odi_fixtures_dir) not in serialized
    assert _RUN_ID_RE.search(serialized) is None

    for fname, fixture in actual["fixtures"].items():
        for dialect, entry in fixture["dialects"].items():
            contested = any(
                "ODI-GEN-008:ERROR" in row["diagnostics"] for row in entry["mappings"].values()
            )
            for mid, mrow in entry["mappings"].items():
                if any(code.endswith(":ERROR") for code in mrow["diagnostics"]):
                    # Mappings that load the same target contest one model file, so none of
                    # them writes it and there is no file to hold the marker.
                    assert mrow["todo_codes"] or contested, (
                        f"{fname} [{dialect}] {mid}: ERROR without TODO marker"
                    )
                    assert mrow["dag_fail_closed"], f"{fname} [{dialect}] {mid}: ERROR, runnable DAG"

    if os.environ.get(UPDATE_ENV_VAR) == "1":
        _write_snapshot_atomic(SNAPSHOT_PATH, serialized)
        return

    if not SNAPSHOT_PATH.is_file():
        pytest.fail(
            f"Missing snapshot file: {SNAPSHOT_PATH}. "
            "Run `make snapshot` or `UPDATE_SNAPSHOTS=1` to generate it."
        )

    expected = json.loads(SNAPSHOT_PATH.read_text(encoding="utf-8"))
    if actual != expected:
        pytest.fail(_format_snapshot_diff(expected, actual))


def test_snapshot_diff_reports_status_and_diagnostic_changes() -> None:
    expected = {
        "dialects": ["duckdb", "oracle"],
        "fixtures": {
            "pkg.xml": {
                "ingest": {
                    "status": "REJECTED",
                    "rejected_files": ["pkg.xml"],
                    "diagnostics": {"pkg.xml": {"ODI-ING-005:ERROR": 1}},
                },
                "dialects": {
                    "oracle": {
                        "convert_status": "SKIPPED",
                        "offload_tasks": [],
                        "mappings": {},
                        "project_diagnostics": {},
                    }
                },
            }
        },
    }
    actual = {
        "dialects": ["duckdb", "oracle"],
        "fixtures": {
            "pkg.xml": {
                "ingest": {
                    "status": "OK",
                    "rejected_files": [],
                    "diagnostics": {},
                },
                "dialects": {
                    "oracle": {
                        "convert_status": "OK",
                        "offload_tasks": [],
                        "mappings": {
                            "F/M1": {
                                "status": "CONVERTED",
                                "diagnostics": {},
                            }
                        },
                        "project_diagnostics": {},
                    }
                },
            }
        },
    }
    diff = _format_snapshot_diff(expected, actual)
    assert "pkg.xml ingest status: REJECTED -> OK" in diff
    assert "pkg.xml ingest pkg.xml diagnostic ODI-ING-005:ERROR: 1 -> None" in diff
    assert "+ pkg.xml [oracle] mapping F/M1: CONVERTED" in diff


def test_snapshot_diff_reports_blocking_state_changes() -> None:
    def _snap(todo: list[str], guarded: bool) -> dict[str, Any]:
        row = {"status": "PARTIAL", "diagnostics": {}, "todo_codes": todo, "dag_fail_closed": guarded}
        dialect = {"convert_status": "FAILED", "offload_tasks": [], "mappings": {"F/M1": row}}
        return {
            "dialects": ["oracle"],
            "fixtures": {"pkg.xml": {"ingest": {}, "dialects": {"oracle": dialect}}},
        }

    diff = _format_snapshot_diff(_snap([], False), _snap(["ODI-GEN-011"], True))
    assert "~ pkg.xml [oracle] F/M1 todo_codes: [] -> ['ODI-GEN-011']" in diff
    assert "~ pkg.xml [oracle] F/M1 dag_fail_closed: False -> True" in diff
