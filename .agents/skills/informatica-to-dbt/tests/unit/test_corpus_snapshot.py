from __future__ import annotations

import difflib
import json
import os
import re
from collections import Counter
from pathlib import Path
from typing import Any

import pytest
from corpus_conversion import DIALECTS, CorpusConversion, FixtureRun, corpus_xml_files

from inf2dbt.core.coverage import summarize_coverage

SNAPSHOT_PATH = Path(__file__).resolve().parent / "snapshots" / "corpus_snapshot.json"
UPDATE_ENV_VAR = "UPDATE_SNAPSHOTS"
_RUN_ID_RE = re.compile(r"\brun_[0-9a-f]{8,}\b")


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


def _snapshot_fixture(run: FixtureRun) -> dict[str, Any]:
    xml_path, work_dir, ing = run.xml_path, run.work_dir, run.ingest
    rc_ingest = run.ingest_rc
    rejected_files = [] if rc_ingest == 0 else [xml_path.name]
    ingest_entry: dict[str, Any] = {
        "diagnostics": _count_diagnostics_by_artifact(
            ing.get("diagnostics", []),
            fixture_path=xml_path,
            work_dir=work_dir,
        ),
        "exit_code": rc_ingest,
        "files_parsed": int(ing.get("files_parsed", 0)),
        "files_rejected": len(rejected_files),
        "mappings_count": int(ing.get("mappings_count", 0)),
        "mapplets_count": int(ing.get("mapplets_count", 0)),
        "rejected_files": rejected_files,
        "status": "OK" if rc_ingest == 0 else "REJECTED",
        "workflows_count": int(ing.get("workflows_count", 0)),
    }

    dialects_entry: dict[str, Any] = {}
    if rc_ingest != 0 or ingest_entry["mappings_count"] == 0:
        for dialect in DIALECTS:
            dialects_entry[dialect] = {
                "convert_status": "SKIPPED",
                "mappings": {},
                "offload_tasks": [],
                "project_diagnostics": {},
            }
        return {"dialects": dialects_entry, "ingest": ingest_entry}

    offload_tasks = run.offload_tasks
    for dialect in DIALECTS:
        if not run.has_proposals:
            dialects_entry[dialect] = {
                "convert_status": "SKIPPED",
                "mappings": {},
                "offload_tasks": offload_tasks,
                "project_diagnostics": {},
            }
            continue
        _, conv = run.convert[dialect]
        diag_by_artifact = _count_diagnostics_by_artifact(
            conv.get("diagnostics", []),
            fixture_path=xml_path,
            work_dir=work_dir,
        )
        mappings: dict[str, Any] = {}
        for row in sorted(conv.get("conversions", []), key=lambda r: str(r["artifact_id"])):
            artifact_id = _sanitize_artifact(
                str(row["artifact_id"]),
                fixture_path=xml_path,
                work_dir=work_dir,
            )
            mappings[artifact_id] = {
                "diagnostics": diag_by_artifact.pop(artifact_id, {}),
                "status": str(row["status"]),
            }
        dialects_entry[dialect] = {
            "convert_status": str(conv.get("status", "FAIL")),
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
        routes: dict[str, str] = {}
        for fname, fixture in fixtures.items():
            entry = fixture["dialects"][dialect]
            for aid, row in entry["mappings"].items():
                conversions[f"{fname}/{aid}"] = row["status"]
            for aid in entry["offload_tasks"]:
                routes[f"{fname}/{aid}"] = "OFFLOAD_ETL"
        out[dialect], _ = summarize_coverage(
            {*conversions, *routes}, conversions=conversions, routes=routes
        )
    return out


def _build_corpus_snapshot(corpus: CorpusConversion) -> dict[str, Any]:
    fixtures = {name: _snapshot_fixture(run) for name, run in corpus.fixtures.items()}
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
                if em[mid].get("status") != am[mid].get("status"):
                    summary.append(
                        f"~ {fname} [{dialect}] {mid} status: "
                        f"{em[mid].get('status')} -> {am[mid].get('status')}"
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


def test_corpus_regression_snapshot(
    fixtures_dir: Path, corpus_conversion: CorpusConversion
) -> None:
    assert sorted(corpus_conversion.fixtures) == [p.name for p in corpus_xml_files(fixtures_dir)]
    actual = _build_corpus_snapshot(corpus_conversion)
    serialized = _format_snapshot(actual)

    assert str(corpus_conversion.root) not in serialized
    assert str(fixtures_dir) not in serialized
    assert _RUN_ID_RE.search(serialized) is None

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
            "sample.xml": {
                "ingest": {
                    "status": "OK",
                    "rejected_files": [],
                    "diagnostics": {"F/m1": {"INF-ING-002:WARNING": 1}},
                },
                "dialects": {
                    "oracle": {
                        "convert_status": "FAIL",
                        "offload_tasks": [],
                        "mappings": {
                            "F/m1": {
                                "status": "PARTIAL",
                                "diagnostics": {"INF-GEN-006:ERROR": 2},
                            }
                        },
                        "project_diagnostics": {},
                    }
                },
            }
        },
    }
    actual = {
        "dialects": ["duckdb", "oracle"],
        "fixtures": {
            "sample.xml": {
                "ingest": {
                    "status": "OK",
                    "rejected_files": [],
                    "diagnostics": {"F/m1": {"INF-ING-002:WARNING": 1}},
                },
                "dialects": {
                    "oracle": {
                        "convert_status": "PASS",
                        "offload_tasks": [],
                        "mappings": {
                            "F/m1": {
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
    assert "sample.xml [oracle] F/m1 status: PARTIAL -> CONVERTED" in diff
    assert "sample.xml [oracle] F/m1 diagnostic INF-GEN-006:ERROR: 2 -> None" in diff
