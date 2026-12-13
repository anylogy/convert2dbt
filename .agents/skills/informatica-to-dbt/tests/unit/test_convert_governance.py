from __future__ import annotations

from pathlib import Path

from inf2dbt.cli import _dedupe_emitted_files, _resolve_proposal_mappings
from inf2dbt.convert.dbt_emitter import (
    attach_provenance_header,
    is_generator_owned,
    write_emitted_files,
)
from inf2dbt.convert.deterministic import collect_var_values, var_conflict_diagnostics
from inf2dbt.models.diagnostics import EmittedFile
from inf2dbt.models.ir import MappingIR, MappingVariableIR


def _m(folder: str, name: str, session: str | None = None, **kw: object) -> MappingIR:
    return MappingIR(
        source_file="x.xml",
        source_sha256="0" * 64,
        folder_name=folder,
        mapping_name=name,
        session_name=session,
        **kw,
    )


def _index(maps: list[MappingIR]) -> dict[tuple[str, str], list[MappingIR]]:
    out: dict[tuple[str, str], list[MappingIR]] = {}
    for m in maps:
        out.setdefault((m.folder_name, m.mapping_name), []).append(m)
    return out


def test_mapping_resolution_never_guesses() -> None:
    maps = [_m("A", "m1"), _m("SHARED", "m2"), _m("B", "m3"), _m("C", "m3")]
    idx = _index(maps)

    found, diags = _resolve_proposal_mappings("A", "m1", idx, maps, session_variants={})
    assert found == [maps[0]] and diags == []

    found, diags = _resolve_proposal_mappings("A", "m2", idx, maps, session_variants={})
    assert found == [maps[1]]
    assert [(d.code, d.severity.value) for d in diags] == [("INF-GEN-022", "WARNING")]

    for name in ("m3", "nope"):
        found, diags = _resolve_proposal_mappings("A", name, idx, maps, session_variants={})
        assert found == []
        assert [(d.code, d.severity.value) for d in diags] == [("INF-GEN-022", "ERROR")]


def test_conflicting_session_variants_need_an_explicit_choice() -> None:
    maps = [_m("F", "m", "s_daily"), _m("F", "m", "s_monthly")]
    idx = _index(maps)
    found, diags = _resolve_proposal_mappings("F", "m", idx, maps, session_variants={})
    assert found == [] and [d.code for d in diags] == ["INF-GEN-023"]
    assert "s_daily" in diags[0].message and "session_variants" in diags[0].message

    found, diags = _resolve_proposal_mappings(
        "F", "m", idx, maps, session_variants={"F/m": "s_monthly"}
    )
    assert found == [maps[1]] and diags == []

    found, diags = _resolve_proposal_mappings(
        "F", "m", idx, maps, session_variants={"F/m": "s_typo"}
    )
    assert found == [] and [d.code for d in diags] == ["INF-GEN-023"]


def _sql(path: str, wf: str, body: str) -> EmittedFile:
    rel = Path(path)
    return EmittedFile(
        relative_path=rel,
        content=attach_provenance_header(rel, body, folder=wf.upper(), workflow=wf),
        file_kind="sql_model",
    )


def test_path_clash_merges_shared_models_and_rejects_real_conflicts() -> None:
    body = "{{ config(materialized='view', tags=[\"%s\"]) }}\nselect a from t\n"
    a = _sql("models/staging/s/stg.sql", "wf_a", body % "wf_a")
    b = _sql("models/staging/s/stg.sql", "wf_b", body % "wf_b")
    kept, diags = _dedupe_emitted_files([a, b])
    assert diags == []
    merged = kept[Path("models/staging/s/stg.sql")].content
    assert 'tags=["wf_a", "wf_b"]' in merged
    assert "folder=shared | workflow=wf_a,wf_b" in merged
    assert is_generator_owned(merged)

    c = _sql("models/staging/s/stg.sql", "wf_c", body.replace("select a", "select b") % "wf_c")
    kept, diags = _dedupe_emitted_files([a, c])
    assert [d.code for d in diags] == ["INF-GEN-021"]
    assert kept[Path("models/staging/s/stg.sql")] == a


def test_conflicting_var_values_get_no_project_default() -> None:
    m1 = _m("A", "m1", resolved_params={"$$REGION": "EU"})
    m2 = _m(
        "B",
        "m2",
        variables=[MappingVariableIR(name="$$REGION", datatype="string", is_param=True,
                                     default_value="US")],
    )
    m3 = _m("C", "m3", resolved_params={"$$REGION": "EU", "$$ONLY": "1"})
    assert set(collect_var_values([m1, m2, m3])["region"]) == {"EU", "US"}
    diags = var_conflict_diagnostics([m1, m2, m3])
    assert [d.code for d in diags] == ["INF-GEN-020"]
    assert "region" in diags[0].message
    assert var_conflict_diagnostics([m1, m3]) == []


def test_edit_above_hash_marker_is_detected(tmp_path: Path) -> None:
    f = _sql("models/x.sql", "wf_a", "select 1 as a\n")
    assert write_emitted_files(tmp_path, [f]).written
    target = tmp_path / "models/x.sql"
    edited = target.read_text().replace("folder=WF_A", "folder=HAND_EDITED")
    target.write_text(edited)
    newer = _sql("models/x.sql", "wf_a", "select 2 as a\n")
    summary = write_emitted_files(tmp_path, [newer])
    assert summary.skipped_human_edits and target.read_text() == edited


def test_legacy_body_only_hash_is_still_recognized(tmp_path: Path) -> None:
    from inf2dbt.convert.dbt_emitter import compute_content_hash

    body = "select 1 as a\n"
    legacy = f"-- Source: folder=F | workflow=w\n-- Engine: deterministic\n" \
             f"-- inf2dbt-hash: {compute_content_hash(body)}\n{body}"
    assert is_generator_owned(legacy)
    assert not is_generator_owned(legacy.replace("select 1", "select 9"))
