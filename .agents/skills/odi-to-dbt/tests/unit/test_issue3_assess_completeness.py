from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest
import toon_format

from odi2dbt.analyze.complexity import assess_corpus
from odi2dbt.cli import main
from odi2dbt.ingest.normalizer import (
    NormalizedCorpus,
    plan_ir_paths,
    write_corpus_manifest,
    write_ir_json,
)
from odi2dbt.models.diagnostics import DIAGNOSTIC_REGISTRY, ErrorKind, ErrorSeverity
from odi2dbt.models.ir import (
    AttributeIR,
    ComponentIR,
    ConnectionIR,
    CorpusManifest,
    MappingIR,
    PackageIR,
)


def _write_ir_corpus(
    ir_dir: Path,
    *,
    mappings: list[MappingIR],
    reusable_mappings: list[MappingIR] | None = None,
    packages: list[PackageIR] | None = None,
) -> None:
    corpus = NormalizedCorpus(
        mappings=mappings,
        reusable_mappings=list(reusable_mappings or []),
        packages=list(packages or []),
        files_parsed=1,
    )
    planned_maps, planned_rms, planned_pkgs = plan_ir_paths(corpus)
    maps_dir = ir_dir / "mappings"
    rms_dir = ir_dir / "reusable_mappings"
    pkgs_dir = ir_dir / "packages"
    maps_dir.mkdir(parents=True, exist_ok=True)
    rms_dir.mkdir(parents=True, exist_ok=True)
    pkgs_dir.mkdir(parents=True, exist_ok=True)

    map_files: list[str] = []
    for m, fname in planned_maps:
        write_ir_json(maps_dir / fname, m.model_dump_json(indent=2))
        map_files.append(fname)
    rm_files: list[str] = []
    for rm, fname in planned_rms:
        write_ir_json(rms_dir / fname, rm.model_dump_json(indent=2))
        rm_files.append(fname)
    pkg_files: list[str] = []
    for pkg, fname in planned_pkgs:
        write_ir_json(pkgs_dir / fname, pkg.model_dump_json(indent=2))
        pkg_files.append(fname)

    write_corpus_manifest(
        ir_dir / "manifest.json",
        CorpusManifest(
            run_id="test_run",
            files_parsed=1,
            files_rejected=0,
            mappings=map_files,
            reusable_mappings=rm_files,
            packages=pkg_files,
        ),
    )


def _simple_mapping(
    name: str,
    *,
    folder: str = "FINANCE",
    package_name: str | None = None,
    reusable_ref: str | None = None,
    extra_components: list[ComponentIR] | None = None,
) -> MappingIR:
    src = ComponentIR(
        comp_id="1",
        name="SRC_ORDERS",
        comp_type="DATASTORE",
        role="SOURCE",
        attributes=[AttributeIR(attr_id="a1", name="ID", direction="OUTPUT")],
    )
    tgt = ComponentIR(
        comp_id="2",
        name="TGT_ORDERS",
        comp_type="DATASTORE",
        role="TARGET",
        attributes=[AttributeIR(attr_id="a2", name="ID", direction="TARGET", expression="ID")],
    )
    comps: list[ComponentIR] = [src]
    conns: list[ConnectionIR] = []
    prev_name = "SRC_ORDERS"
    if reusable_ref is not None:
        rm_comp = ComponentIR(
            comp_id="3",
            name=f"CALL_{reusable_ref}",
            comp_type="REUSABLEMAPPING",
            role="TRANSFORM",
            reusable_mapping_name=reusable_ref,
        )
        comps.append(rm_comp)
        conns.append(
            ConnectionIR(from_comp=prev_name, from_cp="OUT", to_comp=rm_comp.name, to_cp="IN")
        )
        prev_name = rm_comp.name
    for idx, comp in enumerate(extra_components or [], start=10):
        comps.append(comp)
        conns.append(
            ConnectionIR(
                from_comp=prev_name,
                from_cp="OUT",
                to_comp=comp.name,
                to_cp=f"IN_{idx}",
            )
        )
        prev_name = comp.name
    comps.append(tgt)
    conns.append(ConnectionIR(from_comp=prev_name, from_cp="OUT", to_comp="TGT_ORDERS", to_cp="IN"))
    return MappingIR(
        source_file=f"{name}.xml",
        source_sha256="0" * 64,
        folder_name=folder,
        package_name=package_name,
        mapping_name=name,
        components=comps,
        connections=conns,
    )


def _reusable_mapping(
    name: str,
    *,
    folder: str = "FINANCE",
    nested_ref: str | None = None,
) -> MappingIR:
    in_sig = ComponentIR(
        comp_id="1",
        name="IN_SIG",
        comp_type="INPUTSIGNATURE",
        role="SIGNATURE",
        attributes=[AttributeIR(attr_id="a1", name="ID", direction="OUTPUT")],
    )
    out_sig = ComponentIR(
        comp_id="2",
        name="OUT_SIG",
        comp_type="OUTPUTSIGNATURE",
        role="SIGNATURE",
        attributes=[AttributeIR(attr_id="a2", name="ID", direction="OUTPUT", expression="ID")],
    )
    comps: list[ComponentIR] = [in_sig]
    conns: list[ConnectionIR] = []
    prev = "IN_SIG"
    if nested_ref is not None:
        nested = ComponentIR(
            comp_id="3",
            name=f"NEST_{nested_ref}",
            comp_type="REUSABLEMAPPING",
            role="TRANSFORM",
            reusable_mapping_name=nested_ref,
        )
        comps.append(nested)
        conns.append(ConnectionIR(from_comp=prev, from_cp="OUT", to_comp=nested.name, to_cp="IN"))
        prev = nested.name
    else:
        expr = ComponentIR(
            comp_id="4",
            name="EXP_CLEAN",
            comp_type="EXPRESSION",
            role="TRANSFORM",
            attributes=[AttributeIR(attr_id="a4", name="ID", direction="OUTPUT", expression="ID")],
        )
        comps.append(expr)
        conns.append(ConnectionIR(from_comp=prev, from_cp="OUT", to_comp=expr.name, to_cp="IN"))
        prev = expr.name
    comps.append(out_sig)
    conns.append(ConnectionIR(from_comp=prev, from_cp="OUT", to_comp="OUT_SIG", to_cp="IN"))
    return MappingIR(
        source_file=f"{name}.xml",
        source_sha256="1" * 64,
        folder_name=folder,
        mapping_name=name,
        is_reusable=True,
        components=comps,
        connections=conns,
    )


def _package(name: str, mapping_name: str, *, folder: str = "FINANCE") -> PackageIR:
    return PackageIR(
        source_file=f"{name}.xml",
        source_sha256="2" * 64,
        folder_name=folder,
        package_name=name,
        mapping_name=mapping_name,
        mapping_folder_name=folder,
    )


def test_diagnostic_registry_registers_issue3_codes() -> None:
    assert DIAGNOSTIC_REGISTRY["ODI-ASM-010"][:2] == (ErrorKind.ANALYSIS, ErrorSeverity.WARNING)
    assert DIAGNOSTIC_REGISTRY["ODI-ASM-011"][:2] == (ErrorKind.ANALYSIS, ErrorSeverity.WARNING)
    assert DIAGNOSTIC_REGISTRY["ODI-ASM-012"][:2] == (ErrorKind.ANALYSIS, ErrorSeverity.ERROR)


def test_complete_packaged_export_with_transitive_reusable_toon_json_md(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    rm_inner = _reusable_mapping("RM_INNER")
    rm_outer = _reusable_mapping("RM_OUTER", nested_ref="RM_INNER")
    m_main = _simple_mapping("MAP_MAIN", package_name="PKG_MAIN", reusable_ref="RM_OUTER")
    pkg_main = _package("PKG_MAIN", "MAP_MAIN")

    ir_dir = tmp_path / "ir"
    state_db = tmp_path / "state.db"
    _write_ir_corpus(
        ir_dir,
        mappings=[m_main],
        reusable_mappings=[rm_outer, rm_inner],
        packages=[pkg_main],
    )

    for fmt in ("toon", "json", "md"):
        rc = main(
            [
                "assess",
                "--ir-dir",
                str(ir_dir),
                "--state-db",
                str(state_db),
                "--format",
                fmt,
            ]
        )
        assert rc == 0
        out = capsys.readouterr().out
        if fmt == "toon":
            parsed = toon_format.decode(out)
        elif fmt == "json":
            parsed = json.loads(out)
        else:
            assert "### corpus_summary" in out
            assert "`COMPLETE`" in out
            assert "### component_types" in out
            assert "**DATASTORE**: `2`" in out
            assert "**REUSABLEMAPPING**: `2`" in out
            continue

        assert parsed["errors_count"] == 0
        assert parsed["diagnostics_count"] == 0
        assert parsed["corpus_summary"] == {
            "completeness_status": "COMPLETE",
            "mappings_count": 1,
            "packaged_mappings_count": 1,
            "standalone_orphan_mappings_count": 0,
            "reusable_mappings_count": 2,
            "unused_reusable_mappings_count": 0,
            "packages_count": 1,
            "missing_package_mappings_count": 0,
            "missing_reusable_references_count": 0,
            "missing_references_count": 0,
            "orphan_mappings_count": 0,
        }
        assert parsed["component_types"] == {
            "DATASTORE": 2,
            "INPUTSIGNATURE": 2,
            "OUTPUTSIGNATURE": 2,
            "REUSABLEMAPPING": 2,
            "EXPRESSION": 1,
        }
        assert "missing_references" not in parsed
        assert "standalone_orphan_mappings" not in parsed
        assert "unused_reusable_mappings" not in parsed


def test_unreferenced_reusable_and_unpackaged_standalone_orphans_cli(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    rm_used = _reusable_mapping("RM_USED")
    rm_unused = _reusable_mapping("RM_UNUSED")
    rm_dead_b = _reusable_mapping("RM_DEAD_B")
    rm_dead_a = _reusable_mapping("RM_DEAD_A", nested_ref="RM_DEAD_B")

    m_pkg = _simple_mapping("MAP_PACKAGED", package_name="PKG_FIN", reusable_ref="RM_USED")
    m_standalone = _simple_mapping(
        "MAP_STANDALONE",
        package_name=None,
        extra_components=[
            ComponentIR(
                comp_id="20",
                name="FLT_ACTIVE",
                comp_type="FILTER",
                role="TRANSFORM",
                properties={"FILTER_CONDITION": "ID > 0"},
            )
        ],
    )
    pkg_fin = _package("PKG_FIN", "MAP_PACKAGED")

    ir_dir = tmp_path / "ir"
    state_db = tmp_path / "state.db"
    _write_ir_corpus(
        ir_dir,
        mappings=[m_pkg, m_standalone],
        reusable_mappings=[rm_used, rm_unused, rm_dead_a, rm_dead_b],
        packages=[pkg_fin],
    )

    rc = main(
        [
            "assess",
            "--ir-dir",
            str(ir_dir),
            "--state-db",
            str(state_db),
            "--format",
            "json",
            "--fields",
            "mapping,tier,route",
        ]
    )
    assert rc == 0
    parsed = json.loads(capsys.readouterr().out)

    assert parsed["errors_count"] == 0
    assert parsed["corpus_summary"]["completeness_status"] == "HAS_ORPHANS"
    assert parsed["corpus_summary"]["packaged_mappings_count"] == 1
    assert parsed["corpus_summary"]["standalone_orphan_mappings_count"] == 1
    assert parsed["corpus_summary"]["reusable_mappings_count"] == 4
    assert parsed["corpus_summary"]["unused_reusable_mappings_count"] == 3
    assert parsed["corpus_summary"]["orphan_mappings_count"] == 4
    assert parsed["corpus_summary"]["missing_references_count"] == 0
    assert parsed["standalone_orphan_mappings"] == [{"artifact": "FINANCE/MAP_STANDALONE"}]
    assert {r["artifact"] for r in parsed["unused_reusable_mappings"]} == {
        "FINANCE/RM_UNUSED",
        "FINANCE/RM_DEAD_A",
        "FINANCE/RM_DEAD_B",
    }
    assert parsed["component_types"]["FILTER"] == 1

    assert all(set(row.keys()) == {"mapping", "tier", "route"} for row in parsed["assessments"])
    by_code: dict[str, set[str]] = {}
    for d in parsed["diagnostics"]:
        by_code.setdefault(d["code"], set()).add(d["artifact"])
        assert d["severity"] == "WARNING"
    assert by_code == {
        "ODI-ASM-011": {"FINANCE/MAP_STANDALONE"},
        "ODI-ASM-010": {"FINANCE/RM_UNUSED", "FINANCE/RM_DEAD_A", "FINANCE/RM_DEAD_B"},
    }

    with sqlite3.connect(state_db) as conn:
        stored_codes = {
            row[0] for row in conn.execute("SELECT code FROM diagnostics").fetchall()
        }
    assert {"ODI-ASM-010", "ODI-ASM-011"}.issubset(stored_codes)


def test_incomplete_export_missing_reusable_and_missing_package_mapping(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    m_caller = _simple_mapping("MAP_CALLER", package_name="PKG_CALLER", reusable_ref="RM_MISSING")
    pkg_caller = _package("PKG_CALLER", "MAP_CALLER")
    pkg_broken = _package("PKG_BROKEN", "MAP_ABSENT")

    ir_dir = tmp_path / "ir"
    state_db = tmp_path / "state.db"
    _write_ir_corpus(
        ir_dir,
        mappings=[m_caller],
        reusable_mappings=[],
        packages=[pkg_caller, pkg_broken],
    )

    for fmt in ("toon", "json", "md"):
        rc = main(
            [
                "assess",
                "--ir-dir",
                str(ir_dir),
                "--state-db",
                str(state_db),
                "--format",
                fmt,
            ]
        )
        assert rc == 0
        out = capsys.readouterr().out
        if fmt == "toon":
            parsed = toon_format.decode(out)
        elif fmt == "json":
            parsed = json.loads(out)
        else:
            assert "`INCOMPLETE`" in out
            assert "ODI-ASM-012" in out
            assert "ODI-ANA-005" in out
            assert "### missing_references" in out
            continue

        assert parsed["corpus_summary"]["completeness_status"] == "INCOMPLETE"
        assert parsed["corpus_summary"]["missing_package_mappings_count"] == 1
        assert parsed["corpus_summary"]["missing_reusable_references_count"] == 1
        assert parsed["corpus_summary"]["missing_references_count"] == 2
        assert parsed["errors_count"] == 2

        reasons = {r["reason"]: r for r in parsed["missing_references"]}
        assert reasons["MISSING_PACKAGE_MAPPING"]["artifact"] == "FINANCE/PKG_BROKEN"
        assert reasons["MISSING_PACKAGE_MAPPING"]["target"] == "FINANCE/MAP_ABSENT"
        assert reasons["MISSING_REUSABLE_MAPPING"]["artifact"] == "FINANCE/MAP_CALLER"
        assert reasons["MISSING_REUSABLE_MAPPING"]["target"] == "RM_MISSING"

        diag_codes = {d["code"] for d in parsed["diagnostics"]}
        assert {"ODI-ANA-005", "ODI-ASM-012"}.issubset(diag_codes)


def test_real_odi_fixture_corpus_reports_orphans_and_component_histogram(
    odi_fixtures_dir: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ir_dir = tmp_path / "ir"
    state_db = tmp_path / "state.db"

    rc_ing = main(
        [
            "ingest",
            "--input",
            *[  # odi_pkg_single_mapping.xml holds another version of a mapping in the multi export
                str(p)
                for p in sorted(odi_fixtures_dir.glob("*.xml"))
                if p.name != "odi_pkg_single_mapping.xml"
            ],
            "--out-ir",
            str(ir_dir),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    assert rc_ing == 2
    capsys.readouterr()

    for fmt in ("toon", "json", "md"):
        rc_ass = main(
            [
                "assess",
                "--ir-dir",
                str(ir_dir),
                "--state-db",
                str(state_db),
                "--format",
                fmt,
            ]
        )
        assert rc_ass == 0
        out = capsys.readouterr().out
        if fmt == "toon":
            parsed = toon_format.decode(out)
        elif fmt == "json":
            parsed = json.loads(out)
        else:
            assert "### corpus_summary" in out
            assert "### component_types" in out
            assert "ODI-ASM-010" in out
            assert "ODI-ASM-011" in out
            continue

        cs = parsed["corpus_summary"]
        assert cs["completeness_status"] == "HAS_ORPHANS"
        assert cs["mappings_count"] == 15
        assert cs["packaged_mappings_count"] == 9
        assert cs["standalone_orphan_mappings_count"] == 6
        assert cs["reusable_mappings_count"] == 1
        assert cs["unused_reusable_mappings_count"] == 1
        assert cs["orphan_mappings_count"] == 7
        assert cs["missing_references_count"] == 0
        assert parsed["component_types"] == {
            "DATASTORE": 29,
            "JOIN": 8,
            "FILE": 6,
            "EXPRESSION": 5,
            "AGGREGATE": 3,
            "DATASET": 3,
            "DIMENSION": 2,
            "CUBE": 1,
            "FILTER": 1,
            "INPUTSIGNATURE": 1,
            "OUTPUTSIGNATURE": 1,
        }
        diag_codes = {d["code"] for d in parsed["diagnostics"]}
        assert {"ODI-ASM-010", "ODI-ASM-011", "ODI-ASM-013"}.issubset(diag_codes)


def test_empty_corpus_assess_renders_cleanly_in_all_formats(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    records, diags, summary = assess_corpus([], reusable_mappings=[], packages=[])
    assert records == []
    assert diags == []
    assert summary.completeness_status == "COMPLETE"
    assert summary.component_type_counts == {}

    ir_dir = tmp_path / "ir_empty"
    state_db = tmp_path / "state.db"
    _write_ir_corpus(ir_dir, mappings=[], reusable_mappings=[], packages=[])

    for fmt in ("toon", "json", "md"):
        assert (
            main(
                [
                    "assess",
                    "--ir-dir",
                    str(ir_dir),
                    "--state-db",
                    str(state_db),
                    "--format",
                    fmt,
                ]
            )
            == 0
        )
        out = capsys.readouterr().out
        if fmt == "md":
            assert "_None._" in out
            assert "`COMPLETE`" in out
        elif fmt == "json":
            assert json.loads(out)["corpus_summary"]["completeness_status"] == "COMPLETE"
        else:
            assert toon_format.decode(out)["corpus_summary"]["completeness_status"] == "COMPLETE"
