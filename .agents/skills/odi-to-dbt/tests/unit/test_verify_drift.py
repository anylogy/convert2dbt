from __future__ import annotations

import json
import os
from pathlib import Path

import pytest
import toon_format
import yaml
from signing_helpers import cli_approve

from odi2dbt.cli import main
from odi2dbt.convert.dbt_emitter import parse_provenance_header, stamp_content_hash
from odi2dbt.ingest.normalizer import write_corpus_manifest, write_ir_json
from odi2dbt.models.ir import CorpusManifest, MappingIR


def _snapshot_tree(root: Path) -> dict[str, tuple[bytes, int]]:
    snap: dict[str, tuple[bytes, int]] = {}
    if not root.exists():
        return snap
    for path in sorted(root.rglob("*")):
        rel = path.relative_to(root).as_posix()
        if path.is_file():
            snap[rel] = (path.read_bytes(), path.stat().st_mtime_ns)
        elif path.is_dir():
            snap[rel + "/"] = (b"", 0)
    return snap


def _build_converted_project(
    odi_fixtures_dir: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    *,
    external_dags: bool = True,
) -> dict[str, Path]:
    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt_proj"
    dags_dir = tmp_path / "airflow_dags"
    state_db = tmp_path / "state.db"

    xml = odi_fixtures_dir / "odi_pkg_single_mapping.xml"
    assert (
        main(
            [
                "ingest",
                "--input",
                str(xml),
                "--out-ir",
                str(ir_dir),
                "--state-db",
                str(state_db),
            ]
        )
        == 0
    )
    capsys.readouterr()

    assert (
        main(
            [
                "propose",
                "--ir-dir",
                str(ir_dir),
                "--target-dialect",
                "duckdb",
                "--out-proposal",
                str(prop_dir),
                "--state-db",
                str(state_db),
            ]
        )
        == 0
    )
    capsys.readouterr()

    prop_yml = next(prop_dir.glob("*.yml"))
    raw = yaml.safe_load(prop_yml.read_text(encoding="utf-8"))
    for model in raw["models"]:
        model["review_blockers"] = []
        if model.get("materialization") == "unresolved":
            model["materialization"] = "table"
    prop_yml.write_text(yaml.safe_dump(raw, sort_keys=False), encoding="utf-8")

    assert (
        cli_approve(
            main,
            [
                "approve",
                "--ir-dir",
                str(ir_dir),
                "--proposal",
                str(prop_dir),
                "--state-db",
                str(state_db),
            ],
            principal="alice.reviewer",
        )
        == 0
    )
    capsys.readouterr()

    convert_argv = [
        "convert",
        "--proposal",
        str(prop_dir),
        "--ir-dir",
        str(ir_dir),
        "--target-dialect",
        "duckdb",
        "--dbt-dir",
        str(dbt_dir),
        "--state-db",
        str(state_db),
    ]
    if external_dags:
        convert_argv.extend(["--airflow-dags-dir", str(dags_dir)])
    assert main(convert_argv) == 0
    capsys.readouterr()

    return {
        "ir_dir": ir_dir,
        "prop_dir": prop_dir,
        "dbt_dir": dbt_dir,
        "dags_dir": dags_dir,
        "state_db": state_db,
    }


def _rewrite_ir_source_sha(ir_dir: Path, new_sha: str) -> None:
    for subdir in ("mappings", "reusable_mappings", "packages"):
        folder = ir_dir / subdir
        if not folder.is_dir():
            continue
        for path in sorted(folder.glob("*.json")):
            data = json.loads(path.read_text(encoding="utf-8"))
            if "source_sha256" in data:
                data["source_sha256"] = new_sha
                path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")


def test_verify_drift_clean_project_all_formats_and_readonly(
    odi_fixtures_dir: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = _build_converted_project(
        odi_fixtures_dir, tmp_path, capsys, external_dags=True
    )
    work_cwd = tmp_path / "clean_cwd"
    work_cwd.mkdir()
    monkeypatch.chdir(work_cwd)

    before_dbt = _snapshot_tree(paths["dbt_dir"])
    before_dags = _snapshot_tree(paths["dags_dir"])
    before_ir = _snapshot_tree(paths["ir_dir"])

    base_cmd = [
        "verify-drift",
        "--dbt-dir",
        str(paths["dbt_dir"]),
        "--airflow-dags-dir",
        str(paths["dags_dir"]),
        "--ir-dir",
        str(paths["ir_dir"]),
    ]

    rc_json = main([*base_cmd, "--format", "json"])
    assert rc_json == 0
    out_json = json.loads(capsys.readouterr().out)
    assert out_json["status"] == "CLEAN"
    assert out_json["tracked_files"] > 0
    assert out_json["clean"] == out_json["tracked_files"]
    assert out_json["edited"] == 0
    assert out_json["stale"] == 0
    assert out_json["stale_edited"] == 0
    assert out_json["no_header"] == 0

    suffixes = {Path(row["path"]).suffix for row in out_json["files"]}
    assert {".sql", ".yml", ".py"}.issubset(suffixes)
    roots = {row["root"] for row in out_json["files"]}
    assert roots == {"dbt_dir", "airflow_dags_dir"}

    rc_toon = main([*base_cmd, "--format", "toon", "--fields", "path,status"])
    assert rc_toon == 0
    out_toon = toon_format.decode(capsys.readouterr().out)
    assert out_toon["status"] == "CLEAN"
    assert all(set(row.keys()) == {"path", "status"} for row in out_toon["files"])
    assert all(row["status"] == "clean" for row in out_toon["files"])

    rc_md = main([*base_cmd, "--format", "md"])
    assert rc_md == 0
    out_md = capsys.readouterr().out
    assert "**status**: `CLEAN`" in out_md
    assert "### files" in out_md

    assert _snapshot_tree(paths["dbt_dir"]) == before_dbt
    assert _snapshot_tree(paths["dags_dir"]) == before_dags
    assert _snapshot_tree(paths["ir_dir"]) == before_ir
    assert list(work_cwd.iterdir()) == []


def test_verify_drift_classifies_all_five_states_and_exits_nonzero(
    odi_fixtures_dir: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths = _build_converted_project(
        odi_fixtures_dir, tmp_path, capsys, external_dags=True
    )
    dbt_dir = paths["dbt_dir"]
    dags_dir = paths["dags_dir"]
    ir_dir = paths["ir_dir"]

    # Add a hand-written SQL model with no Content-SHA256 header.
    custom_sql = dbt_dir / "models" / "custom_handwritten.sql"
    custom_sql.write_text("select 1 as id\n", encoding="utf-8")

    # With all tracked files clean + one no-header file, exit code must be 0.
    rc_with_custom = main(
        [
            "verify-drift",
            "--dbt-dir",
            str(dbt_dir),
            "--airflow-dags-dir",
            str(dags_dir),
            "--ir-dir",
            str(ir_dir),
            "--format",
            "json",
        ]
    )
    assert rc_with_custom == 0
    custom_out = json.loads(capsys.readouterr().out)
    by_path = {(r["root"], r["path"]): r for r in custom_out["files"]}
    assert by_path[("dbt_dir", "models/custom_handwritten.sql")]["status"] == "no-header"
    assert custom_out["no_header"] == 1
    assert custom_out["status"] == "CLEAN"

    # Edit dbt_project.yml (no Source SHA256 -> edited only) and a mart SQL (will become
    # stale+edited once IR changes). Keep the mapping DAG unmodified (will become stale).
    project_yml = dbt_dir / "dbt_project.yml"
    project_yml.write_text(
        project_yml.read_text(encoding="utf-8") + "\n# manual edit\n",
        encoding="utf-8",
    )
    mart_models = sorted((dbt_dir / "models" / "marts").rglob("*.sql"))
    assert len(mart_models) >= 1
    edited_mart = mart_models[0]
    edited_mart.write_text(
        edited_mart.read_text(encoding="utf-8") + "\n-- hand tweak\n",
        encoding="utf-8",
    )

    mapping_dags = [
        p for p in sorted(dags_dir.glob("*.py")) if p.name != "shared_staging_dag.py"
    ]
    assert len(mapping_dags) == 1
    mapping_dag = mapping_dags[0]

    # Without --ir-dir: edited files fail with exit 1; unmodified mapping DAG is clean.
    rc_no_ir = main(
        [
            "verify-drift",
            "--dbt-dir",
            str(dbt_dir),
            "--airflow-dags-dir",
            str(dags_dir),
            "--format",
            "json",
        ]
    )
    assert rc_no_ir == 1
    out_no_ir = json.loads(capsys.readouterr().out)
    assert out_no_ir["status"] == "DRIFT"
    no_ir_map = {(r["root"], r["path"]): r for r in out_no_ir["files"]}
    assert no_ir_map[("dbt_dir", "dbt_project.yml")]["status"] == "edited"
    assert (
        no_ir_map[("dbt_dir", edited_mart.relative_to(dbt_dir).as_posix())]["status"]
        == "edited"
    )
    assert no_ir_map[("airflow_dags_dir", mapping_dag.name)]["status"] == "clean"
    assert out_no_ir["stale"] == 0
    assert out_no_ir["stale_edited"] == 0

    # Update IR source_sha256 to simulate a newer ODI SmartExport XML.
    new_sha = "c" * 64
    _rewrite_ir_source_sha(ir_dir, new_sha)

    rc_drift = main(
        [
            "verify-drift",
            "--dbt-dir",
            str(dbt_dir),
            "--airflow-dags-dir",
            str(dags_dir),
            "--ir-dir",
            str(ir_dir),
            "--format",
            "json",
        ]
    )
    assert rc_drift == 1
    out_drift = json.loads(capsys.readouterr().out)
    assert out_drift["status"] == "DRIFT"
    drift_map = {(r["root"], r["path"]): r for r in out_drift["files"]}

    # Shared files without Source SHA256 remain clean/edited based on content hash.
    assert drift_map[("dbt_dir", "packages.yml")]["status"] == "clean"
    assert drift_map[("airflow_dags_dir", "shared_staging_dag.py")]["status"] == "clean"
    assert drift_map[("dbt_dir", "dbt_project.yml")]["status"] == "edited"
    # Staging views (Source: datastore=...) have no SHA256 -> remain clean.
    stg_models = sorted((dbt_dir / "models" / "staging").rglob("*.sql"))
    assert stg_models
    for stg in stg_models:
        assert drift_map[("dbt_dir", stg.relative_to(dbt_dir).as_posix())]["status"] == "clean"
    # Mart model was edited AND its IR changed -> stale+edited.
    assert (
        drift_map[("dbt_dir", edited_mart.relative_to(dbt_dir).as_posix())]["status"]
        == "stale+edited"
    )
    # Mapping DAG was unmodified AND its IR changed -> stale.
    assert drift_map[("airflow_dags_dir", mapping_dag.name)]["status"] == "stale"
    assert drift_map[("airflow_dags_dir", mapping_dag.name)]["ir_source_sha256"] == new_sha
    assert drift_map[("dbt_dir", "models/custom_handwritten.sql")]["status"] == "no-header"

    assert out_drift["clean"] >= 2
    assert out_drift["edited"] >= 1
    assert out_drift["stale"] >= 1
    assert out_drift["stale_edited"] == 1
    assert out_drift["no_header"] == 1


def test_verify_drift_odi_reusable_offload_corrupt_dedup_and_skip_dirs(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    dbt_dir = tmp_path / "dbt"
    dags_nested = dbt_dir / "airflow" / "dags"
    ir_dir = tmp_path / "ir"
    (dbt_dir / "models" / "marts").mkdir(parents=True)
    (dbt_dir / "models" / "intermediate").mkdir(parents=True)
    (dbt_dir / "offload").mkdir(parents=True)
    dags_nested.mkdir(parents=True)
    (dbt_dir / "target").mkdir()
    (dbt_dir / "vendor").mkdir()

    sha_map = "a" * 64
    sha_rm_old = "1" * 64
    sha_rm_new = "2" * 64

    mapping = MappingIR(
        source_file="fin.xml",
        source_sha256=sha_map,
        folder_name="FIN",
        mapping_name="MAP_ORDERS",
    )
    reusable = MappingIR(
        source_file="rm.xml",
        source_sha256=sha_rm_new,
        folder_name="FIN",
        mapping_name="RM_CLEAN",
        is_reusable=True,
    )
    (ir_dir / "mappings").mkdir(parents=True)
    (ir_dir / "reusable_mappings").mkdir(parents=True)
    (ir_dir / "packages").mkdir(parents=True)
    write_ir_json(ir_dir / "mappings" / "map_orders.json", mapping.model_dump_json(indent=2))
    write_ir_json(
        ir_dir / "reusable_mappings" / "rm_clean.json",
        reusable.model_dump_json(indent=2),
    )
    write_corpus_manifest(
        ir_dir / "manifest.json",
        CorpusManifest(
            run_id="run_test",
            files_parsed=2,
            files_rejected=0,
            mappings=["map_orders.json"],
            reusable_mappings=["rm_clean.json"],
            packages=[],
        ),
    )

    # 1. Clean mart model matching IR.
    mart_sql = stamp_content_hash(
        "-- Generated by odi2dbt | DO NOT EDIT WITHOUT UPDATING PROVENANCE HEADER\n"
        f"-- Source: folder=FIN | package=- | mapping=MAP_ORDERS | SHA256: {sha_map}\n"
        "-- Content-SHA256: __CONTENT_HASH_PLACEHOLDER__\n"
        "select 1 as id\n"
    )
    (dbt_dir / "models/marts/fct_orders.sql").write_text(mart_sql, encoding="utf-8")

    # 2. Stale reusable mapping SQL (reusable_mapping=RM_CLEAN header has sha_rm_old vs sha_rm_new).
    rm_sql = stamp_content_hash(
        "-- Generated by odi2dbt | DO NOT EDIT WITHOUT UPDATING PROVENANCE HEADER\n"
        f"-- Source: folder=FIN | reusable_mapping=RM_CLEAN | SHA256: {sha_rm_old}\n"
        "-- Content-SHA256: __CONTENT_HASH_PLACEHOLDER__\n"
        "select 2 as id\n"
    )
    (dbt_dir / "models/intermediate/int_rm_clean.sql").write_text(rm_sql, encoding="utf-8")

    # 3. Clean offload manifest (no package= field in Source line).
    offload_yml = stamp_content_hash(
        "# Generated by odi2dbt | E-vs-T Decoupled Offload Manifest\n"
        f"# Source: folder=FIN | mapping=MAP_ORDERS | SHA256: {sha_map}\n"
        "# Content-SHA256: __CONTENT_HASH_PLACEHOLDER__\n"
        "offload_version: '1.0'\n"
    )
    (dbt_dir / "offload/offload_orders.yml").write_text(offload_yml, encoding="utf-8")

    # 4. Corrupted Content-SHA256 line must fail closed as edited.
    corrupt_sql = (
        "-- Generated by odi2dbt | DO NOT EDIT WITHOUT UPDATING PROVENANCE HEADER\n"
        f"-- Source: folder=FIN | package=- | mapping=MAP_ORDERS | SHA256: {sha_map}\n"
        "-- Content-SHA256: NOT_VALID_HEX\n"
        "select 3 as id\n"
    )
    (dbt_dir / "models/marts/fct_corrupt.sql").write_text(corrupt_sql, encoding="utf-8")

    # 5. Mapping missing from IR fails closed as stale.
    removed_sql = stamp_content_hash(
        "-- Generated by odi2dbt | DO NOT EDIT WITHOUT UPDATING PROVENANCE HEADER\n"
        f"-- Source: folder=FIN | package=- | mapping=MAP_DELETED | SHA256: {sha_map}\n"
        "-- Content-SHA256: __CONTENT_HASH_PLACEHOLDER__\n"
        "select 4 as id\n"
    )
    (dbt_dir / "models/marts/fct_removed.sql").write_text(removed_sql, encoding="utf-8")

    # 6. Removing Content-SHA256 transfers ownership to human (no-header).
    human_owned = "\n".join(
        ln for ln in mart_sql.splitlines() if not ln.startswith("-- Content-SHA256:")
    )
    (dbt_dir / "models/marts/fct_human_owned.sql").write_text(
        human_owned + "\n", encoding="utf-8"
    )

    # 7. Clean DAG inside nested dbt_dir/airflow/dags (must not duplicate when passed as
    # --airflow-dags-dir).
    dag_py = stamp_content_hash(
        "# Generated by odi2dbt | DO NOT EDIT WITHOUT UPDATING PROVENANCE HEADER\n"
        f"# Source: folder=FIN | package=- | mapping=MAP_ORDERS | SHA256: {sha_map}\n"
        "# Content-SHA256: __CONTENT_HASH_PLACEHOLDER__\n"
        "DAG_ID = 'odi_map_orders'\n"
    )
    (dags_nested / "dag_map_orders.py").write_text(dag_py, encoding="utf-8")

    # 8. Excluded dirs and symlinks must be skipped.
    (dbt_dir / "target" / "compiled.sql").write_text("select 99\n", encoding="utf-8")
    (dbt_dir / "vendor" / "vendored.sql").write_text("select 98\n", encoding="utf-8")
    os.symlink(dbt_dir / "models/marts/fct_orders.sql", dbt_dir / "models/marts/link.sql")

    rc = main(
        [
            "verify-drift",
            "--dbt-dir",
            str(dbt_dir),
            "--airflow-dags-dir",
            str(dags_nested),
            "--ir-dir",
            str(ir_dir),
            "--format",
            "json",
        ]
    )
    assert rc == 1
    out = json.loads(capsys.readouterr().out)
    rows = {r["path"]: r for r in out["files"]}

    assert set(rows.keys()) == {
        "airflow/dags/dag_map_orders.py",
        "models/intermediate/int_rm_clean.sql",
        "models/marts/fct_corrupt.sql",
        "models/marts/fct_human_owned.sql",
        "models/marts/fct_orders.sql",
        "models/marts/fct_removed.sql",
        "offload/offload_orders.yml",
    }
    assert rows["models/marts/fct_orders.sql"]["status"] == "clean"
    assert rows["offload/offload_orders.yml"]["status"] == "clean"
    assert rows["airflow/dags/dag_map_orders.py"]["status"] == "clean"
    assert rows["models/intermediate/int_rm_clean.sql"]["status"] == "stale"
    assert rows["models/intermediate/int_rm_clean.sql"]["ir_source_sha256"] == sha_rm_new
    assert rows["models/marts/fct_corrupt.sql"]["status"] == "edited"
    assert rows["models/marts/fct_removed.sql"]["status"] == "stale"
    assert rows["models/marts/fct_human_owned.sql"]["status"] == "no-header"

    parsed = parse_provenance_header(mart_sql)
    assert parsed.has_hash_marker and parsed.hash_valid
    assert parsed.folder == "FIN" and parsed.mapping == "MAP_ORDERS"
    assert parsed.source_sha256 == sha_map


def test_verify_drift_missing_or_invalid_directories_exit_two(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    existing = tmp_path / "dbt"
    existing.mkdir()
    empty_ir = tmp_path / "empty_ir"
    empty_ir.mkdir()

    assert main(["verify-drift", "--dbt-dir", str(tmp_path / "nope")]) == 2
    assert "dbt directory not found" in capsys.readouterr().err

    assert (
        main(
            [
                "verify-drift",
                "--dbt-dir",
                str(existing),
                "--airflow-dags-dir",
                str(tmp_path / "no_dags"),
            ]
        )
        == 2
    )
    assert "Airflow DAG directory not found" in capsys.readouterr().err

    assert (
        main(
            [
                "verify-drift",
                "--dbt-dir",
                str(existing),
                "--ir-dir",
                str(tmp_path / "no_ir"),
            ]
        )
        == 2
    )
    assert "IR directory not found" in capsys.readouterr().err

    assert (
        main(
            [
                "verify-drift",
                "--dbt-dir",
                str(existing),
                "--ir-dir",
                str(empty_ir),
            ]
        )
        == 2
    )
    assert "IR mappings directory not found" in capsys.readouterr().err


def test_verify_drift_works_on_readonly_filesystem_tree(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    dbt_dir = tmp_path / "ro_dbt"
    (dbt_dir / "models").mkdir(parents=True)
    sql = stamp_content_hash(
        "-- Generated by odi2dbt | DO NOT EDIT WITHOUT UPDATING PROVENANCE HEADER\n"
        "-- Source: datastore=RAW.ORDERS\n"
        "-- Content-SHA256: __CONTENT_HASH_PLACEHOLDER__\n"
        "select 1\n"
    )
    model_file = dbt_dir / "models" / "m.sql"
    model_file.write_text(sql, encoding="utf-8")

    try:
        model_file.chmod(0o444)
        (dbt_dir / "models").chmod(0o555)
        dbt_dir.chmod(0o555)
        rc = main(["verify-drift", "--dbt-dir", str(dbt_dir), "--format", "json"])
        assert rc == 0
        out = json.loads(capsys.readouterr().out)
        assert out["status"] == "CLEAN"
        assert out["clean"] == 1
    finally:
        dbt_dir.chmod(0o755)
        (dbt_dir / "models").chmod(0o755)
        model_file.chmod(0o644)
