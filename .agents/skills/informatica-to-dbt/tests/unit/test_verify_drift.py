from __future__ import annotations

import json
import os
from pathlib import Path

import pytest
import toon_format
from signing_helpers import cli_approve

from inf2dbt.cli import main
from inf2dbt.convert.dbt_emitter import (
    attach_provenance_header,
    compute_content_hash,
    parse_provenance_header,
)
from inf2dbt.ingest.splitter import write_ir_directory
from inf2dbt.models.ir import MappingIR, NodeIR, PortIR, WorkflowIR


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
    employees_numeric_key_xml_path: Path,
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

    assert (
        main(
            [
                "ingest",
                "--input",
                str(employees_numeric_key_xml_path),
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
                "--out-proposal",
                str(prop_dir),
                "--state-db",
                str(state_db),
            ]
        )
        == 0
    )
    capsys.readouterr()

    assert (
        cli_approve(
            main,
            [
                "approve",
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
    for subdir in ("mappings", "workflows", "mapplets"):
        folder = ir_dir / subdir
        if not folder.is_dir():
            continue
        for path in sorted(folder.glob("*.json")):
            data = json.loads(path.read_text(encoding="utf-8"))
            if "source_sha256" in data:
                data["source_sha256"] = new_sha
                path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")


def test_verify_drift_clean_project_all_formats_and_readonly(
    employees_numeric_key_xml_path: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = _build_converted_project(
        employees_numeric_key_xml_path, tmp_path, capsys, external_dags=True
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
    employees_numeric_key_xml_path: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths = _build_converted_project(
        employees_numeric_key_xml_path, tmp_path, capsys, external_dags=True
    )
    dbt_dir = paths["dbt_dir"]
    dags_dir = paths["dags_dir"]
    ir_dir = paths["ir_dir"]

    # Add a hand-written file with no provenance header.
    custom_sql = dbt_dir / "models" / "custom_handwritten.sql"
    custom_sql.write_text("select 1 as id\n", encoding="utf-8")

    # With only clean generated files + a no-header file, exit code must still be 0.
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

    # Edit dbt_project.yml (no Source SHA256 -> edited only) and one mart SQL (will become
    # stale+edited once IR changes), plus edit a DAG file.
    project_yml = dbt_dir / "dbt_project.yml"
    project_yml.write_text(
        project_yml.read_text(encoding="utf-8") + "\n# manual edit\n",
        encoding="utf-8",
    )
    sql_models = [p for p in sorted((dbt_dir / "models").rglob("*.sql")) if p != custom_sql]
    assert len(sql_models) >= 2
    edited_model = sql_models[0]
    stale_only_model = sql_models[1]
    edited_model.write_text(
        edited_model.read_text(encoding="utf-8") + "\n-- hand tweak\n",
        encoding="utf-8",
    )

    workflow_dags = [
        p for p in sorted(dags_dir.glob("*.py")) if p.name != "shared_staging_dag.py"
    ]
    assert len(workflow_dags) == 1
    wf_dag = workflow_dags[0]

    # Without --ir-dir: edited files are detected, staleness is not checked.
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
        no_ir_map[("dbt_dir", edited_model.relative_to(dbt_dir).as_posix())]["status"]
        == "edited"
    )
    assert (
        no_ir_map[("dbt_dir", stale_only_model.relative_to(dbt_dir).as_posix())]["status"]
        == "clean"
    )
    assert no_ir_map[("airflow_dags_dir", wf_dag.name)]["status"] == "clean"
    assert out_no_ir["stale"] == 0
    assert out_no_ir["stale_edited"] == 0

    # Now update IR source_sha256 to simulate a newer PowerCenter XML export.
    new_sha = "b" * 64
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

    # Shared files with no Source SHA256 remain clean/edited based on content hash alone.
    assert drift_map[("dbt_dir", "packages.yml")]["status"] == "clean"
    assert drift_map[("airflow_dags_dir", "shared_staging_dag.py")]["status"] == "clean"
    assert drift_map[("dbt_dir", "dbt_project.yml")]["status"] == "edited"
    # Models and workflow DAGs carrying Source SHA256 are stale or stale+edited.
    assert (
        drift_map[("dbt_dir", stale_only_model.relative_to(dbt_dir).as_posix())]["status"]
        == "stale"
    )
    assert (
        drift_map[("dbt_dir", edited_model.relative_to(dbt_dir).as_posix())]["status"]
        == "stale+edited"
    )
    assert drift_map[("airflow_dags_dir", wf_dag.name)]["status"] == "stale"
    assert drift_map[("airflow_dags_dir", wf_dag.name)]["ir_source_sha256"] == new_sha
    assert drift_map[("dbt_dir", "models/custom_handwritten.sql")]["status"] == "no-header"

    assert out_drift["clean"] >= 2
    assert out_drift["edited"] >= 1
    assert out_drift["stale"] >= 2
    assert out_drift["stale_edited"] == 1
    assert out_drift["no_header"] == 1


def test_verify_drift_edge_cases_dedup_skip_dirs_v1_corrupt_and_missing_ir_artifact(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    dbt_dir = tmp_path / "dbt"
    dags_nested = dbt_dir / "airflow" / "dags"
    ir_dir = tmp_path / "ir"
    (dbt_dir / "models" / "marts").mkdir(parents=True)
    dags_nested.mkdir(parents=True)
    (dbt_dir / "target").mkdir()
    (dbt_dir / "vendor").mkdir()

    sha_a = "a1b2c3d4e5f6" + "0" * 52
    mapping = MappingIR(
        source_file="fin.xml",
        source_sha256=sha_a,
        folder_name="FIN",
        mapping_name="m_orders",
        nodes=[
            NodeIR(
                instance_name="SRC",
                transformation_name="SRC",
                node_type="Source Definition",
                ports=[PortIR(name="ID", datatype="integer", port_type="OUTPUT")],
            ),
        ],
    )
    wf = WorkflowIR(
        source_file="fin.xml",
        source_sha256=sha_a,
        folder_name="FIN",
        workflow_name="wf_orders",
    )
    write_ir_directory(ir_dir, [mapping], [wf])

    # 1. Clean v2 model matching IR.
    clean_sql = attach_provenance_header(
        Path("models/marts/fct_orders.sql"),
        "select 1 as id\n",
        folder="FIN",
        workflow="wf_orders",
        mapping="m_orders",
        source_sha256=sha_a,
    )
    (dbt_dir / "models/marts/fct_orders.sql").write_text(clean_sql, encoding="utf-8")

    # 2. Legacy v1 clean model.
    v1_body = "select 2 as id\n"
    v1_hash = compute_content_hash(v1_body)
    v1_sql = (
        f"-- Source: folder=FIN | workflow=wf_orders | mapping=m_orders\n"
        f"-- Engine: deterministic | Source SHA256: {sha_a[:12]}\n"
        f"-- inf2dbt-hash: {v1_hash}\n"
        f"{v1_body}"
    )
    (dbt_dir / "models/marts/fct_v1.sql").write_text(v1_sql, encoding="utf-8")

    # 3. Corrupted hash marker line must fail closed as edited, not no-header.
    corrupt_sql = (
        f"-- Source: folder=FIN | workflow=wf_orders | mapping=m_orders\n"
        f"-- Engine: deterministic | Source SHA256: {sha_a[:12]}\n"
        f"-- inf2dbt-hash: v2:NOT_VALID_HEX\n"
        f"select 3 as id\n"
    )
    (dbt_dir / "models/marts/fct_corrupt.sql").write_text(corrupt_sql, encoding="utf-8")

    # 4. File referencing a mapping no longer present in IR fails closed as stale.
    orphan_sql = attach_provenance_header(
        Path("models/marts/fct_removed.sql"),
        "select 4 as id\n",
        folder="FIN",
        workflow="wf_old",
        mapping="m_removed",
        source_sha256=sha_a,
    )
    (dbt_dir / "models/marts/fct_removed.sql").write_text(orphan_sql, encoding="utf-8")

    # 5. Clean DAG inside nested dbt_dir/airflow/dags (must not duplicate when passed as
    # --airflow-dags-dir).
    dag_py = attach_provenance_header(
        Path("airflow/dags/dag_wf_orders.py"),
        "DAG_ID = 'wf_orders'\n",
        folder="FIN",
        workflow="wf_orders",
        engine="cosmos_emitter",
        source_sha256=sha_a,
    )
    (dags_nested / "dag_wf_orders.py").write_text(dag_py, encoding="utf-8")

    # 6. Excluded dirs and symlinks must be skipped.
    (dbt_dir / "target" / "compiled.sql").write_text("select 99\n", encoding="utf-8")
    (dbt_dir / "vendor" / "vendored.sql").write_text("select 98\n", encoding="utf-8")
    os.symlink(dbt_dir / "models/marts/fct_orders.sql", dbt_dir / "models/marts/link.sql")

    # 7. Removing inf2dbt-hash transfers ownership to human (no-header).
    taken_over_lines = [
        ln for ln in clean_sql.splitlines() if not ln.startswith("-- inf2dbt-hash:")
    ]
    (dbt_dir / "models/marts/fct_human_owned.sql").write_text(
        "\n".join(taken_over_lines) + "\n", encoding="utf-8"
    )

    # 8. Truncated Source SHA256 (< 12 hex) fails closed as stale.
    short_sha_sql = attach_provenance_header(
        Path("models/marts/fct_short_sha.sql"),
        "select 5 as id\n",
        folder="FIN",
        workflow="wf_orders",
        mapping="m_orders",
        source_sha256="a1b2c3",
    )
    (dbt_dir / "models/marts/fct_short_sha.sql").write_text(short_sha_sql, encoding="utf-8")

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
        "airflow/dags/dag_wf_orders.py",
        "models/marts/fct_corrupt.sql",
        "models/marts/fct_human_owned.sql",
        "models/marts/fct_orders.sql",
        "models/marts/fct_removed.sql",
        "models/marts/fct_short_sha.sql",
        "models/marts/fct_v1.sql",
    }
    assert rows["models/marts/fct_orders.sql"]["status"] == "clean"
    assert rows["models/marts/fct_v1.sql"]["status"] == "clean"
    assert rows["airflow/dags/dag_wf_orders.py"]["status"] == "clean"
    assert rows["models/marts/fct_corrupt.sql"]["status"] == "edited"
    assert rows["models/marts/fct_removed.sql"]["status"] == "stale"
    assert rows["models/marts/fct_short_sha.sql"]["status"] == "stale"
    assert rows["models/marts/fct_human_owned.sql"]["status"] == "no-header"

    parsed = parse_provenance_header(clean_sql)
    assert parsed.has_hash_marker and parsed.hash_valid and parsed.hash_version == "v2"
    assert parsed.folder == "FIN" and parsed.workflow == "wf_orders"
    assert parsed.mapping == "m_orders" and parsed.source_sha256 == sha_a[:12]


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
    assert "manifest.json" in capsys.readouterr().err


def test_verify_drift_works_on_readonly_filesystem_tree(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    dbt_dir = tmp_path / "ro_dbt"
    (dbt_dir / "models").mkdir(parents=True)
    sql = attach_provenance_header(
        Path("models/m.sql"),
        "select 1\n",
        folder="FIN",
        workflow="wf_ro",
        mapping="m_ro",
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
