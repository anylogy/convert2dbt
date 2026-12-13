from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import pytest
from signing_helpers import sign_proposal

import odi2dbt.cli as odi_cli
import odi2dbt.core.io_safety as io_safety
from odi2dbt.cli import _acquire_workspace_locks, _dbt_lock_path, _state_lock_path, main
from odi2dbt.convert.deterministic import DeterministicOdiEngine
from odi2dbt.convert.egress_guard import EgressBlockedError
from odi2dbt.core.approval import write_proposal_guarded, write_yaml_atomic
from odi2dbt.core.io_safety import RunLogger, WorkspaceLockError, workspace_lock
from odi2dbt.ingest.normalizer import write_corpus_manifest, write_ir_json
from odi2dbt.models.diagnostics import ConversionDiagnostic
from odi2dbt.models.ir import (
    AttributeIR,
    ComponentIR,
    ConnectionIR,
    CorpusManifest,
    KnowledgeModuleIR,
    MappingIR,
)
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal, write_proposal_yaml
from odi2dbt.state.ledger import StateLedger
from odi2dbt.validate.dbt_validator import DbtValidationReport

_IKM_TRUNC = KnowledgeModuleIR(
    km_type="IKM",
    name="IKM Oracle Insert",
    options={"TRUNCATE_TARGET_TABLE": "true", "FLOW_CONTROL": "false"},
)


def _attr(
    name: str,
    datatype: str = "NUMBER",
    length: int | None = 10,
    **kw: Any,
) -> AttributeIR:
    return AttributeIR(attr_id=f"a_{name}", name=name, datatype=datatype, length=length, **kw)


def _make_mapping(
    name: str,
    *,
    folder: str = "SALES",
    source_table: str | None = None,
    target_table: str | None = None,
    deploy_props: dict[str, str] | None = None,
) -> MappingIR:
    src_tbl = source_table or f"SRC_{name}"
    tgt_tbl = target_table or f"DIM_{name}"
    return MappingIR(
        source_file=f"{name.lower()}.xml",
        source_sha256=f"{name:<64}"[:64].replace(" ", "a"),
        project_name="PRJ",
        folder_name=folder,
        mapping_name=name,
        deploy_props=dict(deploy_props or {}),
        source_technologies=["oracle"],
        components=[
            ComponentIR(
                comp_id="S1",
                name=src_tbl,
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="RAW_SRC",
                table_name=src_tbl,
                attributes=[
                    _attr("ID", "NUMBER", 10, is_pk=True),
                    _attr("VAL", "VARCHAR2", 50),
                ],
            ),
            ComponentIR(
                comp_id="T1",
                name=tgt_tbl,
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW_TGT",
                table_name=tgt_tbl,
                attributes=[
                    _attr("ID", "NUMBER", 10, is_pk=True, expression=f"{src_tbl}.ID"),
                    _attr("VAL", "VARCHAR2", 50, expression=f"{src_tbl}.VAL"),
                ],
                knowledge_modules=[_IKM_TRUNC],
            ),
        ],
        connections=[
            ConnectionIR(from_comp=src_tbl, from_cp="OUT", to_comp=tgt_tbl, to_cp="IN"),
        ],
    )


def _setup_approved_workspace(
    tmp_path: Path,
    mappings: list[MappingIR],
    *,
    dialect: str = "duckdb",
) -> dict[str, Any]:
    ir_dir = tmp_path / "ir"
    (ir_dir / "mappings").mkdir(parents=True, exist_ok=True)
    (ir_dir / "packages").mkdir(parents=True, exist_ok=True)
    files: list[str] = []
    for idx, m in enumerate(mappings):
        fname = f"m_{idx}_{m.mapping_name.lower()}.json"
        write_ir_json(ir_dir / "mappings" / fname, m.model_dump_json(indent=2))
        files.append(fname)
    write_corpus_manifest(
        ir_dir / "manifest.json",
        CorpusManifest(run_id="r_seed", files_parsed=len(mappings), mappings=files),
    )

    prop_dir = tmp_path / "proposals"
    prop_dir.mkdir(parents=True, exist_ok=True)
    prop_paths: dict[str, Path] = {}
    for m in mappings:
        prop = build_hierarchy_proposal(m, target_dialect=dialect)
        sealed = sign_proposal(prop, mapping=m, principal="qa")
        pfile = prop_dir / f"{m.folder_name.lower()}__{m.mapping_name.lower()}.yml"
        write_yaml_atomic(pfile, sealed.to_yaml())
        prop_paths[m.mapping_name] = pfile

    return {
        "ir": ir_dir,
        "prop": prop_dir,
        "prop_paths": prop_paths,
        "dbt": tmp_path / "dbt_proj",
        "state": tmp_path / "state.db",
    }


def _odi_xml_bytes(
    *,
    mapping_name: str = "M1",
    folder_name: str = "F",
    expr_txt: str | None = None,
) -> bytes:
    def _obj(cls: str, **fields: str) -> str:
        body = "".join(
            f'<Field name="{k}" type="{"com.sunopsis.sql.DbInt" if k.startswith("I") else "java.lang.String"}">'
            f"<![CDATA[{v}]]></Field>"
            for k, v in fields.items()
        )
        return f'<Object class="com.sunopsis.dwg.dbobj.{cls}">{body}</Object>'

    objs = [
        _obj("SnpProject", IProject="1", ProjectCode="HR", ProjectName="HR"),
        _obj("SnpFolder", IFolder="1", FolderName=folder_name, IProject="1"),
        _obj("SnpMapping", IMapping="1", Name=mapping_name, IFolder="1", IsReusable="N", GlobalId=f"g-{mapping_name}"),
        _obj("SnpMapComp", IMapComp="10", IOwnerMapping="1", Name="S", TypeName="DATASTORE"),
        _obj("SnpMapComp", IMapComp="13", IOwnerMapping="1", Name="T", TypeName="DATASTORE"),
        _obj("SnpMapCp", IMapCp="100", IOwnerMapComp="10", Name="OUTPUT1", Direction="O"),
        _obj("SnpMapCp", IMapCp="105", IOwnerMapComp="13", Name="INPUT1", Direction="I"),
        _obj("SnpMapAttr", IMapAttr="1000", IOwnerMapCp="100", Name="ID"),
        _obj("SnpMapAttr", IMapAttr="1003", IOwnerMapCp="105", Name="ID"),
        _obj("SnpMapConn", IMapConn="1", IOwnerMapping="1", IStartMapCp="100", IEndMapCp="105"),
    ]
    if expr_txt is not None:
        objs.append(_obj("SnpMapExpr", IMapExpr="200", IOwnerMapAttr="1003", Txt=expr_txt))
    xml = (
        '<?xml version="1.0" encoding="ISO-8859-1"?>\n'
        '<SunopsisExport><Admin RepositoryVersion="05.02.02.07"/>'
        + "".join(objs)
        + "</SunopsisExport>"
    )
    return xml.encode("latin-1")


def test_convert_isolates_translator_exception_records_failed_and_continues_batch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ws = _setup_approved_workspace(
        tmp_path,
        [_make_mapping("MAP_A"), _make_mapping("MAP_BOOM"), _make_mapping("MAP_C")],
    )

    real_convert = DeterministicOdiEngine.convert

    def _boom_on_one(self: DeterministicOdiEngine, mapping_ir: MappingIR, prop: Any, cfg: Any) -> Any:
        if mapping_ir.mapping_name == "MAP_BOOM":
            raise RuntimeError("translator crash password=super_secret_pw")
        return real_convert(self, mapping_ir, prop, cfg)

    monkeypatch.setattr(DeterministicOdiEngine, "convert", _boom_on_one)

    rc = main(
        [
            "convert",
            "--proposal",
            str(ws["prop"]),
            "--ir-dir",
            str(ws["ir"]),
            "--dbt-dir",
            str(ws["dbt"]),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(ws["state"]),
            "--format",
            "json",
        ]
    )
    out = json.loads(capsys.readouterr().out)

    assert rc == 1
    assert out["result"] == "FAILED"

    by_aid = {row["artifact_id"]: row for row in out["conversions"]}
    assert by_aid["SALES/MAP_A"]["status"] == "CONVERTED"
    assert by_aid["SALES/MAP_BOOM"]["status"] == "FAILED"
    assert by_aid["SALES/MAP_C"]["status"] == "CONVERTED"

    assert (ws["dbt"] / "models" / "marts" / "sales" / "dim_map_a.sql").is_file()
    assert (ws["dbt"] / "models" / "marts" / "sales" / "dim_map_c.sql").is_file()
    assert not (ws["dbt"] / "models" / "marts" / "sales" / "dim_map_boom.sql").exists()
    assert (ws["dbt"] / "airflow" / "dags" / "dag_map_a.py").is_file()
    assert (ws["dbt"] / "airflow" / "dags" / "dag_map_c.py").is_file()
    assert not (ws["dbt"] / "airflow" / "dags" / "dag_map_boom.py").exists()

    int_diags = [d for d in out["diagnostics"] if d["code"] == "ODI-INT-001"]
    assert len(int_diags) == 1
    assert int_diags[0]["artifact"] == "SALES/MAP_BOOM"
    assert "super_secret_pw" not in int_diags[0]["message"]

    with StateLedger(ws["state"]) as ledger:
        run_row = ledger._conn.execute(
            "SELECT status FROM runs WHERE run_id = ?", (out["run_id"],)
        ).fetchone()
        assert run_row["status"] == "FAILED"
        conv_map = {r["artifact_id"]: r["status"] for r in ledger.latest_conversion_statuses()}
        assert conv_map == {
            "SALES/MAP_A": "CONVERTED",
            "SALES/MAP_BOOM": "FAILED",
            "SALES/MAP_C": "CONVERTED",
        }
        diag_rows = ledger._conn.execute(
            "SELECT code, source_artifact FROM diagnostics WHERE run_id = ?", (out["run_id"],)
        ).fetchall()
        assert any(r["code"] == "ODI-INT-001" and r["source_artifact"] == "SALES/MAP_BOOM" for r in diag_rows)

    run_log = Path(out["run_log"])
    assert run_log == ws["dbt"] / ".odi2dbt" / "runs" / f"{out['run_id']}.jsonl"
    events = RunLogger(run_log).read_events()
    event_names = [e["event"] for e in events]
    assert event_names[0] == "run_started"
    assert event_names[-1] == "run_finished"
    failed_events = [e for e in events if e["event"] == "mapping_failed"]
    assert len(failed_events) == 1
    assert failed_events[0]["artifact_id"] == "SALES/MAP_BOOM"
    assert failed_events[0]["diagnostic_code"] == "ODI-INT-001"
    assert failed_events[0]["level"] == "ERROR"
    assert "super_secret_pw" not in failed_events[0]["message"]


def test_convert_isolates_total_batch_failure_and_attempts_all_mappings(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ws = _setup_approved_workspace(tmp_path, [_make_mapping("MAP_1"), _make_mapping("MAP_2")])
    attempted: list[str] = []

    def _always_crash(self: DeterministicOdiEngine, mapping_ir: MappingIR, prop: Any, cfg: Any) -> Any:
        attempted.append(mapping_ir.artifact_id)
        raise ValueError(f"boom {mapping_ir.mapping_name}")

    monkeypatch.setattr(DeterministicOdiEngine, "convert", _always_crash)

    rc = main(
        [
            "convert",
            "--proposal",
            str(ws["prop"]),
            "--ir-dir",
            str(ws["ir"]),
            "--dbt-dir",
            str(ws["dbt"]),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(ws["state"]),
            "--format",
            "json",
        ]
    )
    out = json.loads(capsys.readouterr().out)

    assert rc == 1
    assert out["result"] == "FAILED"
    assert attempted == ["SALES/MAP_1", "SALES/MAP_2"]
    assert {r["artifact_id"]: r["status"] for r in out["conversions"]} == {
        "SALES/MAP_1": "FAILED",
        "SALES/MAP_2": "FAILED",
    }
    assert sum(1 for d in out["diagnostics"] if d["code"] == "ODI-INT-001") == 2


def test_convert_isolates_egress_blocked_error_in_hybrid_mode(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    m_det = _make_mapping("MAP_DET")
    m_hyb = _make_mapping(
        "MAP_HYB",
        deploy_props={"HYBRID_TRIGGER": "<%=odiRef.getOption('MODE')%>"},
    )
    ws = _setup_approved_workspace(tmp_path, [m_det, m_hyb])

    rc = main(
        [
            "convert",
            "--proposal",
            str(ws["prop"]),
            "--ir-dir",
            str(ws["ir"]),
            "--dbt-dir",
            str(ws["dbt"]),
            "--target-dialect",
            "duckdb",
            "--mode",
            "hybrid",
            "--llm-base-url",
            "https://api.openai.com/v1",
            "--max-fix-attempts",
            "0",
            "--state-db",
            str(ws["state"]),
            "--format",
            "json",
        ]
    )
    out = json.loads(capsys.readouterr().out)

    assert rc == 1
    assert out["result"] == "FAILED"

    by_aid = {row["artifact_id"]: row for row in out["conversions"]}
    assert by_aid["SALES/MAP_DET"]["status"] == "CONVERTED"
    assert by_aid["SALES/MAP_HYB"]["status"] == "FAILED"
    assert (ws["dbt"] / "models" / "marts" / "sales" / "dim_map_det.sql").is_file()
    assert not (ws["dbt"] / "models" / "marts" / "sales" / "dim_map_hyb.sql").exists()

    sec_diags = [d for d in out["diagnostics"] if d["code"] == "ODI-SEC-001"]
    assert len(sec_diags) == 1
    assert sec_diags[0]["artifact"] == "SALES/MAP_HYB"

    events = RunLogger(Path(out["run_log"])).read_events()
    failed = [e for e in events if e["event"] == "mapping_failed"]
    assert len(failed) == 1
    assert failed[0]["artifact_id"] == "SALES/MAP_HYB"
    assert failed[0]["diagnostic_code"] == "ODI-SEC-001"
    assert failed[0]["error_type"] == "EgressBlockedError"


def test_convert_isolates_fix_loop_and_cosmos_dag_exceptions(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    m_ok = _make_mapping("MAP_OK")
    m_fix_boom = _make_mapping(
        "MAP_FIX_BOOM",
        deploy_props={"HYBRID_TRIGGER": "<%=odiRef.getOption('MODE')%>"},
    )
    ws = _setup_approved_workspace(tmp_path, [m_ok, m_fix_boom])

    class _FixCrashEngine:
        name = "hybrid-llm"
        model = "fake-model"

        def __init__(self, **_kwargs: Any) -> None:
            self._det = DeterministicOdiEngine()

        def convert(self, m: MappingIR, prop: Any, cfg: Any) -> Any:
            res = self._det.convert(m, prop, cfg)
            for gf in res.files:
                if Path(gf.relative_path).parts[:2] == ("models", "marts"):
                    gf.content += "\n-- TODO(odi2dbt): trigger fix\n"
            res.status = "PARTIAL"
            return res

        def fix(self, m: MappingIR, *_args: Any, **_kwargs: Any) -> Any:
            raise EgressBlockedError(
                ConversionDiagnostic.from_code(
                    "ODI-SEC-001",
                    source_artifact=m.artifact_id,
                    message="Blocked egress on fix retry.",
                )
            )

    monkeypatch.setattr(odi_cli, "HybridLlmEngine", _FixCrashEngine)

    rc = main(
        [
            "convert",
            "--proposal",
            str(ws["prop"]),
            "--ir-dir",
            str(ws["ir"]),
            "--dbt-dir",
            str(ws["dbt"]),
            "--target-dialect",
            "duckdb",
            "--mode",
            "hybrid",
            "--max-fix-attempts",
            "1",
            "--state-db",
            str(ws["state"]),
            "--format",
            "json",
        ]
    )
    out = json.loads(capsys.readouterr().out)
    assert rc == 1
    by_aid = {r["artifact_id"]: r["status"] for r in out["conversions"]}
    assert by_aid == {"SALES/MAP_OK": "CONVERTED", "SALES/MAP_FIX_BOOM": "FAILED"}
    assert any(d["code"] == "ODI-SEC-001" and d["artifact"] == "SALES/MAP_FIX_BOOM" for d in out["diagnostics"])

    ws2 = _setup_approved_workspace(tmp_path / "dag_iso", [_make_mapping("MAP_GOOD"), _make_mapping("MAP_DAG_BOOM")])
    real_dag = odi_cli.build_cosmos_dag_file

    def _boom_dag(m: MappingIR, *args: Any, **kwargs: Any) -> Any:
        if m.mapping_name == "MAP_DAG_BOOM":
            raise RuntimeError("cosmos template bug")
        return real_dag(m, *args, **kwargs)

    monkeypatch.setattr(odi_cli, "build_cosmos_dag_file", _boom_dag)

    rc2 = main(
        [
            "convert",
            "--proposal",
            str(ws2["prop"]),
            "--ir-dir",
            str(ws2["ir"]),
            "--dbt-dir",
            str(ws2["dbt"]),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(ws2["state"]),
            "--format",
            "json",
        ]
    )
    out2 = json.loads(capsys.readouterr().out)
    assert rc2 == 1
    by_aid2 = {r["artifact_id"]: r["status"] for r in out2["conversions"]}
    assert by_aid2 == {"SALES/MAP_GOOD": "CONVERTED", "SALES/MAP_DAG_BOOM": "FAILED"}
    assert (ws2["dbt"] / "airflow" / "dags" / "dag_map_good.py").is_file()
    assert not (ws2["dbt"] / "airflow" / "dags" / "dag_map_dag_boom.py").exists()


def test_atomic_writes_wired_into_approval_planner_and_ingest_manifest(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    m = _make_mapping("MAP_ATOMIC")
    prop = build_hierarchy_proposal(m, target_dialect="duckdb")
    prop_path = tmp_path / "sales__map_atomic.yml"

    replace_targets: list[Path] = []
    real_replace = os.replace

    def _spy_replace(src: str | os.PathLike[str], dst: str | os.PathLike[str]) -> None:
        replace_targets.append(Path(dst))
        real_replace(src, dst)

    monkeypatch.setattr(io_safety.os, "replace", _spy_replace)

    assert write_proposal_yaml(prop, prop_path) == "WRITTEN"
    assert prop_path in replace_targets
    original_bytes = prop_path.read_bytes()

    def _boom_replace(_src: object, _dst: object) -> None:
        raise OSError("simulated crash")

    monkeypatch.setattr(io_safety.os, "replace", _boom_replace)
    with pytest.raises(OSError, match="simulated crash"):
        write_proposal_guarded(prop.model_copy(update={"skip": True}), prop_path, force=True)
    assert prop_path.read_bytes() == original_bytes
    assert [p.name for p in tmp_path.iterdir()] == ["sales__map_atomic.yml"]

    monkeypatch.setattr(io_safety.os, "replace", _spy_replace)
    manifest_path = tmp_path / "ir" / "manifest.json"
    m1 = CorpusManifest(run_id="r1", files_parsed=1, mappings=["m1.json"])
    write_corpus_manifest(manifest_path, m1)
    assert manifest_path in replace_targets
    before_manifest = manifest_path.read_text(encoding="utf-8")

    monkeypatch.setattr(io_safety.os, "replace", _boom_replace)
    m2 = CorpusManifest(run_id="r2", files_parsed=2, mappings=["m1.json", "m2.json"])
    with pytest.raises(OSError, match="simulated crash"):
        write_corpus_manifest(manifest_path, m2)
    assert manifest_path.read_text(encoding="utf-8") == before_manifest
    assert [p.name for p in manifest_path.parent.iterdir()] == ["manifest.json"]


def test_workspace_locks_block_concurrent_convert_validate_and_signoff(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ws = _setup_approved_workspace(tmp_path, [_make_mapping("MAP_LOCK")])

    lock_b = tmp_path / "b.lock"
    lock_a = tmp_path / "a.lock"
    with _acquire_workspace_locks([lock_b, lock_a], timeout_s=1.0):
        with pytest.raises(WorkspaceLockError):
            with workspace_lock(lock_a, timeout_s=0.05):
                pass
        with pytest.raises(WorkspaceLockError):
            with workspace_lock(lock_b, timeout_s=0.05):
                pass

    with workspace_lock(_dbt_lock_path(ws["dbt"]), timeout_s=1.0):
        rc_conv = main(
            [
                "convert",
                "--proposal",
                str(ws["prop"]),
                "--ir-dir",
                str(ws["ir"]),
                "--dbt-dir",
                str(ws["dbt"]),
                "--target-dialect",
                "duckdb",
                "--state-db",
                str(ws["state"]),
                "--lock-timeout",
                "0.05",
                "--format",
                "json",
            ]
        )
        err_conv = capsys.readouterr().err
        assert rc_conv == 1
        assert "workspace lock" in err_conv.lower()
        assert not (ws["dbt"] / "models").exists()

    assert (
        main(
            [
                "convert",
                "--proposal",
                str(ws["prop"]),
                "--ir-dir",
                str(ws["ir"]),
                "--dbt-dir",
                str(ws["dbt"]),
                "--target-dialect",
                "duckdb",
                "--state-db",
                str(ws["state"]),
                "--format",
                "json",
            ]
        )
        == 0
    )
    capsys.readouterr()

    monkeypatch.setattr(
        odi_cli,
        "validate_dbt_compile",
        lambda *_a, **_kw: DbtValidationReport(status="PASS", dbt_version="1.12.8"),
    )
    monkeypatch.setattr(odi_cli, "_dag_slice_diagnostics", lambda *_a, **_kw: [])
    with workspace_lock(_dbt_lock_path(ws["dbt"]), timeout_s=1.0):
        rc_val = main(
            [
                "validate",
                "--dbt-dir",
                str(ws["dbt"]),
                "--ir-dir",
                str(ws["ir"]),
                "--target-dialect",
                "duckdb",
                "--state-db",
                str(ws["state"]),
                "--lock-timeout",
                "0.05",
                "--format",
                "json",
            ]
        )
        err_val = capsys.readouterr().err
        assert rc_val == 1
        assert "workspace lock" in err_val.lower()

    with workspace_lock(_state_lock_path(ws["state"]), timeout_s=1.0):
        rc_so = main(
            [
                "signoff",
                "--model",
                "dim_map_lock",
                "--state-db",
                str(ws["state"]),
                "--lock-timeout",
                "0.05",
                "--format",
                "json",
            ]
        )
        err_so = capsys.readouterr().err
        assert rc_so == 1
        assert "workspace lock" in err_so.lower()


def test_custom_run_log_flag_writes_structured_jsonl_for_convert_validate_signoff(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ws = _setup_approved_workspace(tmp_path, [_make_mapping("MAP_LOG")])
    conv_log = tmp_path / "custom_logs" / "conv.jsonl"
    val_log = tmp_path / "custom_logs" / "val.jsonl"
    so_log = tmp_path / "custom_logs" / "signoff.jsonl"

    rc_c = main(
        [
            "convert",
            "--proposal",
            str(ws["prop"]),
            "--ir-dir",
            str(ws["ir"]),
            "--dbt-dir",
            str(ws["dbt"]),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(ws["state"]),
            "--run-log",
            str(conv_log),
            "--format",
            "json",
        ]
    )
    out_c = json.loads(capsys.readouterr().out)
    assert rc_c == 0
    assert Path(out_c["run_log"]) == conv_log.resolve()
    conv_events = RunLogger(conv_log).read_events()
    assert [e["event"] for e in conv_events] == ["run_started", "mapping_converted", "run_finished"]
    assert conv_events[-1]["exit_code"] == 0

    monkeypatch.setattr(
        odi_cli,
        "validate_dbt_compile",
        lambda *_a, **_kw: DbtValidationReport(status="PASS", dbt_version="1.12.8"),
    )
    monkeypatch.setattr(odi_cli, "_dag_slice_diagnostics", lambda *_a, **_kw: [])
    rc_v = main(
        [
            "validate",
            "--dbt-dir",
            str(ws["dbt"]),
            "--ir-dir",
            str(ws["ir"]),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(ws["state"]),
            "--run-log",
            str(val_log),
            "--format",
            "json",
        ]
    )
    out_v = json.loads(capsys.readouterr().out)
    assert rc_v == 0
    assert Path(out_v["run_log"]) == val_log.resolve()
    val_events = RunLogger(val_log).read_events()
    assert val_events[0]["event"] == "run_started"
    assert any(e["event"] == "gate_result" and e["gate"] == "overall" and e["verdict"] == "PASS" for e in val_events)
    assert val_events[-1]["event"] == "run_finished"

    rc_s = main(
        [
            "signoff",
            "--model",
            "dim_map_log",
            "--state-db",
            str(ws["state"]),
            "--run-log",
            str(so_log),
            "--format",
            "json",
        ]
    )
    out_s = json.loads(capsys.readouterr().out)
    assert rc_s == 1
    assert Path(out_s["run_log"]) == so_log.resolve()
    so_events = RunLogger(so_log).read_events()
    assert [e["event"] for e in so_events] == ["run_started", "signoff_refused", "run_finished"]


def test_convert_and_validate_report_orphaned_generator_files_and_ignore_human_files(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ws = _setup_approved_workspace(tmp_path, [_make_mapping("MAP_KEEP"), _make_mapping("MAP_DROP")])

    rc1 = main(
        [
            "convert",
            "--proposal",
            str(ws["prop"]),
            "--ir-dir",
            str(ws["ir"]),
            "--dbt-dir",
            str(ws["dbt"]),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(ws["state"]),
            "--format",
            "json",
        ]
    )
    out1 = json.loads(capsys.readouterr().out)
    assert rc1 == 0
    assert out1["orphaned_files"] == []
    assert out1["orphaned_files_count"] == 0

    human_file = ws["dbt"] / "models" / "marts" / "sales" / "hand_written_report.sql"
    human_file.write_text("-- Hand-written model\nselect 1 as id\n", encoding="utf-8")

    ws["prop_paths"]["MAP_DROP"].unlink()
    rc2 = main(
        [
            "convert",
            "--proposal",
            str(ws["prop"]),
            "--ir-dir",
            str(ws["ir"]),
            "--dbt-dir",
            str(ws["dbt"]),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(ws["state"]),
            "--format",
            "json",
        ]
    )
    out2 = json.loads(capsys.readouterr().out)
    assert rc2 == 0
    orphans = set(out2["orphaned_files"])
    assert "models/marts/sales/dim_map_drop.sql" in orphans
    assert "models/staging/raw_src/stg_raw_src__src_map_drop.sql" in orphans
    assert "airflow/dags/dag_map_drop.py" in orphans
    assert "models/marts/sales/hand_written_report.sql" not in orphans
    assert "models/marts/sales/dim_map_keep.sql" not in orphans
    assert any(
        d["code"] == "ODI-GEN-014"
        and d["severity"] == "WARNING"
        and d["target_path"] == "models/marts/sales/dim_map_drop.sql"
        for d in out2["diagnostics"]
    )
    conv_events = RunLogger(Path(out2["run_log"])).read_events()
    assert any(
        e["event"] == "orphaned_files_detected" and "models/marts/sales/dim_map_drop.sql" in e["paths"]
        for e in conv_events
    )

    ir_keep = tmp_path / "ir_keep"
    (ir_keep / "mappings").mkdir(parents=True)
    (ir_keep / "packages").mkdir(parents=True)
    m_keep = _make_mapping("MAP_KEEP")
    write_ir_json(ir_keep / "mappings" / "m_keep.json", m_keep.model_dump_json(indent=2))
    write_corpus_manifest(
        ir_keep / "manifest.json",
        CorpusManifest(run_id="r_keep", files_parsed=1, mappings=["m_keep.json"]),
    )
    monkeypatch.setattr(
        odi_cli,
        "validate_dbt_compile",
        lambda *_a, **_kw: DbtValidationReport(status="PASS", dbt_version="1.12.8"),
    )
    monkeypatch.setattr(odi_cli, "_dag_slice_diagnostics", lambda *_a, **_kw: [])
    rc_val = main(
        [
            "validate",
            "--dbt-dir",
            str(ws["dbt"]),
            "--ir-dir",
            str(ir_keep),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(ws["state"]),
            "--format",
            "json",
        ]
    )
    out_val = json.loads(capsys.readouterr().out)
    assert rc_val == 0
    val_orphans = set(out_val["orphaned_files"])
    assert "models/marts/sales/dim_map_drop.sql" in val_orphans
    assert "airflow/dags/dag_map_drop.py" in val_orphans
    assert "models/marts/sales/hand_written_report.sql" not in val_orphans
    assert any(
        d["code"] == "ODI-GEN-014"
        and d["severity"] == "WARNING"
        and d["target_path"] == "models/marts/sales/dim_map_drop.sql"
        for d in out_val["diagnostics"]
    )
    val_events = RunLogger(Path(out_val["run_log"])).read_events()
    assert any(e["event"] == "orphaned_files_detected" for e in val_events)


def test_single_mapping_convert_does_not_flag_siblings_but_flags_real_orphan(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ws = _setup_approved_workspace(tmp_path, [_make_mapping("MAP_ONE"), _make_mapping("MAP_TWO")])

    assert (
        main(
            [
                "convert",
                "--proposal",
                str(ws["prop_paths"]["MAP_ONE"]),
                "--ir-dir",
                str(ws["ir"]),
                "--dbt-dir",
                str(ws["dbt"]),
                "--target-dialect",
                "duckdb",
                "--state-db",
                str(ws["state"]),
                "--format",
                "json",
            ]
        )
        == 0
    )
    capsys.readouterr()

    stale = ws["dbt"] / "models" / "marts" / "sales" / "dim_deleted_legacy.sql"
    stale.write_text("-- Generated by odi2dbt | DO NOT EDIT\nselect 1\n", encoding="utf-8")

    rc2 = main(
        [
            "convert",
            "--proposal",
            str(ws["prop_paths"]["MAP_TWO"]),
            "--ir-dir",
            str(ws["ir"]),
            "--dbt-dir",
            str(ws["dbt"]),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(ws["state"]),
            "--format",
            "json",
        ]
    )
    out2 = json.loads(capsys.readouterr().out)
    assert rc2 == 0
    assert out2["orphaned_files"] == ["models/marts/sales/dim_deleted_legacy.sql"]


def test_ingest_exits_nonzero_on_partial_rejection_while_ingesting_valid_files(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    good_xml = tmp_path / "good.xml"
    good_xml.write_bytes(_odi_xml_bytes(mapping_name="MAP_GOOD"))
    bad_xml = tmp_path / "bad.xml"
    bad_xml.write_bytes(b'<?xml version="1.0" encoding="UNKNOWN_ENC_99"?><SunopsisExport/>')

    ir_dir = tmp_path / "ir"
    state_db = tmp_path / "state.db"
    rc = main(
        [
            "ingest",
            "--input",
            str(good_xml),
            str(bad_xml),
            "--out-ir",
            str(ir_dir),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    out = json.loads(capsys.readouterr().out)

    assert rc == 2
    assert out["files_parsed"] == 2
    assert out["files_rejected"] == 1
    assert out["mappings_count"] == 1
    assert out["errors_count"] >= 1
    assert (ir_dir / "manifest.json").is_file()
    manifest = CorpusManifest.model_validate_json((ir_dir / "manifest.json").read_text(encoding="utf-8"))
    assert len(manifest.mappings) == 1

    with StateLedger(state_db) as ledger:
        run_row = ledger._conn.execute(
            "SELECT status FROM runs WHERE run_id = ?", (out["run_id"],)
        ).fetchone()
        assert run_row["status"] == "FAILED"

    events = RunLogger(Path(out["run_log"])).read_events()
    assert events[-1]["event"] == "run_finished"
    assert events[-1]["exit_code"] == 2


def test_ingest_exits_nonzero_on_error_diagnostic_even_with_zero_rejected_files(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    err_xml = tmp_path / "unbound_var.xml"
    err_xml.write_bytes(_odi_xml_bytes(mapping_name="MAP_VAR_ERR", expr_txt="#HR.MISSING_VAR"))

    ir_dir = tmp_path / "ir"
    state_db = tmp_path / "state.db"
    rc = main(
        [
            "ingest",
            "--input",
            str(err_xml),
            "--out-ir",
            str(ir_dir),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    out = json.loads(capsys.readouterr().out)

    assert rc == 2
    assert out["files_parsed"] == 1
    assert out["files_rejected"] == 0
    assert out["mappings_count"] == 1
    assert out["errors_count"] == 1
    assert any(d["code"] == "ODI-ING-002" and d["severity"] == "ERROR" for d in out["diagnostics"])

    with StateLedger(state_db) as ledger:
        run_row = ledger._conn.execute(
            "SELECT status FROM runs WHERE run_id = ?", (out["run_id"],)
        ).fetchone()
        assert run_row["status"] == "FAILED"


def test_ingest_exits_zero_when_clean_and_nonzero_on_empty_or_missing_input(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    clean_xml = tmp_path / "clean.xml"
    clean_xml.write_bytes(_odi_xml_bytes(mapping_name="MAP_CLEAN"))
    state_db = tmp_path / "state.db"

    rc_clean = main(
        [
            "ingest",
            "--input",
            str(clean_xml),
            "--out-ir",
            str(tmp_path / "ir_clean"),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    out_clean = json.loads(capsys.readouterr().out)
    assert rc_clean == 0
    assert out_clean["errors_count"] == 0
    assert out_clean["files_rejected"] == 0

    empty_dir = tmp_path / "empty_dir"
    empty_dir.mkdir()
    rc_empty = main(
        [
            "ingest",
            "--input",
            str(empty_dir),
            "--out-ir",
            str(tmp_path / "ir_empty"),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    out_empty = json.loads(capsys.readouterr().out)
    assert rc_empty == 2
    assert out_empty["files_parsed"] == 0
    assert any(d["code"] == "ODI-ING-007" for d in out_empty["diagnostics"])

    rc_missing = main(
        [
            "ingest",
            "--input",
            str(tmp_path / "does_not_exist.xml"),
            "--out-ir",
            str(tmp_path / "ir_missing"),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    err_missing = capsys.readouterr().err
    assert rc_missing == 2
    assert "does not exist" in err_missing


def test_ingest_cli_writes_ir_and_manifest_atomically(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    xml_path = tmp_path / "m.xml"
    xml_path.write_bytes(_odi_xml_bytes(mapping_name="MAP_ATOM_CLI"))
    ir_dir = tmp_path / "ir"
    state_db = tmp_path / "state.db"

    replaced: list[Path] = []
    real_replace = os.replace

    def _spy_replace(src: str | os.PathLike[str], dst: str | os.PathLike[str]) -> None:
        replaced.append(Path(dst))
        real_replace(src, dst)

    monkeypatch.setattr(io_safety.os, "replace", _spy_replace)
    rc = main(
        [
            "ingest",
            "--input",
            str(xml_path),
            "--out-ir",
            str(ir_dir),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    out = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert out["mappings_count"] == 1
    assert (ir_dir / "manifest.json").resolve() in {p.resolve() for p in replaced}
    assert any(p.parent.resolve() == (ir_dir / "mappings").resolve() for p in replaced)

