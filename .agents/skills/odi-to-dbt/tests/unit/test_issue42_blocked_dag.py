from __future__ import annotations

import ast
import json
import sys
import types
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from dag_slice_stubs import with_test_slices

import odi2dbt.cli as odi_cli
from odi2dbt.cli import main
from odi2dbt.convert.cosmos_emitter import build_cosmos_dag_file
from odi2dbt.convert.deterministic import DeterministicOdiEngine
from odi2dbt.convert.engine import ConversionResult
from odi2dbt.models.diagnostics import ConversionDiagnostic, ErrorSeverity
from odi2dbt.models.ir import (
    AttributeIR,
    ComponentIR,
    ConnectionIR,
    CorpusManifest,
    KnowledgeModuleIR,
    MappingIR,
)
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal


class AirflowFailError(Exception):
    pass


class _Registry:
    def __init__(self) -> None:
        self.nodes: dict[str, _Node] = {}
        self.edges: list[tuple[str, str]] = []


_REG = _Registry()


class _Node:
    kind = "node"

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.node_id: str = (
            kwargs.pop("task_id", None) or kwargs.pop("group_id", None) or kwargs.pop("dag_id")
        )
        self.kwargs = kwargs
        _REG.nodes[self.node_id] = self

    def __rshift__(self, other: _Node) -> _Node:
        _REG.edges.append((self.node_id, other.node_id))
        return other


class _Python(_Node):
    kind = "python"


class _Group(_Node):
    kind = "dbt_group"


class _Sensor(_Node):
    kind = "sensor"


class _Dag:
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.kwargs = kwargs

    def __enter__(self) -> _Dag:
        return self

    def __exit__(self, *exc: object) -> None:
        return None


class _Anything:
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.kwargs = kwargs


class _Enum:
    def __getattr__(self, name: str) -> str:
        return name


@pytest.fixture()
def airflow_stubs(monkeypatch: pytest.MonkeyPatch) -> Iterator[_Registry]:
    def _mod(name: str, **attrs: Any) -> None:
        mod = types.ModuleType(name)
        for key, value in attrs.items():
            setattr(mod, key, value)
        monkeypatch.setitem(sys.modules, name, mod)

    _mod("airflow")
    _mod("airflow.providers")
    _mod("airflow.providers.standard")
    _mod("airflow.sdk", DAG=_Dag)
    _mod("airflow.sdk.exceptions", AirflowFailException=AirflowFailError)
    _mod("airflow.providers.standard.operators")
    _mod("airflow.providers.standard.operators.python", PythonOperator=_Python)
    _mod("airflow.providers.standard.sensors")
    _mod("airflow.providers.standard.sensors.python", PythonSensor=_Sensor)
    _mod(
        "cosmos",
        DbtDag=_Group,
        DbtTaskGroup=_Group,
        ExecutionConfig=_Anything,
        ExecutionMode=_Enum(),
        LoadMode=_Enum(),
        ProfileConfig=_Anything,
        ProjectConfig=_Anything,
        RenderConfig=_Anything,
    )
    _REG.nodes.clear()
    _REG.edges.clear()
    yield _REG


def run_dag(content: str, reg: _Registry) -> dict[str, str]:
    reg.nodes.clear()
    reg.edges.clear()
    ns: dict[str, Any] = {"__name__": "generated_odi_dag"}
    exec(compile(with_test_slices(content), "generated_odi_dag.py", "exec"), ns)
    upstream: dict[str, set[str]] = {nid: set() for nid in reg.nodes}
    for src, dst in reg.edges:
        upstream[dst].add(src)
    states: dict[str, str] = {}
    pending = list(reg.nodes)
    while pending:
        ready = [n for n in pending if all(u in states for u in upstream[n])]
        assert ready, f"cycle or dangling dependency among {pending}"
        for nid in ready:
            pending.remove(nid)
            node = reg.nodes[nid]
            ups = [states[u] for u in upstream[nid]]
            if any(s in {"failed", "upstream_failed"} for s in ups):
                state = "upstream_failed"
            elif node.kind == "python":
                try:
                    node.kwargs["python_callable"](
                        *node.kwargs.get("op_args", ()),
                        **node.kwargs.get("op_kwargs", {}),
                    )
                    state = "success"
                except AirflowFailError:
                    state = "failed"
            else:
                state = "success"
            states[nid] = state
    leaves = [n for n in reg.nodes if not any(src == n for src, _ in reg.edges)]
    failed = any(states[n] in {"failed", "upstream_failed"} for n in leaves)
    states["__dag_run__"] = "failed" if failed else "success"
    return states


_IKM_TRUNC = KnowledgeModuleIR(
    km_type="IKM",
    name="IKM Oracle Insert",
    options={"TRUNCATE_TARGET_TABLE": "true"},
)


def _clean_mapping(
    name: str,
    *,
    folder: str = "DW",
    target_table: str | None = None,
    source_comp_type: str = "DATASTORE",
    resolved_vars: dict[str, str] | None = None,
    with_ikm: bool = True,
    deploy_props: dict[str, str] | None = None,
) -> MappingIR:
    tgt = target_table or f"DIM_{name}"
    return MappingIR(
        source_file=f"{name}.xml",
        source_sha256="a" * 64,
        folder_name=folder,
        mapping_name=name,
        resolved_vars=resolved_vars or {},
        deploy_props=deploy_props or {},
        components=[
            ComponentIR(
                comp_id="1",
                name="SRC_A",
                comp_type=source_comp_type,
                role="SOURCE",
                model_name="RAW",
                table_name="SRC_A",
                attributes=[AttributeIR(attr_id="s1", name="ID", datatype="NUMBER", length=10)],
            ),
            ComponentIR(
                comp_id="2",
                name=tgt,
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW",
                table_name=tgt,
                attributes=[
                    AttributeIR(
                        attr_id="t1", name="ID", datatype="NUMBER", length=10, expression="SRC_A.ID"
                    )
                ],
                knowledge_modules=[_IKM_TRUNC] if with_ikm else [],
            ),
        ],
        connections=[ConnectionIR(from_comp="SRC_A", from_cp="O", to_comp=tgt, to_cp="I")],
    )


def _write_ir_and_approve(
    tmp_path: Path,
    mappings: list[MappingIR],
    *,
    target_dialect: str = "duckdb",
) -> dict[str, Path]:
    ir_dir = tmp_path / "ir"
    maps_dir = ir_dir / "mappings"
    pkgs_dir = ir_dir / "packages"
    maps_dir.mkdir(parents=True)
    pkgs_dir.mkdir(parents=True)
    prop_dir = tmp_path / "proposals"
    prop_dir.mkdir(parents=True)
    dbt_dir = tmp_path / "dbt_proj"
    state_db = tmp_path / "state.db"

    from signing_helpers import sign_proposal

    manifest_files: list[str] = []
    for idx, m in enumerate(mappings):
        fname = f"m_{idx}_{m.mapping_name.lower()}.json"
        (maps_dir / fname).write_text(m.model_dump_json(indent=2), encoding="utf-8")
        manifest_files.append(fname)
        prop = sign_proposal(build_hierarchy_proposal(m, target_dialect=target_dialect), mapping=m)
        (prop_dir / f"{m.folder_name.lower()}__{m.mapping_name.lower()}.yml").write_text(
            prop.to_yaml(), encoding="utf-8"
        )

    manifest = CorpusManifest(
        run_id="run_test",
        files_parsed=len(mappings),
        files_rejected=0,
        mappings=manifest_files,
        reusable_mappings=[],
        packages=[],
    )
    (ir_dir / "manifest.json").write_text(manifest.model_dump_json(indent=2), encoding="utf-8")
    return {"ir": ir_dir, "prop": prop_dir, "dbt": dbt_dir, "state": state_db}


def _run_convert(
    paths: dict[str, Path], capsys: pytest.CaptureFixture[str], *extra: str
) -> tuple[int, dict[str, Any]]:
    rc = main(
        [
            "convert",
            "--proposal",
            str(paths["prop"]),
            "--ir-dir",
            str(paths["ir"]),
            "--dbt-dir",
            str(paths["dbt"]),
            "--target-dialect",
            "duckdb",
            "--packages-mode",
            "local",
            "--state-db",
            str(paths["state"]),
            "--format",
            "json",
            *extra,
        ]
    )
    out = capsys.readouterr().out
    return rc, json.loads(out) if out.strip() else {}


def test_build_cosmos_dag_file_clean_vs_blocked_statuses_and_errors(
    airflow_stubs: _Registry,
) -> None:
    m = _clean_mapping("MAP_CUST")
    prop = build_hierarchy_proposal(m, target_dialect="duckdb")
    assert prop.cosmos_dag_kind == "DbtDag"

    warn = ConversionDiagnostic.from_code(
        "ODI-GEN-009", source_artifact=m.artifact_id, message="Unmapped column warning"
    )
    clean_dag = build_cosmos_dag_file(m, prop, conversion_status="CONVERTED", diagnostics=[warn])
    ast.parse(clean_dag.content)
    assert "shared_staging_gate >> dbt_group" in clean_dag.content
    assert "odi_fail_closed_guard" not in clean_dag.content

    err = ConversionDiagnostic.from_code(
        "ODI-GEN-011", source_artifact=m.artifact_id, message="Missing IKM strategy"
    )
    partial_dag = build_cosmos_dag_file(m, prop, conversion_status="PARTIAL", diagnostics=[err])
    ast.parse(partial_dag.content)
    assert "DbtDag(" not in partial_dag.content
    assert "DbtTaskGroup(" in partial_dag.content
    states = run_dag(partial_dag.content, airflow_stubs)
    assert states["odi_fail_closed_guard"] == "failed"
    assert states["dbt_map_cust"] == "upstream_failed"
    assert states["__dag_run__"] == "failed"
    assert airflow_stubs.edges == [
        ("odi_fail_closed_guard", "shared_staging_gate"),
        ("shared_staging_gate", "dbt_map_cust"),
    ]
    msg = airflow_stubs.nodes["odi_fail_closed_guard"].kwargs["op_kwargs"]["message"]
    assert "ODI-GEN-011" in msg
    assert "PARTIAL" in msg

    failed_dag = build_cosmos_dag_file(m, prop, conversion_status="FAILED", diagnostics=[])
    states = run_dag(failed_dag.content, airflow_stubs)
    assert states["odi_fail_closed_guard"] == "failed"
    assert states["dbt_map_cust"] == "upstream_failed"
    assert states["__dag_run__"] == "failed"

    var_err = ConversionDiagnostic.from_code(
        "ODI-GEN-012", source_artifact=m.artifact_id, message="Var conflict on region"
    )
    err_dag = build_cosmos_dag_file(m, prop, conversion_status="CONVERTED", diagnostics=[var_err])
    states = run_dag(err_dag.content, airflow_stubs)
    assert states["odi_fail_closed_guard"] == "failed"
    assert states["dbt_map_cust"] == "upstream_failed"
    assert states["__dag_run__"] == "failed"


def test_build_cosmos_dag_file_blocks_offload_and_dbt_group_when_partial(
    airflow_stubs: _Registry,
) -> None:
    m = _clean_mapping("MAP_FILE_LOAD", source_comp_type="FILE", with_ikm=False)
    prop = build_hierarchy_proposal(m, target_dialect="duckdb")
    assert prop.cosmos_dag_kind == "DbtTaskGroup"
    assert len(prop.offload_tasks) == 1

    err = ConversionDiagnostic.from_code(
        "ODI-GEN-011", source_artifact=m.artifact_id, message="No IKM exported"
    )
    dag = build_cosmos_dag_file(m, prop, conversion_status="PARTIAL", diagnostics=[err])
    ast.parse(dag.content)
    states = run_dag(dag.content, airflow_stubs)
    assert states["odi_fail_closed_guard"] == "failed"
    for nid, st in states.items():
        if nid not in ("odi_fail_closed_guard", "__dag_run__"):
            assert st == "upstream_failed", f"{nid} should be upstream_failed, got {st}"
    assert states["__dag_run__"] == "failed"


def test_cli_convert_blocked_fixture_emits_guarded_dag(
    odi_fixtures_dir: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    airflow_stubs: _Registry,
) -> None:
    xml = odi_fixtures_dir / "odi_single_mapping_join.xml"
    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt_proj"
    db = tmp_path / "state.db"

    assert main(["ingest", "--input", str(xml), "--out-ir", str(ir_dir), "--state-db", str(db)]) == 0
    assert (
        main(
            [
                "propose",
                "--ir-dir",
                str(ir_dir),
                "--out-proposal",
                str(prop_dir),
                "--target-dialect",
                "duckdb",
                "--state-db",
                str(db),
            ]
        )
        == 0
    )
    from signing_helpers import sign_proposal

    from odi2dbt.models.proposal import HierarchyProposal

    for pf in prop_dir.glob("*.yml"):
        prop = HierarchyProposal.from_yaml(pf)
        pf.write_text(sign_proposal(prop, ir_dir=ir_dir).to_yaml(), encoding="utf-8")
    capsys.readouterr()

    rc, payload = _run_convert(
        {"ir": ir_dir, "prop": prop_dir, "dbt": dbt_dir, "state": db}, capsys
    )
    assert rc == 1
    assert payload["result"] == "FAILED"
    assert payload["conversions"][0]["status"] == "PARTIAL"

    dags = list((dbt_dir / "airflow" / "dags").glob("dag_*.py"))
    assert len(dags) == 1
    dag_text = dags[0].read_text(encoding="utf-8")
    ast.parse(dag_text)
    assert "DbtDag(" not in dag_text
    assert "DbtTaskGroup(" in dag_text

    states = run_dag(dag_text, airflow_stubs)
    assert states["odi_fail_closed_guard"] == "failed"
    assert states["dbt_new_mapping"] == "upstream_failed"
    assert states["__dag_run__"] == "failed"
    msg = airflow_stubs.nodes["odi_fail_closed_guard"].kwargs["op_kwargs"]["message"]
    assert "ODI-GEN-007" in msg
    assert "ODI-GEN-011" in msg


def test_cli_convert_clean_mapping_keeps_unguarded_dbt_dag(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    m = _clean_mapping("MAP_OK")
    paths = _write_ir_and_approve(tmp_path, [m])
    rc, payload = _run_convert(paths, capsys)

    assert rc == 0
    assert payload["result"] == "OK"
    dag_text = (paths["dbt"] / "airflow" / "dags" / "dag_map_ok.py").read_text(encoding="utf-8")
    ast.parse(dag_text)
    assert "shared_staging_gate >> dbt_group" in dag_text
    assert "odi_fail_closed_guard" not in dag_text


def test_cli_convert_var_conflict_odi_gen_012_blocks_both_dags(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    airflow_stubs: _Registry,
) -> None:
    m_eu = _clean_mapping("MAP_EU", target_table="DIM_EU", resolved_vars={"#PRJ.REGION": "EU"})
    m_us = _clean_mapping("MAP_US", target_table="DIM_US", resolved_vars={"#PRJ.REGION": "US"})
    m_clean = _clean_mapping("MAP_INDEP", target_table="DIM_INDEP")
    paths = _write_ir_and_approve(tmp_path, [m_eu, m_us, m_clean])

    rc, payload = _run_convert(paths, capsys)
    assert rc == 1
    assert any(d["code"] == "ODI-GEN-012" for d in payload["diagnostics"])

    dags_dir = paths["dbt"] / "airflow" / "dags"
    for dag_name, group_id in (
        ("dag_map_eu.py", "dbt_map_eu"),
        ("dag_map_us.py", "dbt_map_us"),
    ):
        text = (dags_dir / dag_name).read_text(encoding="utf-8")
        ast.parse(text)
        assert "DbtDag(" not in text
        states = run_dag(text, airflow_stubs)
        assert states["odi_fail_closed_guard"] == "failed"
        assert states[group_id] == "upstream_failed"
        assert states["__dag_run__"] == "failed"

    indep_text = (dags_dir / "dag_map_indep.py").read_text(encoding="utf-8")
    assert "shared_staging_gate >> dbt_group" in indep_text
    assert "odi_fail_closed_guard" not in indep_text


def test_cli_convert_contested_target_odi_gen_008_blocks_both_dags(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    airflow_stubs: _Registry,
) -> None:
    m_one = _clean_mapping("MAP_ONE", target_table="DIM_SHARED")
    m_two = _clean_mapping("MAP_TWO", target_table="DIM_SHARED")
    paths = _write_ir_and_approve(tmp_path, [m_one, m_two])

    rc, payload = _run_convert(paths, capsys)
    assert rc == 1
    assert any(d["code"] == "ODI-GEN-008" for d in payload["diagnostics"])

    dags_dir = paths["dbt"] / "airflow" / "dags"
    for dag_name, group_id in (
        ("dag_map_one.py", "dbt_map_one"),
        ("dag_map_two.py", "dbt_map_two"),
    ):
        text = (dags_dir / dag_name).read_text(encoding="utf-8")
        ast.parse(text)
        assert "DbtDag(" not in text
        states = run_dag(text, airflow_stubs)
        assert states["odi_fail_closed_guard"] == "failed"
        assert states[group_id] == "upstream_failed"
        assert states["__dag_run__"] == "failed"


def test_cli_convert_path_escape_odi_sec_003_blocks_dag(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    airflow_stubs: _Registry,
) -> None:
    m = _clean_mapping("MAP_SEC", folder="SEC", target_table="DIM_SEC")
    paths = _write_ir_and_approve(tmp_path, [m])

    outside = tmp_path / "outside"
    outside.mkdir()
    marts_parent = paths["dbt"] / "models" / "marts"
    marts_parent.mkdir(parents=True)
    (marts_parent / "sec").symlink_to(outside)

    rc, payload = _run_convert(paths, capsys)
    assert rc == 1
    assert any(d["code"] == "ODI-SEC-003" for d in payload["diagnostics"])
    assert list(outside.iterdir()) == []

    dag_text = (paths["dbt"] / "airflow" / "dags" / "dag_map_sec.py").read_text(encoding="utf-8")
    ast.parse(dag_text)
    assert "DbtDag(" not in dag_text
    states = run_dag(dag_text, airflow_stubs)
    assert states["odi_fail_closed_guard"] == "failed"
    assert states["dbt_map_sec"] == "upstream_failed"
    assert states["__dag_run__"] == "failed"


def test_cli_convert_hybrid_fix_loop_updates_dag_guard_to_final_status(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    airflow_stubs: _Registry,
) -> None:
    m = _clean_mapping(
        "MAP_HYB",
        deploy_props={"HYBRID_TRIGGER": "<%=odiRef.getOption('MODE')%>"},
    )
    paths = _write_ir_and_approve(tmp_path, [m])
    monkeypatch.setattr(odi_cli, "find_dbt_executable", lambda _e=None: None)

    class _RepairableEngine:
        name = "fake-hybrid"

        def __init__(self, **_kwargs: Any) -> None:
            self._det = DeterministicOdiEngine()
            self._prop: Any = None

        def convert(self, mapping_ir: MappingIR, prop: Any, cfg: Any) -> ConversionResult:
            self._prop = prop
            res = self._det.convert(mapping_ir, prop, cfg)
            for gf in res.files:
                if Path(gf.relative_path).parts[:2] == ("models", "marts"):
                    gf.content += "\n-- TODO(odi2dbt): unresolved on first draft\n"
            res.status = "PARTIAL"
            res.diagnostics.append(
                ConversionDiagnostic.from_code(
                    "ODI-GEN-007",
                    source_artifact=mapping_ir.artifact_id,
                    message="Initial draft had TODO",
                )
            )
            return res

        def fix(
            self,
            mapping_ir: MappingIR,
            _prev: ConversionResult,
            _errors: list[ConversionDiagnostic],
            cfg: Any,
        ) -> ConversionResult:
            return self._det.convert(mapping_ir, self._prop, cfg)

    monkeypatch.setattr(odi_cli, "HybridLlmEngine", _RepairableEngine)
    rc_ok, payload_ok = _run_convert(paths, capsys, "--mode", "hybrid", "--max-fix-attempts", "2")
    assert rc_ok == 0
    assert payload_ok["conversions"][0]["status"] == "CONVERTED"
    dag_path = paths["dbt"] / "airflow" / "dags" / "dag_map_hyb.py"
    dag_ok = dag_path.read_text(encoding="utf-8")
    assert "shared_staging_gate >> dbt_group" in dag_ok
    assert "odi_fail_closed_guard" not in dag_ok

    class _StaysBrokenCompileEngine(_RepairableEngine):
        def convert(self, mapping_ir: MappingIR, prop: Any, cfg: Any) -> ConversionResult:
            self._prop = prop
            return self._det.convert(mapping_ir, prop, cfg)

        def fix(
            self,
            mapping_ir: MappingIR,
            previous_result: ConversionResult,
            _errors: list[ConversionDiagnostic],
            _cfg: Any,
        ) -> ConversionResult:
            return previous_result

    monkeypatch.setattr(odi_cli, "HybridLlmEngine", _StaysBrokenCompileEngine)
    monkeypatch.setattr(odi_cli, "find_dbt_executable", lambda _e=None: "/fake/dbt")
    monkeypatch.setattr(
        odi_cli,
        "_dbt_compile_fix_errors",
        lambda *_a, **_kw: [
            ConversionDiagnostic.from_code(
                "ODI-VAL-003",
                source_artifact=m.artifact_id,
                severity=ErrorSeverity.ERROR,
                message="Simulated dbt compile failure",
            )
        ],
    )
    rc_fail, payload_fail = _run_convert(
        paths, capsys, "--mode", "hybrid", "--max-fix-attempts", "1"
    )
    assert rc_fail == 1
    assert payload_fail["conversions"][0]["status"] == "PARTIAL"
    dag_fail = dag_path.read_text(encoding="utf-8")
    ast.parse(dag_fail)
    assert "DbtDag(" not in dag_fail
    states = run_dag(dag_fail, airflow_stubs)
    assert states["odi_fail_closed_guard"] == "failed"
    assert states["dbt_map_hyb"] == "upstream_failed"
    assert states["__dag_run__"] == "failed"
