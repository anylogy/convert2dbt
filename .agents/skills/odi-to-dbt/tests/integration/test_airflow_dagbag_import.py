from __future__ import annotations

import atexit
import importlib.util
import io
import json
import os
import shutil
import subprocess
import tempfile
from contextlib import redirect_stdout
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
import yaml
from lxml import etree

from odi2dbt.cli import _merge_shared_yaml, main
from odi2dbt.convert.cosmos_emitter import build_cosmos_dag_file
from odi2dbt.convert.dbt_emitter import build_dbt_project_scaffold_files, emit_files
from odi2dbt.convert.dbt_packages import install_vendored_packages
from odi2dbt.convert.deterministic import DeterministicOdiEngine
from odi2dbt.models.config import ProjectConfig
from odi2dbt.models.ir import (
    AttributeIR,
    ComponentIR,
    KnowledgeModuleIR,
    MappingIR,
    PackageIR,
    PackageStepIR,
)
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal
from odi2dbt.validate.dbt_validator import find_dbt_executable

_MISSING_DEPS = [
    pkg for pkg in ("airflow", "cosmos") if importlib.util.find_spec(pkg) is None
]
pytestmark = pytest.mark.skipif(
    bool(_MISSING_DEPS) and os.environ.get("REQUIRE_AIRFLOW_DAGBAG") != "1",
    reason=(
        "Skipping Airflow DagBag import tests: missing "
        f"{', '.join(_MISSING_DEPS)} in current environment "
        "(install the runtime stack that requirements-runtime.lock.txt pins: "
        'RUNTIME_ONLY=1 scripts/install_offline.sh "$PWD/vendor/wheels" "$PWD/.venv").'
    ),
)

REPO_ROOT = Path(__file__).resolve().parents[5]
ODI_FIXTURES = REPO_ROOT / "tests" / "fixtures" / "odi"

DBT_OFFLINE_ENV = {
    **os.environ,
    "DO_NOT_TRACK": "1",
    "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    "DBT_VERSION_CHECK": "false",
}


def _load_dagbag(dag_folder: Path) -> Any:
    if "AIRFLOW_HOME" not in os.environ:
        temp_home = tempfile.mkdtemp(prefix="odi2dbt_airflow_home_")
        os.environ["AIRFLOW_HOME"] = temp_home
        atexit.register(shutil.rmtree, temp_home, True)
    os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
    os.environ.setdefault("AIRFLOW__CORE__UNIT_TEST_MODE", "True")
    os.environ.setdefault("AIRFLOW__COSMOS__ENABLE_CACHE", "False")

    import cosmos.settings
    from airflow.models import DagBag

    cosmos.settings.enable_cache = False
    return DagBag(dag_folder=str(dag_folder), include_examples=False)


def _require_dbt_exe() -> str:
    exe = find_dbt_executable(None)
    assert exe is not None, "dbt-core v1 executable is required to compile target/manifest.json"
    return exe


def _approve_proposals(
    proposals_dir: Path, ir_dir: Path, *, clear_blockers: bool = True
) -> None:
    from signing_helpers import sign_proposal

    from odi2dbt.models.proposal import HierarchyProposal

    for prop_file in sorted(proposals_dir.glob("*.yml")):
        prop = HierarchyProposal.from_yaml(prop_file)
        if clear_blockers:
            prop = prop.model_copy(
                update={"models": [m.model_copy(update={"review_blockers": [], "materialization": "table" if m.materialization == "unresolved" else m.materialization}) for m in prop.models]}
            )
        prop_file.write_text(sign_proposal(prop, ir_dir=ir_dir).to_yaml(), encoding="utf-8")


def _extract_single_mapping_xml(src_xml: Path, mapping_name: str, out_xml: Path) -> Path:
    parser = etree.XMLParser(resolve_entities=False, no_network=True, huge_tree=True)
    tree = etree.parse(str(src_xml), parser)
    root = tree.getroot()
    target_id: str | None = None
    for obj in root.findall("./Object[@class='com.sunopsis.dwg.dbobj.SnpMapping']"):
        name_el = obj.find("./Field[@name='Name']")
        if name_el is not None and (name_el.text or "").strip() == mapping_name:
            id_el = obj.find("./Field[@name='IMapping']")
            target_id = (id_el.text or "").strip() if id_el is not None else None
            break
    assert target_id is not None, f"Mapping {mapping_name!r} not found in {src_xml.name}"
    for obj in list(root.findall("./Object")):
        cls = obj.get("class", "")
        if cls.endswith(".SnpPackage") or cls.endswith(".SnpStep"):
            root.remove(obj)
        elif cls.endswith(".SnpMapping"):
            id_el = obj.find("./Field[@name='IMapping']")
            if id_el is None or (id_el.text or "").strip() != target_id:
                root.remove(obj)
    out_xml.write_bytes(etree.tostring(tree, xml_declaration=True, encoding="ISO-8859-1"))
    return out_xml


@dataclass(frozen=True)
class _Deployment:
    dbt_dir: Path
    dags_dir: Path
    profiles_yml: Path
    dbt_exe: str
    target_name: str = "dagbag"

    def convert_args(self) -> list[str]:
        return [
            "--dbt-dir",
            str(self.dbt_dir),
            "--airflow-dags-dir",
            str(self.dags_dir),
            "--airflow-dbt-project-path",
            str(self.dbt_dir),
            "--airflow-dbt-executable",
            self.dbt_exe,
            "--airflow-profiles-yml",
            str(self.profiles_yml),
            "--airflow-dbt-target",
            self.target_name,
        ]


def _deployment(work_dir: Path) -> _Deployment:
    return _Deployment(
        dbt_dir=work_dir / "deployed" / "dbt_project",
        dags_dir=work_dir / "deployed" / "airflow_dags",
        profiles_yml=work_dir / "deployed" / "dbt_profiles" / "profiles.yml",
        dbt_exe=os.path.abspath(_require_dbt_exe()),
    )


def _compile_dbt_manifest(deploy: _Deployment) -> str:
    profiles_dir = deploy.profiles_yml.parent
    profiles_dir.mkdir(parents=True, exist_ok=True)
    project_cfg = yaml.safe_load((deploy.dbt_dir / "dbt_project.yml").read_text(encoding="utf-8"))
    profile_name = str(project_cfg["profile"])
    assert profile_name == "corporate_dwh"
    deploy.profiles_yml.write_text(
        yaml.safe_dump(
            {
                profile_name: {
                    "target": deploy.target_name,
                    "outputs": {
                        deploy.target_name: {
                            "type": "duckdb",
                            "path": str(profiles_dir / "dagbag_test.duckdb"),
                            "schema": "dbt_target",
                            "threads": 1,
                        }
                    },
                }
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    base = ["--project-dir", str(deploy.dbt_dir), "--profiles-dir", str(profiles_dir)]
    deps = subprocess.run(
        [deploy.dbt_exe, "deps", *base],
        env=DBT_OFFLINE_ENV,
        capture_output=True,
        text=True,
        check=False,
    )
    assert deps.returncode == 0, f"dbt deps failed:\n{deps.stdout}\n{deps.stderr}"

    parse = subprocess.run(
        [deploy.dbt_exe, "parse", "--no-partial-parse", "--target", deploy.target_name, *base],
        env=DBT_OFFLINE_ENV,
        capture_output=True,
        text=True,
        check=False,
    )
    assert parse.returncode == 0, f"dbt parse failed:\n{parse.stdout}\n{parse.stderr}"
    assert (deploy.dbt_dir / "target" / "manifest.json").is_file()
    return profile_name


def _write_dag_manifests(deploy: _Deployment) -> dict[str, Any]:
    out = io.StringIO()
    with redirect_stdout(out):
        rc = main(
            ["dag-manifests", "--dbt-dir", str(deploy.dbt_dir), "--airflow-dags-dir",
             str(deploy.dags_dir), "--format", "json"]
        )
    report = json.loads(out.getvalue())
    assert rc == 0, f"dag-manifests found problems: {report['problems']}"
    return report


def _assert_staging_gate(dag: Any, group_prefix: str, *, reads: set[str]) -> None:
    assert not any(read in tid for tid in dag.task_ids for read in reads), dag.task_ids
    gate = dag.get_task("shared_staging_gate")
    assert type(gate).__name__ == "PythonSensor"
    group_roots = {
        tid for tid in dag.task_ids
        if tid.startswith(group_prefix) and not dag.get_task(tid).upstream_task_ids & {
            t for t in dag.task_ids if t.startswith(group_prefix)
        }
    }
    assert group_roots, (group_roots, gate.downstream_task_ids)
    assert group_roots <= gate.downstream_task_ids, (group_roots, gate.downstream_task_ids)


def _generated_dags(deploy: _Deployment) -> list[Path]:
    dag_files = sorted(deploy.dags_dir.glob("dag_*.py"))
    assert dag_files, f"No generated DAG files found in {deploy.dags_dir}"
    assert not (deploy.dags_dir / "airflow").exists()
    assert not (deploy.dbt_dir / "airflow").exists()
    for dag_file in dag_files:
        content = dag_file.read_text(encoding="utf-8")
        assert f"DBT_PROJECT_PATH = Path({str(deploy.dbt_dir)!r})" in content
        assert f"DBT_EXECUTABLE_PATH = {str(deploy.dbt_exe)!r}" in content
        assert f"PROFILES_YML_PATH = Path({str(deploy.profiles_yml)!r})" in content
        assert f"target_name={str(deploy.target_name)!r}" in content
        assert "/opt/airflow/" not in content
    return dag_files


def _convert_fixture(
    xml_path: Path,
    work_dir: Path,
    capsys: pytest.CaptureFixture[str],
    *,
    expect_clean: bool = True,
) -> _Deployment:
    ir_dir = work_dir / "ir"
    proposals_dir = work_dir / "proposals"
    state_db = work_dir / "state.db"
    deploy = _deployment(work_dir)

    rc_ingest = main(
        [
            "ingest",
            "--input",
            str(xml_path),
            "--out-ir",
            str(ir_dir),
            "--state-db",
            str(state_db),
        ]
    )
    assert rc_ingest == 0, capsys.readouterr()
    capsys.readouterr()

    rc_propose = main(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            "--out-proposal",
            str(proposals_dir),
            "--state-db",
            str(state_db),
        ]
    )
    assert rc_propose == 0, capsys.readouterr()
    capsys.readouterr()

    _approve_proposals(proposals_dir, ir_dir, clear_blockers=True)

    rc_convert = main(
        [
            "convert",
            "--proposal",
            str(proposals_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            *deploy.convert_args(),
            "--mode",
            "deterministic",
            "--packages-mode",
            "local",
            "--schema-freeze",
            "true",
            "--state-db",
            str(state_db),
        ]
    )
    out = capsys.readouterr()
    if expect_clean:
        assert rc_convert == 0, f"convert failed (rc={rc_convert}):\n{out.out}\n{out.err}"
    return deploy


def test_airflow_dagbag_imports_single_mapping_package_dbt_dag(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    deploy = _convert_fixture(ODI_FIXTURES / "odi_pkg_single_mapping.xml", tmp_path, capsys)
    _compile_dbt_manifest(deploy)
    _generated_dags(deploy)
    report = _write_dag_manifests(deploy)
    assert report["shared_staging_views"] == 1

    dagbag = _load_dagbag(deploy.dags_dir)
    assert dagbag.import_errors == {}
    assert set(dagbag.dags) == {"odi_new_package", "odi2dbt__shared_staging"}

    dag = dagbag.dags["odi_new_package"]
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert any("ogg_deployment_profile" in tid for tid in dag.task_ids), (
        f"Expected mart dbt task in odi_new_package, got task_ids={dag.task_ids!r}"
    )
    assert not any("int_copy_of_first_folder" in tid for tid in dag.task_ids), dag.task_ids
    _assert_staging_gate(
        dag, "dbt_new_package.", reads={"stg_testmodel__ogg_deployment_history"}
    )
    assert dagbag.dags["odi2dbt__shared_staging"].task_ids == ["build_shared_staging_views"]


def test_airflow_dagbag_imports_adwc_sales_fact_analysis_dbt_dag(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    standalone_xml = _extract_single_mapping_xml(
        ODI_FIXTURES / "odi_adwc_sample.xml",
        "MAP Load SALES FACT ANALYSIS",
        tmp_path / "sales_fact_analysis.xml",
    )
    deploy = _convert_fixture(standalone_xml, tmp_path / "work", capsys)
    _compile_dbt_manifest(deploy)
    _generated_dags(deploy)
    _write_dag_manifests(deploy)

    dagbag = _load_dagbag(deploy.dags_dir)
    assert dagbag.import_errors == {}
    assert set(dagbag.dags) == {"odi_map_load_sales_fact_analysis", "odi2dbt__shared_staging"}

    dag = dagbag.dags["odi_map_load_sales_fact_analysis"]
    assert any("sales_fact_analysis" in tid for tid in dag.task_ids), (
        "Expected sales_fact_analysis dbt task in odi_map_load_sales_fact_analysis, "
        f"got task_ids={dag.task_ids!r}"
    )


def test_airflow_dagbag_imports_bdc_offload_dbt_task_group(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    standalone_xml = _extract_single_mapping_xml(
        ODI_FIXTURES / "odi_etl_offload_bdc.xml",
        "MAP Load Customer Source Table from File",
        tmp_path / "bdc_customer_offload.xml",
    )
    deploy = _convert_fixture(standalone_xml, tmp_path / "work", capsys, expect_clean=False)
    _compile_dbt_manifest(deploy)
    _generated_dags(deploy)
    report = _write_dag_manifests(deploy)
    assert report["shared_staging_views"] == 0

    dagbag = _load_dagbag(deploy.dags_dir)
    assert dagbag.import_errors == {}
    expected_dag_id = "odi_map_load_customer_source_table_from_file"
    assert set(dagbag.dags) == {expected_dag_id}

    dag = dagbag.dags[expected_dag_id]
    offload_tasks = [tid for tid in dag.task_ids if tid.startswith("offload_")]
    assert offload_tasks, f"Expected offload pre-tasks in {expected_dag_id}"

    dbt_group_prefix = "dbt_map_load_customer_source_table_from_file."
    dbt_tasks = [tid for tid in dag.task_ids if tid.startswith(dbt_group_prefix)]
    assert dbt_tasks, (
        f"Expected Cosmos dbt tasks under {dbt_group_prefix!r}, got task_ids={dag.task_ids!r}"
    )
    for pre_id in offload_tasks:
        downstream = dag.get_task(pre_id).downstream_task_ids
        assert downstream & set(dbt_tasks), (
            f"Offload task {pre_id!r} has no downstream edge into {dbt_group_prefix!r}"
        )


def test_airflow_dagbag_imports_scd2_snapshot_and_aux_steps_task_group(
    tmp_path: Path,
) -> None:
    mapping = MappingIR(
        source_file="scd2.xml",
        source_sha256="a" * 64,
        folder_name="DW_SALES",
        mapping_name="MAP_LOAD_CUST_SCD2",
        package_name="PKG_CUST_SCD2",
        components=[
            ComponentIR(
                comp_id="1",
                name="CUST_CSV",
                comp_type="FILE",
                role="SOURCE",
                model_name="RAW_FILES",
                table_name="CUST_CSV",
                attributes=[
                    AttributeIR(attr_id="a1", name="CUST_ID", datatype="NUMBER"),
                    AttributeIR(attr_id="a2", name="CUST_NAME", datatype="VARCHAR2"),
                ],
            ),
            ComponentIR(
                comp_id="2",
                name="DIM_CUSTOMER",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW",
                table_name="DIM_CUSTOMER",
                attributes=[
                    AttributeIR(
                        attr_id="t1",
                        name="CUST_ID",
                        datatype="NUMBER",
                        is_pk=True,
                        scd_behavior="NATURAL_KEY",
                    ),
                    AttributeIR(
                        attr_id="t2",
                        name="CUST_NAME",
                        datatype="VARCHAR2",
                        scd_behavior="ADD_ROW_ON_CHANGE",
                    ),
                ],
                knowledge_modules=[
                    KnowledgeModuleIR(
                        km_type="IKM",
                        name="IKM Oracle Slowly Changing Dimension",
                        integration_type="SLOWLY_CHANGING_DIMENSION",
                    )
                ],
            ),
        ],
    )
    package = PackageIR(
        source_file="scd2.xml",
        source_sha256="a" * 64,
        folder_name="DW_SALES",
        package_name="PKG_CUST_SCD2",
        mapping_name="MAP_LOAD_CUST_SCD2",
        aux_steps=[PackageStepIR(step_id="1", name="SET_BATCH_DATE", step_type="VARIABLE")],
    )
    proposal = build_hierarchy_proposal(mapping, package=package, target_dialect="duckdb")
    result = DeterministicOdiEngine().convert(mapping, proposal, ProjectConfig(target_dialect="duckdb"))

    deploy = _deployment(tmp_path)
    scaffold = build_dbt_project_scaffold_files([proposal], packages_mode="local")
    shared_files, _, _ = _merge_shared_yaml([(proposal, mapping, result)])
    emit_files(deploy.dbt_dir, scaffold + result.files + shared_files)
    install_vendored_packages(deploy.dbt_dir)

    profile_name = _compile_dbt_manifest(deploy)
    dag_file = build_cosmos_dag_file(
        mapping,
        proposal,
        dbt_project_path=str(deploy.dbt_dir),
        dbt_executable_path=deploy.dbt_exe,
        profiles_yml_path=str(deploy.profiles_yml),
        profile_name=profile_name,
        target_name=deploy.target_name,
    )
    deploy.dags_dir.mkdir(parents=True)
    (deploy.dags_dir / Path(dag_file.relative_path).name).write_text(
        dag_file.content, encoding="utf-8"
    )
    _generated_dags(deploy)
    _write_dag_manifests(deploy)

    dagbag = _load_dagbag(deploy.dags_dir)
    assert dagbag.import_errors == {}
    assert set(dagbag.dags) == {"odi_pkg_cust_scd2"}

    dag = dagbag.dags["odi_pkg_cust_scd2"]
    assert {"offload_cust_csv_file", "aux_1_set_batch_date"} <= set(dag.task_ids)
    expected_dbt_tasks = {
        "dbt_pkg_cust_scd2.stg_raw_files__cust_csv_run",
        "dbt_pkg_cust_scd2.snp_dim_customer_snapshot",
    }
    assert expected_dbt_tasks <= set(dag.task_ids), (
        f"Expected Cosmos staging + snapshot tasks, got task_ids={dag.task_ids!r}"
    )
    for pre_id in ("offload_cust_csv_file", "aux_1_set_batch_date"):
        assert "dbt_pkg_cust_scd2.stg_raw_files__cust_csv_run" in dag.get_task(
            pre_id
        ).downstream_task_ids
