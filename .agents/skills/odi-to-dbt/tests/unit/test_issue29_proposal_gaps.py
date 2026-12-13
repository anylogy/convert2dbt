from __future__ import annotations

import io
import json
import subprocess
import sys
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml
from signing_helpers import presigned_approve

import odi2dbt.cli as odi_cli
from odi2dbt.cli import main
from odi2dbt.convert.cosmos_emitter import build_cosmos_dag_file
from odi2dbt.convert.dbt_emitter import (
    build_dbt_project_scaffold_files,
    emit_files,
    render_template,
)
from odi2dbt.convert.dbt_packages import install_vendored_packages
from odi2dbt.convert.deterministic import DeterministicOdiEngine
from odi2dbt.convert.engine import ConversionResult, GeneratedFile
from odi2dbt.convert.expr_translator import TODO_MARKER
from odi2dbt.models.config import OverridesConfig, ProjectConfig
from odi2dbt.models.diagnostics import ErrorSeverity
from odi2dbt.models.ir import (
    AttributeIR,
    ComponentIR,
    ConnectionIR,
    CorpusManifest,
    KnowledgeModuleIR,
    MappingIR,
)
from odi2dbt.models.proposal import HierarchyProposal, ProposedModel
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal
from odi2dbt.state.ledger import StateLedger
from odi2dbt.validate.dbt_jinja import DbtJinjaRenderer, Relation
from odi2dbt.validate.dbt_validator import find_dbt_executable, validate_dbt_compile
from odi2dbt.validate.static_validator import validate_dbt_project_static

_IKM_TRUNC = KnowledgeModuleIR(
    km_type="IKM",
    name="IKM Oracle Insert",
    options={"TRUNCATE_TARGET_TABLE": "true", "FLOW_CONTROL": "false"},
)
_IKM_MERGE = KnowledgeModuleIR(
    km_type="IKM",
    name="IKM Oracle Incremental Update",
    options={"FLOW_CONTROL": "false"},
)
_IKM_INSERT_ONLY = KnowledgeModuleIR(
    km_type="IKM",
    name="IKM Oracle Incremental Update",
    options={"INSERT": "true", "UPDATE": "false", "FLOW_CONTROL": "false"},
)
_IKM_SCD2 = KnowledgeModuleIR(
    km_type="IKM",
    name="IKM Oracle Slowly Changing Dimension",
    integration_type="SLOWLY_CHANGING_DIMENSION",
)


def _attr(
    name: str,
    datatype: str | None = "NUMBER",
    length: int | None = 10,
    **kw: Any,
) -> AttributeIR:
    return AttributeIR(attr_id=f"id_{name}", name=name, datatype=datatype, length=length, **kw)


def _simple_mapping(
    name: str = "MAP_ORDERS",
    *,
    folder: str = "SALES",
    target_name: str = "DIM_ORDERS",
    target_table: str | None = None,
    activity_status: str = "UNKNOWN",
    with_ikm: bool = True,
) -> MappingIR:
    tbl = target_table or target_name
    return MappingIR(
        source_file=f"{name}.xml",
        source_sha256="a" * 64,
        project_name="PRJ",
        folder_name=folder,
        mapping_name=name,
        source_technologies=["oracle"],
        activity_status=activity_status,
        components=[
            ComponentIR(
                comp_id="SRC_1",
                name="SRC_ORDERS",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="RAW",
                table_name="ORDERS",
                attributes=[
                    _attr("ORD_ID", "NUMBER", 10, is_pk=True),
                    _attr("AMT", "NUMBER", 12, scale=2),
                ],
            ),
            ComponentIR(
                comp_id="TGT_1",
                name=target_name,
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW",
                table_name=tbl,
                attributes=[
                    _attr("ORD_ID", "NUMBER", 10, is_pk=True, expression="SRC_ORDERS.ORD_ID"),
                    _attr("AMT", "NUMBER", 12, scale=2, expression="SRC_ORDERS.AMT"),
                ],
                knowledge_modules=[_IKM_TRUNC] if with_ikm else [],
            ),
        ],
        connections=[
            ConnectionIR(from_comp="SRC_ORDERS", from_cp="OUT", to_comp=target_name, to_cp="IN"),
        ],
    )


def _multi_target_disjoint_mapping(
    *,
    target_load_order: list[str] | None = None,
    kms: tuple[KnowledgeModuleIR, KnowledgeModuleIR] = (_IKM_TRUNC, _IKM_TRUNC),
    target_tables: tuple[str, str] = ("TGT_A", "TGT_B"),
) -> MappingIR:
    return MappingIR(
        source_file="multi_disjoint.xml",
        source_sha256="b" * 64,
        project_name="PRJ",
        folder_name="DW",
        mapping_name="MAP_DISJOINT",
        source_technologies=["oracle"],
        target_load_order=list(target_load_order or []),
        components=[
            ComponentIR(
                comp_id="S1",
                name="SRC_A",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="RAW",
                table_name="SRC_A",
                attributes=[_attr("ID", "NUMBER", 10, is_pk=True), _attr("VAL", "NUMBER", 10)],
            ),
            ComponentIR(
                comp_id="F1",
                name="FIL_A",
                comp_type="FILTER",
                role="TRANSFORM",
                properties={"FILTER_CONDITION": "SRC_A.VAL > 0"},
            ),
            ComponentIR(
                comp_id="T1",
                name="TGT_A",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW",
                table_name=target_tables[0],
                attributes=[
                    _attr("ID", "NUMBER", 10, is_pk=True, expression="SRC_A.ID"),
                    _attr("VAL", "NUMBER", 10, expression="SRC_A.VAL"),
                ],
                knowledge_modules=[kms[0]],
            ),
            ComponentIR(
                comp_id="S2",
                name="SRC_B",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="RAW",
                table_name="SRC_B",
                attributes=[_attr("ID", "NUMBER", 10, is_pk=True), _attr("CODE", "VARCHAR2", 20)],
            ),
            ComponentIR(
                comp_id="F2",
                name="FIL_B",
                comp_type="FILTER",
                role="TRANSFORM",
                properties={"FILTER_CONDITION": "SRC_B.CODE IS NOT NULL"},
            ),
            ComponentIR(
                comp_id="T2",
                name="TGT_B",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW",
                table_name=target_tables[1],
                attributes=[
                    _attr("ID", "NUMBER", 10, is_pk=True, expression="SRC_B.ID"),
                    _attr("CODE", "VARCHAR2", 20, expression="SRC_B.CODE"),
                ],
                knowledge_modules=[kms[1]],
            ),
        ],
        connections=[
            ConnectionIR(from_comp="SRC_A", from_cp="OUT", to_comp="FIL_A", to_cp="IN"),
            ConnectionIR(from_comp="FIL_A", from_cp="OUT", to_comp="TGT_A", to_cp="IN"),
            ConnectionIR(from_comp="SRC_B", from_cp="OUT", to_comp="FIL_B", to_cp="IN"),
            ConnectionIR(from_comp="FIL_B", from_cp="OUT", to_comp="TGT_B", to_cp="IN"),
        ],
    )


def _fanout_shared_join_mapping(
    *,
    target_load_order: list[str] | None = None,
    second_target_direct: bool = False,
    extra_branch_source: bool = False,
) -> MappingIR:
    components = [
        ComponentIR(
            comp_id="S1",
            name="SRC_ORDERS",
            comp_type="DATASTORE",
            role="SOURCE",
            model_name="RAW",
            table_name="ORDERS",
            attributes=[
                _attr("ORD_ID", "NUMBER", 10, is_pk=True),
                _attr("CUST_ID", "NUMBER", 10),
                _attr("AMT", "NUMBER", 12, scale=2),
            ],
        ),
        ComponentIR(
            comp_id="S2",
            name="SRC_CUST",
            comp_type="DATASTORE",
            role="SOURCE",
            model_name="RAW",
            table_name="CUSTOMERS",
            attributes=[
                _attr("CUST_ID", "NUMBER", 10, is_pk=True),
                _attr("REGION", "VARCHAR2", 20),
            ],
        ),
        ComponentIR(
            comp_id="J1",
            name="JN_ORD_CUST",
            comp_type="JOIN",
            role="TRANSFORM",
            properties={"JOIN_CONDITION": "SRC_ORDERS.CUST_ID = SRC_CUST.CUST_ID"},
        ),
        ComponentIR(
            comp_id="FA",
            name="FIL_HIGH",
            comp_type="FILTER",
            role="TRANSFORM",
            properties={"FILTER_CONDITION": "SRC_ORDERS.AMT >= 100"},
        ),
        ComponentIR(
            comp_id="TA",
            name="FACT_HIGH",
            comp_type="DATASTORE",
            role="TARGET",
            model_name="DW",
            table_name="FACT_HIGH",
            attributes=[
                _attr("ORD_ID", "NUMBER", 10, is_pk=True, expression="SRC_ORDERS.ORD_ID"),
                _attr("REGION", "VARCHAR2", 20, expression="SRC_CUST.REGION"),
                _attr("AMT", "NUMBER", 12, scale=2, expression="SRC_ORDERS.AMT"),
            ],
            knowledge_modules=[_IKM_TRUNC],
        ),
    ]
    connections = [
        ConnectionIR(from_comp="SRC_ORDERS", from_cp="OUT", to_comp="JN_ORD_CUST", to_cp="IN1"),
        ConnectionIR(from_comp="SRC_CUST", from_cp="OUT", to_comp="JN_ORD_CUST", to_cp="IN2"),
        ConnectionIR(from_comp="JN_ORD_CUST", from_cp="OUT", to_comp="FIL_HIGH", to_cp="IN"),
        ConnectionIR(from_comp="FIL_HIGH", from_cp="OUT", to_comp="FACT_HIGH", to_cp="IN"),
    ]

    if extra_branch_source:
        components.extend(
            [
                ComponentIR(
                    comp_id="S3",
                    name="SRC_REGIONS",
                    comp_type="DATASTORE",
                    role="SOURCE",
                    model_name="REF",
                    table_name="REGIONS",
                    attributes=[
                        _attr("REGION", "VARCHAR2", 20, is_pk=True),
                        _attr("COUNTRY", "VARCHAR2", 20),
                    ],
                ),
                ComponentIR(
                    comp_id="J2",
                    name="JN_REGION",
                    comp_type="JOIN",
                    role="TRANSFORM",
                    properties={"JOIN_CONDITION": "SRC_CUST.REGION = SRC_REGIONS.REGION"},
                ),
                ComponentIR(
                    comp_id="TB",
                    name="FACT_ENRICHED",
                    comp_type="DATASTORE",
                    role="TARGET",
                    model_name="DW",
                    table_name="FACT_ENRICHED",
                    attributes=[
                        _attr("ORD_ID", "NUMBER", 10, is_pk=True, expression="SRC_ORDERS.ORD_ID"),
                        _attr("COUNTRY", "VARCHAR2", 20, expression="SRC_REGIONS.COUNTRY"),
                    ],
                    knowledge_modules=[_IKM_TRUNC],
                ),
            ]
        )
        connections.extend(
            [
                ConnectionIR(from_comp="JN_ORD_CUST", from_cp="OUT", to_comp="JN_REGION", to_cp="IN1"),
                ConnectionIR(from_comp="SRC_REGIONS", from_cp="OUT", to_comp="JN_REGION", to_cp="IN2"),
                ConnectionIR(from_comp="JN_REGION", from_cp="OUT", to_comp="FACT_ENRICHED", to_cp="IN"),
            ]
        )
    elif second_target_direct:
        components.append(
            ComponentIR(
                comp_id="TB",
                name="FACT_ALL",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW",
                table_name="FACT_ALL",
                attributes=[
                    _attr("ORD_ID", "NUMBER", 10, is_pk=True, expression="SRC_ORDERS.ORD_ID"),
                    _attr("REGION", "VARCHAR2", 20, expression="SRC_CUST.REGION"),
                ],
                knowledge_modules=[_IKM_TRUNC],
            )
        )
        connections.append(
            ConnectionIR(from_comp="JN_ORD_CUST", from_cp="OUT", to_comp="FACT_ALL", to_cp="IN")
        )
    else:
        components.extend(
            [
                ComponentIR(
                    comp_id="FB",
                    name="FIL_LOW",
                    comp_type="FILTER",
                    role="TRANSFORM",
                    properties={"FILTER_CONDITION": "SRC_ORDERS.AMT < 100"},
                ),
                ComponentIR(
                    comp_id="TB",
                    name="FACT_LOW",
                    comp_type="DATASTORE",
                    role="TARGET",
                    model_name="DW",
                    table_name="FACT_LOW",
                    attributes=[
                        _attr("ORD_ID", "NUMBER", 10, is_pk=True, expression="SRC_ORDERS.ORD_ID"),
                        _attr("REGION", "VARCHAR2", 20, expression="SRC_CUST.REGION"),
                        _attr("AMT", "NUMBER", 12, scale=2, expression="SRC_ORDERS.AMT"),
                    ],
                    knowledge_modules=[_IKM_TRUNC],
                ),
            ]
        )
        connections.extend(
            [
                ConnectionIR(from_comp="JN_ORD_CUST", from_cp="OUT", to_comp="FIL_LOW", to_cp="IN"),
                ConnectionIR(from_comp="FIL_LOW", from_cp="OUT", to_comp="FACT_LOW", to_cp="IN"),
            ]
        )

    return MappingIR(
        source_file="fanout_join.xml",
        source_sha256="c" * 64,
        project_name="PRJ",
        folder_name="DW",
        mapping_name="MAP_FANOUT_JOIN",
        source_technologies=["oracle"],
        target_load_order=list(target_load_order or []),
        components=components,
        connections=connections,
    )


def _run_cli_json(argv: list[str]) -> tuple[int, dict[str, Any]]:
    stdout_buf = io.StringIO()
    stderr_buf = io.StringIO()
    with redirect_stdout(stdout_buf), redirect_stderr(stderr_buf):
        rc = main(argv)
    raw = stdout_buf.getvalue().strip()
    return rc, (json.loads(raw) if raw else {})


def _write_ir_corpus(tmp_path: Path, mappings: list[MappingIR]) -> Path:
    ir_dir = tmp_path / "ir"
    (ir_dir / "mappings").mkdir(parents=True, exist_ok=True)
    (ir_dir / "packages").mkdir(parents=True, exist_ok=True)
    files: list[str] = []
    for idx, m in enumerate(mappings):
        fname = f"m_{idx}_{m.mapping_name.lower()}.json"
        (ir_dir / "mappings" / fname).write_text(m.model_dump_json(indent=2), encoding="utf-8")
        files.append(fname)
    (ir_dir / "manifest.json").write_text(
        CorpusManifest(run_id="r_test", files_parsed=len(mappings), mappings=files).model_dump_json(indent=2),
        encoding="utf-8",
    )
    return ir_dir


def _emit_project(
    dbt_dir: Path,
    mapping: MappingIR,
    proposal: HierarchyProposal,
    res: ConversionResult,
) -> Path:
    scaffold = build_dbt_project_scaffold_files(proposal, packages_mode="local")
    shared_files: list[GeneratedFile] = []
    for schema, sdata in sorted((res.shared.get("sources") or {}).items()):
        shared_files.append(
            GeneratedFile(
                relative_path=Path(f"models/staging/{schema}/_{schema}__sources.yml"),
                content=render_template("sources.yml.j2", **sdata),
                file_kind="source_yml",
            )
        )
    for folder, entries in sorted((res.shared.get("models") or {}).items()):
        if entries:
            shared_files.append(
                GeneratedFile(
                    relative_path=Path(f"models/marts/{folder}/_{folder}__models.yml"),
                    content=render_template("models.yml.j2", models=entries),
                    file_kind="schema_yml",
                )
            )
    emit_files(dbt_dir, [*scaffold, *res.files, *shared_files], force=True, source_artifact=mapping.artifact_id)
    install_vendored_packages(dbt_dir)
    return dbt_dir


def _sql(res: ConversionResult, stem: str) -> str:
    return next(f.content for f in res.files if Path(f.relative_path).stem == stem)


def _execute_models_duckdb(
    con: duckdb.DuckDBPyConnection,
    res: ConversionResult,
    mart_names: list[str],
) -> dict[str, list[tuple[Any, ...]]]:
    renderer = DbtJinjaRenderer(target_type="duckdb")
    sql_by_stem = {Path(f.relative_path).stem: f.content for f in res.files if f.file_kind == "sql_model"}

    def ref_rel(name: str) -> Relation:
        return Relation(None, None, name, quote=False)

    def src_rel(schema: str, table: str) -> Relation:
        return Relation(None, None, f"{schema}__{table}", quote=False)

    for prefix in ("stg_", "int_"):
        for stem, content in sorted(sql_by_stem.items()):
            if stem.startswith(prefix):
                rendered = renderer.render(
                    content,
                    this=ref_rel(stem),
                    is_incremental=False,
                    ref_resolver=ref_rel,
                    source_resolver=src_rel,
                )
                con.execute(f"create or replace view {stem} as {rendered.sql}")

    out: dict[str, list[tuple[Any, ...]]] = {}
    for mart in mart_names:
        rendered = renderer.render(
            sql_by_stem[mart],
            this=ref_rel(mart),
            is_incremental=False,
            ref_resolver=ref_rel,
            source_resolver=src_rel,
        )
        out[mart] = sorted(con.execute(rendered.sql).fetchall(), key=repr)
    return out


def test_dormant_proposal_sets_skip_flag_roundtrips_yaml_and_renders_markdown(tmp_path: Path) -> None:
    dormant = _simple_mapping("MAP_DORMANT_OLD", activity_status="DORMANT")
    prop = build_hierarchy_proposal(dormant, target_dialect="oracle")

    assert prop.status == "PROPOSED"
    assert prop.skip is True
    assert prop.skip_reason is not None and "SKIP_DORMANT" in prop.skip_reason
    assert any(m.layer == "marts" for m in prop.models)

    yml_path = tmp_path / "sales__map_dormant_old.yml"
    yml_path.write_text(prop.to_yaml(), encoding="utf-8")
    loaded = HierarchyProposal.from_yaml(yml_path)
    assert loaded.skip is True
    assert loaded.skip_reason == prop.skip_reason

    md = prop.to_markdown_tree(yml_path)
    assert "- **Skip:** `True`" in md
    assert "SKIP_DORMANT" in md
    assert "skip: false" in md

    for act in ("ACTIVE", "UNKNOWN"):
        prop_act = build_hierarchy_proposal(_simple_mapping("MAP_ACT", activity_status=act), target_dialect="oracle")
        assert prop_act.skip is False
        assert prop_act.skip_reason is None
        assert "**Skip:**" not in prop_act.to_markdown_tree()


def test_deterministic_engine_skips_when_proposal_skip_true_even_with_blockers() -> None:
    dormant = _simple_mapping("MAP_DORMANT_NO_IKM", activity_status="DORMANT", with_ikm=False)
    prop = build_hierarchy_proposal(dormant, target_dialect="duckdb")
    assert prop.skip is True
    assert any(m.review_blockers for m in prop.models if m.layer == "marts")

    res = DeterministicOdiEngine().convert(dormant, prop, ProjectConfig(target_dialect="duckdb"))
    assert res.status == "SKIPPED"
    assert res.files == []
    assert res.shared == {}
    assert [d.code for d in res.diagnostics] == ["ODI-ANA-008"]
    assert res.diagnostics[0].severity == ErrorSeverity.INFO


def test_cli_dormant_skip_requires_approval_then_emits_no_sql_or_dag(tmp_path: Path) -> None:
    dormant = _simple_mapping("MAP_OLD_REPORT", activity_status="DORMANT")
    ir_dir = _write_ir_corpus(tmp_path, [dormant])
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt_proj"
    state_db = tmp_path / "state.db"

    rc_prop, prop_out = _run_cli_json(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--out-proposal",
            str(prop_dir),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    assert rc_prop == 0
    assert prop_out["skip"] is True
    assert "SKIP_DORMANT" in prop_out["skip_reason"]
    prop_file = Path(prop_out["proposal_path"])

    rc_unapp, unapp_out = _run_cli_json(
        [
            "convert",
            "--proposal",
            str(prop_file),
            "--ir-dir",
            str(ir_dir),
            "--dbt-dir",
            str(dbt_dir),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    assert rc_unapp == 1
    assert unapp_out["conversions"][0]["status"] == "NOT_APPROVED"
    assert any(d["code"] == "ODI-GEN-010" for d in unapp_out["diagnostics"])

    rc_app, _ = _run_cli_json(
        presigned_approve([
            "approve", "--ir-dir", str(ir_dir),
            "--proposal",
            str(prop_file),
            "--note",
            "confirmed dormant",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ], principal="alice")
    )
    assert rc_app == 0

    rc_conv, conv_out = _run_cli_json(
        [
            "convert",
            "--proposal",
            str(prop_file),
            "--ir-dir",
            str(ir_dir),
            "--dbt-dir",
            str(dbt_dir),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    assert rc_conv == 0
    assert conv_out["result"] == "OK"
    assert conv_out["files_written"] == 0
    assert conv_out["cosmos_dags_emitted"] == 0
    assert conv_out["conversions"] == [
        {
            "artifact_id": dormant.artifact_id,
            "engine": "deterministic",
            "status": "SKIPPED",
            "files_emitted": 0,
            "diagnostics": 1,
        }
    ]
    assert not dbt_dir.exists() or list(dbt_dir.rglob("*.sql")) == []
    assert not (dbt_dir / "airflow" / "dags").exists()

    with StateLedger(state_db) as ledger:
        status = ledger.get_status_summary()
    assert any(c["artifact_id"] == dormant.artifact_id and c["status"] == "SKIPPED" for c in status["conversions"])


def test_cli_dormant_skip_coexists_with_active_same_target_and_can_be_overridden(tmp_path: Path) -> None:
    dormant = _simple_mapping("MAP_CUST_V1", target_name="DIM_CUSTOMER", activity_status="DORMANT")
    active = _simple_mapping("MAP_CUST_V2", target_name="DIM_CUSTOMER", activity_status="ACTIVE")
    ir_dir = _write_ir_corpus(tmp_path, [dormant, active])
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt_proj"
    state_db = tmp_path / "state.db"

    rc_prop, prop_out = _run_cli_json(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--out-proposal",
            str(prop_dir),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    assert rc_prop == 0
    by_map = {row["mapping"]: row for row in prop_out["proposals"]}
    assert by_map["MAP_CUST_V1"]["skip"] is True
    assert by_map["MAP_CUST_V2"]["skip"] is False

    rc_app, _ = _run_cli_json(
        presigned_approve([
            "approve", "--ir-dir", str(ir_dir),
            "--proposal",
            str(prop_dir),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ], principal="bob")
    )
    assert rc_app == 0

    rc_conv, conv_out = _run_cli_json(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--dbt-dir",
            str(dbt_dir),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    assert rc_conv == 0, conv_out
    assert conv_out["result"] == "OK"
    assert not any(d["code"] == "ODI-GEN-008" for d in conv_out["diagnostics"])
    status_by_id = {row["artifact_id"]: row["status"] for row in conv_out["conversions"]}
    assert status_by_id[dormant.artifact_id] == "SKIPPED"
    assert status_by_id[active.artifact_id] == "CONVERTED"
    assert conv_out["cosmos_dags_emitted"] == 1
    assert (dbt_dir / "airflow" / "dags" / "dag_map_cust_v2.py").is_file()
    assert not (dbt_dir / "airflow" / "dags" / "dag_map_cust_v1.py").exists()
    mart_sql = (dbt_dir / "models" / "marts" / "sales" / "dim_customer.sql").read_text(encoding="utf-8")
    assert "mapping=MAP_CUST_V2" in mart_sql
    selectors_yml = (dbt_dir / "selectors.yml").read_text(encoding="utf-8")
    assert "map_cust_v2" in selectors_yml
    assert "map_cust_v1" not in selectors_yml

    dormant_yml = Path(by_map["MAP_CUST_V1"]["proposal_path"])
    raw = yaml.safe_load(dormant_yml.read_text(encoding="utf-8"))
    raw["skip"] = False
    dormant_yml.write_text(yaml.safe_dump(raw, sort_keys=False), encoding="utf-8")
    rc_reapp, _ = _run_cli_json(
        presigned_approve([
            "approve", "--ir-dir", str(ir_dir),
            "--proposal",
            str(dormant_yml),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ], principal="bob")
    )
    assert rc_reapp == 0
    dbt_override_dir = tmp_path / "dbt_override"
    rc_optin, optin_out = _run_cli_json(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--dbt-dir",
            str(dbt_override_dir),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    assert rc_optin == 1 and any(d["code"] == "ODI-GEN-008" for d in optin_out["diagnostics"])

    solo_dir = tmp_path / "solo_prop"
    solo_dir.mkdir()
    solo_yml = solo_dir / dormant_yml.name
    solo_yml.write_text(dormant_yml.read_text(encoding="utf-8"), encoding="utf-8")
    dbt_solo = tmp_path / "dbt_solo"
    rc_solo, solo_out = _run_cli_json(
        [
            "convert",
            "--proposal",
            str(solo_yml),
            "--ir-dir",
            str(ir_dir),
            "--dbt-dir",
            str(dbt_solo),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    assert rc_solo == 0, solo_out
    assert solo_out["conversions"][0]["status"] == "CONVERTED"
    assert (dbt_solo / "models" / "marts" / "sales" / "dim_customer.sql").is_file()


def test_cli_dormant_skip_in_hybrid_mode_never_invokes_llm(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dormant = _simple_mapping("MAP_DORMANT_HYB", activity_status="DORMANT", with_ikm=False)
    ir_dir = _write_ir_corpus(tmp_path, [dormant])
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt_proj"
    state_db = tmp_path / "state.db"

    assert _run_cli_json(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--out-proposal",
            str(prop_dir),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )[0] == 0
    assert _run_cli_json(
        presigned_approve(["approve", "--ir-dir", str(ir_dir), "--proposal", str(prop_dir), "--state-db", str(state_db), "--format", "json"], principal="alice")
    )[0] == 0

    class _ExplodingLlm:
        def __init__(self, **_kw: Any) -> None:
            pass

        def convert(self, *_a: Any, **_kw: Any) -> Any:
            raise AssertionError("HybridLlmEngine must never be called for a skipped proposal")

    monkeypatch.setattr(odi_cli, "HybridLlmEngine", _ExplodingLlm)
    rc, conv_out = _run_cli_json(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--dbt-dir",
            str(dbt_dir),
            "--mode",
            "hybrid",
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    assert rc == 0, conv_out
    assert conv_out["conversions"][0]["status"] == "SKIPPED"
    assert conv_out["files_written"] == 0


def test_cli_end_to_end_real_xml_with_dormant_exec_log(odi_fixtures_dir: Path, tmp_path: Path) -> None:
    xml = odi_fixtures_dir / "odi_single_mapping_join.xml"
    exec_log = tmp_path / "snp_session.csv"
    exec_log.write_text("SESS_NAME,SESS_STATUS,SESS_BEG\nNew_Mapping,E,2026-01-10T01:00:00Z\n", encoding="utf-8")

    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt_proj"
    state_db = tmp_path / "state.db"

    rc_ing, ing = _run_cli_json(
        [
            "ingest",
            "--input",
            str(xml),
            "--exec-logs",
            str(exec_log),
            "--out-ir",
            str(ir_dir),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    assert rc_ing == 0
    assert ing["mappings"][0]["activity"] == "DORMANT"

    rc_ass, ass = _run_cli_json(
        ["assess", "--ir-dir", str(ir_dir), "--state-db", str(state_db), "--format", "json"]
    )
    assert rc_ass == 0
    assert ass["assessments"][0]["route"] == "SKIP_DORMANT"
    assert len(ass["dormant_pending_approval"]) == 1

    rc_prop, prop_out = _run_cli_json(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--out-proposal",
            str(prop_dir),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    assert rc_prop == 0
    assert prop_out["skip"] is True

    rc_app, _ = _run_cli_json(
        presigned_approve(["approve", "--ir-dir", str(ir_dir), "--proposal", str(prop_dir), "--state-db", str(state_db), "--format", "json"], principal="qa")
    )
    assert rc_app == 0

    rc_conv, conv = _run_cli_json(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--dbt-dir",
            str(dbt_dir),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    assert rc_conv == 0, conv
    assert conv["result"] == "OK"
    assert conv["conversions"][0]["status"] == "SKIPPED"
    assert conv["files_written"] == 0
    assert not dbt_dir.exists() or list(dbt_dir.rglob("*.sql")) == []


@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
def test_multi_target_load_order_honoured_in_proposal_sql_and_validation(
    tmp_path: Path, dialect: str
) -> None:
    mapping = MappingIR(
        source_file="tlo_three.xml",
        source_sha256="d" * 64,
        project_name="PRJ",
        folder_name="DW",
        mapping_name="MAP_THREE_TARGETS",
        source_technologies=["oracle"],
        target_load_order=["DW.tgt_a", "TGT_B", "tgt_c"],
        components=[
            ComponentIR(
                comp_id="S1",
                name="SRC_BASE",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="RAW",
                table_name="BASE",
                attributes=[
                    _attr("ID", "NUMBER", 10, is_pk=True),
                    _attr("AMT", "NUMBER", 12, scale=2),
                ],
            ),
            ComponentIR(
                comp_id="TC",
                name="TGT_C",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW",
                table_name="TGT_C",
                attributes=[_attr("ID", "NUMBER", 10, is_pk=True, expression="SRC_BASE.ID")],
                knowledge_modules=[_IKM_INSERT_ONLY],
            ),
            ComponentIR(
                comp_id="TA",
                name="TGT_A",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW",
                table_name="TGT_A",
                attributes=[_attr("ID", "NUMBER", 10, is_pk=True, expression="SRC_BASE.ID")],
                knowledge_modules=[_IKM_TRUNC],
            ),
            ComponentIR(
                comp_id="TB",
                name="TGT_B",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW",
                table_name="TGT_B",
                attributes=[
                    _attr("ID", "NUMBER", 10, is_pk=True, expression="SRC_BASE.ID"),
                    _attr("AMT", "NUMBER", 12, scale=2, expression="SRC_BASE.AMT"),
                ],
                knowledge_modules=[_IKM_MERGE],
            ),
        ],
        connections=[
            ConnectionIR(from_comp="SRC_BASE", from_cp="OUT", to_comp="TGT_C", to_cp="IN"),
            ConnectionIR(from_comp="SRC_BASE", from_cp="OUT", to_comp="TGT_A", to_cp="IN"),
            ConnectionIR(from_comp="SRC_BASE", from_cp="OUT", to_comp="TGT_B", to_cp="IN"),
        ],
    )
    prop = build_hierarchy_proposal(mapping, target_dialect=dialect)
    assert prop.target_load_order == ["tgt_a", "tgt_b", "tgt_c"]

    marts = [m for m in prop.models if m.layer == "marts"]
    assert [m.model_name for m in marts] == ["tgt_a", "tgt_b", "tgt_c"]
    assert all(m.review_blockers == [] for m in marts)
    assert "tgt_a" not in marts[0].upstream_refs
    assert "tgt_a" in marts[1].upstream_refs
    assert "tgt_b" in marts[2].upstream_refs

    md = prop.to_markdown_tree()
    assert "- **Target Load Order:** `tgt_a -> tgt_b -> tgt_c`" in md

    res = DeterministicOdiEngine().convert(mapping, prop, ProjectConfig(target_dialect=dialect))
    assert res.status == "CONVERTED", [d.to_row() for d in res.diagnostics]
    assert not any(d.severity == ErrorSeverity.ERROR for d in res.diagnostics)

    sql_a = _sql(res, "tgt_a")
    sql_b = _sql(res, "tgt_b")
    sql_c = _sql(res, "tgt_c")
    assert "-- depends_on:" not in sql_a
    assert "-- depends_on: {{ ref('tgt_a') }}" in sql_b
    assert "-- depends_on: {{ ref('tgt_b') }}" in sql_c
    assert "__unused" not in (sql_a + sql_b + sql_c)

    dbt_dir = _emit_project(tmp_path / dialect, mapping, prop, res)
    rep = validate_dbt_project_static(
        dbt_dir,
        target_dialect=dialect,
        mappings=[mapping],
        schema_freeze=True,
        explain=True,
    )
    assert rep.passed, [d.to_row() for d in rep.diagnostics]
    assert rep.static_status == "PASS"
    assert rep.schema_freeze_status == "PASS"
    assert rep.models_explained == 4

    if dialect == "duckdb" and find_dbt_executable() is not None:
        compile_rep = validate_dbt_compile(dbt_dir, offline_stubs=True, command="compile")
        assert compile_rep.passed, [d.to_row() for d in compile_rep.diagnostics]
        manifest = json.loads((dbt_dir / "target" / "manifest.json").read_text(encoding="utf-8"))
        nodes = manifest["nodes"]
        assert "model.odi_migrated.tgt_a" in nodes["model.odi_migrated.tgt_b"]["depends_on"]["nodes"]
        assert "model.odi_migrated.tgt_b" in nodes["model.odi_migrated.tgt_c"]["depends_on"]["nodes"]


def test_target_load_order_with_shared_fanout_int_model_validates_and_orders(tmp_path: Path) -> None:
    mapping = _fanout_shared_join_mapping(target_load_order=["FACT_LOW", "FACT_HIGH"])
    prop = build_hierarchy_proposal(mapping, target_dialect="oracle")

    assert prop.target_load_order == ["fact_low", "fact_high"]
    marts = [m for m in prop.models if m.layer == "marts"]
    assert [m.model_name for m in marts] == ["fact_low", "fact_high"]
    assert "fact_low" in marts[1].upstream_refs
    assert "int_dw__map_fanout_join" in marts[0].upstream_refs
    assert "int_dw__map_fanout_join" in marts[1].upstream_refs

    res = DeterministicOdiEngine().convert(mapping, prop, ProjectConfig(target_dialect="oracle"))
    assert res.status == "CONVERTED", [d.to_row() for d in res.diagnostics]
    assert "-- depends_on: {{ ref('fact_low') }}" in _sql(res, "fact_high")
    assert "-- depends_on:" not in _sql(res, "fact_low")

    dbt_dir = _emit_project(tmp_path / "ora", mapping, prop, res)
    rep = validate_dbt_project_static(dbt_dir, target_dialect="oracle", mappings=[mapping], explain=True)
    assert rep.passed, [d.to_row() for d in rep.diagnostics]


@pytest.mark.parametrize(
    ("case_id", "tlo", "overrides", "kms", "target_tables", "expected_substr"),
    [
        (
            "unknown_target",
            ["TGT_A", "GHOST_TARGET"],
            OverridesConfig(),
            (_IKM_TRUNC, _IKM_TRUNC),
            ("TGT_A", "TGT_B"),
            "GHOST_TARGET",
        ),
        (
            "duplicate_cyclic_target",
            ["TGT_A", "TGT_B", "TGT_A"],
            OverridesConfig(),
            (_IKM_TRUNC, _IKM_TRUNC),
            ("TGT_A", "TGT_B"),
            "duplicate target",
        ),
        (
            "incomplete_target_list",
            ["TGT_A"],
            OverridesConfig(),
            (_IKM_TRUNC, _IKM_TRUNC),
            ("TGT_A", "TGT_B"),
            "omits target component",
        ),
        (
            "ambiguous_table_name",
            ["SHARED_TBL", "TGT_B"],
            OverridesConfig(),
            (_IKM_TRUNC, _IKM_TRUNC),
            ("SHARED_TBL", "SHARED_TBL"),
            "ambiguous",
        ),
        (
            "colliding_dbt_model_names",
            ["TGT_A", "TGT_B"],
            OverridesConfig(),
            (_IKM_TRUNC, _IKM_TRUNC),
            ("SAME_MODEL", "SAME_MODEL"),
            "same dbt model",
        ),
        (
            "ephemeral_predecessor",
            ["TGT_A", "TGT_B"],
            OverridesConfig(materialization_overrides={"TGT_A": "ephemeral"}),
            (_IKM_TRUNC, _IKM_TRUNC),
            ("TGT_A", "TGT_B"),
            "ephemeral",
        ),
        (
            "scd2_snapshot_in_tlo",
            ["TGT_A", "TGT_B"],
            OverridesConfig(),
            (_IKM_SCD2, _IKM_TRUNC),
            ("TGT_A", "TGT_B"),
            "snapshot",
        ),
    ],
)
def test_target_load_order_unrepresentable_blocks_with_odi_gen_007_and_partial(
    tmp_path: Path,
    case_id: str,
    tlo: list[str],
    overrides: OverridesConfig,
    kms: tuple[KnowledgeModuleIR, KnowledgeModuleIR],
    target_tables: tuple[str, str],
    expected_substr: str,
) -> None:
    mapping = _multi_target_disjoint_mapping(
        target_load_order=tlo,
        kms=kms,
        target_tables=target_tables,
    )
    prop = build_hierarchy_proposal(mapping, target_dialect="duckdb", overrides=overrides)
    assert prop.target_load_order == []
    marts = [m for m in prop.models if m.layer == "marts"]
    assert marts, case_id
    assert all(any(expected_substr in b for b in m.review_blockers) for m in marts), [
        m.review_blockers for m in marts
    ]

    res = DeterministicOdiEngine().convert(
        mapping, prop, ProjectConfig(target_dialect="duckdb", overrides=overrides)
    )
    assert res.status == "PARTIAL"
    gen007 = [d for d in res.diagnostics if d.code == "ODI-GEN-007" and d.severity == ErrorSeverity.ERROR]
    assert len(gen007) == 1, [d.to_row() for d in res.diagnostics]
    assert expected_substr in gen007[0].message
    assert not any(d.code == "ODI-GEN-011" and "TARGET_LOAD_ORDER" in d.message for d in res.diagnostics)
    assert any(TODO_MARKER in f.content for f in res.files if f.file_kind == "sql_model")

    prop_cleared = prop.model_copy(
        update={
            "models": [
                m.model_copy(update={"review_blockers": []}) if m.layer == "marts" else m
                for m in prop.models
            ]
        }
    )
    res_cleared = DeterministicOdiEngine().convert(
        mapping, prop_cleared, ProjectConfig(target_dialect="duckdb", overrides=overrides)
    )
    assert res_cleared.status == "PARTIAL"
    assert any(d.code == "ODI-GEN-007" and expected_substr in d.message for d in res_cleared.diagnostics)

    dag = build_cosmos_dag_file(mapping, prop, conversion_status=res.status, diagnostics=res.diagnostics)
    assert "odi_fail_closed_guard" in dag.content
    assert "ODI-GEN-007" in dag.content

    dbt_dir = _emit_project(tmp_path / case_id, mapping, prop, res)
    rep = validate_dbt_project_static(dbt_dir, target_dialect="duckdb", mappings=[mapping], explain=False)
    assert rep.passed is False
    assert any(d.code == "ODI-VAL-004" for d in rep.diagnostics)


def test_target_load_order_cycle_with_existing_upstream_ref_blocks() -> None:
    mapping = _multi_target_disjoint_mapping(target_load_order=["TGT_A", "TGT_B"])
    prop = build_hierarchy_proposal(mapping, target_dialect="duckdb")
    cyclic_models = [
        m.model_copy(update={"upstream_refs": [*m.upstream_refs, "tgt_b"]})
        if m.model_name == "tgt_a"
        else m
        for m in prop.models
    ]
    cyclic_prop = prop.model_copy(update={"models": cyclic_models})
    res = DeterministicOdiEngine().convert(mapping, cyclic_prop, ProjectConfig(target_dialect="duckdb"))
    assert res.status == "PARTIAL"
    assert any(
        d.code == "ODI-GEN-007" and "cycle" in d.message.lower()
        for d in res.diagnostics
    )


def test_disjoint_multi_target_omits_int_model_and_slices_ctes_per_mart(tmp_path: Path) -> None:
    mapping = _multi_target_disjoint_mapping()
    prop = build_hierarchy_proposal(mapping, target_dialect="duckdb")

    assert not any(m.layer == "intermediate" for m in prop.models)
    assert not any(name.startswith("int_") for sel in prop.selectors for name in sel.models)
    marts_by_name = {m.model_name: m for m in prop.models if m.layer == "marts"}
    assert marts_by_name["tgt_a"].upstream_refs == ["stg_raw__src_a"]
    assert marts_by_name["tgt_b"].upstream_refs == ["stg_raw__src_b"]

    res = DeterministicOdiEngine().convert(mapping, prop, ProjectConfig(target_dialect="duckdb"))
    assert res.status == "CONVERTED", [d.to_row() for d in res.diagnostics]
    assert not any("intermediate" in Path(f.relative_path).parts for f in res.files)
    assert all("__unused" not in f.content for f in res.files)

    sql_a = _sql(res, "tgt_a")
    sql_b = _sql(res, "tgt_b")
    assert "stg_raw__src_a" in sql_a and "stg_raw__src_b" not in sql_a
    assert "fil_fil_a" in sql_a and "fil_fil_b" not in sql_a
    assert "stg_raw__src_b" in sql_b and "stg_raw__src_a" not in sql_b
    assert "fil_fil_b" in sql_b and "fil_fil_a" not in sql_b

    for dialect in ("duckdb", "oracle"):
        p_d = build_hierarchy_proposal(mapping, target_dialect=dialect)
        r_d = DeterministicOdiEngine().convert(mapping, p_d, ProjectConfig(target_dialect=dialect))
        dbt_dir = _emit_project(tmp_path / dialect, mapping, p_d, r_d)
        rep = validate_dbt_project_static(dbt_dir, target_dialect=dialect, mappings=[mapping], explain=True)
        assert rep.passed, (dialect, [d.to_row() for d in rep.diagnostics])

    con = duckdb.connect()
    con.execute("create table raw__src_a (ID DECIMAL(10,0), VAL DECIMAL(10,0))")
    con.execute("create table raw__src_b (ID DECIMAL(10,0), CODE VARCHAR)")
    con.executemany("insert into raw__src_a values (?, ?)", [(1, 10), (2, -5), (3, 25)])
    con.executemany("insert into raw__src_b values (?, ?)", [(10, "OK"), (20, None)])
    rows = _execute_models_duckdb(con, res, ["tgt_a", "tgt_b"])
    assert [(int(r[0]), int(r[1])) for r in rows["tgt_a"]] == [(1, 10), (3, 25)]
    assert [(int(r[0]), r[1]) for r in rows["tgt_b"]] == [(10, "OK")]


def test_fanout_shared_join_factors_shared_int_and_keeps_branch_ctes_isolated(tmp_path: Path) -> None:
    mapping = _fanout_shared_join_mapping()
    prop = build_hierarchy_proposal(mapping, target_dialect="duckdb")

    ints = [m for m in prop.models if m.layer == "intermediate"]
    assert len(ints) == 1
    int_name = ints[0].model_name
    assert ints[0].upstream_refs == ["stg_raw__customers", "stg_raw__orders"]
    marts = {m.model_name: m for m in prop.models if m.layer == "marts"}
    assert marts["fact_high"].upstream_refs == [int_name]
    assert marts["fact_low"].upstream_refs == [int_name]

    res = DeterministicOdiEngine().convert(mapping, prop, ProjectConfig(target_dialect="duckdb"))
    assert res.status == "CONVERTED", [d.to_row() for d in res.diagnostics]
    assert all("__unused" not in f.content for f in res.files)

    int_sql = _sql(res, int_name)
    high_sql = _sql(res, "fact_high")
    low_sql = _sql(res, "fact_low")
    assert "jn_jn_ord_cust" in int_sql
    assert "fil_high" not in int_sql and "fil_low" not in int_sql
    assert f"ref('{int_name}')" in high_sql
    assert "fil_fil_high" in high_sql and "fil_fil_low" not in high_sql and "jn_jn_ord_cust" not in high_sql
    assert f"ref('{int_name}')" in low_sql
    assert "fil_fil_low" in low_sql and "fil_fil_high" not in low_sql and "jn_jn_ord_cust" not in low_sql

    for dialect in ("duckdb", "oracle"):
        p_d = build_hierarchy_proposal(mapping, target_dialect=dialect)
        r_d = DeterministicOdiEngine().convert(mapping, p_d, ProjectConfig(target_dialect=dialect))
        dbt_dir = _emit_project(tmp_path / dialect, mapping, p_d, r_d)
        rep = validate_dbt_project_static(dbt_dir, target_dialect=dialect, mappings=[mapping], explain=True)
        assert rep.passed, (dialect, [d.to_row() for d in rep.diagnostics])

    con = duckdb.connect()
    con.execute("create table raw__orders (ORD_ID DECIMAL(10,0), CUST_ID DECIMAL(10,0), AMT DECIMAL(12,2))")
    con.execute("create table raw__customers (CUST_ID DECIMAL(10,0), REGION VARCHAR)")
    con.executemany("insert into raw__customers values (?, ?)", [(1, "EMEA"), (2, "APAC")])
    con.executemany("insert into raw__orders values (?, ?, ?)", [(101, 1, 250.00), (102, 2, 40.00)])
    rows = _execute_models_duckdb(con, res, ["fact_high", "fact_low"])
    assert [(int(r[0]), r[1], float(r[2])) for r in rows["fact_high"]] == [(101, "EMEA", 250.0)]
    assert [(int(r[0]), r[1], float(r[2])) for r in rows["fact_low"]] == [(102, "APAC", 40.0)]


def test_fanout_mixed_direct_and_branch_and_extra_source_validates_and_runs(tmp_path: Path) -> None:
    m_mixed = _fanout_shared_join_mapping(second_target_direct=True)
    p_mixed = build_hierarchy_proposal(m_mixed, target_dialect="duckdb")
    r_mixed = DeterministicOdiEngine().convert(m_mixed, p_mixed, ProjectConfig(target_dialect="duckdb"))
    assert r_mixed.status == "CONVERTED", [d.to_row() for d in r_mixed.diagnostics]
    assert all("__unused" not in f.content for f in r_mixed.files)
    assert "with " not in _sql(r_mixed, "fact_all").lower()
    assert "ref('int_dw__map_fanout_join')" in _sql(r_mixed, "fact_all")
    assert "fil_fil_high" in _sql(r_mixed, "fact_high")
    rep_m = validate_dbt_project_static(
        _emit_project(tmp_path / "mixed", m_mixed, p_mixed, r_mixed),
        target_dialect="duckdb",
        mappings=[m_mixed],
        explain=True,
    )
    assert rep_m.passed, [d.to_row() for d in rep_m.diagnostics]

    m_extra = _fanout_shared_join_mapping(extra_branch_source=True)
    p_extra = build_hierarchy_proposal(m_extra, target_dialect="duckdb")
    marts_extra = {m.model_name: m for m in p_extra.models if m.layer == "marts"}
    assert marts_extra["fact_enriched"].upstream_refs == ["int_dw__map_fanout_join", "stg_ref__regions"]
    assert marts_extra["fact_high"].upstream_refs == ["int_dw__map_fanout_join"]
    r_extra = DeterministicOdiEngine().convert(m_extra, p_extra, ProjectConfig(target_dialect="duckdb"))
    assert r_extra.status == "CONVERTED", [d.to_row() for d in r_extra.diagnostics]
    assert all("__unused" not in f.content for f in r_extra.files)
    rep_e = validate_dbt_project_static(
        _emit_project(tmp_path / "extra", m_extra, p_extra, r_extra),
        target_dialect="duckdb",
        mappings=[m_extra],
        explain=True,
    )
    assert rep_e.passed, [d.to_row() for d in rep_e.diagnostics]

    con = duckdb.connect()
    con.execute("create table raw__orders (ORD_ID DECIMAL(10,0), CUST_ID DECIMAL(10,0), AMT DECIMAL(12,2))")
    con.execute("create table raw__customers (CUST_ID DECIMAL(10,0), REGION VARCHAR)")
    con.execute("create table ref__regions (REGION VARCHAR, COUNTRY VARCHAR)")
    con.executemany("insert into raw__customers values (?, ?)", [(1, "EMEA")])
    con.executemany("insert into raw__orders values (?, ?, ?)", [(101, 1, 250.00)])
    con.executemany("insert into ref__regions values (?, ?)", [("EMEA", "TR")])
    rows = _execute_models_duckdb(con, r_extra, ["fact_high", "fact_enriched"])
    assert [(int(r[0]), r[1]) for r in rows["fact_enriched"]] == [(101, "TR")]


def test_legacy_proposal_with_unusable_int_model_never_emits_unused_placeholder() -> None:
    mapping = _multi_target_disjoint_mapping()
    prop = build_hierarchy_proposal(mapping, target_dialect="duckdb")
    legacy_int = ProposedModel(
        layer="intermediate",
        model_name="int_dw__map_disjoint",
        relative_path="models/intermediate/dw/int_dw__map_disjoint.sql",
        materialization="ephemeral",
        upstream_refs=["stg_raw__src_a", "stg_raw__src_b"],
    )
    legacy_prop = prop.model_copy(update={"models": [legacy_int, *prop.models]})
    res = DeterministicOdiEngine().convert(mapping, legacy_prop, ProjectConfig(target_dialect="duckdb"))
    assert res.status == "CONVERTED", [d.to_row() for d in res.diagnostics]
    assert not any("int_dw__map_disjoint" in str(f.relative_path) for f in res.files)
    assert all("__unused" not in f.content for f in res.files)


def test_snapshot_only_mapping_with_join_emits_no_unused_int_model() -> None:
    mapping = MappingIR(
        source_file="scd2_join.xml",
        source_sha256="e" * 64,
        project_name="PRJ",
        folder_name="DW",
        mapping_name="MAP_SCD2_JOIN",
        source_technologies=["oracle"],
        components=[
            ComponentIR(
                comp_id="S1",
                name="SRC_A",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="RAW",
                table_name="SRC_A",
                attributes=[_attr("ID", "NUMBER", 10, is_pk=True), _attr("NAME", "VARCHAR2", 40)],
            ),
            ComponentIR(
                comp_id="S2",
                name="SRC_B",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="RAW",
                table_name="SRC_B",
                attributes=[_attr("ID", "NUMBER", 10, is_pk=True), _attr("TIER", "VARCHAR2", 10)],
            ),
            ComponentIR(
                comp_id="J1",
                name="JN_AB",
                comp_type="JOIN",
                role="TRANSFORM",
                properties={"JOIN_CONDITION": "SRC_A.ID = SRC_B.ID"},
            ),
            ComponentIR(
                comp_id="T1",
                name="DIM_CUST",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW",
                table_name="DIM_CUST",
                attributes=[
                    _attr("ID", "NUMBER", 10, is_pk=True, scd_behavior="NATURAL_KEY", expression="SRC_A.ID"),
                    _attr("NAME", "VARCHAR2", 40, scd_behavior="ADD_ROW_ON_CHANGE", expression="SRC_A.NAME"),
                ],
                knowledge_modules=[_IKM_SCD2],
            ),
        ],
        connections=[
            ConnectionIR(from_comp="SRC_A", from_cp="OUT", to_comp="JN_AB", to_cp="IN1"),
            ConnectionIR(from_comp="SRC_B", from_cp="OUT", to_comp="JN_AB", to_cp="IN2"),
            ConnectionIR(from_comp="JN_AB", from_cp="OUT", to_comp="DIM_CUST", to_cp="IN"),
        ],
    )
    prop = build_hierarchy_proposal(mapping, target_dialect="duckdb")
    assert not any(m.layer == "intermediate" for m in prop.models)
    assert len(prop.snapshots) == 1
    assert prop.snapshots[0].upstream_ref.startswith("stg_")

    res = DeterministicOdiEngine().convert(mapping, prop, ProjectConfig(target_dialect="duckdb"))
    assert not any("intermediate" in Path(f.relative_path).parts for f in res.files)
    assert all("__unused" not in f.content for f in res.files)


def test_multi_sink_common_transforms_omits_int_and_validates(tmp_path: Path) -> None:
    mapping = MappingIR(
        source_file="two_sink.xml",
        source_sha256="f" * 64,
        project_name="PRJ",
        folder_name="DW",
        mapping_name="MAP_TWO_SINKS",
        source_technologies=["oracle"],
        components=[
            ComponentIR(
                comp_id="S1",
                name="SRC1",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="RAW",
                table_name="SRC1",
                attributes=[_attr("ID", "NUMBER", 10, is_pk=True), _attr("X", "NUMBER", 10)],
            ),
            ComponentIR(
                comp_id="S2",
                name="SRC2",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="RAW",
                table_name="SRC2",
                attributes=[_attr("ID", "NUMBER", 10, is_pk=True), _attr("Y", "NUMBER", 10)],
            ),
            ComponentIR(
                comp_id="E1",
                name="EXP1",
                comp_type="EXPRESSION",
                role="TRANSFORM",
                attributes=[_attr("X2", "NUMBER", 10, expression="SRC1.X + 1")],
            ),
            ComponentIR(
                comp_id="E2",
                name="EXP2",
                comp_type="EXPRESSION",
                role="TRANSFORM",
                attributes=[_attr("Y2", "NUMBER", 10, expression="SRC2.Y + 2")],
            ),
            ComponentIR(
                comp_id="JA",
                name="JOIN_A",
                comp_type="JOIN",
                role="TRANSFORM",
                properties={"JOIN_CONDITION": "SRC1.ID = SRC2.ID"},
            ),
            ComponentIR(
                comp_id="JB",
                name="JOIN_B",
                comp_type="JOIN",
                role="TRANSFORM",
                properties={"JOIN_CONDITION": "SRC1.ID = SRC2.ID"},
            ),
            ComponentIR(
                comp_id="TA",
                name="TGT_A",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW",
                table_name="TGT_A",
                attributes=[
                    _attr("ID", "NUMBER", 10, is_pk=True, expression="SRC1.ID"),
                    _attr("S", "NUMBER", 10, expression="EXP1.X2 + EXP2.Y2"),
                ],
                knowledge_modules=[_IKM_TRUNC],
            ),
            ComponentIR(
                comp_id="TB",
                name="TGT_B",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW",
                table_name="TGT_B",
                attributes=[
                    _attr("ID", "NUMBER", 10, is_pk=True, expression="SRC1.ID"),
                    _attr("D", "NUMBER", 10, expression="EXP1.X2 - EXP2.Y2"),
                ],
                knowledge_modules=[_IKM_TRUNC],
            ),
        ],
        connections=[
            ConnectionIR(from_comp="SRC1", from_cp="OUT", to_comp="EXP1", to_cp="IN"),
            ConnectionIR(from_comp="SRC2", from_cp="OUT", to_comp="EXP2", to_cp="IN"),
            ConnectionIR(from_comp="EXP1", from_cp="OUT", to_comp="JOIN_A", to_cp="IN1"),
            ConnectionIR(from_comp="EXP2", from_cp="OUT", to_comp="JOIN_A", to_cp="IN2"),
            ConnectionIR(from_comp="JOIN_A", from_cp="OUT", to_comp="TGT_A", to_cp="IN"),
            ConnectionIR(from_comp="EXP1", from_cp="OUT", to_comp="JOIN_B", to_cp="IN1"),
            ConnectionIR(from_comp="EXP2", from_cp="OUT", to_comp="JOIN_B", to_cp="IN2"),
            ConnectionIR(from_comp="JOIN_B", from_cp="OUT", to_comp="TGT_B", to_cp="IN"),
        ],
    )
    prop = build_hierarchy_proposal(mapping, target_dialect="duckdb")
    assert not any(m.layer == "intermediate" for m in prop.models)

    res = DeterministicOdiEngine().convert(mapping, prop, ProjectConfig(target_dialect="duckdb"))
    assert res.status == "CONVERTED", [d.to_row() for d in res.diagnostics]
    assert all("__unused" not in f.content for f in res.files)

    dbt_dir = _emit_project(tmp_path / "two_sink", mapping, prop, res)
    rep = validate_dbt_project_static(dbt_dir, target_dialect="duckdb", mappings=[mapping], explain=True)
    assert rep.passed, [d.to_row() for d in rep.diagnostics]


def test_direct_import_of_hierarchy_planner_has_no_circular_import() -> None:
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            "from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal; print(build_hierarchy_proposal.__name__)",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "build_hierarchy_proposal" in proc.stdout
