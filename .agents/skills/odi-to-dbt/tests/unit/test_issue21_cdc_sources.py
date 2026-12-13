from __future__ import annotations

import io
import json
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml
from pydantic import ValidationError
from signing_helpers import presigned_approve

from odi2dbt.cli import main
from odi2dbt.convert.dbt_emitter import (
    build_dbt_project_scaffold_files,
    emit_files,
    render_template,
)
from odi2dbt.convert.dbt_packages import install_vendored_packages
from odi2dbt.convert.deterministic import DeterministicOdiEngine
from odi2dbt.convert.engine import ConversionResult, GeneratedFile
from odi2dbt.convert.expr_translator import TODO_MARKER
from odi2dbt.models.config import CdcWatermarkOverride, OverridesConfig, ProjectConfig
from odi2dbt.models.diagnostics import ErrorSeverity
from odi2dbt.models.ir import (
    AttributeIR,
    ComponentIR,
    ConnectionIR,
    CorpusManifest,
    KnowledgeModuleIR,
    MappingIR,
)
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal
from odi2dbt.validate.dbt_jinja import DbtJinjaRenderer, Relation
from odi2dbt.validate.static_validator import validate_dbt_project_static

_IKM_INC_MERGE = KnowledgeModuleIR(
    km_type="IKM",
    name="IKM Oracle Incremental Update",
    options={"FLOW_CONTROL": "false"},
)
_IKM_APPEND = KnowledgeModuleIR(
    km_type="IKM",
    name="IKM SQL Control Append",
    options={"TRUNCATE": "false", "FLOW_CONTROL": "false"},
)
_IKM_TRUNC = KnowledgeModuleIR(
    km_type="IKM",
    name="IKM Oracle Insert",
    options={"TRUNCATE_TARGET_TABLE": "true", "FLOW_CONTROL": "false"},
)
_IKM_SCD2 = KnowledgeModuleIR(
    km_type="IKM",
    name="IKM Oracle Slowly Changing Dimension",
    integration_type="SLOWLY_CHANGING_DIMENSION",
)
_JKM_ORACLE = KnowledgeModuleIR(
    km_type="JKM",
    name="JKM Oracle Consistent",
    options={"JOURNALIZED_DATA_ONLY": "true"},
)


def _attr(
    name: str,
    datatype: str | None = "NUMBER",
    length: int | None = 10,
    **kw: Any,
) -> AttributeIR:
    return AttributeIR(attr_id=f"id_{name}", name=name, datatype=datatype, length=length, **kw)


def _cdc_mapping(
    *,
    source_kms: list[KnowledgeModuleIR] | None = None,
    source_props: dict[str, str] | None = None,
    target_kms: list[KnowledgeModuleIR] | None = None,
    watermark_name: str = "JRN_DATE",
    watermark_type: str = "TIMESTAMP",
    watermark_len: int | None = None,
    target_watermark_name: str | None = None,
    include_watermark_on_target: bool = True,
) -> MappingIR:
    tgt_wm = target_watermark_name or watermark_name
    tgt_attrs = [
        _attr("ORD_ID", "NUMBER", 10, is_pk=True, expression="SRC_ORDERS.ORD_ID"),
        _attr("AMT", "NUMBER", 12, scale=2, expression="SRC_ORDERS.AMT"),
    ]
    if include_watermark_on_target:
        tgt_attrs.append(
            _attr(
                tgt_wm,
                watermark_type,
                watermark_len,
                expression=f"SRC_ORDERS.{watermark_name}",
            )
        )
    return MappingIR(
        source_file="issue21_cdc.xml",
        source_sha256="c" * 64,
        project_name="SALES",
        folder_name="SALES_FLD",
        mapping_name="MAP_ORDERS_CDC",
        source_technologies=["oracle"],
        components=[
            ComponentIR(
                comp_id="SRC_ORDERS",
                name="SRC_ORDERS",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="OLTP",
                table_name="ORDERS",
                attributes=[
                    _attr("ORD_ID", "NUMBER", 10, is_pk=True),
                    _attr("AMT", "NUMBER", 12, scale=2),
                    _attr(watermark_name, watermark_type, watermark_len),
                ],
                properties=source_props or {},
                knowledge_modules=source_kms if source_kms is not None else [_JKM_ORACLE],
            ),
            ComponentIR(
                comp_id="T_ORDERS",
                name="T_ORDERS",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DWH",
                table_name="T_ORDERS",
                attributes=tgt_attrs,
                knowledge_modules=target_kms if target_kms is not None else [_IKM_INC_MERGE],
            ),
        ],
        connections=[
            ConnectionIR(
                from_comp="SRC_ORDERS",
                from_cp="OUTPUT1",
                to_comp="T_ORDERS",
                to_cp="INPUT1",
            )
        ],
    )


def _convert(
    mapping: MappingIR,
    *,
    overrides: OverridesConfig | None = None,
    dialect: str = "duckdb",
) -> tuple[Any, ConversionResult]:
    ov = overrides or OverridesConfig()
    proposal = build_hierarchy_proposal(mapping, target_dialect=dialect, overrides=ov)
    res = DeterministicOdiEngine().convert(
        mapping,
        proposal,
        ProjectConfig(target_dialect=dialect, overrides=ov),
    )
    return proposal, res


def _sql(res: ConversionResult, stem: str) -> str:
    return next(f.content for f in res.files if Path(f.relative_path).stem == stem)


def _emit_project(
    tmp_path: Path,
    mapping: MappingIR,
    proposal: Any,
    res: ConversionResult,
) -> Path:
    dbt_dir = tmp_path / "dbt_proj"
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


def _render_and_run_mart(
    con: duckdb.DuckDBPyConnection,
    res: ConversionResult,
    mart_name: str,
    *,
    is_incremental: bool,
) -> list[tuple[Any, ...]]:
    renderer = DbtJinjaRenderer(target_type="duckdb")
    sql_files = {Path(f.relative_path).stem: f.content for f in res.files if f.file_kind == "sql_model"}

    def ref_rel(name: str) -> Relation:
        return Relation(None, None, name, quote=False)

    def src_rel(schema: str, table: str) -> Relation:
        return Relation(None, None, f"{schema}__{table}", quote=False)

    for name, content in sorted(sql_files.items()):
        if name.startswith("stg_"):
            rendered = renderer.render(
                content,
                this=ref_rel(name),
                is_incremental=False,
                ref_resolver=ref_rel,
                source_resolver=src_rel,
            )
            con.execute(f"create or replace view {name} as {rendered.sql}")

    mart_rendered = renderer.render(
        sql_files[mart_name],
        this=ref_rel(mart_name),
        is_incremental=is_incremental,
        ref_resolver=ref_rel,
        source_resolver=src_rel,
    )
    return sorted(con.execute(mart_rendered.sql).fetchall(), key=repr)


def _run_cli_json(argv: list[str]) -> tuple[int, dict[str, Any]]:
    stdout_buf = io.StringIO()
    stderr_buf = io.StringIO()
    with redirect_stdout(stdout_buf), redirect_stderr(stderr_buf):
        rc = main(argv)
    raw = stdout_buf.getvalue().strip()
    return rc, (json.loads(raw) if raw else {})


@pytest.mark.parametrize("target_km", [_IKM_APPEND, _IKM_INC_MERGE], ids=["append", "merge"])
def test_jkm_cdc_source_without_override_is_blocked(tmp_path: Path, target_km: KnowledgeModuleIR) -> None:
    mapping = _cdc_mapping(target_kms=[target_km])
    proposal, res = _convert(mapping)
    mart_pm = next(m for m in proposal.models if m.layer == "marts")

    assert any("cdc_watermark_overrides" in b for b in mart_pm.review_blockers), mart_pm.review_blockers
    assert any(t.engine == "airbyte_cdc" for t in proposal.offload_tasks), proposal.offload_tasks
    assert res.status == "PARTIAL"
    errors = [d for d in res.diagnostics if d.severity == ErrorSeverity.ERROR]
    assert [d.code for d in errors] == ["ODI-GEN-006"], [d.to_row() for d in errors]
    assert "cdc_watermark_overrides" in errors[0].message

    mart_sql = _sql(res, "t_orders")
    assert TODO_MARKER in mart_sql
    assert "is_incremental()" not in mart_sql

    proposal_cleared = proposal.model_copy(
        update={
            "models": [
                m.model_copy(update={"review_blockers": []}) if m.layer == "marts" else m
                for m in proposal.models
            ]
        }
    )
    res_cleared = DeterministicOdiEngine().convert(
        mapping, proposal_cleared, ProjectConfig(target_dialect="duckdb")
    )
    assert res_cleared.status == "PARTIAL"
    assert any(d.code == "ODI-GEN-006" for d in res_cleared.diagnostics)
    assert TODO_MARKER in _sql(res_cleared, "t_orders")

    dbt_dir = _emit_project(tmp_path, mapping, proposal, res)
    rep = validate_dbt_project_static(dbt_dir, target_dialect="duckdb", mappings=[mapping], explain=True)
    assert rep.passed is False
    assert any(d.code == "ODI-VAL-004" for d in rep.diagnostics)


@pytest.mark.parametrize(
    ("source_kms", "source_props"),
    [
        (
            [KnowledgeModuleIR(km_type="LKM", name="LKM Oracle to Oracle", options={"JOURNALIZED_DATA_ONLY": "true"})],
            {},
        ),
        (
            [KnowledgeModuleIR(km_type="LKM", name="LKM SQL to Oracle", options={"JOURNALIZED_DATA_ONLY": "1"})],
            {},
        ),
        ([], {"JOURNALIZED_DATA_ONLY": "true"}),
    ],
    ids=["lkm_option_true", "lkm_option_1", "comp_property_true"],
)
def test_journalized_data_only_variants_without_override_are_blocked(
    source_kms: list[KnowledgeModuleIR],
    source_props: dict[str, str],
) -> None:
    mapping = _cdc_mapping(source_kms=source_kms, source_props=source_props, target_kms=[_IKM_APPEND])
    proposal, res = _convert(mapping)
    mart_pm = next(m for m in proposal.models if m.layer == "marts")

    assert any(t.engine == "airbyte_cdc" for t in proposal.offload_tasks)
    assert any("JOURNALIZED_DATA_ONLY" in b for b in mart_pm.review_blockers)
    assert res.status == "PARTIAL"
    assert any(d.code == "ODI-GEN-006" and d.severity == ErrorSeverity.ERROR for d in res.diagnostics)
    assert TODO_MARKER in _sql(res, "t_orders")


@pytest.mark.parametrize(
    ("target_km", "wm_name", "wm_type", "wm_len", "duck_type", "initial_rows", "delta_row"),
    [
        (
            _IKM_APPEND,
            "JRN_DATE",
            "TIMESTAMP",
            None,
            "TIMESTAMP",
            [(1, 10.0, "2026-01-01 00:00:00"), (2, 20.0, "2026-01-02 00:00:00")],
            (3, 30.0, "2026-01-03 00:00:00"),
        ),
        (
            _IKM_INC_MERGE,
            "JRN_DATE",
            "DATE",
            None,
            "TIMESTAMP",
            [(1, 10.0, "2026-01-01 00:00:00"), (2, 20.0, "2026-01-02 00:00:00")],
            (3, 30.0, "2026-01-03 00:00:00"),
        ),
        (
            _IKM_APPEND,
            "CDC_SEQ",
            "NUMBER",
            18,
            "DECIMAL(18, 0)",
            [(1, 10.0, 101), (2, 20.0, 102)],
            (3, 30.0, 103),
        ),
    ],
    ids=["append_timestamp", "merge_date", "append_numeric_seq"],
)
def test_cdc_source_with_watermark_override_filters_incrementally_in_duckdb(
    target_km: KnowledgeModuleIR,
    wm_name: str,
    wm_type: str,
    wm_len: int | None,
    duck_type: str,
    initial_rows: list[tuple[Any, ...]],
    delta_row: tuple[Any, ...],
) -> None:
    mapping = _cdc_mapping(
        target_kms=[target_km],
        watermark_name=wm_name,
        watermark_type=wm_type,
        watermark_len=wm_len,
    )
    ov = OverridesConfig(cdc_watermark_overrides={"SRC_ORDERS": wm_name})
    proposal, res = _convert(mapping, overrides=ov)
    mart_pm = next(m for m in proposal.models if m.layer == "marts")

    assert mart_pm.review_blockers == []
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert not any(d.severity == ErrorSeverity.ERROR for d in res.diagnostics)

    stg_sql = _sql(res, "stg_oltp__orders")
    mart_sql = _sql(res, "t_orders")
    assert "is_incremental()" not in stg_sql
    assert "{% if is_incremental() %}" in mart_sql
    assert "{{ this }}" in mart_sql
    assert f"max({wm_name})" in mart_sql
    assert TODO_MARKER not in mart_sql

    con = duckdb.connect()
    con.execute(f"create table oltp__orders (ORD_ID DECIMAL(10,0), AMT DECIMAL(12,2), {wm_name} {duck_type})")
    con.executemany("insert into oltp__orders values (?, ?, ?)", initial_rows)

    full_rows = _render_and_run_mart(con, res, "t_orders", is_incremental=False)
    assert len(full_rows) == 2

    con.execute(f"create table t_orders (ORD_ID DECIMAL(10,0), AMT DECIMAL(12,2), {wm_name} {duck_type})")
    empty_inc_rows = _render_and_run_mart(con, res, "t_orders", is_incremental=True)
    assert empty_inc_rows == full_rows

    con.executemany("insert into t_orders values (?, ?, ?)", empty_inc_rows)
    con.execute("insert into oltp__orders values (?, ?, ?)", delta_row)

    inc_rows = _render_and_run_mart(con, res, "t_orders", is_incremental=True)
    assert len(inc_rows) == 1
    assert int(inc_rows[0][0]) == 3


@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
@pytest.mark.parametrize("wm_type", ["TIMESTAMP", "DATE", "NUMBER"])
def test_cdc_watermark_model_validates_on_duckdb_and_oracle(
    tmp_path: Path, dialect: str, wm_type: str
) -> None:
    wm_len = 18 if wm_type == "NUMBER" else None
    mapping = _cdc_mapping(
        target_kms=[_IKM_INC_MERGE],
        watermark_name="JRN_DATE",
        watermark_type=wm_type,
        watermark_len=wm_len,
    )
    ov = OverridesConfig(cdc_watermark_overrides={"SRC_ORDERS": "JRN_DATE"})
    proposal, res = _convert(mapping, overrides=ov, dialect=dialect)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]

    dbt_dir = _emit_project(tmp_path, mapping, proposal, res)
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
    assert rep.models_explained == 2


def test_cdc_source_joined_with_non_cdc_dimension_inlines_ctes_and_filters_only_cdc(
    tmp_path: Path,
) -> None:
    mapping = MappingIR(
        source_file="cdc_join.xml",
        source_sha256="d" * 64,
        project_name="SALES",
        folder_name="SALES_FLD",
        mapping_name="MAP_CDC_JOIN",
        source_technologies=["oracle"],
        components=[
            ComponentIR(
                comp_id="SRC_ORDERS",
                name="SRC_ORDERS",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="OLTP",
                table_name="ORDERS",
                attributes=[
                    _attr("ORD_ID", "NUMBER", 10, is_pk=True),
                    _attr("CUST_ID", "NUMBER", 10),
                    _attr("JRN_DATE", "TIMESTAMP", None),
                ],
                knowledge_modules=[_JKM_ORACLE],
            ),
            ComponentIR(
                comp_id="DIM_CUST",
                name="DIM_CUST",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="REF",
                table_name="DIM_CUST",
                attributes=[
                    _attr("CUST_ID", "NUMBER", 10, is_pk=True),
                    _attr("CNAME", "VARCHAR2", 40),
                ],
            ),
            ComponentIR(
                comp_id="JN_ORD_CUST",
                name="JN_ORD_CUST",
                comp_type="JOIN",
                role="TRANSFORM",
                properties={"JOIN_CONDITION": "SRC_ORDERS.CUST_ID = DIM_CUST.CUST_ID"},
            ),
            ComponentIR(
                comp_id="T_ORDERS_ENRICHED",
                name="T_ORDERS_ENRICHED",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DWH",
                table_name="T_ORDERS_ENRICHED",
                attributes=[
                    _attr("ORD_ID", "NUMBER", 10, is_pk=True, expression="SRC_ORDERS.ORD_ID"),
                    _attr("CNAME", "VARCHAR2", 40, expression="DIM_CUST.CNAME"),
                    _attr("JRN_DATE", "TIMESTAMP", None, expression="SRC_ORDERS.JRN_DATE"),
                ],
                knowledge_modules=[_IKM_INC_MERGE],
            ),
        ],
        connections=[
            ConnectionIR(from_comp="SRC_ORDERS", from_cp="OUTPUT1", to_comp="JN_ORD_CUST", to_cp="INPUT1"),
            ConnectionIR(from_comp="DIM_CUST", from_cp="OUTPUT1", to_comp="JN_ORD_CUST", to_cp="INPUT2"),
            ConnectionIR(from_comp="JN_ORD_CUST", from_cp="OUTPUT1", to_comp="T_ORDERS_ENRICHED", to_cp="INPUT1"),
        ],
    )
    ov = OverridesConfig(cdc_watermark_overrides={"SRC_ORDERS": "JRN_DATE"})
    proposal, res = _convert(mapping, overrides=ov, dialect="duckdb")

    assert not any(m.layer == "intermediate" for m in proposal.models)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    mart_sql = _sql(res, "t_orders_enriched")
    assert mart_sql.count("{% if is_incremental() %}") == 1

    for dialect in ("duckdb", "oracle"):
        p_d, r_d = _convert(mapping, overrides=ov, dialect=dialect)
        dbt_dir = _emit_project(tmp_path / dialect, mapping, p_d, r_d)
        rep = validate_dbt_project_static(dbt_dir, target_dialect=dialect, mappings=[mapping], explain=True)
        assert rep.passed, (dialect, [d.to_row() for d in rep.diagnostics])

    con = duckdb.connect()
    con.execute("create table oltp__orders (ORD_ID DECIMAL(10,0), CUST_ID DECIMAL(10,0), JRN_DATE TIMESTAMP)")
    con.execute("create table ref__dim_cust (CUST_ID DECIMAL(10,0), CNAME VARCHAR)")
    con.executemany("insert into ref__dim_cust values (?, ?)", [(10, "Alice"), (20, "Bob")])
    con.executemany(
        "insert into oltp__orders values (?, ?, ?)",
        [(1, 10, "2026-01-01 00:00:00"), (2, 20, "2026-01-02 00:00:00")],
    )
    initial = _render_and_run_mart(con, res, "t_orders_enriched", is_incremental=False)
    assert [(int(r[0]), r[1]) for r in initial] == [(1, "Alice"), (2, "Bob")]

    con.execute("create table t_orders_enriched (ORD_ID DECIMAL(10,0), CNAME VARCHAR, JRN_DATE TIMESTAMP)")
    con.executemany("insert into t_orders_enriched values (?, ?, ?)", initial)
    con.execute("insert into oltp__orders values (3, 10, '2026-01-03 00:00:00')")
    delta = _render_and_run_mart(con, res, "t_orders_enriched", is_incremental=True)
    assert [(int(r[0]), r[1]) for r in delta] == [(3, "Alice")]


def test_renamed_target_watermark_column_passthrough_and_explicit_override(tmp_path: Path) -> None:
    mapping_direct = _cdc_mapping(
        target_kms=[_IKM_APPEND],
        watermark_name="JRN_DATE",
        target_watermark_name="LOADED_AT",
    )
    ov_direct = OverridesConfig(cdc_watermark_overrides={"SRC_ORDERS": "JRN_DATE"})
    prop_a, res_a = _convert(mapping_direct, overrides=ov_direct)
    assert res_a.status == "CONVERTED", [d.message for d in res_a.diagnostics]
    sql_a = _sql(res_a, "t_orders")
    assert "max(LOADED_AT)" in sql_a
    assert "JRN_DATE > (select max(LOADED_AT)" in sql_a
    rep_a = validate_dbt_project_static(
        _emit_project(tmp_path / "direct", mapping_direct, prop_a, res_a),
        target_dialect="duckdb",
        mappings=[mapping_direct],
        explain=True,
    )
    assert rep_a.passed, [d.to_row() for d in rep_a.diagnostics]

    mapping_exp = MappingIR(
        source_file="cdc_exp.xml",
        source_sha256="e" * 64,
        project_name="SALES",
        folder_name="SALES_FLD",
        mapping_name="MAP_CDC_EXP",
        source_technologies=["oracle"],
        components=[
            ComponentIR(
                comp_id="SRC_ORDERS",
                name="SRC_ORDERS",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="OLTP",
                table_name="ORDERS",
                attributes=[
                    _attr("ORD_ID", "NUMBER", 10, is_pk=True),
                    _attr("JRN_DATE", "TIMESTAMP", None),
                ],
                knowledge_modules=[_JKM_ORACLE],
            ),
            ComponentIR(
                comp_id="EXP_META",
                name="EXP_META",
                comp_type="EXPRESSION",
                role="TRANSFORM",
                attributes=[
                    _attr("AUDIT_TS", "TIMESTAMP", None, expression="SRC_ORDERS.JRN_DATE"),
                ],
            ),
            ComponentIR(
                comp_id="T_ORDERS",
                name="T_ORDERS",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DWH",
                table_name="T_ORDERS",
                attributes=[
                    _attr("ORD_ID", "NUMBER", 10, is_pk=True, expression="SRC_ORDERS.ORD_ID"),
                    _attr("AUDIT_TS", "TIMESTAMP", None, expression="EXP_META.AUDIT_TS"),
                ],
                knowledge_modules=[_IKM_INC_MERGE],
            ),
        ],
        connections=[
            ConnectionIR(from_comp="SRC_ORDERS", from_cp="OUTPUT1", to_comp="EXP_META", to_cp="INPUT1"),
            ConnectionIR(from_comp="EXP_META", from_cp="OUTPUT1", to_comp="T_ORDERS", to_cp="INPUT1"),
        ],
    )
    _, res_missing_tgt = _convert(
        mapping_exp, overrides=OverridesConfig(cdc_watermark_overrides={"SRC_ORDERS": "JRN_DATE"})
    )
    assert res_missing_tgt.status == "PARTIAL"
    assert any(d.code == "ODI-GEN-006" for d in res_missing_tgt.diagnostics)

    ov_explicit = OverridesConfig(
        cdc_watermark_overrides={
            "SRC_ORDERS": CdcWatermarkOverride(source_column="JRN_DATE", target_column="AUDIT_TS")
        }
    )
    prop_b, res_b = _convert(mapping_exp, overrides=ov_explicit, dialect="oracle")
    assert res_b.status == "CONVERTED", [d.message for d in res_b.diagnostics]
    sql_b = _sql(res_b, "t_orders")
    assert "max(AUDIT_TS)" in sql_b
    assert "JRN_DATE > (select max(AUDIT_TS)" in sql_b
    rep_b = validate_dbt_project_static(
        _emit_project(tmp_path / "explicit", mapping_exp, prop_b, res_b),
        target_dialect="oracle",
        mappings=[mapping_exp],
        explain=True,
    )
    assert rep_b.passed, [d.to_row() for d in rep_b.diagnostics]


def test_cdc_watermark_override_key_precedence_and_case_insensitivity() -> None:
    mapping = _cdc_mapping(target_kms=[_IKM_APPEND])
    ov = OverridesConfig(
        cdc_watermark_overrides={
            "ORDERS": "ORD_ID",
            "SRC_ORDERS": "AMT",
            "sales_fld/map_orders_cdc/src_orders": "jrn_date",
        }
    )
    _, res = _convert(mapping, overrides=ov)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    mart_sql = _sql(res, "t_orders")
    assert "max(JRN_DATE)" in mart_sql
    assert "max(AMT)" not in mart_sql


def test_cdc_non_incremental_target_is_blocked_until_materialization_overridden() -> None:
    mapping = _cdc_mapping(target_kms=[_IKM_TRUNC])
    ov = OverridesConfig(cdc_watermark_overrides={"SRC_ORDERS": "JRN_DATE"})
    proposal, res = _convert(mapping, overrides=ov)
    mart_pm = next(m for m in proposal.models if m.layer == "marts")

    assert any("incremental" in b.lower() for b in mart_pm.review_blockers)
    assert res.status == "PARTIAL"
    assert any(d.code == "ODI-GEN-006" and "incremental" in d.message.lower() for d in res.diagnostics)

    ov_inc = OverridesConfig(
        cdc_watermark_overrides={"SRC_ORDERS": "JRN_DATE"},
        materialization_overrides={"T_ORDERS": "incremental:append"},
    )
    prop_ok, res_ok = _convert(mapping, overrides=ov_inc)
    assert next(m for m in prop_ok.models if m.layer == "marts").review_blockers == []
    assert res_ok.status == "CONVERTED", [d.message for d in res_ok.diagnostics]
    assert "{% if is_incremental() %}" in _sql(res_ok, "t_orders")


def test_cdc_missing_source_or_target_watermark_column_blocks_fail_closed() -> None:
    mapping = _cdc_mapping(target_kms=[_IKM_APPEND])
    prop_bad_src, res_bad_src = _convert(
        mapping, overrides=OverridesConfig(cdc_watermark_overrides={"SRC_ORDERS": "NO_SUCH_COL"})
    )
    assert next(m for m in prop_bad_src.models if m.layer == "marts").review_blockers
    assert res_bad_src.status == "PARTIAL"
    assert any(d.code == "ODI-GEN-006" and "NO_SUCH_COL" in d.message for d in res_bad_src.diagnostics)

    mapping_no_tgt_wm = _cdc_mapping(target_kms=[_IKM_APPEND], include_watermark_on_target=False)
    prop_no_tgt, res_no_tgt = _convert(
        mapping_no_tgt_wm, overrides=OverridesConfig(cdc_watermark_overrides={"SRC_ORDERS": "JRN_DATE"})
    )
    assert next(m for m in prop_no_tgt.models if m.layer == "marts").review_blockers
    assert res_no_tgt.status == "PARTIAL"
    assert any(d.code == "ODI-GEN-006" and "not present on target" in d.message for d in res_no_tgt.diagnostics)

    _, res_bad_tgt = _convert(
        mapping,
        overrides=OverridesConfig(
            cdc_watermark_overrides={
                "SRC_ORDERS": CdcWatermarkOverride(source_column="JRN_DATE", target_column="MISSING_COL")
            }
        ),
    )
    assert res_bad_tgt.status == "PARTIAL"
    assert any(d.code == "ODI-GEN-006" and "MISSING_COL" in d.message for d in res_bad_tgt.diagnostics)


def test_cdc_source_feeding_scd2_snapshot_emits_odi_gen_006() -> None:
    mapping = _cdc_mapping(target_kms=[_IKM_SCD2])
    ov = OverridesConfig(cdc_watermark_overrides={"SRC_ORDERS": "JRN_DATE"})
    _, res = _convert(mapping, overrides=ov)
    assert res.status == "PARTIAL"
    codes = {d.code for d in res.diagnostics if d.severity == ErrorSeverity.ERROR}
    assert {"ODI-GEN-003", "ODI-GEN-006"} <= codes


@pytest.mark.parametrize(
    "payload",
    [
        {"cdc_watermark_overrides": {"": "JRN_DATE"}},
        {"cdc_watermark_overrides": {"SRC_ORDERS": ""}},
        {"cdc_watermark_overrides": {"SRC_ORDERS": "JRN_DATE; DROP TABLE x"}},
        {"cdc_watermark_overrides": {"SRC_ORDERS": "JRN_DATE", "src_orders": "AMT"}},
        {"cdc_watermark_overrides": {"SRC_ORDERS": {"source_column": "1BAD"}}},
        {"cdc_watermark_overrides": {"SRC_ORDERS": {"source_column": "JRN_DATE", "target_column": "A B"}}},
        {"cdc_watermark_overrides": {"SRC_ORDERS": {"source_column": "JRN_DATE", "unknown_key": "X"}}},
    ],
)
def test_overrides_config_rejects_invalid_cdc_watermark_entries(payload: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        OverridesConfig.model_validate(payload)


@pytest.mark.parametrize(
    ("source_kms", "source_props"),
    [
        ([], {}),
        (
            [KnowledgeModuleIR(km_type="LKM", name="LKM SQL to Oracle", options={"JOURNALIZED_DATA_ONLY": "false"})],
            {"JOURNALIZED_DATA_ONLY": "false"},
        ),
    ],
    ids=["plain_source", "explicit_false_journalized"],
)
def test_non_cdc_source_is_unchanged(
    source_kms: list[KnowledgeModuleIR],
    source_props: dict[str, str],
) -> None:
    mapping = _cdc_mapping(source_kms=source_kms, source_props=source_props, target_kms=[_IKM_INC_MERGE])
    proposal, res = _convert(mapping)
    mart_pm = next(m for m in proposal.models if m.layer == "marts")

    assert mart_pm.review_blockers == []
    assert not any(t.engine == "airbyte_cdc" for t in proposal.offload_tasks)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert not any(d.severity == ErrorSeverity.ERROR for d in res.diagnostics)
    assert "is_incremental()" not in _sql(res, "t_orders")
    assert TODO_MARKER not in _sql(res, "t_orders")


def test_cli_propose_convert_validate_cdc_workflow(tmp_path: Path) -> None:
    mapping = _cdc_mapping(target_kms=[_IKM_APPEND])
    ir_dir = tmp_path / "ir"
    (ir_dir / "mappings").mkdir(parents=True)
    (ir_dir / "mappings" / "m_cdc.json").write_text(mapping.model_dump_json(), encoding="utf-8")
    (ir_dir / "manifest.json").write_text(
        CorpusManifest(run_id="r1", mappings=["m_cdc.json"]).model_dump_json(),
        encoding="utf-8",
    )
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt_out"
    state_db = tmp_path / "state.db"

    rc, _ = _run_cli_json(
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
    assert rc == 0
    prop_file = next(prop_dir.glob("*.yml"))
    prop_data = yaml.safe_load(prop_file.read_text(encoding="utf-8"))
    mart_entry = next(m for m in prop_data["models"] if m["layer"] == "marts")
    assert any("cdc_watermark_overrides" in b for b in mart_entry["review_blockers"])

    rc_app1, _ = _run_cli_json(
        presigned_approve([
            "approve", "--ir-dir", str(ir_dir),
            "--proposal",
            str(prop_dir),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ], principal="reviewer")
    )
    assert rc_app1 == 0
    rc_bad, conv_bad = _run_cli_json(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            "--dbt-dir",
            str(dbt_dir),
            "--mode",
            "deterministic",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    assert rc_bad == 1
    assert conv_bad["conversions"][0]["status"] == "PARTIAL"
    assert any(d["code"] == "ODI-GEN-006" for d in conv_bad["diagnostics"])

    overrides_file = tmp_path / "overrides.yml"
    overrides_file.write_text(
        yaml.safe_dump({"cdc_watermark_overrides": {"SALES_FLD/MAP_ORDERS_CDC/SRC_ORDERS": "JRN_DATE"}}),
        encoding="utf-8",
    )
    rc_p2, _ = _run_cli_json(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--out-proposal",
            str(prop_dir),
            "--target-dialect",
            "duckdb",
            "--overrides",
            str(overrides_file),
            "--force",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    assert rc_p2 == 0
    prop_data2 = yaml.safe_load(prop_file.read_text(encoding="utf-8"))
    mart_entry2 = next(m for m in prop_data2["models"] if m["layer"] == "marts")
    assert mart_entry2["review_blockers"] == []
    rc_app2, _ = _run_cli_json(
        presigned_approve([
            "approve", "--ir-dir", str(ir_dir),
            "--proposal",
            str(prop_dir),
            "--overrides",
            str(overrides_file),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ], principal="reviewer")
    )
    assert rc_app2 == 0

    dbt_dir2 = tmp_path / "dbt_ok"
    rc_ok, conv_ok = _run_cli_json(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            "--dbt-dir",
            str(dbt_dir2),
            "--overrides",
            str(overrides_file),
            "--mode",
            "deterministic",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    assert rc_ok == 0, conv_ok
    assert conv_ok["conversions"][0]["status"] == "CONVERTED"
    mart_file = dbt_dir2 / "models" / "marts" / "sales_fld" / "t_orders.sql"
    mart_text = mart_file.read_text(encoding="utf-8")
    assert "{% if is_incremental() %}" in mart_text
    assert "{{ this }}" in mart_text

    rep = validate_dbt_project_static(dbt_dir2, target_dialect="duckdb", mappings=[mapping], explain=True)
    assert rep.passed, [d.to_row() for d in rep.diagnostics]
