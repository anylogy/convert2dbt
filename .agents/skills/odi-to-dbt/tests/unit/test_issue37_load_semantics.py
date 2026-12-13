from __future__ import annotations

import datetime as dt
import re
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
import pytest
import sqlglot
from pydantic import ValidationError
from sqlglot.errors import ErrorLevel

from odi2dbt.convert.dbt_emitter import (
    build_dbt_project_scaffold_files,
    emit_files,
    render_template,
)
from odi2dbt.convert.dbt_packages import install_vendored_packages
from odi2dbt.convert.deterministic import DeterministicOdiEngine
from odi2dbt.convert.dialects import OdiOracleDialect, OracleExadata19c, resolve_target_datatype
from odi2dbt.convert.engine import ConversionResult, GeneratedFile
from odi2dbt.convert.expr_translator import TODO_MARKER, translate_odi_expression
from odi2dbt.ingest.normalizer import normalize_document
from odi2dbt.ingest.xml_loader import load_odi_xml
from odi2dbt.models.config import OverridesConfig, ProjectConfig
from odi2dbt.models.diagnostics import ErrorSeverity
from odi2dbt.models.ir import AttributeIR, ComponentIR, ConnectionIR, KnowledgeModuleIR, MappingIR
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal
from odi2dbt.validate.dbt_jinja import DbtJinjaRenderer, Relation
from odi2dbt.validate.static_validator import validate_dbt_project_static

_IKM_TRUNC = KnowledgeModuleIR(
    km_type="IKM", name="IKM Oracle Insert", options={"TRUNCATE_TARGET_TABLE": "true"}
)
_IKM_APPEND = KnowledgeModuleIR(
    km_type="IKM",
    name="IKM SQL Control Append",
    options={"TRUNCATE": "false", "DELETE_ALL": "false"},
)
_IKM_MERGE = KnowledgeModuleIR(km_type="IKM", name="IKM Oracle Merge", options={})


def _a(name: str, dt_name: str | None = "VARCHAR2", length: int | None = 50, **kw: Any) -> AttributeIR:
    return AttributeIR(attr_id=f"id_{name}", name=name, datatype=dt_name, length=length, **kw)


def _src(name: str, *cols: AttributeIR, technology: str = "ORACLE") -> ComponentIR:
    return ComponentIR(
        comp_id=name,
        name=name,
        comp_type="DATASTORE",
        role="SOURCE",
        model_name="SRCM",
        table_name=name,
        technology=technology,
        attributes=list(cols),
    )


def _tgt(
    name: str,
    *cols: AttributeIR,
    kms: list[KnowledgeModuleIR] | None = None,
    **kw: Any,
) -> ComponentIR:
    return ComponentIR(
        comp_id=name,
        name=name,
        comp_type="DATASTORE",
        role="TARGET",
        model_name="TGTM",
        table_name=name,
        attributes=list(cols),
        knowledge_modules=kms if kms is not None else [_IKM_TRUNC],
        **kw,
    )


def _tx(name: str, ctype: str, *cols: AttributeIR, **kw: Any) -> ComponentIR:
    return ComponentIR(
        comp_id=name,
        name=name,
        comp_type=ctype,
        role="TRANSFORM",
        attributes=list(cols),
        **kw,
    )


def _c(a: str, b: str, to_cp: str = "INPUT1") -> ConnectionIR:
    return ConnectionIR(from_comp=a, from_cp="OUTPUT1", to_comp=b, to_cp=to_cp)


def _mapping(
    components: list[ComponentIR],
    connections: list[ConnectionIR],
    *,
    source_technologies: list[str] | None = None,
    mapping_name: str = "MAP_37",
) -> MappingIR:
    return MappingIR(
        source_file="issue37.xml",
        source_sha256="b" * 64,
        folder_name="FLD",
        mapping_name=mapping_name,
        source_technologies=source_technologies or ["oracle"],
        components=components,
        connections=connections,
    )


def _convert(
    m: MappingIR,
    *,
    dialect: str = "duckdb",
    overrides: OverridesConfig | None = None,
    clear_blockers: bool = False,
    clear_merge_exclude: bool = False,
) -> tuple[Any, ConversionResult]:
    ov = overrides or OverridesConfig()
    prop = build_hierarchy_proposal(m, target_dialect=dialect, overrides=ov)
    if clear_blockers or clear_merge_exclude:
        models = []
        for pm in prop.models:
            upd: dict[str, Any] = {}
            if pm.layer == "marts" and clear_blockers:
                upd["review_blockers"] = []
            if pm.layer == "marts" and clear_merge_exclude:
                upd["merge_exclude_columns"] = []
            models.append(pm.model_copy(update=upd) if upd else pm)
        prop = prop.model_copy(update={"models": models})
    res = DeterministicOdiEngine().convert(m, prop, ProjectConfig(target_dialect=dialect, overrides=ov))
    return prop, res


def _sql(res: ConversionResult, stem: str) -> str:
    return next(f.content for f in res.files if Path(f.relative_path).stem == stem)


def _errors(res: ConversionResult) -> list[Any]:
    return [d for d in res.diagnostics if d.severity == ErrorSeverity.ERROR]


def _validate_project(
    tmp_path: Path,
    mapping: MappingIR,
    *,
    dialect: str,
    overrides: OverridesConfig | None = None,
) -> tuple[Any, ConversionResult, Any]:
    ov = overrides or OverridesConfig()
    prop = build_hierarchy_proposal(mapping, target_dialect=dialect, overrides=ov)
    res = DeterministicOdiEngine().convert(
        mapping, prop, ProjectConfig(target_dialect=dialect, overrides=ov)
    )
    dbt_dir = tmp_path / f"dbt_{dialect}_{mapping.mapping_name.lower()}"
    scaffold = build_dbt_project_scaffold_files([prop], packages_mode="local")
    shared_files: list[GeneratedFile] = []
    for schema, entry in res.shared.get("sources", {}).items():
        shared_files.append(
            GeneratedFile(
                relative_path=Path(f"models/staging/{schema}/_{schema}__sources.yml"),
                content=render_template("sources.yml.j2", **entry),
                file_kind="yaml_config",
            )
        )
    for folder, models_list in res.shared.get("models", {}).items():
        shared_files.append(
            GeneratedFile(
                relative_path=Path(f"models/marts/{folder}/_{folder}__models.yml"),
                content=render_template("models.yml.j2", models=models_list),
                file_kind="yaml_config",
            )
        )
    emit_files(dbt_dir, scaffold + res.files + shared_files, force=True)
    install_vendored_packages(dbt_dir)
    report = validate_dbt_project_static(
        dbt_dir,
        target_dialect=dialect,
        mappings=[mapping],
        schema_freeze=True,
        explain=True,
    )
    return prop, res, report


def _basic_inc_mapping(
    ikm_name: str,
    options: dict[str, str],
    *,
    with_pk: bool = True,
    composite_key: bool = False,
) -> MappingIR:
    if composite_key:
        src = _src("SRC", _a("K1", "NUMBER", 10), _a("K2", "VARCHAR2", 20), _a("VAL", "VARCHAR2", 50))
        tgt = _tgt(
            "TGT",
            _a("K1", "NUMBER", 10, is_pk=with_pk, expression="SRC.K1"),
            _a("K2", "VARCHAR2", 20, is_pk=with_pk, expression="SRC.K2"),
            _a("VAL", "VARCHAR2", 50, expression="SRC.VAL"),
            kms=[KnowledgeModuleIR(km_type="IKM", name=ikm_name, options=options)],
        )
    else:
        src = _src("SRC", _a("ID", "NUMBER", 10), _a("VAL", "VARCHAR2", 50))
        tgt = _tgt(
            "TGT",
            _a("ID", "NUMBER", 10, is_pk=with_pk, expression="SRC.ID"),
            _a("VAL", "VARCHAR2", 50, expression="SRC.VAL"),
            kms=[KnowledgeModuleIR(km_type="IKM", name=ikm_name, options=options)],
        )
    return _mapping([src, tgt], [_c("SRC", "TGT")])


@pytest.mark.parametrize(
    ("ikm_name", "options"),
    [
        ("IKM Oracle Incremental Update", {"TRUNCATE": "true"}),
        ("IKM Oracle Incremental Update", {"TRUNCATE_TARGET_TABLE": "true"}),
        ("IKM Oracle Incremental Update", {"DELETE_ALL": "true"}),
        ("IKM Oracle Incremental Update", {"DELETE_TARGET_TABLE": "true"}),
        ("IKM Oracle Merge", {"TRUNCATE": "TRUE", "INSERT": "true", "UPDATE": "true"}),
        ("IKM Oracle Merge", {"delete_all": "1", "insert": "yes"}),
        ("IKM Oracle Incremental Update", {"TRUNCATE": "true", "UPDATE": "false"}),
        ("IKM Oracle Incremental Update", {"TRUNCATE": "false", "DELETE_ALL": "true"}),
    ],
)
@pytest.mark.parametrize("dialect", ["oracle", "duckdb"])
def test_ikm_incremental_truncate_or_delete_all_becomes_table(
    tmp_path: Path, ikm_name: str, options: dict[str, str], dialect: str
) -> None:
    m = _basic_inc_mapping(ikm_name, options)
    prop, res, report = _validate_project(tmp_path, m, dialect=dialect)
    mart = next(p for p in prop.models if p.layer == "marts")
    assert (mart.materialization, mart.incremental_strategy) == ("table", None)
    assert mart.unique_key == []
    assert mart.review_blockers == []
    assert res.status == "CONVERTED", [d.to_row() for d in res.diagnostics]
    assert "config(materialized='table')" in _sql(res, "tgt")
    assert report.passed, [d.to_row() for d in report.diagnostics]


@pytest.mark.parametrize(
    ("ikm_name", "options", "expected_snippet"),
    [
        ("IKM Oracle Incremental Update", {"INSERT": "false", "UPDATE": "true"}, "INSERT=false"),
        ("IKM Oracle Merge", {"INSERT": "false"}, "INSERT=false"),
        ("IKM Oracle Incremental Update", {"insert": "0", "update": "1"}, "INSERT=false"),
        ("IKM Oracle Incremental Update", {"INSERT": "false", "UPDATE": "false"}, "INSERT=false and UPDATE=false"),
        ("IKM Oracle Merge", {"TRUNCATE": "true", "INSERT": "false"}, "INSERT=false"),
        ("IKM Oracle Incremental Update", {"DELETE_ALL": "true", "INSERT": "false"}, "INSERT=false"),
        ("IKM SQL Control Append", {"TRUNCATE": "false", "INSERT": "false"}, "INSERT=false"),
        ("IKM Oracle Insert", {"TRUNCATE_TARGET_TABLE": "true", "INSERT": "false"}, "INSERT=false"),
        ("IKM Oracle Incremental Update", {"INSERT": "maybe"}, "non-boolean"),
        ("IKM Oracle Merge", {"UPDATE": "#PROJ.FLAG"}, "non-boolean"),
        ("IKM Oracle Incremental Update", {"TRUNCATE": ""}, "non-boolean"),
        ("IKM Oracle Merge", {"DELETE_ALL": "invalid"}, "non-boolean"),
    ],
)
def test_ikm_unsupported_or_invalid_options_block_fail_closed(
    tmp_path: Path, ikm_name: str, options: dict[str, str], expected_snippet: str
) -> None:
    m = _basic_inc_mapping(ikm_name, options)
    prop, res, report = _validate_project(tmp_path, m, dialect="oracle")
    mart = next(p for p in prop.models if p.layer == "marts")
    assert any(expected_snippet in b for b in mart.review_blockers), mart.review_blockers
    assert res.status == "PARTIAL"
    errs = _errors(res)
    assert [d.code for d in errs] == ["ODI-GEN-006"], [d.to_row() for d in errs]
    assert expected_snippet in errs[0].message
    mart_sql = _sql(res, "tgt")
    assert TODO_MARKER in mart_sql and "ODI-GEN-006" in mart_sql
    assert not report.passed
    assert any(d.code == "ODI-VAL-004" for d in report.diagnostics)

    _, res_cleared = _convert(m, dialect="duckdb", clear_blockers=True)
    assert res_cleared.status == "PARTIAL"
    assert [d.code for d in _errors(res_cleared)] == ["ODI-GEN-006"]
    assert TODO_MARKER in _sql(res_cleared, "tgt")


def test_ikm_insert_false_can_be_resolved_by_materialization_override(tmp_path: Path) -> None:
    m = _basic_inc_mapping("IKM Oracle Incremental Update", {"INSERT": "false", "UPDATE": "true"})
    ov = OverridesConfig(materialization_overrides={"TGT": "incremental:merge"})
    prop, res, report = _validate_project(tmp_path, m, dialect="duckdb", overrides=ov)
    mart = next(p for p in prop.models if p.layer == "marts")
    assert mart.review_blockers == []
    assert (mart.materialization, mart.incremental_strategy) == ("incremental", "merge")
    assert res.status == "CONVERTED"
    assert report.passed, [d.to_row() for d in report.diagnostics]


@pytest.mark.parametrize("dialect", ["oracle", "duckdb"])
@pytest.mark.parametrize("ikm_name", ["IKM Oracle Incremental Update", "IKM Oracle Merge"])
def test_ikm_update_false_honoured_as_insert_only_anti_join_and_validates(
    tmp_path: Path, dialect: str, ikm_name: str
) -> None:
    m = _basic_inc_mapping(ikm_name, {"INSERT": "true", "UPDATE": "false", "TRUNCATE": "false"})
    prop, res, report = _validate_project(tmp_path, m, dialect=dialect)
    mart = next(p for p in prop.models if p.layer == "marts")
    assert (mart.materialization, mart.incremental_strategy) == ("incremental", "append")
    assert mart.unique_key == ["ID"]
    assert mart.review_blockers == []
    assert "UPDATE=false" in mart.rationale
    assert res.status == "CONVERTED", [d.to_row() for d in res.diagnostics]

    sql = _sql(res, "tgt")
    assert "incremental_strategy='append'" in sql
    assert "unique_key=" not in sql
    assert "{% if is_incremental() %}" in sql
    assert "where not exists (" in sql
    assert "from {{ this }} odi_tgt" in sql
    assert "from {{ this }} as odi_tgt" not in sql.lower()  # Oracle 19c forbids AS on table alias
    assert "_odi_tgt" not in sql  # Oracle 19c rejects leading-underscore unquoted identifiers (ORA-00911)
    assert report.passed, [d.to_row() for d in report.diagnostics]
    assert report.schema_freeze_status == "PASS"


def test_ikm_update_false_duckdb_execution_preserves_existing_and_inserts_new() -> None:
    m = _basic_inc_mapping(
        "IKM Oracle Incremental Update",
        {"INSERT": "true", "UPDATE": "false"},
        composite_key=True,
    )
    prop, res = _convert(m, dialect="duckdb")
    assert res.status == "CONVERTED", [d.to_row() for d in res.diagnostics]
    stg_sql = _sql(res, "stg_srcm__src")
    mart_sql = _sql(res, "tgt")

    renderer = DbtJinjaRenderer(target_type="duckdb")

    def _ref(name: str) -> Relation:
        return Relation(None, "main", name)

    def _src_rel(schema: str, table: str) -> Relation:
        return Relation(None, "main", f"{schema}__{table}")

    con = duckdb.connect()
    try:
        con.execute("CREATE TABLE srcm__src (K1 INTEGER, K2 VARCHAR, VAL VARCHAR)")
        con.execute("INSERT INTO srcm__src VALUES (1, 'A', 'orig_1a'), (2, 'B', 'orig_2b')")
        rendered_stg = renderer.render(stg_sql, ref_resolver=_ref, source_resolver=_src_rel).sql
        con.execute(f"CREATE VIEW stg_srcm__src AS {rendered_stg}")

        init_sql = renderer.render(
            mart_sql,
            this=Relation(None, "main", "tgt"),
            is_incremental=False,
            ref_resolver=_ref,
            source_resolver=_src_rel,
        ).sql
        con.execute(f"CREATE TABLE tgt AS {init_sql}")
        assert sorted(con.execute("SELECT * FROM tgt").fetchall()) == [
            (Decimal("1"), "A", "orig_1a"),
            (Decimal("2"), "B", "orig_2b"),
        ]

        con.execute("DELETE FROM srcm__src")
        con.execute(
            "INSERT INTO srcm__src VALUES "
            "(1, 'A', 'CHANGED_MUST_NOT_APPLY'), (1, 'B', 'new_1b'), (3, 'C', 'new_3c')"
        )
        inc_sql = renderer.render(
            mart_sql,
            this=Relation(None, "main", "tgt"),
            is_incremental=True,
            ref_resolver=_ref,
            source_resolver=_src_rel,
        ).sql
        con.execute(f"INSERT INTO tgt {inc_sql}")
        assert sorted(con.execute("SELECT * FROM tgt").fetchall()) == [
            (Decimal("1"), "A", "orig_1a"),
            (Decimal("1"), "B", "new_1b"),
            (Decimal("2"), "B", "orig_2b"),
            (Decimal("3"), "C", "new_3c"),
        ]
    finally:
        con.close()


def test_ikm_update_false_with_intermediate_join_validates(tmp_path: Path) -> None:
    m = _mapping(
        [
            _src("EMP", _a("EMP_ID", "NUMBER", 10), _a("DEPT_ID", "NUMBER", 10)),
            _src("DEPT", _a("DEPT_ID", "NUMBER", 10), _a("DNAME", "VARCHAR2", 40)),
            _tx("JN", "JOIN", properties={"JOIN_CONDITION": "EMP.DEPT_ID = DEPT.DEPT_ID"}),
            _tgt(
                "T_EMP",
                _a("EMP_ID", "NUMBER", 10, is_pk=True, expression="EMP.EMP_ID"),
                _a("DNAME", "VARCHAR2", 40, expression="DEPT.DNAME"),
                kms=[KnowledgeModuleIR(km_type="IKM", name="IKM Oracle Merge", options={"UPDATE": "false"})],
            ),
        ],
        [_c("EMP", "JN", "INPUT1"), _c("DEPT", "JN", "INPUT2"), _c("JN", "T_EMP")],
    )
    _, res, report = _validate_project(tmp_path, m, dialect="oracle")
    assert res.status == "CONVERTED", [d.to_row() for d in res.diagnostics]
    assert "where not exists (" in _sql(res, "t_emp")
    assert report.passed, [d.to_row() for d in report.diagnostics]


def test_ikm_update_false_without_update_key_blocks_until_unique_key_override(tmp_path: Path) -> None:
    m = _basic_inc_mapping("IKM Oracle Incremental Update", {"UPDATE": "false"}, with_pk=False)
    prop, res, report = _validate_project(tmp_path, m, dialect="duckdb")
    mart = next(p for p in prop.models if p.layer == "marts")
    assert any("UPDATE=false" in b and "unique_key_overrides" in b for b in mart.review_blockers)
    assert res.status == "PARTIAL"
    assert [d.code for d in _errors(res)] == ["ODI-GEN-006"]
    assert TODO_MARKER in _sql(res, "tgt")
    assert not report.passed

    _, res_cleared = _convert(m, dialect="duckdb", clear_blockers=True)
    assert res_cleared.status == "PARTIAL"
    assert [d.code for d in _errors(res_cleared)] == ["ODI-GEN-006"]

    bad_ov = OverridesConfig(unique_key_overrides={"TGT": ["NO_SUCH_COL"]})
    _, res_bad = _convert(m, dialect="duckdb", overrides=bad_ov)
    assert res_bad.status == "PARTIAL"
    assert [d.code for d in _errors(res_bad)] == ["ODI-GEN-006"]

    ok_ov = OverridesConfig(unique_key_overrides={"TGT": ["id"]})
    prop_ok, res_ok, rep_ok = _validate_project(tmp_path, m, dialect="duckdb", overrides=ok_ov)
    assert next(p for p in prop_ok.models if p.layer == "marts").review_blockers == []
    assert res_ok.status == "CONVERTED"
    assert "odi_tgt.ID = " in _sql(res_ok, "tgt")
    assert rep_ok.passed, [d.to_row() for d in rep_ok.diagnostics]


def test_ikm_incremental_explicit_true_defaults_stays_upsert_merge() -> None:
    m = _basic_inc_mapping(
        "IKM Oracle Incremental Update",
        {"INSERT": "true", "UPDATE": "true", "TRUNCATE": "false", "DELETE_ALL": "false"},
    )
    prop, res = _convert(m, dialect="oracle")
    mart = next(p for p in prop.models if p.layer == "marts")
    assert (mart.materialization, mart.incremental_strategy) == ("incremental", "merge")
    assert mart.unique_key == ["ID"]
    assert mart.review_blockers == []
    assert res.status == "CONVERTED"


def _unmapped_mapping(
    km: KnowledgeModuleIR,
    *,
    unmapped_nullable: bool = True,
    unmapped_is_pk: bool = False,
    extra_update_false_col: bool = False,
) -> MappingIR:
    src_cols = [_a("ID", "NUMBER", 10), _a("VAL", "VARCHAR2", 50)]
    tgt_cols = [
        _a("ID", "NUMBER", 10, is_pk=True, expression="SRC.ID"),
        _a("VAL", "VARCHAR2", 50, expression="SRC.VAL"),
    ]
    if extra_update_false_col:
        src_cols.append(_a("CREATED_BY", "VARCHAR2", 30))
        tgt_cols.append(
            _a(
                "CREATED_BY",
                "VARCHAR2",
                30,
                expression="SRC.CREATED_BY",
                properties={"UPDATE_INDICATOR": "false"},
            )
        )
    tgt_cols.append(
        _a("AUDIT_TS", "TIMESTAMP", None, nullable=unmapped_nullable, is_pk=unmapped_is_pk)
    )
    return _mapping([_src("SRC", *src_cols), _tgt("TGT", *tgt_cols, kms=[km])], [_c("SRC", "TGT")])


def test_unmapped_column_on_merge_is_excluded_and_blocks_until_overridden(tmp_path: Path) -> None:
    m = _unmapped_mapping(_IKM_MERGE, extra_update_false_col=True)
    prop, res, report = _validate_project(tmp_path, m, dialect="duckdb")
    mart = next(p for p in prop.models if p.layer == "marts")
    assert mart.merge_exclude_columns == ["CREATED_BY", "AUDIT_TS"]
    assert any("AUDIT_TS" in b and "unmapped_column_overrides" in b for b in mart.review_blockers)

    assert res.status == "PARTIAL"
    errs = _errors(res)
    assert [d.code for d in errs] == ["ODI-GEN-009"], [d.to_row() for d in errs]
    sql = _sql(res, "tgt")
    assert "merge_exclude_columns=['CREATED_BY', 'AUDIT_TS']" in sql
    assert TODO_MARKER in sql and "ODI-GEN-009" in sql
    assert not report.passed
    assert any(d.code == "ODI-VAL-004" for d in report.diagnostics)

    _, res_stripped = _convert(
        m, dialect="duckdb", clear_blockers=True, clear_merge_exclude=True
    )
    assert res_stripped.status == "PARTIAL"
    assert [d.code for d in _errors(res_stripped)] == ["ODI-GEN-009"]
    assert "merge_exclude_columns=['CREATED_BY', 'AUDIT_TS']" in _sql(res_stripped, "tgt")


def test_unmapped_column_on_merge_with_default_override_preserves_updates_and_sets_inserts(
    tmp_path: Path,
) -> None:
    m = _unmapped_mapping(_IKM_MERGE)
    ov = OverridesConfig(
        unmapped_column_overrides={
            "TGT": {"AUDIT_TS": "TO_DATE('2026-01-01 00:00:00', 'YYYY-MM-DD HH24:MI:SS')"}
        }
    )
    for dialect in ("duckdb", "oracle"):
        prop, res, report = _validate_project(tmp_path, m, dialect=dialect, overrides=ov)
        mart = next(p for p in prop.models if p.layer == "marts")
        assert mart.review_blockers == []
        assert mart.merge_exclude_columns == ["AUDIT_TS"]
        assert res.status == "CONVERTED", [d.to_row() for d in res.diagnostics]
        sql = _sql(res, "tgt")
        assert "merge_exclude_columns=['AUDIT_TS']" in sql
        assert TODO_MARKER not in sql
        assert report.passed, [d.to_row() for d in report.diagnostics]

    _, res_ddb = _convert(m, dialect="duckdb", overrides=ov)
    renderer = DbtJinjaRenderer(target_type="duckdb")
    con = duckdb.connect()
    try:
        con.execute("CREATE TABLE srcm__src (ID INTEGER, VAL VARCHAR)")
        con.execute("INSERT INTO srcm__src VALUES (1, 'v1_updated'), (2, 'v2_new')")
        stg_rendered = renderer.render(
            _sql(res_ddb, "stg_srcm__src"),
            source_resolver=lambda s, t: Relation(None, "main", f"{s}__{t}"),
        ).sql
        con.execute(f"CREATE VIEW stg_srcm__src AS {stg_rendered}")
        mart_rendered = renderer.render(
            _sql(res_ddb, "tgt"),
            ref_resolver=lambda n: Relation(None, "main", n),
        ).sql
        con.execute(f"CREATE VIEW batch AS {mart_rendered}")
        con.execute("CREATE TABLE tgt (ID DECIMAL(10, 0), VAL VARCHAR, AUDIT_TS TIMESTAMP)")
        con.execute("INSERT INTO tgt VALUES (1, 'v1_old', TIMESTAMP '2020-05-05 12:30:00')")
        con.execute("UPDATE tgt SET VAL = batch.VAL FROM batch WHERE tgt.ID = batch.ID")
        con.execute(
            "INSERT INTO tgt SELECT batch.* FROM batch "
            "WHERE NOT EXISTS (SELECT 1 FROM tgt WHERE tgt.ID = batch.ID)"
        )
        assert sorted(con.execute("SELECT * FROM tgt").fetchall()) == [
            (Decimal("1"), "v1_updated", dt.datetime(2020, 5, 5, 12, 30, 0)),
            (Decimal("2"), "v2_new", dt.datetime(2026, 1, 1, 0, 0, 0)),
        ]
    finally:
        con.close()


def test_unmapped_column_on_merge_with_null_override_acknowledges_null_and_keeps_merge_exclude(
    tmp_path: Path,
) -> None:
    m = _unmapped_mapping(_IKM_MERGE)
    ov = OverridesConfig(unmapped_column_overrides={"TGT": {"AUDIT_TS": "NULL"}})
    prop, res, report = _validate_project(tmp_path, m, dialect="duckdb", overrides=ov)
    mart = next(p for p in prop.models if p.layer == "marts")
    assert mart.review_blockers == []
    assert mart.merge_exclude_columns == ["AUDIT_TS"]
    assert res.status == "CONVERTED"
    assert any(
        d.code == "ODI-GEN-009" and d.severity == ErrorSeverity.WARNING for d in res.diagnostics
    )
    assert "cast(null as timestamp) as AUDIT_TS" in _sql(res, "tgt")
    assert "merge_exclude_columns=['AUDIT_TS']" in _sql(res, "tgt")
    assert report.passed, [d.to_row() for d in report.diagnostics]


def test_unmapped_column_on_append_blocks_until_overridden(tmp_path: Path) -> None:
    m = _unmapped_mapping(_IKM_APPEND)
    prop, res, report = _validate_project(tmp_path, m, dialect="duckdb")
    mart = next(p for p in prop.models if p.layer == "marts")
    assert (mart.materialization, mart.incremental_strategy) == ("incremental", "append")
    assert any("AUDIT_TS" in b and "incremental:append" in b for b in mart.review_blockers)
    assert res.status == "PARTIAL"
    assert [d.code for d in _errors(res)] == ["ODI-GEN-009"]
    assert TODO_MARKER in _sql(res, "tgt")
    assert not report.passed

    ov = OverridesConfig(unmapped_column_overrides={"TGT": {"AUDIT_TS": "CURRENT_TIMESTAMP"}})
    prop_ok, res_ok, rep_ok = _validate_project(tmp_path, m, dialect="duckdb", overrides=ov)
    assert next(p for p in prop_ok.models if p.layer == "marts").review_blockers == []
    assert res_ok.status == "CONVERTED"
    assert rep_ok.passed, [d.to_row() for d in rep_ok.diagnostics]


@pytest.mark.parametrize("km", [_IKM_TRUNC, _IKM_APPEND, _IKM_MERGE])
def test_unmapped_not_null_column_blocks_and_rejects_null_override(
    tmp_path: Path, km: KnowledgeModuleIR
) -> None:
    m = _unmapped_mapping(km, unmapped_nullable=False)
    prop, res = _convert(m, dialect="duckdb")
    assert res.status == "PARTIAL"
    assert [d.code for d in _errors(res)] == ["ODI-GEN-009"]
    assert TODO_MARKER in _sql(res, "tgt")

    null_ov = OverridesConfig(unmapped_column_overrides={"TGT": {"AUDIT_TS": "NULL"}})
    _, res_null = _convert(m, dialect="duckdb", overrides=null_ov)
    assert res_null.status == "PARTIAL"
    assert [d.code for d in _errors(res_null)] == ["ODI-GEN-009"]

    ok_ov = OverridesConfig(
        unmapped_column_overrides={"TGT": {"AUDIT_TS": "TIMESTAMP '2026-01-01 00:00:00'"}}
    )
    _, res_ok, rep_ok = _validate_project(tmp_path, m, dialect="duckdb", overrides=ok_ov)
    assert res_ok.status == "CONVERTED"
    assert rep_ok.passed, [d.to_row() for d in rep_ok.diagnostics]


def test_unmapped_unique_key_column_blocks_and_is_not_in_merge_exclude() -> None:
    m = _mapping(
        [
            _src("SRC", _a("VAL", "VARCHAR2", 50)),
            _tgt(
                "TGT",
                _a("ID", "NUMBER", 10, is_pk=True),
                _a("VAL", "VARCHAR2", 50, expression="SRC.VAL"),
                kms=[_IKM_MERGE],
            ),
        ],
        [_c("SRC", "TGT")],
    )
    prop, res = _convert(m, dialect="duckdb")
    mart = next(p for p in prop.models if p.layer == "marts")
    assert mart.unique_key == ["ID"]
    assert "ID" not in mart.merge_exclude_columns
    assert res.status == "PARTIAL"
    assert [d.code for d in _errors(res)] == ["ODI-GEN-009"]
    assert TODO_MARKER in _sql(res, "tgt")


def test_unmapped_nullable_non_pk_on_table_remains_warning_while_pk_blocks() -> None:
    m_nullable = _unmapped_mapping(_IKM_TRUNC, unmapped_nullable=True, unmapped_is_pk=False)
    prop, res = _convert(m_nullable, dialect="duckdb")
    assert next(p for p in prop.models if p.layer == "marts").review_blockers == []
    assert res.status == "CONVERTED"
    assert any(
        d.code == "ODI-GEN-009" and d.severity == ErrorSeverity.WARNING for d in res.diagnostics
    )
    assert "cast(null as timestamp) as AUDIT_TS" in _sql(res, "tgt")

    m_pk = _unmapped_mapping(_IKM_TRUNC, unmapped_nullable=True, unmapped_is_pk=True)
    _, res_pk = _convert(m_pk, dialect="duckdb")
    assert res_pk.status == "PARTIAL"
    assert any(d.code == "ODI-GEN-007" and d.severity == ErrorSeverity.ERROR for d in res_pk.diagnostics)
    assert TODO_MARKER in _sql(res_pk, "tgt")


@pytest.mark.parametrize(
    ("odi_type", "expected_oracle_sql"),
    [
        ("TIMESTAMP WITH TIME ZONE", "timestamp with time zone"),
        ("TIMESTAMP(6) WITH TIME ZONE", "timestamp(6) with time zone"),
        ("TIMESTAMP WITH LOCAL TIME ZONE", "timestamp with local time zone"),
        ("TIMESTAMP(6) WITH LOCAL TIME ZONE", "timestamp(6) with local time zone"),
        ("TIMESTAMP(9) WITH TIME ZONE", "timestamp(9) with time zone"),
        ("TIMESTAMP(9) WITH LOCAL TIME ZONE", "timestamp(9) with local time zone"),
    ],
)
def test_timestamp_with_timezone_is_lossless_on_oracle_and_validates(
    tmp_path: Path, odi_type: str, expected_oracle_sql: str
) -> None:
    m = _mapping(
        [
            _src("SRC", _a("ID", "NUMBER", 10), _a("TS", odi_type, None)),
            _tgt(
                "TGT",
                _a("ID", "NUMBER", 10, is_pk=True, expression="SRC.ID"),
                _a("TS", odi_type, None, expression="SRC.TS"),
            ),
        ],
        [_c("SRC", "TGT")],
        mapping_name=f"MAP_ORA_{re.sub(r'[^A-Za-z0-9]+', '_', odi_type)}",
    )
    prop, res, report = _validate_project(tmp_path, m, dialect="oracle")
    assert next(p for p in prop.models if p.layer == "marts").review_blockers == []
    assert res.status == "CONVERTED", [d.to_row() for d in res.diagnostics]
    mart_sql = _sql(res, "tgt")
    assert f"as {expected_oracle_sql}) as TS" in mart_sql
    assert "timestampltz" not in mart_sql.lower()
    assert report.passed, [d.to_row() for d in report.diagnostics]
    assert report.schema_freeze_status == "PASS"


def test_oracle_exadata_19c_dialect_emits_timestamp_with_local_time_zone_not_timestampltz() -> None:
    for expr in (
        "CAST(A.TS AS TIMESTAMP WITH LOCAL TIME ZONE)",
        "CAST(A.TS AS TIMESTAMP(6) WITH LOCAL TIME ZONE)",
        "CAST(A.TS AS TIMESTAMP WITH TIME ZONE)",
        "CAST(A.TS AS TIMESTAMP(6) WITH TIME ZONE)",
    ):
        tree = sqlglot.parse_one(expr, read=OdiOracleDialect)
        emitted = tree.sql(dialect=OracleExadata19c, unsupported_level=ErrorLevel.RAISE)
        assert emitted == expr
        assert "TIMESTAMPLTZ" not in emitted.upper()

        res = translate_odi_expression(expr, source_dialect="oracle", target_dialect="oracle")
        assert not res.blocked and res.sql == expr

        for tgt in ("duckdb", "postgres"):
            off = translate_odi_expression(expr, source_dialect="oracle", target_dialect=tgt)
            assert off.blocked
            assert [d.code for d in off.diagnostics] == ["ODI-PRS-002"]
            assert TODO_MARKER in off.sql


@pytest.mark.parametrize(
    "odi_type",
    [
        "TIMESTAMP WITH TIME ZONE",
        "TIMESTAMP(6) WITH TIME ZONE",
        "TIMESTAMP WITH LOCAL TIME ZONE",
        "TIMESTAMP(6) WITH LOCAL TIME ZONE",
    ],
)
@pytest.mark.parametrize("dialect", ["duckdb", "postgres", "snowflake", "spark"])
def test_oracle_timestamp_with_timezone_blocks_off_oracle_until_type_override(
    tmp_path: Path, odi_type: str, dialect: str
) -> None:
    m = _mapping(
        [
            _src("SRC", _a("ID", "NUMBER", 10), _a("TS", odi_type, None)),
            _tgt(
                "TGT",
                _a("ID", "NUMBER", 10, is_pk=True, expression="SRC.ID"),
                _a("TS", odi_type, None, expression="SRC.TS"),
            ),
        ],
        [_c("SRC", "TGT")],
        mapping_name=f"MAP_TZ_{dialect}",
    )
    prop, res = _convert(m, dialect=dialect)
    mart = next(p for p in prop.models if p.layer == "marts")
    assert any("type_overrides" in b for b in mart.review_blockers)
    assert res.status == "PARTIAL"
    errs = _errors(res)
    assert [d.code for d in errs] == ["ODI-GEN-007"], [d.to_row() for d in errs]
    assert "type_overrides" in errs[0].message
    assert TODO_MARKER in _sql(res, "tgt")
    assert "as timestamp) as TS" not in _sql(res, "tgt")

    _, res_cleared = _convert(m, dialect=dialect, clear_blockers=True)
    assert res_cleared.status == "PARTIAL"
    assert [d.code for d in _errors(res_cleared)] == ["ODI-GEN-007"]

    ov_type = "timestamptz" if dialect in ("duckdb", "postgres") else "timestamp_tz"
    if dialect == "spark":
        ov_type = "timestamp"
    ov = OverridesConfig(type_overrides={"TGT": {"TS": ov_type}})
    if dialect == "duckdb":
        prop_ok, res_ok, rep_ok = _validate_project(tmp_path, m, dialect="duckdb", overrides=ov)
        assert next(p for p in prop_ok.models if p.layer == "marts").review_blockers == []
        assert res_ok.status == "CONVERTED"
        assert f"as {ov_type}) as TS" in _sql(res_ok, "tgt")
        assert rep_ok.passed, [d.to_row() for d in rep_ok.diagnostics]
    else:
        prop_ok, res_ok = _convert(m, dialect=dialect, overrides=ov)
        assert next(p for p in prop_ok.models if p.layer == "marts").review_blockers == []
        assert res_ok.status == "CONVERTED"
        assert f"as {ov_type}) as TS" in _sql(res_ok, "tgt")


@pytest.mark.parametrize("dialect", ["postgres", "duckdb"])
def test_same_dialect_timestamptz_maps_losslessly(dialect: str) -> None:
    m = _mapping(
        [
            _src("SRC", _a("ID", "INTEGER", None), _a("TS", "TIMESTAMPTZ", None), technology=dialect.upper()),
            _tgt(
                "TGT",
                _a("ID", "INTEGER", None, is_pk=True, expression="SRC.ID"),
                _a("TS", "TIMESTAMPTZ", None, expression="SRC.TS"),
            ),
        ],
        [_c("SRC", "TGT")],
        source_technologies=[dialect],
    )
    prop, res = _convert(m, dialect=dialect)
    assert next(p for p in prop.models if p.layer == "marts").review_blockers == []
    assert res.status == "CONVERTED"
    assert "as timestamptz) as TS" in _sql(res, "tgt")


@pytest.mark.parametrize("odi_type", ["NUMBER", "NUMERIC", "DECIMAL", "NUMBER(*)"])
@pytest.mark.parametrize(("dialect", "expected_sql"), [("oracle", "number"), ("postgres", "numeric")])
def test_unconstrained_number_is_lossless_on_oracle_and_postgres(
    tmp_path: Path, odi_type: str, dialect: str, expected_sql: str
) -> None:
    m = _mapping(
        [
            _src("SRC", _a("ID", "NUMBER", 10), _a("AMT", odi_type, None)),
            _tgt(
                "TGT",
                _a("ID", "NUMBER", 10, is_pk=True, expression="SRC.ID"),
                _a("AMT", odi_type, None, expression="SRC.AMT"),
            ),
        ],
        [_c("SRC", "TGT")],
        mapping_name=f"MAP_NUM_{dialect}",
    )
    prop, res, report = _validate_project(tmp_path, m, dialect=dialect)
    assert next(p for p in prop.models if p.layer == "marts").review_blockers == []
    assert res.status == "CONVERTED", [d.to_row() for d in res.diagnostics]
    assert f"as {expected_sql}) as AMT" in _sql(res, "tgt")
    assert report.passed, [d.to_row() for d in report.diagnostics]


@pytest.mark.parametrize("odi_type", ["NUMBER", "NUMERIC", "DECIMAL", "NUMBER(*)"])
@pytest.mark.parametrize("dialect", ["duckdb", "snowflake", "spark", "hive", "bigquery", "trino"])
def test_unconstrained_number_blocks_on_fixed_scale_targets_until_override(
    tmp_path: Path, odi_type: str, dialect: str
) -> None:
    m = _mapping(
        [
            _src("SRC", _a("ID", "NUMBER", 10), _a("AMT", odi_type, None)),
            _tgt(
                "TGT",
                _a("ID", "NUMBER", 10, is_pk=True, expression="SRC.ID"),
                _a("AMT", odi_type, None, expression="SRC.AMT"),
            ),
        ],
        [_c("SRC", "TGT")],
        mapping_name=f"MAP_UNCON_{dialect}",
    )
    prop, res = _convert(m, dialect=dialect)
    mart = next(p for p in prop.models if p.layer == "marts")
    assert any("type_overrides" in b for b in mart.review_blockers)
    assert res.status == "PARTIAL"
    errs = _errors(res)
    assert [d.code for d in errs] == ["ODI-GEN-007"], [d.to_row() for d in errs]
    assert "type_overrides" in errs[0].message
    assert TODO_MARKER in _sql(res, "tgt")
    assert "decimal(38, 10)" not in _sql(res, "tgt")

    ov = OverridesConfig(type_overrides={"TGT": {"AMT": "decimal(38, 14)"}})
    if dialect == "duckdb":
        prop_ok, res_ok, rep_ok = _validate_project(tmp_path, m, dialect="duckdb", overrides=ov)
        assert next(p for p in prop_ok.models if p.layer == "marts").review_blockers == []
        assert res_ok.status == "CONVERTED"
        assert "as decimal(38, 14)) as AMT" in _sql(res_ok, "tgt")
        assert rep_ok.passed, [d.to_row() for d in rep_ok.diagnostics]

        con = duckdb.connect()
        try:
            con.execute("CREATE TABLE srcm__src (ID INTEGER, AMT DECIMAL(38, 14))")
            con.execute("INSERT INTO srcm__src VALUES (1, 0.12345678901234)")
            renderer = DbtJinjaRenderer(target_type="duckdb")
            stg_rendered = renderer.render(
                _sql(res_ok, "stg_srcm__src"),
                source_resolver=lambda s, t: Relation(None, "main", f"{s}__{t}"),
            ).sql
            con.execute(f"CREATE VIEW stg_srcm__src AS {stg_rendered}")
            mart_rendered = renderer.render(
                _sql(res_ok, "tgt"),
                ref_resolver=lambda n: Relation(None, "main", n),
            ).sql
            row = con.execute(mart_rendered).fetchone()
            assert row == (Decimal("1"), Decimal("0.12345678901234"))
        finally:
            con.close()
    else:
        prop_ok, res_ok = _convert(m, dialect=dialect, overrides=ov)
        assert next(p for p in prop_ok.models if p.layer == "marts").review_blockers == []
        assert res_ok.status == "CONVERTED"
        assert "as decimal(38, 14)) as AMT" in _sql(res_ok, "tgt")


@pytest.mark.parametrize(
    ("attr", "dialect"),
    [
        (_a("BIG_P", "NUMBER", 42, scale=2), "duckdb"),
        (_a("NEG_S", "NUMBER", 10, scale=-2), "duckdb"),
        (_a("NEG_S_ORA", "NUMBER", 10, scale=-2), "oracle"),
        (_a("GT_PREC", "NUMBER", 4, scale=6), "duckdb"),
        (_a("NANO_TS", "TIMESTAMP(9)", None), "duckdb"),
        (_a("NANO_TS_PG", "TIMESTAMP(9)", None), "postgres"),
    ],
)
def test_precision_scale_and_nanosecond_lossy_types_block_with_override_hint(
    attr: AttributeIR, dialect: str
) -> None:
    res = resolve_target_datatype(attr, dialect, source_dialect="oracle")
    assert res.sql_type is None
    assert res.lossy_reason is not None
    assert "type_overrides" in res.lossy_reason


def test_number_star_with_scale_maps_losslessly_on_oracle_and_duckdb(tmp_path: Path) -> None:
    m = _mapping(
        [
            _src("SRC", _a("ID", "NUMBER", 10), _a("AMT", "NUMBER(*, 2)", None)),
            _tgt(
                "TGT",
                _a("ID", "NUMBER", 10, is_pk=True, expression="SRC.ID"),
                _a("AMT", "NUMBER(*, 2)", None, expression="SRC.AMT"),
            ),
        ],
        [_c("SRC", "TGT")],
    )
    for dialect, expected in (("oracle", "number(38, 2)"), ("duckdb", "decimal(38, 2)")):
        _, res, report = _validate_project(tmp_path, m, dialect=dialect)
        assert res.status == "CONVERTED", [d.to_row() for d in res.diagnostics]
        assert f"as {expected}) as AMT" in _sql(res, "tgt")
        assert report.passed, [d.to_row() for d in report.diagnostics]


def test_real_odi_fixture_adwc_unconstrained_number_oracle_vs_duckdb(
    odi_fixtures_dir: Path,
) -> None:
    doc = load_odi_xml(odi_fixtures_dir / "odi_adwc_sample.xml")
    maps, _, _, _, _ = normalize_document(doc, enforce_package_guard=False)
    date_dim = next(m for m in maps if m.mapping_name == "MAP Load Date Dim")
    cust_dim = next(m for m in maps if m.mapping_name == "MAP Load Customer Dim")

    _, res_date_ora = _convert(date_dim, dialect="oracle")
    assert not any("type_overrides" in d.message for d in res_date_ora.diagnostics)
    assert "as number) as YR_NUM" in _sql(res_date_ora, "date_dim")

    prop_date_ddb, res_date_ddb = _convert(date_dim, dialect="duckdb")
    mart_date_ddb = next(p for p in prop_date_ddb.models if p.layer == "marts")
    assert any("YR_NUM" in b and "type_overrides" in b for b in mart_date_ddb.review_blockers)
    assert any(
        d.code == "ODI-GEN-007" and "YR_NUM" in d.message and "type_overrides" in d.message
        for d in _errors(res_date_ddb)
    )
    assert res_date_ddb.status == "PARTIAL"

    ov_date = OverridesConfig(type_overrides={"DATE_DIM": {"YR_NUM": "decimal(4, 0)"}})
    prop_date_ov, res_date_ov = _convert(date_dim, dialect="duckdb", overrides=ov_date)
    mart_date_ov = next(p for p in prop_date_ov.models if p.layer == "marts")
    assert not any("'YR_NUM'" in b for b in mart_date_ov.review_blockers)
    assert not any("'DATE_DIM.YR_NUM'" in d.message and "type_overrides" in d.message for d in res_date_ov.diagnostics)
    assert "as decimal(4, 0)) as YR_NUM" in _sql(res_date_ov, "date_dim")

    _, res_cust_ora = _convert(cust_dim, dialect="oracle")
    assert not any("CYCLE_ID" in d.message and "type_overrides" in d.message for d in res_cust_ora.diagnostics)
    cust_cols_ora = {
        c["name"]: c["data_type"]
        for m_list in res_cust_ora.shared["models"].values()
        for m_entry in m_list
        if m_entry["name"] == "cust_dim"
        for c in m_entry["columns"]
    }
    assert cust_cols_ora["CYCLE_ID"] == "number"

    prop_cust_ddb, res_cust_ddb = _convert(cust_dim, dialect="duckdb")
    mart_cust_ddb = next(p for p in prop_cust_ddb.models if p.layer == "marts")
    assert any("CYCLE_ID" in b and "type_overrides" in b for b in mart_cust_ddb.review_blockers)
    assert any(
        d.code == "ODI-GEN-007" and "CYCLE_ID" in d.message and "type_overrides" in d.message
        for d in _errors(res_cust_ddb)
    )
    ov_cust = OverridesConfig(type_overrides={"CUST_DIM": {"CYCLE_ID": "decimal(18, 0)"}})
    prop_cust_ov, res_cust_ov = _convert(cust_dim, dialect="duckdb", overrides=ov_cust)
    assert not any(
        "CYCLE_ID" in b
        for b in next(p for p in prop_cust_ov.models if p.layer == "marts").review_blockers
    )
    assert not any(
        "CYCLE_ID" in d.message and "type_overrides" in d.message for d in res_cust_ov.diagnostics
    )


@pytest.mark.parametrize(
    "payload",
    [
        {"type_overrides": {"TGT": {"AMT": "decimal(10, 2); drop table x"}}},
        {"type_overrides": {"TGT": {"AMT": "integer -- comment"}}},
        {"type_overrides": {"TGT": {"AMT": "decimal(10, 2"}}},
        {"type_overrides": {"TGT": {"AMT": ""}}},
        {"type_overrides": {"TGT": {"AMT": "decimal(10,2)", "amt": "double"}}},
        {"type_overrides": {"TGT": {"AMT": "double"}, "tgt": {"AMT": "bigint"}}},
        {"unmapped_column_overrides": {"TGT": {"COL": "   "}}},
        {"unmapped_column_overrides": {"TGT": {"COL": "0", "col": "1"}}},
        {"unmapped_column_overrides": {"TGT": {"COL": "0"}, "tgt": {"COL": "1"}}},
    ],
)
def test_overrides_config_rejects_invalid_type_and_unmapped_overrides(
    payload: dict[str, Any],
) -> None:
    with pytest.raises(ValidationError):
        OverridesConfig.model_validate(payload)


def test_overrides_config_accepts_valid_type_and_unmapped_overrides() -> None:
    cfg = OverridesConfig.model_validate(
        {
            "type_overrides": {
                "FLD/MAP_37/TGT": {
                    "AMT": "decimal(38, 12)",
                    "EVENT_TS": "timestamp(6) with time zone",
                    "LOCAL_TS": "timestamptz",
                }
            },
            "unmapped_column_overrides": {
                "TGT": {
                    "CREATED_AT": "CURRENT_TIMESTAMP",
                    "NOTES": "NULL",
                }
            },
        }
    )
    assert cfg.type_overrides["FLD/MAP_37/TGT"]["AMT"] == "decimal(38, 12)"
    assert cfg.unmapped_column_overrides["TGT"]["NOTES"] == "NULL"
    assert isinstance(dt.datetime(2026, 1, 1), dt.datetime)
