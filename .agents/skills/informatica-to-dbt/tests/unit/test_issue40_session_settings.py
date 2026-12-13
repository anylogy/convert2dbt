from __future__ import annotations

import io
import json
import re
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Any

import pytest
import yaml
from signing_helpers import approve_proposal_file

from inf2dbt.cli import main
from inf2dbt.convert.dbt_emitter import write_emitted_files
from inf2dbt.convert.deterministic import (
    DeterministicConversionEngine,
    built_relation_index,
    emit_project_scaffolding,
    find_shared_targets,
    source_relation_index,
)
from inf2dbt.convert.expr_translator import has_todo_marker
from inf2dbt.ingest.normalizer import normalize_bundles
from inf2dbt.ingest.param_parser import ParameterStore
from inf2dbt.ingest.splitter import split_powermart_xml
from inf2dbt.ingest.xml_loader import load_powermart_xml
from inf2dbt.models.config import ProjectConfig
from inf2dbt.models.diagnostics import ErrorSeverity
from inf2dbt.propose.hierarchy_planner import plan_corpus_hierarchies
from inf2dbt.validate.dbt_validator import run_offline_duckdb_explain
from inf2dbt.validate.static_validator import validate_emitted_files


def _xml_attrs(items: dict[str, str] | None, tag: str = "ATTRIBUTE") -> str:
    if not items:
        return ""
    lines = []
    for k, v in items.items():
        escaped = (
            v.replace("&", "&amp;")
            .replace('"', "&quot;")
            .replace("<", "&lt;")
            .replace(">", "&gt;")
        )
        lines.append(f'<{tag} NAME="{k}" VALUE="{escaped}"/>')
    return "\n            ".join(lines)


def _build_session_xml(
    *,
    session_attrs: dict[str, str] | None = None,
    src_inst_attrs: dict[str, str] | None = None,
    sq_inst_attrs: dict[str, str] | None = None,
    tgt_ext_attrs: dict[str, str] | None = None,
    tgt_table_attrs: dict[str, str] | None = None,
    tgt_inst_table_attrs: dict[str, str] | None = None,
    upd_expr: str | None = None,
    include_pk: bool = True,
    extra_variables: list[tuple[str, str, str, str]] | None = None,
    source_filter: str = "",
    lookup_table: str | None = None,
    lookup_sess_attrs: dict[str, str] | None = None,
    extra_session_ext: str = "",
) -> str:
    pk_attr = 'KEYTYPE="PRIMARY KEY" NULLABLE="NOTNULL"' if include_pk else 'NULLABLE="NULL"'
    sess_attr_xml = _xml_attrs(session_attrs or {"Treat source rows as": "Insert"})
    src_sess_block = (
        f"""
          <SESSTRANSFORMATIONINST SINSTANCENAME="ORDERS_DEF">
            {_xml_attrs(src_inst_attrs)}
          </SESSTRANSFORMATIONINST>"""
        if src_inst_attrs
        else ""
    )
    sq_sess_block = (
        f"""
          <SESSTRANSFORMATIONINST SINSTANCENAME="SQ_ORDERS">
            {_xml_attrs(sq_inst_attrs)}
          </SESSTRANSFORMATIONINST>"""
        if sq_inst_attrs
        else ""
    )
    lkp_sess_block = (
        f"""
          <SESSIONEXTENSION NAME="Relational Lookup" SINSTANCENAME="LKP_REF"
                            TYPE="LOOKUPEXTENSION">
            {_xml_attrs(lookup_sess_attrs)}
          </SESSIONEXTENSION>"""
        if lookup_sess_attrs
        else ""
    )
    tgt_ext_block = (
        f"""
          <SESSIONEXTENSION NAME="Relational Writer" SINSTANCENAME="FACT_ORDERS" TYPE="WRITER">
            {_xml_attrs(tgt_ext_attrs)}
          </SESSIONEXTENSION>"""
        if tgt_ext_attrs is not None
        else ""
    )
    tgt_ta_xml = _xml_attrs(tgt_table_attrs, tag="TABLEATTRIBUTE")
    tgt_inst_ta_xml = _xml_attrs(tgt_inst_table_attrs, tag="TABLEATTRIBUTE")

    sq_filter_xml = (
        f'<TABLEATTRIBUTE NAME="Source Filter" VALUE="{source_filter}"/>' if source_filter else ""
    )

    extra_trans = ""
    extra_inst = ""
    upstream_for_tgt = "SQ_ORDERS"
    extra_conns = ""

    if lookup_table is not None:
        extra_trans += f"""
        <TRANSFORMATION NAME="LKP_REF" TYPE="Lookup Procedure">
          <TRANSFORMFIELD NAME="IN_ORDER_ID" DATATYPE="integer" PRECISION="10"
                          SCALE="0" PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="ORDER_ID" DATATYPE="integer" PRECISION="10"
                          SCALE="0" PORTTYPE="LOOKUP/OUTPUT"/>
          <TRANSFORMFIELD NAME="LKP_TAG" DATATYPE="string" PRECISION="20"
                          SCALE="0" PORTTYPE="LOOKUP/OUTPUT"/>
          <TABLEATTRIBUTE NAME="Lookup table name" VALUE="{lookup_table}"/>
          <TABLEATTRIBUTE NAME="Lookup condition" VALUE="ORDER_ID = IN_ORDER_ID"/>
          <TABLEATTRIBUTE NAME="Lookup policy on multiple match" VALUE="Use Any Value"/>
        </TRANSFORMATION>"""
        extra_inst += (
            '\n        <INSTANCE NAME="LKP_REF" TRANSFORMATION_NAME="LKP_REF" '
            'TRANSFORMATION_TYPE="Lookup Procedure" TYPE="TRANSFORMATION"/>'
        )
        extra_conns += (
            '\n        <CONNECTOR FROMINSTANCE="SQ_ORDERS" FROMFIELD="ORDER_ID" '
            'TOINSTANCE="LKP_REF" TOFIELD="IN_ORDER_ID"/>'
        )

    if upd_expr is not None:
        escaped_upd = upd_expr.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
        extra_trans += f"""
        <TRANSFORMATION NAME="UPD_ORDERS" TYPE="Update Strategy">
          <TRANSFORMFIELD NAME="ORDER_ID" DATATYPE="integer" PRECISION="10"
                          SCALE="0" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="AMT" DATATYPE="decimal" PRECISION="10"
                          SCALE="2" PORTTYPE="INPUT/OUTPUT"/>
          <TABLEATTRIBUTE NAME="Update Strategy Expression" VALUE="{escaped_upd}"/>
        </TRANSFORMATION>"""
        extra_inst += (
            '\n        <INSTANCE NAME="UPD_ORDERS" TRANSFORMATION_NAME="UPD_ORDERS" '
            'TRANSFORMATION_TYPE="Update Strategy" TYPE="TRANSFORMATION"/>'
        )
        extra_conns += (
            '\n        <CONNECTOR FROMINSTANCE="SQ_ORDERS" FROMFIELD="ORDER_ID" '
            'TOINSTANCE="UPD_ORDERS" TOFIELD="ORDER_ID"/>'
            '\n        <CONNECTOR FROMINSTANCE="SQ_ORDERS" FROMFIELD="AMT" '
            'TOINSTANCE="UPD_ORDERS" TOFIELD="AMT"/>'
        )
        upstream_for_tgt = "UPD_ORDERS"

    lkp_tgt_field = (
        '\n        <TARGETFIELD NAME="LKP_TAG" DATATYPE="string" PRECISION="20" '
        'SCALE="0" NULLABLE="NULL"/>'
        if lookup_table is not None
        else ""
    )
    lkp_tgt_conn = (
        '\n        <CONNECTOR FROMINSTANCE="LKP_REF" FROMFIELD="LKP_TAG" '
        'TOINSTANCE="FACT_ORDERS" TOFIELD="LKP_TAG"/>'
        if lookup_table is not None
        else ""
    )

    vars_xml = ""
    for vname, vdt, is_param, default_v in extra_variables or []:
        vars_xml += (
            f'\n        <MAPPINGVARIABLE NAME="{vname}" DATATYPE="{vdt}" '
            f'ISPARAM="{is_param}" DEFAULTVALUE="{default_v}"/>'
        )

    return f"""<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="FIN" SHARED="NOTSHARED">
      <SOURCE NAME="ORDERS_DEF" DATABASETYPE="Oracle" DBDNAME="ORA_FIN">
        <SOURCEFIELD NAME="ORDER_ID" DATATYPE="integer" PRECISION="10" SCALE="0"
                     KEYTYPE="PRIMARY KEY" NULLABLE="NOTNULL"/>
        <SOURCEFIELD NAME="AMT" DATATYPE="decimal" PRECISION="10" SCALE="2" NULLABLE="NULL"/>
      </SOURCE>
      <TARGET NAME="FACT_ORDERS" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="ORDER_ID" DATATYPE="integer" PRECISION="10" SCALE="0" {pk_attr}/>
        <TARGETFIELD NAME="AMT" DATATYPE="decimal" PRECISION="10" SCALE="2"
                     NULLABLE="NULL"/>{lkp_tgt_field}
        {tgt_ta_xml}
      </TARGET>
      <MAPPING NAME="m_orders">
        <TRANSFORMATION NAME="SQ_ORDERS" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="ORDER_ID" DATATYPE="integer" PRECISION="10"
                          SCALE="0" PORTTYPE="INPUT/OUTPUT"/>
          <TRANSFORMFIELD NAME="AMT" DATATYPE="decimal" PRECISION="10"
                          SCALE="2" PORTTYPE="INPUT/OUTPUT"/>
          {sq_filter_xml}
        </TRANSFORMATION>{extra_trans}
        <INSTANCE NAME="ORDERS_DEF" TRANSFORMATION_NAME="ORDERS_DEF"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_ORDERS" TRANSFORMATION_NAME="SQ_ORDERS"
                  TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="ORDERS_DEF"/>
        </INSTANCE>{extra_inst}
        <INSTANCE NAME="FACT_ORDERS" TRANSFORMATION_NAME="FACT_ORDERS"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET">
          {tgt_inst_ta_xml}
        </INSTANCE>
        <CONNECTOR FROMINSTANCE="ORDERS_DEF" FROMFIELD="ORDER_ID"
                   TOINSTANCE="SQ_ORDERS" TOFIELD="ORDER_ID"/>
        <CONNECTOR FROMINSTANCE="ORDERS_DEF" FROMFIELD="AMT"
                   TOINSTANCE="SQ_ORDERS" TOFIELD="AMT"/>{extra_conns}
        <CONNECTOR FROMINSTANCE="{upstream_for_tgt}" FROMFIELD="ORDER_ID"
                   TOINSTANCE="FACT_ORDERS" TOFIELD="ORDER_ID"/>
        <CONNECTOR FROMINSTANCE="{upstream_for_tgt}" FROMFIELD="AMT"
                   TOINSTANCE="FACT_ORDERS" TOFIELD="AMT"/>{lkp_tgt_conn}{vars_xml}
      </MAPPING>
      <WORKFLOW NAME="wf_orders">
        <SESSION NAME="s_m_orders" MAPPINGNAME="m_orders">
          {sess_attr_xml}{src_sess_block}{sq_sess_block}{lkp_sess_block}{tgt_ext_block}{extra_session_ext}
        </SESSION>
        <TASKINSTANCE NAME="Start" TASKTYPE="Start"/>
        <TASKINSTANCE NAME="s_m_orders" TASKNAME="s_m_orders" TASKTYPE="Session"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_m_orders"/>
      </WORKFLOW>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""


def _run_pipeline(
    tmp_path: Path,
    xml_text: str,
    *,
    par_text: str | None = None,
    dialect: str = "duckdb",
) -> dict[str, Any]:
    tmp_path.mkdir(parents=True, exist_ok=True)
    xml_path = tmp_path / "fixture.xml"
    xml_path.write_text(xml_text, encoding="utf-8")
    store: ParameterStore | None = None
    if par_text is not None:
        store = ParameterStore()
        store.load_text(par_text)
    corpus = normalize_bundles(
        [split_powermart_xml(load_powermart_xml(xml_path))],
        param_store=store,
    )
    prop = plan_corpus_hierarchies(corpus.mappings, corpus.workflows)[0]
    cfg = ProjectConfig(
        target_dialect=dialect,
        built_relations=built_relation_index([prop], corpus.mappings),
        source_relations={k: list(v) for k, v in source_relation_index(corpus.mappings).items()},
    )
    res = DeterministicConversionEngine().convert(corpus.mappings[0], prop, dialect, cfg)
    ref_srcs = {
        (m.group(1), m.group(2))
        for ef in res.files
        for m in re.finditer(r"source\(\s*'([^']+)'\s*,\s*'([^']+)'\s*\)", ef.content)
    }
    scaff = emit_project_scaffolding(
        [prop],
        corpus.mappings,
        target_dialect=dialect,
        project_config=cfg,
        referenced_sources=ref_srcs,
    )
    all_files = scaff + res.files
    marts = [
        f for f in res.files if "marts" in f.relative_path.parts and f.file_kind == "sql_model"
    ]
    stagings = [
        f for f in res.files if "staging" in f.relative_path.parts and f.file_kind == "sql_model"
    ]
    sources_ymls = [f for f in scaff if f.file_kind == "sources_yml"]
    proj_yml = next(f for f in scaff if f.relative_path.name == "dbt_project.yml")
    return {
        "corpus": corpus,
        "mapping": corpus.mappings[0],
        "proposal": prop,
        "result": res,
        "scaffolding": scaff,
        "all_files": all_files,
        "mart": marts[0] if marts else None,
        "staging": stagings[0] if stagings else None,
        "sources_ymls": sources_ymls,
        "dbt_project_yml": yaml.safe_load(proj_yml.content),
    }


def _run_cli_json(argv: list[str]) -> tuple[int, dict[str, Any]]:
    stdout_buf = io.StringIO()
    stderr_buf = io.StringIO()
    with redirect_stdout(stdout_buf), redirect_stderr(stderr_buf):
        rc = main(argv)
    raw = stdout_buf.getvalue().strip()
    return rc, (json.loads(raw) if raw else {})


@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
def test_session_pre_and_post_sql_block_with_inf_gen_006_and_pass_allowlist(
    tmp_path: Path,
    dialect: str,
) -> None:
    xml = _build_session_xml(
        sq_inst_attrs={"Pre SQL": "ALTER SESSION SET NLS_DATE_FORMAT='YYYY-MM-DD'"},
        tgt_ext_attrs={
            "Post SQL": "GRANT SELECT ON FACT_ORDERS TO BI_READER",
            "Insert": "YES",
            "Truncate target table option": "YES",
        },
    )
    out = _run_pipeline(tmp_path / dialect, xml, dialect=dialect)
    res = out["result"]
    mart = out["mart"]

    assert res.status == "PARTIAL"
    blockers = [d for d in res.diagnostics if d.code == "INF-GEN-006"]
    assert len(blockers) == 2
    assert any("Pre SQL" in d.message and "SQ_ORDERS" in d.message for d in blockers)
    assert any("Post SQL" in d.message and "FACT_ORDERS" in d.message for d in blockers)
    assert has_todo_marker(mart.content)
    assert "Pre SQL on SQ_ORDERS" in mart.content
    assert "Post SQL on FACT_ORDERS" in mart.content
    assert "pre_hook" not in mart.content
    assert "post_hook" not in mart.content

    val = validate_emitted_files(
        out["all_files"],
        target_dialect=dialect,
        mappings=[out["mapping"]],
        schema_freeze=True,
    )
    codes = {d.code for d in val.diagnostics if d.severity == ErrorSeverity.ERROR}
    assert "INF-VAL-005" not in codes
    assert "INF-VAL-001" not in codes
    assert "INF-VAL-003" not in codes
    assert "INF-VAL-004" in codes


def test_mapping_level_and_session_level_pre_post_sql_are_never_dropped(tmp_path: Path) -> None:
    xml = _build_session_xml(
        session_attrs={
            "Treat source rows as": "Insert",
            "Pre-SQL": "CALL audit_pkg.start_batch()",
        },
        tgt_table_attrs={"Pre SQL": "DELETE FROM FACT_ORDERS WHERE BATCH_ID = 0"},
        tgt_inst_table_attrs={"Post SQL": "ANALYZE TABLE FACT_ORDERS"},
        tgt_ext_attrs={"Insert": "YES", "Truncate target table option": "YES"},
    )
    out = _run_pipeline(tmp_path, xml)
    res = out["result"]
    mart = out["mart"]

    assert res.status == "PARTIAL"
    blockers = [d for d in res.diagnostics if d.code == "INF-GEN-006"]
    msgs = "\n".join(d.message for d in blockers)
    assert "audit_pkg.start_batch()" in msgs
    assert "DELETE FROM FACT_ORDERS" in msgs
    assert "ANALYZE TABLE FACT_ORDERS" in msgs
    assert mart.content.count("TODO(inf2dbt): INF-GEN-006") == 3


def test_multi_target_shared_sq_pre_sql_emits_one_diagnostic_on_shared_intermediate(
    tmp_path: Path,
) -> None:
    xml = """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="FIN" SHARED="NOTSHARED">
      <SOURCE NAME="ORDERS_DEF" DATABASETYPE="Oracle" DBDNAME="ORA_FIN">
        <SOURCEFIELD NAME="ORDER_ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
      </SOURCE>
      <TARGET NAME="TGT_A" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="ORDER_ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
      </TARGET>
      <TARGET NAME="TGT_B" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="ORDER_ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
      </TARGET>
      <MAPPING NAME="m_fanout">
        <TRANSFORMATION NAME="SQ_ORDERS" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="ORDER_ID" DATATYPE="integer" PRECISION="10"
                          SCALE="0" PORTTYPE="INPUT/OUTPUT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="ORDERS_DEF" TRANSFORMATION_NAME="ORDERS_DEF"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_ORDERS" TRANSFORMATION_NAME="SQ_ORDERS"
                  TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="ORDERS_DEF"/>
        </INSTANCE>
        <INSTANCE NAME="TGT_A" TRANSFORMATION_NAME="TGT_A"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <INSTANCE NAME="TGT_B" TRANSFORMATION_NAME="TGT_B"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="ORDERS_DEF" FROMFIELD="ORDER_ID"
                   TOINSTANCE="SQ_ORDERS" TOFIELD="ORDER_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_ORDERS" FROMFIELD="ORDER_ID"
                   TOINSTANCE="TGT_A" TOFIELD="ORDER_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_ORDERS" FROMFIELD="ORDER_ID"
                   TOINSTANCE="TGT_B" TOFIELD="ORDER_ID"/>
      </MAPPING>
      <WORKFLOW NAME="wf_fanout">
        <SESSION NAME="s_fanout" MAPPINGNAME="m_fanout">
          <ATTRIBUTE NAME="Treat source rows as" VALUE="Insert"/>
          <SESSTRANSFORMATIONINST SINSTANCENAME="SQ_ORDERS">
            <ATTRIBUTE NAME="Pre SQL" VALUE="EXEC prep_orders()"/>
          </SESSTRANSFORMATIONINST>
        </SESSION>
        <TASKINSTANCE NAME="Start" TASKTYPE="Start"/>
        <TASKINSTANCE NAME="s_fanout" TASKNAME="s_fanout" TASKTYPE="Session"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_fanout"/>
      </WORKFLOW>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""
    out = _run_pipeline(tmp_path, xml)
    res = out["result"]
    assert res.status == "PARTIAL"
    pre_diags = [d for d in res.diagnostics if d.code == "INF-GEN-006" and "Pre SQL" in d.message]
    assert len(pre_diags) == 1
    int_file = next(f for f in res.files if "intermediate" in f.relative_path.parts)
    assert "TODO(inf2dbt): INF-GEN-006 Pre SQL on SQ_ORDERS" in int_file.content


def test_whitespace_only_pre_post_sql_does_not_block(tmp_path: Path) -> None:
    xml = _build_session_xml(
        sq_inst_attrs={"Pre SQL": "   ", "Post SQL": "\n\t  "},
        tgt_ext_attrs={"Insert": "YES", "Truncate target table option": "YES"},
    )
    out = _run_pipeline(tmp_path, xml)
    assert out["result"].status == "CONVERTED"
    assert not any(d.code == "INF-GEN-006" for d in out["result"].diagnostics)


@pytest.mark.parametrize(
    ("sq_attrs", "par_text", "exp_sys", "exp_schema", "exp_tbl_name", "exp_identifier"),
    [
        (
            {"Source table name": "ORDERS_LIVE"},
            None,
            "ora_fin",
            "ora_fin",
            "orders_live",
            "ORDERS_LIVE",
        ),
        (
            {"Source table name": "$SourceTableName", "Table Name Prefix": "RAW_FIN"},
            "[FIN.WF:wf_orders.ST:s_m_orders]\n$SourceTableName=ORDERS_LIVE\n",
            "raw_fin",
            "RAW_FIN",
            "orders_live",
            "ORDERS_LIVE",
        ),
        (
            {"Source Table Name": "RAW_FIN.ORDERS_ARCHIVE"},
            None,
            "raw_fin",
            "RAW_FIN",
            "orders_archive",
            "ORDERS_ARCHIVE",
        ),
        (
            {"Table Name Prefix": "$ParamSrcSchema."},
            "[FIN.WF:wf_orders.ST:s_m_orders]\n$ParamSrcSchema=STAGE_FIN\n",
            "stage_fin",
            "STAGE_FIN",
            "orders_def",
            "ORDERS_DEF",
        ),
    ],
)
def test_source_table_and_prefix_overrides_honoured_end_to_end(
    tmp_path: Path,
    sq_attrs: dict[str, str],
    par_text: str | None,
    exp_sys: str,
    exp_schema: str,
    exp_tbl_name: str,
    exp_identifier: str,
) -> None:
    xml = _build_session_xml(
        sq_inst_attrs=sq_attrs,
        tgt_ext_attrs={"Insert": "YES", "Truncate target table option": "YES"},
        source_filter=f"{exp_identifier}.AMT > 0",
    )
    out = _run_pipeline(tmp_path, xml, par_text=par_text)
    res = out["result"]
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert not any(has_todo_marker(f.content) for f in out["all_files"])

    stg = out["staging"]
    expected_stg_path = Path("models") / "staging" / exp_sys / f"stg_{exp_sys}__{exp_tbl_name}.sql"
    assert stg.relative_path == expected_stg_path
    assert f"source('{exp_sys}', '{exp_tbl_name}')" in stg.content
    assert "order_id" in stg.content and "amt" in stg.content

    expected_src_yml = f"_{exp_sys}__sources.yml"
    src_yml = next(f for f in out["sources_ymls"] if f.relative_path.name == expected_src_yml)
    src_doc = yaml.safe_load(src_yml.content)
    assert src_doc["sources"][0]["name"] == exp_sys
    assert src_doc["sources"][0]["schema"] == exp_schema
    tbl = src_doc["sources"][0]["tables"][0]
    assert tbl["name"] == exp_tbl_name
    assert tbl["identifier"] == exp_identifier
    assert [c["name"] for c in tbl["columns"]] == ["order_id", "amt"]

    proj_vars = out["dbt_project_yml"].get("vars") or {}
    assert "sourcetablename" not in proj_vars
    assert "paramsrcschema" not in proj_vars

    val = validate_emitted_files(
        out["all_files"],
        target_dialect="duckdb",
        mappings=[out["mapping"]],
        schema_freeze=True,
    )
    assert val.passed, [d.message for d in val.diagnostics]

    dbt_dir = tmp_path / "dbt_proj"
    write_emitted_files(dbt_dir, out["all_files"])
    explain = run_offline_duckdb_explain(dbt_dir, target_dialect="duckdb")
    assert explain.passed, [d.message for d in explain.diagnostics]
    assert explain.stub_tables_created == 1
    assert explain.models_explained == explain.models_total >= 2


@pytest.mark.parametrize(
    ("src_attrs", "sq_attrs", "extra_vars", "par_text", "expected_fragment"),
    [
        (
            {},
            {"Source table name": "$SourceTableName"},
            None,
            None,
            "unresolved parameter",
        ),
        (
            {},
            {"Table Name Prefix": "$ParamSrcSchema"},
            None,
            None,
            "unresolved parameter",
        ),
        (
            {},
            {"Source table name": "$$DYN_SRC_TBL"},
            [("$$DYN_SRC_TBL", "string", "NO", "ORDERS_INIT")],
            None,
            "persisted mapping variable",
        ),
        (
            {},
            {"Table Name Prefix": "PROD_DB.RAW_FIN"},
            None,
            None,
            "multi-part qualifier",
        ),
        (
            {"Source table name": "ORDERS_A"},
            {"Source table name": "ORDERS_B"},
            None,
            None,
            "Conflicting Source table name",
        ),
        (
            {"Table Name Prefix": "RAW_A"},
            {"Source table name": "RAW_B.ORDERS_X"},
            None,
            None,
            "Conflicting source schema",
        ),
    ],
)
def test_unresolved_dynamic_or_conflicting_source_overrides_block(
    tmp_path: Path,
    src_attrs: dict[str, str],
    sq_attrs: dict[str, str],
    extra_vars: list[tuple[str, str, str, str]] | None,
    par_text: str | None,
    expected_fragment: str,
) -> None:
    xml = _build_session_xml(
        src_inst_attrs=src_attrs or None,
        sq_inst_attrs=sq_attrs,
        tgt_ext_attrs={"Insert": "YES", "Truncate target table option": "YES"},
        extra_variables=extra_vars,
    )
    out = _run_pipeline(tmp_path, xml, par_text=par_text)
    res = out["result"]
    assert res.status == "PARTIAL"
    assert any(
        d.code == "INF-GEN-006" and expected_fragment in d.message for d in res.diagnostics
    ), [d.message for d in res.diagnostics]
    assert has_todo_marker(out["staging"].content)
    assert has_todo_marker(out["mart"].content)


def test_multi_source_sq_source_table_override_blocks(tmp_path: Path) -> None:
    xml = """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="FIN" SHARED="NOTSHARED">
      <SOURCE NAME="SRC_A" DATABASETYPE="Oracle" DBDNAME="ORA_FIN">
        <SOURCEFIELD NAME="ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
      </SOURCE>
      <SOURCE NAME="SRC_B" DATABASETYPE="Oracle" DBDNAME="ORA_FIN">
        <SOURCEFIELD NAME="ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
      </SOURCE>
      <TARGET NAME="TGT" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
      </TARGET>
      <MAPPING NAME="m_multi">
        <TRANSFORMATION NAME="SQ_AB" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="ID" DATATYPE="integer" PRECISION="10"
                          SCALE="0" PORTTYPE="INPUT/OUTPUT"/>
          <TABLEATTRIBUTE NAME="User Defined Join" VALUE="SRC_A.ID = SRC_B.ID"/>
        </TRANSFORMATION>
        <INSTANCE NAME="SRC_A" TRANSFORMATION_NAME="SRC_A"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SRC_B" TRANSFORMATION_NAME="SRC_B"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_AB" TRANSFORMATION_NAME="SQ_AB"
                  TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_A"/>
          <ASSOCIATED_SOURCE_INSTANCE NAME="SRC_B"/>
        </INSTANCE>
        <INSTANCE NAME="TGT" TRANSFORMATION_NAME="TGT"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="SRC_A" FROMFIELD="ID" TOINSTANCE="SQ_AB" TOFIELD="ID"/>
        <CONNECTOR FROMINSTANCE="SQ_AB" FROMFIELD="ID" TOINSTANCE="TGT" TOFIELD="ID"/>
      </MAPPING>
      <WORKFLOW NAME="wf_multi">
        <SESSION NAME="s_multi" MAPPINGNAME="m_multi">
          <ATTRIBUTE NAME="Treat source rows as" VALUE="Insert"/>
          <SESSTRANSFORMATIONINST SINSTANCENAME="SQ_AB">
            <ATTRIBUTE NAME="Source table name" VALUE="AMBIGUOUS_TBL"/>
          </SESSTRANSFORMATIONINST>
        </SESSION>
        <TASKINSTANCE NAME="Start" TASKTYPE="Start"/>
        <TASKINSTANCE NAME="s_multi" TASKNAME="s_multi" TASKTYPE="Session"/>
        <WORKFLOWLINK FROMTASK="Start" TOTASK="s_multi"/>
      </WORKFLOW>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""
    out = _run_pipeline(tmp_path, xml)
    res = out["result"]
    assert res.status == "PARTIAL"
    assert any(
        d.code == "INF-GEN-006" and "Multi-source Source Qualifier" in d.message
        for d in res.diagnostics
    )
    assert has_todo_marker(out["mart"].content)


@pytest.mark.parametrize(
    ("tgt_name_attr", "par_text"),
    [
        ("FACT_ORDERS_V2", None),
        ("$TargetTableName", "[FIN.WF:wf_orders.ST:s_m_orders]\n$TargetTableName=FACT_ORDERS_V2\n"),
    ],
)
def test_target_table_name_override_honoured_without_forbidden_alias(
    tmp_path: Path,
    tgt_name_attr: str,
    par_text: str | None,
) -> None:
    xml = _build_session_xml(
        tgt_ext_attrs={
            "Target Table Name": tgt_name_attr,
            "Insert": "YES",
            "Truncate target table option": "YES",
        },
    )
    out = _run_pipeline(tmp_path, xml, par_text=par_text)
    res = out["result"]
    mart = out["mart"]

    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert mart.relative_path == Path("models/marts/fin/fact_orders_v2.sql")
    assert "alias=" not in mart.content
    assert "schema=" not in mart.content

    schema_yml = next(f for f in res.files if f.file_kind == "schema_yml")
    schema_doc = yaml.safe_load(schema_yml.content)
    assert schema_doc["models"][0]["name"] == "fact_orders_v2"
    assert "targettablename" not in (out["dbt_project_yml"].get("vars") or {})

    built = built_relation_index([out["proposal"]], [out["mapping"]])
    assert built == {"fact_orders_v2": "fact_orders_v2"}
    m_dup = out["mapping"].model_copy(update={"mapping_name": "m_orders_2"})
    assert "/fact_orders_v2" in find_shared_targets([out["mapping"], m_dup])

    val = validate_emitted_files(
        out["all_files"], target_dialect="duckdb", mappings=[out["mapping"]], schema_freeze=True
    )
    assert val.passed, [d.message for d in val.diagnostics]

    dbt_dir = tmp_path / "dbt_proj"
    write_emitted_files(dbt_dir, out["all_files"])
    explain = run_offline_duckdb_explain(dbt_dir, target_dialect="duckdb")
    assert explain.passed, [d.message for d in explain.diagnostics]


def test_self_lookup_on_overridden_target_table_name_blocks(tmp_path: Path) -> None:
    xml = _build_session_xml(
        tgt_ext_attrs={
            "Target Table Name": "FACT_ORDERS_V2",
            "Insert": "YES",
            "Truncate target table option": "YES",
        },
        lookup_table="FACT_ORDERS_V2",
    )
    out = _run_pipeline(tmp_path, xml)
    assert out["result"].status == "PARTIAL"
    assert any(
        d.code == "INF-GEN-006" and "self lookup" in d.message
        for d in out["result"].diagnostics
    )
    assert has_todo_marker(out["mart"].content)


@pytest.mark.parametrize(
    ("tgt_attrs", "expected_fragment"),
    [
        ({"Target Table Name": "$TargetTableName"}, "unresolved parameter"),
        ({"Table Name Prefix": "DW_FIN"}, "custom schema/prefix"),
        ({"Table Name Prefix": "$ParamTgtSchema"}, "unresolved parameter"),
        ({"Target Table Name": "DW_FIN.FACT_ORDERS_V2"}, "specifies target schema 'DW_FIN'"),
        ({"Owner Name": "DW_FIN"}, "custom schema/prefix"),
    ],
)
def test_target_prefix_or_unresolved_target_table_blocks_for_review(
    tmp_path: Path,
    tgt_attrs: dict[str, str],
    expected_fragment: str,
) -> None:
    xml = _build_session_xml(
        tgt_ext_attrs={"Insert": "YES", "Truncate target table option": "YES", **tgt_attrs},
    )
    out = _run_pipeline(tmp_path, xml)
    res = out["result"]
    mart = out["mart"]

    assert res.status == "PARTIAL"
    assert any(
        d.code == "INF-GEN-006" and expected_fragment in d.message for d in res.diagnostics
    ), [d.message for d in res.diagnostics]
    assert has_todo_marker(mart.content)
    val = validate_emitted_files(
        out["all_files"], target_dialect="duckdb", mappings=[out["mapping"]], schema_freeze=True
    )
    assert "INF-VAL-005" not in {d.code for d in val.diagnostics}


def test_stale_proposal_ignoring_target_table_name_blocks(tmp_path: Path) -> None:
    xml = _build_session_xml(
        tgt_ext_attrs={
            "Target Table Name": "FACT_ORDERS_V2",
            "Insert": "YES",
            "Truncate target table option": "YES",
        },
    )
    xml_path = tmp_path / "stale.xml"
    xml_path.write_text(xml, encoding="utf-8")
    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(xml_path))])
    prop = plan_corpus_hierarchies(corpus.mappings, corpus.workflows)[0]
    stale_models = [
        pm.model_copy(
            update={
                "model_name": "fact_orders",
                "relative_path": Path("models/marts/fin/fact_orders.sql"),
            }
        )
        if pm.layer == "marts"
        else pm
        for pm in prop.models
    ]
    stale_prop = prop.model_copy(update={"models": stale_models})
    res = DeterministicConversionEngine().convert(
        corpus.mappings[0], stale_prop, "duckdb", ProjectConfig(target_dialect="duckdb")
    )
    assert res.status == "PARTIAL"
    assert any(
        d.code == "INF-GEN-006" and "FACT_ORDERS_V2" in d.message for d in res.diagnostics
    )
    mart = next(f for f in res.files if f.relative_path.name == "fact_orders.sql")
    assert has_todo_marker(mart.content)


def test_lookup_table_prefix_honoured_and_unresolved_lookup_override_blocked(
    tmp_path: Path,
) -> None:
    xml_ok = _build_session_xml(
        tgt_ext_attrs={"Insert": "YES", "Truncate target table option": "YES"},
        lookup_table="REF_DIM",
        lookup_sess_attrs={"Table Name Prefix": "REF_SCHEMA"},
    )
    out_ok = _run_pipeline(tmp_path / "ok", xml_ok)
    assert out_ok["result"].status == "CONVERTED", [d.message for d in out_ok["result"].diagnostics]
    assert "source('ref_schema', 'ref_dim')" in out_ok["mart"].content
    ref_yml = next(
        f for f in out_ok["sources_ymls"] if f.relative_path.name == "_ref_schema__sources.yml"
    )
    ref_doc = yaml.safe_load(ref_yml.content)
    assert ref_doc["sources"][0]["schema"] == "REF_SCHEMA"
    assert ref_doc["sources"][0]["tables"][0]["identifier"] == "REF_DIM"

    xml_bad = _build_session_xml(
        tgt_ext_attrs={"Insert": "YES", "Truncate target table option": "YES"},
        lookup_table="$ParamLkpTable",
    )
    out_bad = _run_pipeline(tmp_path / "bad", xml_bad)
    assert out_bad["result"].status == "PARTIAL"
    assert any(
        d.code == "INF-GEN-006" and "unresolved parameter" in d.message
        for d in out_bad["result"].diagnostics
    )
    assert has_todo_marker(out_bad["mart"].content)


@pytest.mark.parametrize(
    ("treat", "upd_expr", "tgt_flags", "expected_fragment"),
    [
        (
            "Insert",
            None,
            {"Insert": "NO", "Truncate target table option": "NO"},
            "Insert=NO",
        ),
        (
            "Data driven",
            "IIF(AMT > 0, DD_INSERT, DD_UPDATE)",
            {
                "Insert": "NO",
                "Update as Update": "YES",
                "Update as Insert": "NO",
                "Update else Insert": "NO",
                "Truncate target table option": "NO",
            },
            "Insert=NO",
        ),
        (
            "Data driven",
            "IIF(AMT > 0, DD_INSERT, DD_UPDATE)",
            {
                "Insert": "NO",
                "Update as Update": "NO",
                "Update as Insert": "YES",
                "Update else Insert": "NO",
                "Truncate target table option": "NO",
            },
            "Update as Insert=YES with Insert=NO",
        ),
        (
            "Data driven",
            "IIF(AMT > 0, DD_INSERT, DD_UPDATE)",
            {
                "Insert": "YES",
                "Update as Update": "NO",
                "Update as Insert": "NO",
                "Update else Insert": "NO",
                "Truncate target table option": "NO",
            },
            "disables all update modes",
        ),
        (
            "Data driven",
            "IIF(AMT > 0, DD_INSERT, DD_UPDATE)",
            {
                "Insert": "YES",
                "Update as Update": "NO",
                "Update as Insert": "YES",
                "Update else Insert": "YES",
                "Truncate target table option": "NO",
            },
            "conflicting update flags",
        ),
        (
            "Delete",
            None,
            {"Delete": "NO", "Truncate target table option": "NO"},
            "Delete=NO",
        ),
        (
            "Insert",
            None,
            {
                "Insert": "YES",
                "Update Override": (
                    "UPDATE FACT_ORDERS SET AMT = :TU.AMT WHERE ORDER_ID = :TU.ORDER_ID"
                ),
                "Truncate target table option": "NO",
            },
            "Update Override",
        ),
    ],
)
def test_unsupported_or_row_dropping_target_load_flags_block(
    tmp_path: Path,
    treat: str,
    upd_expr: str | None,
    tgt_flags: dict[str, str],
    expected_fragment: str,
) -> None:
    xml = _build_session_xml(
        session_attrs={"Treat source rows as": treat},
        upd_expr=upd_expr,
        tgt_ext_attrs=tgt_flags,
    )
    out = _run_pipeline(tmp_path, xml)
    res = out["result"]
    mart = out["mart"]

    assert res.status == "PARTIAL"
    assert any(
        d.code == "INF-GEN-006" and expected_fragment in d.message for d in res.diagnostics
    ), [d.message for d in res.diagnostics]
    assert has_todo_marker(mart.content)


def test_enable_test_load_yes_blocks(tmp_path: Path) -> None:
    xml = _build_session_xml(
        session_attrs={"Treat source rows as": "Insert", "Enable Test Load": "YES"},
        tgt_ext_attrs={"Insert": "YES", "Truncate target table option": "YES"},
    )
    out = _run_pipeline(tmp_path, xml)
    assert out["result"].status == "PARTIAL"
    assert any(
        d.code == "INF-GEN-006" and "Enable Test Load=YES" in d.message
        for d in out["result"].diagnostics
    )
    assert has_todo_marker(out["mart"].content)


@pytest.mark.parametrize(
    ("treat", "upd_expr", "truncate", "expect_mat"),
    [
        ("Data driven", "IIF(AMT > 0, DD_INSERT, DD_UPDATE)", "NO", "incremental"),
        ("Update", None, "NO", "incremental"),
        ("Insert", None, "NO", "incremental"),
        ("Data driven", "IIF(AMT > 0, DD_INSERT, DD_UPDATE)", "YES", "table"),
    ],
)
def test_update_as_insert_yes_never_emits_pk_merge(
    tmp_path: Path,
    treat: str,
    upd_expr: str | None,
    truncate: str,
    expect_mat: str,
) -> None:
    xml = _build_session_xml(
        session_attrs={"Treat source rows as": treat},
        upd_expr=upd_expr,
        tgt_ext_attrs={
            "Insert": "YES",
            "Update as Update": "NO",
            "Update as Insert": "YES",
            "Update else Insert": "NO",
            "Delete": "NO",
            "Truncate target table option": truncate,
        },
    )
    out = _run_pipeline(tmp_path, xml)
    res = out["result"]
    mart = out["mart"]

    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert f"materialized='{expect_mat}'" in mart.content
    assert "unique_key=" not in mart.content
    assert "incremental_strategy='merge'" not in mart.content
    assert "merge_update_columns=" not in mart.content

    val = validate_emitted_files(
        out["all_files"], target_dialect="duckdb", mappings=[out["mapping"]], schema_freeze=True
    )
    assert val.passed, [d.message for d in val.diagnostics]


def test_update_else_insert_yes_honours_upsert_with_pk_and_blocks_without_pk(
    tmp_path: Path,
) -> None:
    tgt_flags = {
        "Insert": "YES",
        "Update as Update": "NO",
        "Update as Insert": "NO",
        "Update else Insert": "YES",
        "Delete": "NO",
        "Truncate target table option": "NO",
    }
    xml_pk = _build_session_xml(
        session_attrs={"Treat source rows as": "Update"},
        tgt_ext_attrs=tgt_flags,
        include_pk=True,
    )
    out_pk = _run_pipeline(tmp_path / "with_pk", xml_pk)
    assert out_pk["result"].status == "CONVERTED", [d.message for d in out_pk["result"].diagnostics]
    assert "materialized='incremental'" in out_pk["mart"].content
    assert 'unique_key=["order_id"]' in out_pk["mart"].content
    assert "incremental_strategy='merge'" in out_pk["mart"].content
    assert 'merge_update_columns=["amt"]' in out_pk["mart"].content

    xml_nopk = _build_session_xml(
        session_attrs={"Treat source rows as": "Update"},
        tgt_ext_attrs=tgt_flags,
        include_pk=False,
    )
    out_nopk = _run_pipeline(tmp_path / "no_pk", xml_nopk)
    assert out_nopk["result"].status == "PARTIAL"
    assert any(
        d.code == "INF-GEN-006" and "no PRIMARY KEY" in d.message
        for d in out_nopk["result"].diagnostics
    )
    assert has_todo_marker(out_nopk["mart"].content)


def test_cli_e2e_session_settings_honoured_and_blocked(tmp_path: Path) -> None:
    clean_dir = tmp_path / "clean"
    clean_dir.mkdir()
    xml_clean = clean_dir / "clean.xml"
    xml_clean.write_text(
        _build_session_xml(
            session_attrs={"Treat source rows as": "Data driven"},
            upd_expr="IIF(AMT > 0, DD_INSERT, DD_UPDATE)",
            sq_inst_attrs={
                "Source table name": "$SourceTableName",
                "Table Name Prefix": "RAW_FIN",
            },
            tgt_ext_attrs={
                "Target Table Name": "$TargetTableName",
                "Insert": "YES",
                "Update as Update": "NO",
                "Update as Insert": "YES",
                "Update else Insert": "NO",
                "Delete": "NO",
                "Truncate target table option": "NO",
            },
        ),
        encoding="utf-8",
    )
    par_clean = clean_dir / "wf.par"
    par_clean.write_text(
        "[FIN.WF:wf_orders.ST:s_m_orders]\n"
        "$SourceTableName=ORDERS_LIVE\n"
        "$TargetTableName=FACT_ORDERS_HIST\n",
        encoding="utf-8",
    )
    ir_dir, prop_dir, dbt_dir, state_db = (
        clean_dir / "ir",
        clean_dir / "proposals",
        clean_dir / "dbt",
        clean_dir / "state.db",
    )
    rc_ing, _ = _run_cli_json(
        [
            "ingest",
            "--input",
            str(xml_clean),
            "--params",
            str(par_clean),
            "--out-ir",
            str(ir_dir),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    assert rc_ing == 0
    rc_prop, _ = _run_cli_json(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--out-proposal",
            str(prop_dir),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    assert rc_prop == 0
    for pf in sorted(prop_dir.glob("*.yml")):
        approve_proposal_file(pf)

    rc_conv, conv = _run_cli_json(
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
            "--schema-freeze",
            "true",
            "--packages-mode",
            "local",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    assert rc_conv == 0, conv
    assert conv["status"] == "PASS"
    assert conv["conversions"][0]["status"] == "CONVERTED"
    assert (dbt_dir / "models/marts/fin/fact_orders_hist.sql").is_file()
    mart_sql = (dbt_dir / "models/marts/fin/fact_orders_hist.sql").read_text(encoding="utf-8")
    assert "materialized='incremental'" in mart_sql
    assert "unique_key=" not in mart_sql
    src_doc = yaml.safe_load(
        (dbt_dir / "models/staging/raw_fin/_raw_fin__sources.yml").read_text(encoding="utf-8")
    )
    assert src_doc["sources"][0]["schema"] == "RAW_FIN"
    assert src_doc["sources"][0]["tables"][0]["identifier"] == "ORDERS_LIVE"
    proj_doc = yaml.safe_load((dbt_dir / "dbt_project.yml").read_text(encoding="utf-8"))
    assert "sourcetablename" not in (proj_doc.get("vars") or {})
    assert "targettablename" not in (proj_doc.get("vars") or {})

    rc_val, val_payload = _run_cli_json(
        [
            "validate",
            "--dbt-dir",
            str(dbt_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            "--schema-freeze",
            "true",
            "--offline-stubs",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    assert rc_val == 0, val_payload

    blk_dir = tmp_path / "blocked"
    blk_dir.mkdir()
    xml_blk = blk_dir / "blocked.xml"
    xml_blk.write_text(
        _build_session_xml(
            sq_inst_attrs={"Pre SQL": "TRUNCATE TABLE AUDIT_LOG"},
            tgt_ext_attrs={"Insert": "NO", "Truncate target table option": "NO"},
        ),
        encoding="utf-8",
    )
    b_ir, b_prop, b_dbt, b_db = (
        blk_dir / "ir",
        blk_dir / "proposals",
        blk_dir / "dbt",
        blk_dir / "state.db",
    )
    assert (
        _run_cli_json(
            [
                "ingest",
                "--input",
                str(xml_blk),
                "--out-ir",
                str(b_ir),
                "--state-db",
                str(b_db),
                "--format",
                "json",
            ]
        )[0]
        == 0
    )
    assert (
        _run_cli_json(
            [
                "propose",
                "--ir-dir",
                str(b_ir),
                "--out-proposal",
                str(b_prop),
                "--state-db",
                str(b_db),
                "--format",
                "json",
            ]
        )[0]
        == 0
    )
    for pf in sorted(b_prop.glob("*.yml")):
        approve_proposal_file(pf)

    rc_bconv, bconv = _run_cli_json(
        [
            "convert",
            "--proposal",
            str(b_prop),
            "--ir-dir",
            str(b_ir),
            "--target-dialect",
            "duckdb",
            "--dbt-dir",
            str(b_dbt),
            "--mode",
            "deterministic",
            "--schema-freeze",
            "true",
            "--packages-mode",
            "local",
            "--state-db",
            str(b_db),
            "--format",
            "json",
        ]
    )
    assert rc_bconv == 1
    assert bconv["status"] == "FAIL"
    assert bconv["conversions"][0]["status"] == "PARTIAL"
    diag_msgs = [d["message"] for d in bconv["diagnostics"] if d["code"] == "INF-GEN-006"]
    assert any("Pre SQL" in m for m in diag_msgs)
    assert any("Insert=NO" in m for m in diag_msgs)
    blk_sql = (b_dbt / "models/marts/fin/fact_orders.sql").read_text(encoding="utf-8")
    assert has_todo_marker(blk_sql)
