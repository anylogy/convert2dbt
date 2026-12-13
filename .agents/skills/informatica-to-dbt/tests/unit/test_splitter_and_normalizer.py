from __future__ import annotations

from pathlib import Path

from inf2dbt.ingest.normalizer import normalize_bundles
from inf2dbt.ingest.splitter import (
    load_ir_directory,
    split_powermart_xml,
    write_ir_directory,
)
from inf2dbt.ingest.xml_loader import load_powermart_xml


def test_split_and_normalize_employees_fixture(
    employees_xml_path: Path,
    tmp_path: Path,
) -> None:
    loaded = load_powermart_xml(employees_xml_path)
    bundle = split_powermart_xml(loaded)
    corpus = normalize_bundles([bundle])

    assert len(corpus.mappings) == 1
    assert len(corpus.workflows) == 1
    assert corpus.diagnostics == []

    m = corpus.mappings[0]
    assert m.folder_name == "Conversion_From_Infa"
    assert m.mapping_name == "m_employees_load"
    assert m.source_db_types == ["Teradata"]
    assert m.target_load_order == ["dim_party", "dim_departments_INS"]
    assert {v.name for v in m.variables} == {"$$VAR100", "$$VAR200"}
    assert m.resolved_params == {"$$VAR100": "ABCDE", "$$VAR200": "200"}

    nodes_by_name = {n.instance_name: n for n in m.nodes}
    assert set(nodes_by_name.keys()) == {
        "Employees",
        "SQ_Employees",
        "Exp_employee_attr",
        "AGGTRANS",
        "filter_active_dept",
        "filter_2",
        "exp_finalize",
        "Exp_2",
        "dim_party",
        "dim_departments_INS",
    }
    assert (
        nodes_by_name["filter_2"].attributes["Filter Condition"]
        == "dept_name_filtered <> 'ZZZ'\nand last_name <> 'YYY'"
    )
    dpt_port = next(p for p in nodes_by_name["AGGTRANS"].ports if p.name == "dpt_nm")
    assert dpt_port.expression_type == "GROUPBY"
    assert m.session_overrides["__session__"]["Treat source rows as"] == "Insert"

    wf = corpus.workflows[0]
    assert wf.workflow_name == "wf_m_employees_load"
    sess_task = next(t for t in wf.tasks if t.instance_name == "s_m_employees_load")
    assert sess_task.task_type == "Session"
    assert sess_task.mapping_name == "m_employees_load"
    assert any(
        lk.from_task == "Start" and lk.to_task == "s_m_employees_load" for lk in wf.links
    )

    out_dir = tmp_path / "ir"
    write_ir_directory(out_dir, corpus.mappings, corpus.workflows)
    reloaded_mappings, reloaded_workflows = load_ir_directory(out_dir)
    assert len(reloaded_mappings) == 1
    assert len(reloaded_workflows) == 1
    assert reloaded_mappings[0].model_dump() == m.model_dump()
    assert reloaded_workflows[0].model_dump() == wf.model_dump()


def test_shortcut_resolution_and_missing_shortcut_diagnostic(tmp_path: Path) -> None:
    xml = """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="SHARED_SRC" SHARED="SHARED">
      <SOURCE NAME="SRC_CUST" DATABASETYPE="Oracle" DBDNAME="ORA_CRM">
        <SOURCEFIELD NAME="CUST_ID" DATATYPE="number" PRECISION="10" SCALE="0"/>
      </SOURCE>
    </FOLDER>
    <FOLDER NAME="APP_FOLDER" SHARED="NOTSHARED">
      <SHORTCUT NAME="Shortcut_to_SRC_CUST" REFOBJECTNAME="SRC_CUST"
                FOLDERNAME="SHARED_SRC" OBJECTTYPE="SOURCE"/>
      <SHORTCUT NAME="Shortcut_to_MISSING_TGT" REFOBJECTNAME="NO_SUCH_TGT"
                FOLDERNAME="MISSING_FOLDER" OBJECTTYPE="TARGET"/>
      <MAPPING NAME="m_sc_test">
        <INSTANCE NAME="Shortcut_to_SRC_CUST" TRANSFORMATION_NAME="Shortcut_to_SRC_CUST"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="Shortcut_to_MISSING_TGT" TRANSFORMATION_NAME="Shortcut_to_MISSING_TGT"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
      </MAPPING>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""
    p = tmp_path / "shortcuts.xml"
    p.write_text(xml, encoding="utf-8")
    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(p))])

    m = corpus.mappings[0]
    src_node = next(n for n in m.nodes if n.instance_name == "Shortcut_to_SRC_CUST")
    assert src_node.transformation_name == "SRC_CUST"
    assert [pt.name for pt in src_node.ports] == ["CUST_ID"]
    assert src_node.attributes["resolved_from_shortcut"] == "SHARED_SRC/SRC_CUST"
    assert "Oracle" in m.source_db_types

    assert any(d.code == "INF-ING-003" for d in corpus.diagnostics)


def test_mapplet_inlining_vs_reuse_and_conflicting_sessions(tmp_path: Path) -> None:
    xml = """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="F1" SHARED="NOTSHARED">
      <SOURCE NAME="S1" DATABASETYPE="Oracle">
        <SOURCEFIELD NAME="ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
      </SOURCE>
      <TARGET NAME="T1" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="ID_OUT" DATATYPE="integer" PRECISION="10" SCALE="0"/>
      </TARGET>
      <MAPPLET NAME="mplt_single">
        <TRANSFORMATION NAME="mplt_in" TYPE="Input Transformation">
          <TRANSFORMFIELD NAME="IN_ID" DATATYPE="integer" PORTTYPE="OUTPUT"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="exp_clean" TYPE="Expression">
          <TRANSFORMFIELD NAME="IN_ID" DATATYPE="integer" PORTTYPE="INPUT"/>
          <TRANSFORMFIELD NAME="OUT_ID" DATATYPE="integer" PORTTYPE="OUTPUT"
                          EXPRESSION="IN_ID + 1"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="mplt_out" TYPE="Output Transformation">
          <TRANSFORMFIELD NAME="OUT_ID" DATATYPE="integer" PORTTYPE="INPUT"/>
        </TRANSFORMATION>
        <INSTANCE NAME="mplt_in" TRANSFORMATION_NAME="mplt_in"
                  TRANSFORMATION_TYPE="Input Transformation" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="exp_clean" TRANSFORMATION_NAME="exp_clean"
                  TRANSFORMATION_TYPE="Expression" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="mplt_out" TRANSFORMATION_NAME="mplt_out"
                  TRANSFORMATION_TYPE="Output Transformation" TYPE="TRANSFORMATION"/>
        <CONNECTOR FROMINSTANCE="mplt_in" FROMFIELD="IN_ID"
                   TOINSTANCE="exp_clean" TOFIELD="IN_ID"/>
        <CONNECTOR FROMINSTANCE="exp_clean" FROMFIELD="OUT_ID"
                   TOINSTANCE="mplt_out" TOFIELD="OUT_ID"/>
      </MAPPLET>
      <MAPPLET NAME="mplt_shared">
        <TRANSFORMATION NAME="mplt_in" TYPE="Input Transformation"/>
        <TRANSFORMATION NAME="mplt_out" TYPE="Output Transformation"/>
        <INSTANCE NAME="mplt_in" TRANSFORMATION_NAME="mplt_in"
                  TRANSFORMATION_TYPE="Input Transformation" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="mplt_out" TRANSFORMATION_NAME="mplt_out"
                  TRANSFORMATION_TYPE="Output Transformation" TYPE="TRANSFORMATION"/>
      </MAPPLET>
      <MAPPING NAME="m_one">
        <INSTANCE NAME="S1" TRANSFORMATION_NAME="S1"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="mp1" TRANSFORMATION_NAME="mplt_single"
                  TRANSFORMATION_TYPE="Mapplet" TYPE="MAPPLET"/>
        <INSTANCE NAME="mp_sh" TRANSFORMATION_NAME="mplt_shared"
                  TRANSFORMATION_TYPE="Mapplet" TYPE="MAPPLET"/>
        <INSTANCE NAME="T1" TRANSFORMATION_NAME="T1"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="S1" FROMFIELD="ID" TOINSTANCE="mp1" TOFIELD="IN_ID"/>
        <CONNECTOR FROMINSTANCE="mp1" FROMFIELD="OUT_ID" TOINSTANCE="T1" TOFIELD="ID_OUT"/>
      </MAPPING>
      <MAPPING NAME="m_two">
        <INSTANCE NAME="S1" TRANSFORMATION_NAME="S1"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="mp_sh2" TRANSFORMATION_NAME="mplt_shared"
                  TRANSFORMATION_TYPE="Mapplet" TYPE="MAPPLET"/>
        <INSTANCE NAME="T1" TRANSFORMATION_NAME="T1"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
      </MAPPING>
      <SESSION NAME="s_m_two_ins" MAPPINGNAME="m_two" REUSABLE="YES">
        <ATTRIBUTE NAME="Treat source rows as" VALUE="Insert"/>
      </SESSION>
      <SESSION NAME="s_m_two_upd" MAPPINGNAME="m_two" REUSABLE="YES">
        <ATTRIBUTE NAME="Treat source rows as" VALUE="Data Driven"/>
      </SESSION>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""
    p = tmp_path / "mapplets_sessions.xml"
    p.write_text(xml, encoding="utf-8")
    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(p))])

    m_one = next(m for m in corpus.mappings if m.mapping_name == "m_one")
    node_names = {n.instance_name for n in m_one.nodes}
    assert "mp1__exp_clean" in node_names
    assert "mp1" not in node_names
    assert any(
        c.from_instance == "S1" and c.to_instance == "mp1__exp_clean" for c in m_one.connectors
    )
    assert any(
        c.from_instance == "mp1__exp_clean" and c.to_instance == "T1" for c in m_one.connectors
    )
    assert m_one.reused_mapplets == ["mplt_shared"]
    sh_node = next(n for n in m_one.nodes if n.instance_name == "mp_sh")
    assert sh_node.attributes["mapplet_reuse_count"] == "2"

    m_two_variants = [m for m in corpus.mappings if m.mapping_name == "m_two"]
    assert len(m_two_variants) == 2
    assert {m.session_name for m in m_two_variants} == {"s_m_two_ins", "s_m_two_upd"}
    assert any(d.code == "INF-ANA-002" for d in corpus.diagnostics)
