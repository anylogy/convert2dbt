from __future__ import annotations

from pathlib import Path

import duckdb
import jinja2
import pytest

from inf2dbt.convert.deterministic import (
    DeterministicConversionEngine,
    find_shared_targets,
    shared_target_blockers,
)
from inf2dbt.ingest.normalizer import normalize_bundles
from inf2dbt.ingest.splitter import split_powermart_xml
from inf2dbt.ingest.xml_loader import load_powermart_xml
from inf2dbt.models.config import ProjectConfig
from inf2dbt.models.ir import ConnectorIR, MappingIR, MappingVariableIR, NodeIR, PortIR
from inf2dbt.propose.hierarchy_planner import plan_corpus_hierarchies, plan_workflow_hierarchy


def _port(name: str, ptype: str = "INPUT/OUTPUT", **kw: object) -> PortIR:
    return PortIR(name=name, datatype=str(kw.pop("datatype", "string")), port_type=ptype, **kw)


def _two_source_mapping(user_join: str, *, session: dict | None = None) -> MappingIR:
    src_a = NodeIR(
        instance_name="A_TBL",
        transformation_name="A_TBL",
        node_type="Source Definition",
        ports=[_port("K"), _port("X")],
    )
    src_b = NodeIR(
        instance_name="B_TBL",
        transformation_name="B_TBL",
        node_type="Source Definition",
        ports=[_port("K"), _port("Y")],
    )
    sq = NodeIR(
        instance_name="SQ_AB",
        transformation_name="SQ_AB",
        node_type="Source Qualifier",
        associated_sources=["A_TBL", "B_TBL"],
        attributes={"User Defined Join": user_join, "Source Filter": ""},
        ports=[_port("K"), _port("X"), _port("Y")],
    )
    tgt = NodeIR(
        instance_name="TGT",
        transformation_name="TGT",
        node_type="Target Definition",
        attributes={"Truncate target table option": "NO"},
        ports=[
            _port("K", "INPUT", key_type="PRIMARY KEY"),
            _port("X", "INPUT"),
            _port("Y", "INPUT"),
        ],
    )
    conns = [
        ConnectorIR(from_instance="A_TBL", from_field="K", to_instance="SQ_AB", to_field="K"),
        ConnectorIR(from_instance="A_TBL", from_field="X", to_instance="SQ_AB", to_field="X"),
        ConnectorIR(from_instance="B_TBL", from_field="Y", to_instance="SQ_AB", to_field="Y"),
        *[
            ConnectorIR(from_instance="SQ_AB", from_field=f, to_instance="TGT", to_field=f)
            for f in ("K", "X", "Y")
        ],
    ]
    return MappingIR(
        source_file="t.xml",
        source_sha256="0" * 64,
        folder_name="F",
        mapping_name="m_ab",
        source_db_types=["Oracle"],
        nodes=[src_a, src_b, sq, tgt],
        connectors=conns,
        variables=[MappingVariableIR(name="$$PP", datatype="string", is_param=True)],
        session_overrides={"__session__": session or {"Treat source rows as": "Insert"}},
    )


def _convert(mapping: MappingIR):
    prop = plan_workflow_hierarchy(None, [mapping], {}, workflow_name_fallback="wf_t")
    res = DeterministicConversionEngine().convert(mapping, prop, "duckdb", ProjectConfig())
    mart = next(f for f in res.files if f.relative_path.name == "tgt.sql")
    return res, mart.content


def test_multi_source_qualifier_keeps_join_filter_and_columns() -> None:
    res, sql = _convert(_two_source_mapping("A_TBL.K = B_TBL.K AND A_TBL.X = $$PP"))
    low = sql.lower()
    assert "}} a_tbl" in low and "}} b_tbl" in low
    assert " as a_tbl" not in low and " as b_tbl" not in low
    assert "a_tbl.k = b_tbl.k" in low
    assert "{{ var('pp') }}" in low
    assert "b_tbl.y as y" in low
    assert res.status == "CONVERTED"

    con = duckdb.connect()
    con.execute("create table a_tbl as select * from (values ('1','x1'),('2','x2')) t(k, x)")
    con.execute("create table b_tbl as select * from (values ('1','y1'),('3','y3')) t(k, y)")
    rendered = jinja2.Environment(undefined=jinja2.StrictUndefined).from_string(sql).render(
        config=lambda **_kw: "",
        ref=lambda name: name.removeprefix("stg_f__"),
        var=lambda key, default=None: "'x1'",
        is_incremental=lambda: False,
    )
    rows = con.execute(rendered).fetchall()
    assert rows == [("1", "x1", "y1")]


def test_oracle_outer_join_user_join_blocks_instead_of_inner_join() -> None:
    res, sql = _convert(_two_source_mapping("A_TBL.K = B_TBL.K(+)"))
    assert res.status == "PARTIAL"
    assert any("(+)" in d.message for d in res.diagnostics if d.code == "INF-GEN-006")
    assert "TODO(inf2dbt)" in sql


@pytest.mark.parametrize(
    ("session", "upd_expr", "truncate", "expect"),
    [
        ({"Treat source rows as": "Insert"}, None, "NO", "materialized='incremental'"),
        ({"Treat source rows as": "Insert"}, None, "YES", "materialized='table'"),
        (
            {"Treat source rows as": "Data driven"},
            "IIF(ISNULL(LKP_K), DD_INSERT, DD_UPDATE)",
            "NO",
            "merge_update_columns=",
        ),
        ({"Treat source rows as": "Data driven"}, "DD_UPDATE", "NO", "BLOCK"),
        (
            {"Treat source rows as": "Data driven"},
            "IIF(X > 1, DD_INSERT, DD_REJECT)",
            "NO",
            "BLOCK",
        ),
        ({"Treat source rows as": "Update"}, None, "NO", "BLOCK"),
    ],
)
def test_write_mode_follows_session_and_update_strategy(
    session: dict, upd_expr: str | None, truncate: str, expect: str
) -> None:
    m = _two_source_mapping("A_TBL.K = B_TBL.K", session=session)
    nodes = [n for n in m.nodes if n.node_type != "Target Definition"]
    tgt = next(n for n in m.nodes if n.node_type == "Target Definition")
    tgt = tgt.model_copy(update={"attributes": {"Truncate target table option": truncate}})
    conns = list(m.connectors)
    if upd_expr:
        nodes.append(
            NodeIR(
                instance_name="UPD",
                transformation_name="UPD",
                node_type="Update Strategy",
                attributes={"Update Strategy Expression": upd_expr},
                ports=[_port("K"), _port("X"), _port("Y")],
            )
        )
        conns = [c for c in conns if c.to_instance != "TGT"] + [
            *[
                ConnectorIR(from_instance="SQ_AB", from_field=f, to_instance="UPD", to_field=f)
                for f in ("K", "X", "Y")
            ],
            *[
                ConnectorIR(from_instance="UPD", from_field=f, to_instance="TGT", to_field=f)
                for f in ("K", "X")
            ],
        ]
    m = m.model_copy(update={"nodes": [*nodes, tgt], "connectors": conns})
    res, sql = _convert(m)
    if expect == "BLOCK":
        assert res.status == "PARTIAL"
        assert "INF-GEN-006" in {d.code for d in res.diagnostics}
    else:
        assert expect in sql, sql[:400]
        assert res.status == "CONVERTED"
    if expect == "merge_update_columns=":
        assert 'merge_update_columns=["x"]' in sql


def test_string_parameter_is_quoted_in_filters(employees_xml_path: Path) -> None:
    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(employees_xml_path))])
    prop = plan_corpus_hierarchies(corpus.mappings, corpus.workflows)[0]
    res = DeterministicConversionEngine().convert(
        corpus.mappings[0], prop, "postgres", ProjectConfig()
    )
    dept = next(f for f in res.files if f.relative_path.name == "dim_departments.sql")
    assert "first_name <> '{{ var(\"var100\")" in dept.content
    assert "ref('int_employees_load__enriched')" in dept.content
    assert "ref('stg_hr__employees')" not in dept.content


def test_shared_targets_block_every_writer() -> None:
    m1 = _two_source_mapping("A_TBL.K = B_TBL.K")
    m2 = m1.model_copy(update={"mapping_name": "m_other"})
    shared = find_shared_targets([m1, m2])
    assert list(shared) == ["/tgt"]
    diags = shared_target_blockers(m1, shared)
    assert [d.code for d in diags] == ["INF-GEN-006"]
    assert "2 writers" in diags[0].message
