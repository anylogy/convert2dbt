from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import duckdb
import jinja2
import pytest
import sqlglot

from inf2dbt.convert.deterministic import DeterministicConversionEngine
from inf2dbt.convert.expr_translator import has_todo_marker, strip_jinja_for_sqlglot
from inf2dbt.ingest.normalizer import normalize_bundles
from inf2dbt.ingest.splitter import split_powermart_xml
from inf2dbt.ingest.xml_loader import load_powermart_xml
from inf2dbt.models.config import ProjectConfig
from inf2dbt.models.diagnostics import ConversionResult, ErrorSeverity
from inf2dbt.models.ir import ConnectorIR, MappingIR, NodeIR, PortIR
from inf2dbt.propose.hierarchy_planner import plan_corpus_hierarchies, plan_workflow_hierarchy
from inf2dbt.validate.static_validator import _strip_sql_comments_and_strings

REPO_ROOT = Path(__file__).resolve().parents[5]
FIXTURES_DIR = REPO_ROOT / "tests" / "fixtures" / "informatica"

_LEADING_UNDERSCORE_IDENT_RE = re.compile(r"(?<![A-Za-z0-9_$.])_[A-Za-z0-9_]+")
_UNQUALIFIED_STAR_EXPR_RE = re.compile(r"\bselect\s+(?:distinct\s+)?\*\s*,", re.IGNORECASE)


def _p(name: str, ptype: str = "INPUT/OUTPUT", dt: str = "string", **kw: Any) -> PortIR:
    return PortIR(
        name=name,
        datatype=dt,
        port_type=ptype,
        precision=kw.pop("precision", 20),
        **kw,
    )


def _c(a: str, af: str, b: str, bf: str) -> ConnectorIR:
    return ConnectorIR(from_instance=a, from_field=af, to_instance=b, to_field=bf)


def _convert_mart(
    mapping: MappingIR,
    *,
    dialect: str = "duckdb",
    cfg: ProjectConfig | None = None,
) -> tuple[ConversionResult, str]:
    prop = plan_workflow_hierarchy(None, [mapping], {}, workflow_name_fallback="wf_issue38")
    project_cfg = cfg if cfg is not None else ProjectConfig(target_dialect=dialect)
    res = DeterministicConversionEngine().convert(mapping, prop, dialect, project_cfg)
    mart = next(
        f
        for f in res.files
        if f.relative_path.parts[1] == "marts" and f.relative_path.suffix == ".sql"
    )
    return res, mart.content


def _render_sql(sql: str, *, table_map: dict[str, str] | None = None) -> str:
    mapping = table_map or {}
    return jinja2.Environment(undefined=jinja2.StrictUndefined).from_string(sql).render(
        config=lambda **_k: "",
        ref=lambda name: mapping.get(name, name.split("__", 1)[-1]),
        source=lambda _s, t: mapping.get(t, t),
        var=lambda _k, d=None: d,
    )


def _assert_oracle19c_lookup_clean(sql: str) -> None:
    stripped = _strip_sql_comments_and_strings(strip_jinja_for_sqlglot(sql))
    sqlglot.parse_one(strip_jinja_for_sqlglot(sql), read="oracle")
    assert _LEADING_UNDERSCORE_IDENT_RE.findall(stripped) == [], (
        f"Oracle 19c ORA-00911 leading-underscore identifiers found: "
        f"{_LEADING_UNDERSCORE_IDENT_RE.findall(stripped)}\n{sql}"
    )
    assert _UNQUALIFIED_STAR_EXPR_RE.search(stripped) is None, (
        f"Oracle 19c ORA-00923 unqualified 'select *, <expr>' found:\n{sql}"
    )
    assert " as lkp_ov" not in stripped.lower()
    assert " as lkp_ranked" not in stripped.lower()
    assert " as lkp_src" not in stripped.lower()


def _lookup_mapping(
    cond: str,
    *,
    policy: str = "Use All Values",
    cached: str = "YES",
    override: str = "",
    lkp_ports: list[PortIR] | None = None,
) -> MappingIR:
    src = NodeIR(
        instance_name="SRC",
        transformation_name="SRC",
        node_type="Source Definition",
        ports=[_p("K", "OUTPUT"), _p("D", "OUTPUT", dt="date/time")],
    )
    sq = NodeIR(
        instance_name="SQ_SRC",
        transformation_name="SQ_SRC",
        node_type="Source Qualifier",
        associated_sources=["SRC"],
        ports=[_p("K"), _p("D", dt="date/time")],
    )
    default_lkp_ports = [
        _p("in_K", "INPUT"),
        _p("in_D", "INPUT", dt="date/time"),
        _p("LK", "LOOKUP"),
        _p("LV", "LOOKUP", default_value="'NONE'"),
        _p("START_D", "LOOKUP", dt="date/time"),
        _p("END_D", "LOOKUP", dt="date/time"),
    ]
    attrs = {
        "Lookup table name": "LKP_TBL",
        "Lookup condition": cond,
        "Lookup policy on multiple match": policy,
        "Lookup caching enabled": cached,
    }
    if override:
        attrs["Lookup Sql Override"] = override
    lkp = NodeIR(
        instance_name="LKP",
        transformation_name="LKP",
        node_type="Lookup Procedure",
        attributes=attrs,
        ports=lkp_ports if lkp_ports is not None else default_lkp_ports,
    )
    tgt = NodeIR(
        instance_name="TGT",
        transformation_name="TGT",
        node_type="Target Definition",
        ports=[_p("K", "INPUT"), _p("LV", "INPUT")],
    )
    return MappingIR(
        source_file="issue38_lkp.xml",
        source_sha256="3" * 64,
        folder_name="F",
        mapping_name="m_lkp",
        source_db_types=["Oracle"],
        nodes=[src, sq, lkp, tgt],
        connectors=[
            _c("SRC", "K", "SQ_SRC", "K"),
            _c("SRC", "D", "SQ_SRC", "D"),
            _c("SQ_SRC", "K", "LKP", "in_K"),
            _c("SQ_SRC", "D", "LKP", "in_D"),
            _c("SQ_SRC", "K", "TGT", "K"),
            _c("LKP", "LV", "TGT", "LV"),
        ],
    )


def _run_lkp_duckdb(sql: str) -> list[tuple[Any, ...]]:
    con = duckdb.connect()
    try:
        con.execute(
            "create table src as select * from (values "
            "('1', date '2024-01-15'), "
            "('2', date '2025-01-15'), "
            "(null, date '2024-03-01')) t(k, d)"
        )
        con.execute(
            "create table lkp_tbl as select * from (values "
            "('1', 'b', date '2024-01-01', date '2024-12-31'),"
            "('1', 'a', date '2024-01-01', date '2024-01-31'),"
            "(null, 'n2', date '2024-02-01', date '2024-06-30'),"
            "(null, 'n1', date '2024-01-01', date '2024-01-31')) t(lk, lv, start_d, end_d)"
        )
        rows = con.execute(_render_sql(sql)).fetchall()
        return sorted(rows, key=lambda r: (r[0] is None, r[0] or "", r[1] is None, r[1] or ""))
    finally:
        con.close()


def test_lookup_use_all_values_equality_returns_every_match_and_defaults() -> None:
    res, sql = _convert_mart(_lookup_mapping("LK = in_K", policy="Use All Values"))
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert "row_number()" not in sql.lower()
    assert "lkp__one" not in sql.lower()
    assert _run_lkp_duckdb(sql) == [
        ("1", "a"),
        ("1", "b"),
        ("2", "NONE"),
        (None, "n1"),
        (None, "n2"),
    ]


def test_lookup_use_all_values_range_condition_returns_every_match() -> None:
    res, sql = _convert_mart(
        _lookup_mapping("START_D <= in_D AND END_D >= in_D", policy="Use All Values")
    )
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert "row_number()" not in sql.lower()
    assert _run_lkp_duckdb(sql) == [
        ("1", "a"),
        ("1", "b"),
        ("1", "n1"),
        ("2", "NONE"),
        (None, "b"),
        (None, "n2"),
    ]


def test_lookup_use_all_values_uncached_does_not_match_nulls() -> None:
    res, sql = _convert_mart(
        _lookup_mapping("LK = in_K", policy="Use All Values", cached="NO")
    )
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert "row_number()" not in sql.lower()
    assert _run_lkp_duckdb(sql) == [
        ("1", "a"),
        ("1", "b"),
        ("2", "NONE"),
        (None, "NONE"),
    ]


def test_lookup_use_all_values_with_sql_override_executes_duckdb_and_oracle_valid() -> None:
    m = _lookup_mapping(
        "LK = in_K",
        policy="Use All Values",
        override="SELECT LK, LV FROM LKP_TBL WHERE LV <> 'n2'",
    )
    res_duck, sql_duck = _convert_mart(m, dialect="duckdb")
    assert res_duck.status == "CONVERTED", [d.message for d in res_duck.diagnostics]
    assert _run_lkp_duckdb(sql_duck) == [
        ("1", "a"),
        ("1", "b"),
        ("2", "NONE"),
        (None, "n1"),
    ]

    res_ora, sql_ora = _convert_mart(m, dialect="oracle")
    assert res_ora.status == "CONVERTED", [d.message for d in res_ora.diagnostics]
    _assert_oracle19c_lookup_clean(sql_ora)


def test_lookup_single_match_first_and_last_preserve_dedup_behavior() -> None:
    res_first, sql_first = _convert_mart(_lookup_mapping("LK = in_K", policy="Use First Value"))
    assert res_first.status == "CONVERTED"
    assert _run_lkp_duckdb(sql_first) == [("1", "a"), ("2", "NONE"), (None, "n1")]

    res_last, sql_last = _convert_mart(_lookup_mapping("LK = in_K", policy="Use Last Value"))
    assert res_last.status == "CONVERTED"
    assert _run_lkp_duckdb(sql_last) == [("1", "b"), ("2", "NONE"), (None, "n2")]


def test_lookup_unrecognized_policy_blocks_fail_closed() -> None:
    res, sql = _convert_mart(_lookup_mapping("LK = in_K", policy="Pick Random"))
    assert res.status == "PARTIAL"
    assert has_todo_marker(sql)
    assert any(
        d.code == "INF-GEN-006"
        and d.severity == ErrorSeverity.ERROR
        and "unrecognized multiple-match policy" in d.message
        for d in res.diagnostics
    )


def _rank_xml(salary_field_attrs: str, *, extra_table_attr: str = "") -> str:
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="HR" SHARED="NOTSHARED">
      <SOURCE NAME="EMP_SRC" DATABASETYPE="Oracle">
        <SOURCEFIELD NAME="DEPT_ID" DATATYPE="string" PRECISION="10" SCALE="0"/>
        <SOURCEFIELD NAME="EMP_NAME" DATATYPE="string" PRECISION="40" SCALE="0"/>
        <SOURCEFIELD NAME="SALARY" DATATYPE="decimal" PRECISION="10" SCALE="2"/>
      </SOURCE>
      <TARGET NAME="TOP_EMP_TGT" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="DEPT_ID" DATATYPE="string" PRECISION="10" SCALE="0"/>
        <TARGETFIELD NAME="EMP_NAME" DATATYPE="string" PRECISION="40" SCALE="0"/>
        <TARGETFIELD NAME="SALARY" DATATYPE="decimal" PRECISION="10" SCALE="2"/>
        <TARGETFIELD NAME="RNK_IDX" DATATYPE="integer" PRECISION="10" SCALE="0"/>
      </TARGET>
      <MAPPING NAME="m_rank_emp">
        <TRANSFORMATION NAME="SQ_EMP" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="DEPT_ID" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"
                          PRECISION="10" SCALE="0"/>
          <TRANSFORMFIELD NAME="EMP_NAME" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"
                          PRECISION="40" SCALE="0"/>
          <TRANSFORMFIELD NAME="SALARY" DATATYPE="decimal" PORTTYPE="INPUT/OUTPUT"
                          PRECISION="10" SCALE="2"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="RNK_SAL" TYPE="Rank">
          <TRANSFORMFIELD NAME="RANKINDEX" DATATYPE="integer" PORTTYPE="OUTPUT"
                          EXPRESSION="RANKINDEX" EXPRESSIONTYPE="RANKINDEX"
                          PRECISION="10" SCALE="0"/>
          <TRANSFORMFIELD NAME="DEPT_ID" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"
                          EXPRESSION="DEPT_ID" EXPRESSIONTYPE="GROUPBY"
                          PRECISION="10" SCALE="0"/>
          <TRANSFORMFIELD NAME="EMP_NAME" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"
                          EXPRESSION="EMP_NAME" EXPRESSIONTYPE="GENERAL"
                          PRECISION="40" SCALE="0"/>
          <TRANSFORMFIELD NAME="SALARY" DATATYPE="decimal" {salary_field_attrs}
                          PRECISION="10" SCALE="2"/>
          <TABLEATTRIBUTE NAME="Top/Bottom" VALUE="Top"/>
          <TABLEATTRIBUTE NAME="Number of Ranks" VALUE="2"/>
          {extra_table_attr}
        </TRANSFORMATION>
        <INSTANCE NAME="EMP_SRC" TRANSFORMATION_NAME="EMP_SRC"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_EMP" TRANSFORMATION_NAME="SQ_EMP"
                  TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="EMP_SRC"/>
        </INSTANCE>
        <INSTANCE NAME="RNK_SAL" TRANSFORMATION_NAME="RNK_SAL"
                  TRANSFORMATION_TYPE="Rank" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="TOP_EMP_TGT" TRANSFORMATION_NAME="TOP_EMP_TGT"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="EMP_SRC" FROMFIELD="DEPT_ID"
                   TOINSTANCE="SQ_EMP" TOFIELD="DEPT_ID"/>
        <CONNECTOR FROMINSTANCE="EMP_SRC" FROMFIELD="EMP_NAME"
                   TOINSTANCE="SQ_EMP" TOFIELD="EMP_NAME"/>
        <CONNECTOR FROMINSTANCE="EMP_SRC" FROMFIELD="SALARY"
                   TOINSTANCE="SQ_EMP" TOFIELD="SALARY"/>
        <CONNECTOR FROMINSTANCE="SQ_EMP" FROMFIELD="DEPT_ID"
                   TOINSTANCE="RNK_SAL" TOFIELD="DEPT_ID"/>
        <CONNECTOR FROMINSTANCE="SQ_EMP" FROMFIELD="EMP_NAME"
                   TOINSTANCE="RNK_SAL" TOFIELD="EMP_NAME"/>
        <CONNECTOR FROMINSTANCE="SQ_EMP" FROMFIELD="SALARY"
                   TOINSTANCE="RNK_SAL" TOFIELD="SALARY"/>
        <CONNECTOR FROMINSTANCE="RNK_SAL" FROMFIELD="DEPT_ID"
                   TOINSTANCE="TOP_EMP_TGT" TOFIELD="DEPT_ID"/>
        <CONNECTOR FROMINSTANCE="RNK_SAL" FROMFIELD="EMP_NAME"
                   TOINSTANCE="TOP_EMP_TGT" TOFIELD="EMP_NAME"/>
        <CONNECTOR FROMINSTANCE="RNK_SAL" FROMFIELD="SALARY"
                   TOINSTANCE="TOP_EMP_TGT" TOFIELD="SALARY"/>
        <CONNECTOR FROMINSTANCE="RNK_SAL" FROMFIELD="RANKINDEX"
                   TOINSTANCE="TOP_EMP_TGT" TOFIELD="RNK_IDX"/>
      </MAPPING>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""


@pytest.mark.parametrize(
    ("salary_attrs", "extra_attr", "expect_port_flag"),
    [
        ('PORTTYPE="INPUT/OUTPUT" EXPRESSION="SALARY" EXPRESSIONTYPE="RANKPORT"', "", True),
        ('PORTTYPE="INPUT/OUTPUT/RANK" EXPRESSION="SALARY" EXPRESSIONTYPE="GENERAL"', "", True),
        (
            'PORTTYPE="INPUT/OUTPUT" EXPRESSION="SALARY" EXPRESSIONTYPE="GENERAL" RANKPORT="YES"',
            "",
            True,
        ),
        (
            'PORTTYPE="INPUT/OUTPUT" EXPRESSION="SALARY" EXPRESSIONTYPE="GENERAL"',
            '<TABLEATTRIBUTE NAME="Rank Port" VALUE="SALARY"/>',
            False,
        ),
    ],
)
def test_rank_xml_ingest_and_duckdb_uses_configured_rank_port(
    tmp_path: Path,
    salary_attrs: str,
    extra_attr: str,
    expect_port_flag: bool,
) -> None:
    xml_path = tmp_path / "rank_test.xml"
    xml_path.write_text(_rank_xml(salary_attrs, extra_table_attr=extra_attr), encoding="utf-8")
    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(xml_path))])
    mapping = corpus.mappings[0]

    rnk_node = next(n for n in mapping.nodes if n.instance_name == "RNK_SAL")
    sal_port = next(p for p in rnk_node.ports if p.name == "SALARY")
    name_port = next(p for p in rnk_node.ports if p.name == "EMP_NAME")
    assert sal_port.rank_port is expect_port_flag
    assert name_port.rank_port is False

    res, sql = _convert_mart(mapping, dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert "order by salary desc nulls last" in sql.lower()
    assert "order by emp_name" not in sql.lower()

    res_ora, sql_ora = _convert_mart(mapping, dialect="oracle")
    assert res_ora.status == "CONVERTED", [d.message for d in res_ora.diagnostics]
    sqlglot.parse_one(strip_jinja_for_sqlglot(sql_ora), read="oracle")
    assert "order by salary desc nulls last" in sql_ora.lower()

    con = duckdb.connect()
    try:
        con.execute(
            "create table emp_src as select * from (values "
            "('D1', 'Zoe', 100.00), "
            "('D1', 'Amy', 300.00), "
            "('D1', 'Bob', 300.00), "
            "('D1', 'Carl', 200.00), "
            "('D1', 'Dan', null), "
            "('D2', 'Zara', 50.00), "
            "('D2', 'Al', 90.00), "
            "('D2', 'Ben', 70.00)) t(dept_id, emp_name, salary)"
        )
        rows = sorted(con.execute(_render_sql(sql)).fetchall())
        assert rows == [
            ("D1", "Amy", 300, 1),
            ("D1", "Bob", 300, 1),
            ("D2", "Al", 90, 1),
            ("D2", "Ben", 70, 2),
        ]
    finally:
        con.close()


def test_rank_bottom_n_with_input_only_groupby_and_rank_ports_duckdb() -> None:
    src = NodeIR(
        instance_name="SRC",
        transformation_name="SRC",
        node_type="Source Definition",
        ports=[
            _p("DEPT_ID", "OUTPUT"),
            _p("EMP_NAME", "OUTPUT"),
            _p("SCORE", "OUTPUT", dt="integer"),
        ],
    )
    sq = NodeIR(
        instance_name="SQ",
        transformation_name="SQ",
        node_type="Source Qualifier",
        associated_sources=["SRC"],
        ports=[_p("DEPT_ID"), _p("EMP_NAME"), _p("SCORE", dt="integer")],
    )
    rnk = NodeIR(
        instance_name="RNK_BOT",
        transformation_name="RNK_BOT",
        node_type="Rank",
        attributes={"Top/Bottom": "Bottom", "Number of Ranks": "1"},
        ports=[
            _p("RANKINDEX", "OUTPUT", dt="integer", expression_type="RANKINDEX"),
            _p("DEPT_ID", "INPUT", expression_type="GROUPBY"),
            _p("EMP_NAME", "INPUT/OUTPUT"),
            _p("SCORE", "INPUT", dt="integer", raw_port_type="INPUT/RANK"),
        ],
    )
    tgt = NodeIR(
        instance_name="TGT",
        transformation_name="TGT",
        node_type="Target Definition",
        ports=[_p("EMP_NAME", "INPUT"), _p("RNK_IDX", "INPUT", dt="integer")],
    )
    m = MappingIR(
        source_file="r.xml",
        source_sha256="4" * 64,
        folder_name="F",
        mapping_name="m_rnk_bot",
        nodes=[src, sq, rnk, tgt],
        connectors=[
            _c("SRC", "DEPT_ID", "SQ", "DEPT_ID"),
            _c("SRC", "EMP_NAME", "SQ", "EMP_NAME"),
            _c("SRC", "SCORE", "SQ", "SCORE"),
            _c("SQ", "DEPT_ID", "RNK_BOT", "DEPT_ID"),
            _c("SQ", "EMP_NAME", "RNK_BOT", "EMP_NAME"),
            _c("SQ", "SCORE", "RNK_BOT", "SCORE"),
            _c("RNK_BOT", "EMP_NAME", "TGT", "EMP_NAME"),
            _c("RNK_BOT", "RANKINDEX", "TGT", "RNK_IDX"),
        ],
    )
    res, sql = _convert_mart(m, dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert "partition by dept_id order by score asc nulls last" in sql.lower()

    con = duckdb.connect()
    try:
        con.execute(
            "create table src as select * from (values "
            "('D1', 'High', 90), ('D1', 'Low', 10), ('D1', 'NullRow', null), "
            "('D2', 'Mid', 50), ('D2', 'Min', 20)) t(dept_id, emp_name, score)"
        )
        rows = sorted(con.execute(_render_sql(sql)).fetchall())
        assert rows == [("Low", 1), ("Min", 1)]
    finally:
        con.close()


def test_rank_computed_output_rank_port_with_local_variable_duckdb() -> None:
    src = NodeIR(
        instance_name="SRC",
        transformation_name="SRC",
        node_type="Source Definition",
        ports=[
            _p("EMP_NAME", "OUTPUT"),
            _p("BASE", "OUTPUT", dt="integer"),
            _p("BONUS", "OUTPUT", dt="integer"),
        ],
    )
    sq = NodeIR(
        instance_name="SQ",
        transformation_name="SQ",
        node_type="Source Qualifier",
        associated_sources=["SRC"],
        ports=[_p("EMP_NAME"), _p("BASE", dt="integer"), _p("BONUS", dt="integer")],
    )
    rnk = NodeIR(
        instance_name="RNK_COMP",
        transformation_name="RNK_COMP",
        node_type="Rank",
        attributes={"Top/Bottom": "Top", "Number of Ranks": "1"},
        ports=[
            _p("RANKINDEX", "OUTPUT", dt="integer", expression_type="RANKINDEX"),
            _p("EMP_NAME", "INPUT/OUTPUT"),
            _p("BASE", "INPUT", dt="integer"),
            _p("BONUS", "INPUT", dt="integer"),
            _p("v_comp", "LOCAL VARIABLE", dt="integer", expression="BASE + BONUS"),
            _p(
                "TOTAL_COMP",
                "OUTPUT",
                dt="integer",
                expression="v_comp",
                expression_type="RANKPORT",
            ),
        ],
    )
    tgt = NodeIR(
        instance_name="TGT",
        transformation_name="TGT",
        node_type="Target Definition",
        ports=[_p("EMP_NAME", "INPUT"), _p("TOTAL_COMP", "INPUT", dt="integer")],
    )
    m = MappingIR(
        source_file="rc.xml",
        source_sha256="5" * 64,
        folder_name="F",
        mapping_name="m_rnk_comp",
        nodes=[src, sq, rnk, tgt],
        connectors=[
            _c("SRC", "EMP_NAME", "SQ", "EMP_NAME"),
            _c("SRC", "BASE", "SQ", "BASE"),
            _c("SRC", "BONUS", "SQ", "BONUS"),
            _c("SQ", "EMP_NAME", "RNK_COMP", "EMP_NAME"),
            _c("SQ", "BASE", "RNK_COMP", "BASE"),
            _c("SQ", "BONUS", "RNK_COMP", "BONUS"),
            _c("RNK_COMP", "EMP_NAME", "TGT", "EMP_NAME"),
            _c("RNK_COMP", "TOTAL_COMP", "TGT", "TOTAL_COMP"),
        ],
    )
    res, sql = _convert_mart(m, dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    con = duckdb.connect()
    try:
        con.execute(
            "create table src as select * from (values "
            "('BaseHigh', 100, 5), ('BonusWinner', 80, 50)) t(emp_name, base, bonus)"
        )
        rows = con.execute(_render_sql(sql)).fetchall()
        assert rows == [("BonusWinner", 130)]
    finally:
        con.close()


@pytest.mark.parametrize(
    ("ports", "attrs", "expected_fragment"),
    [
        (
            [
                _p("RANKINDEX", "OUTPUT", dt="integer"),
                _p("DEPT_ID", "INPUT/OUTPUT", expression_type="GROUPBY"),
                _p("EMP_NAME", "INPUT/OUTPUT"),
                _p("SALARY", "INPUT/OUTPUT", dt="integer"),
            ],
            {"Top/Bottom": "Top", "Number of Ranks": "1"},
            "no configured Rank port",
        ),
        (
            [
                _p("RANKINDEX", "OUTPUT", dt="integer"),
                _p("EMP_NAME", "INPUT/OUTPUT", rank_port=True),
                _p("SALARY", "INPUT/OUTPUT", dt="integer", rank_port=True),
            ],
            {"Top/Bottom": "Top", "Number of Ranks": "1"},
            "multiple configured Rank ports",
        ),
        (
            [
                _p("RANKINDEX", "OUTPUT", dt="integer"),
                _p("DEPT_ID", "INPUT/OUTPUT", expression_type="GROUPBY", rank_port=True),
                _p("SALARY", "INPUT/OUTPUT", dt="integer"),
            ],
            {"Top/Bottom": "Top", "Number of Ranks": "1"},
            "both GROUPBY and Rank port",
        ),
        (
            [
                _p("RANKINDEX", "OUTPUT", dt="integer"),
                _p("SALARY", "INPUT/OUTPUT", dt="integer", rank_port=True),
            ],
            {"Top/Bottom": "Top", "Number of Ranks": "0"},
            "Number of Ranks",
        ),
        (
            [
                _p("RANKINDEX", "OUTPUT", dt="integer"),
                _p("SALARY", "INPUT/OUTPUT", dt="integer", rank_port=True),
            ],
            {"Top/Bottom": "Middle", "Number of Ranks": "1"},
            "Top/Bottom",
        ),
    ],
)
def test_rank_invalid_config_blocks_fail_closed(
    ports: list[PortIR],
    attrs: dict[str, str],
    expected_fragment: str,
) -> None:
    src = NodeIR(
        instance_name="SRC",
        transformation_name="SRC",
        node_type="Source Definition",
        ports=[
            _p("DEPT_ID", "OUTPUT"),
            _p("EMP_NAME", "OUTPUT"),
            _p("SALARY", "OUTPUT", dt="integer"),
        ],
    )
    sq = NodeIR(
        instance_name="SQ",
        transformation_name="SQ",
        node_type="Source Qualifier",
        associated_sources=["SRC"],
        ports=[_p("DEPT_ID"), _p("EMP_NAME"), _p("SALARY", dt="integer")],
    )
    rnk = NodeIR(
        instance_name="RNK_BAD",
        transformation_name="RNK_BAD",
        node_type="Rank",
        attributes=attrs,
        ports=ports,
    )
    tgt = NodeIR(
        instance_name="TGT",
        transformation_name="TGT",
        node_type="Target Definition",
        ports=[_p("SALARY", "INPUT", dt="integer")],
    )
    m = MappingIR(
        source_file="rb.xml",
        source_sha256="6" * 64,
        folder_name="F",
        mapping_name="m_rnk_bad",
        nodes=[src, sq, rnk, tgt],
        connectors=[
            _c("SRC", "DEPT_ID", "SQ", "DEPT_ID"),
            _c("SRC", "EMP_NAME", "SQ", "EMP_NAME"),
            _c("SRC", "SALARY", "SQ", "SALARY"),
            *[_c("SQ", p.name, "RNK_BAD", p.name) for p in ports if p.name != "RANKINDEX"],
            _c("RNK_BAD", "SALARY", "TGT", "SALARY"),
        ],
    )
    res, sql = _convert_mart(m, dialect="duckdb")
    assert res.status == "PARTIAL"
    assert has_todo_marker(sql)
    assert any(
        d.code == "INF-GEN-006"
        and d.severity == ErrorSeverity.ERROR
        and expected_fragment in d.message
        for d in res.diagnostics
    ), [d.message for d in res.diagnostics]
    sqlglot.parse_one(strip_jinja_for_sqlglot(sql), read="duckdb")


def _agg_mapping(
    agg_ports: list[PortIR],
    *,
    src_ports: list[PortIR] | None = None,
    tgt_ports: list[PortIR] | None = None,
    agg_to_tgt: list[tuple[str, str]] | None = None,
    sq_to_agg: list[tuple[str, str]] | None = None,
) -> MappingIR:
    s_ports = src_ports or [
        _p("DEPT", "OUTPUT"),
        _p("NOTE", "OUTPUT"),
        _p("AMT", "OUTPUT", dt="integer"),
        _p("BONUS", "OUTPUT", dt="integer"),
    ]
    sq_ports = [_p(p.name, "INPUT/OUTPUT", dt=p.datatype) for p in s_ports]
    src = NodeIR(
        instance_name="SRC",
        transformation_name="SRC",
        node_type="Source Definition",
        ports=s_ports,
    )
    sq = NodeIR(
        instance_name="SQ",
        transformation_name="SQ",
        node_type="Source Qualifier",
        associated_sources=["SRC"],
        ports=sq_ports,
    )
    agg = NodeIR(
        instance_name="AGG",
        transformation_name="AGG",
        node_type="Aggregator",
        ports=agg_ports,
    )
    t_ports = tgt_ports or [
        _p("DEPT", "INPUT"),
        _p("NOTE", "INPUT"),
        _p("TOT_AMT", "INPUT", dt="integer"),
    ]
    tgt = NodeIR(
        instance_name="TGT",
        transformation_name="TGT",
        node_type="Target Definition",
        ports=t_ports,
    )
    in_conns = (
        [_c("SQ", a, "AGG", b) for a, b in sq_to_agg]
        if sq_to_agg is not None
        else [_c("SQ", p.name, "AGG", p.name) for p in s_ports]
    )
    out_conns = (
        [_c("AGG", a, "TGT", b) for a, b in agg_to_tgt]
        if agg_to_tgt is not None
        else [_c("AGG", p.name, "TGT", p.name) for p in t_ports]
    )
    return MappingIR(
        source_file="agg.xml",
        source_sha256="7" * 64,
        folder_name="F",
        mapping_name="m_agg",
        nodes=[src, sq, agg, tgt],
        connectors=[
            *[_c("SRC", p.name, "SQ", p.name) for p in s_ports],
            *in_conns,
            *out_conns,
        ],
    )


@pytest.mark.parametrize("dialect", ["duckdb", "postgres", "oracle"])
def test_aggregator_non_grouped_passthrough_blocks_instead_of_max_or_any_value(
    dialect: str,
) -> None:
    m = _agg_mapping(
        [
            _p("DEPT", "INPUT/OUTPUT", expression_type="GROUPBY"),
            _p("NOTE", "INPUT/OUTPUT"),
            _p("AMT", "INPUT", dt="integer"),
            _p("TOT_AMT", "OUTPUT", dt="integer", expression="SUM(AMT)"),
        ]
    )
    res, sql = _convert_mart(m, dialect=dialect)
    assert res.status == "PARTIAL"
    assert has_todo_marker(sql)
    assert "any_value(" not in sql.lower()
    assert "max(note)" not in sql.lower()
    assert any(
        d.code == "INF-GEN-006" and d.severity == ErrorSeverity.ERROR and "NOTE" in d.message
        for d in res.diagnostics
    )
    assert any(d.code == "INF-GEN-002" for d in res.diagnostics)
    sqlglot.parse_one(strip_jinja_for_sqlglot(sql), read=dialect)


@pytest.mark.parametrize(
    ("agg_ports", "tgt_ports", "agg_to_tgt"),
    [
        (
            [
                _p("DEPT", "INPUT/OUTPUT", expression_type="GROUPBY"),
                _p("NOTE", "INPUT"),
                _p("AMT", "INPUT", dt="integer"),
                _p("OUT_NOTE", "OUTPUT", expression="UPPER(NOTE)"),
                _p("TOT_AMT", "OUTPUT", dt="integer", expression="SUM(AMT)"),
            ],
            [_p("DEPT", "INPUT"), _p("OUT_NOTE", "INPUT"), _p("TOT_AMT", "INPUT", dt="integer")],
            [("DEPT", "DEPT"), ("OUT_NOTE", "OUT_NOTE"), ("TOT_AMT", "TOT_AMT")],
        ),
        (
            [
                _p("DEPT", "INPUT/OUTPUT", expression_type="GROUPBY"),
                _p("AMT", "INPUT", dt="integer"),
                _p("BONUS", "INPUT", dt="integer"),
                _p("TOT_AMT", "OUTPUT", dt="integer", expression="SUM(AMT) + BONUS"),
            ],
            [_p("DEPT", "INPUT"), _p("TOT_AMT", "INPUT", dt="integer")],
            [("DEPT", "DEPT"), ("TOT_AMT", "TOT_AMT")],
        ),
        (
            [
                _p("DEPT", "INPUT/OUTPUT", expression_type="GROUPBY"),
                _p("NOTE", "INPUT"),
                _p("AMT", "INPUT", dt="integer"),
                _p("v_note", "LOCAL VARIABLE", expression="UPPER(NOTE)"),
                _p("OUT_NOTE", "OUTPUT", expression="v_note"),
                _p("TOT_AMT", "OUTPUT", dt="integer", expression="SUM(AMT)"),
            ],
            [_p("DEPT", "INPUT"), _p("OUT_NOTE", "INPUT"), _p("TOT_AMT", "INPUT", dt="integer")],
            [("DEPT", "DEPT"), ("OUT_NOTE", "OUT_NOTE"), ("TOT_AMT", "TOT_AMT")],
        ),
        (
            [
                _p("NOTE", "INPUT/OUTPUT"),
                _p("AMT", "INPUT", dt="integer"),
                _p("TOT_AMT", "OUTPUT", dt="integer", expression="SUM(AMT)"),
            ],
            [_p("NOTE", "INPUT"), _p("TOT_AMT", "INPUT", dt="integer")],
            [("NOTE", "NOTE"), ("TOT_AMT", "TOT_AMT")],
        ),
    ],
)
def test_aggregator_ungrouped_expressions_block_fail_closed(
    agg_ports: list[PortIR],
    tgt_ports: list[PortIR],
    agg_to_tgt: list[tuple[str, str]],
) -> None:
    m = _agg_mapping(agg_ports, tgt_ports=tgt_ports, agg_to_tgt=agg_to_tgt)
    res, sql = _convert_mart(m, dialect="duckdb")
    assert res.status == "PARTIAL"
    assert has_todo_marker(sql)
    assert "any_value(" not in sql.lower()
    assert "max(note)" not in sql.lower()
    assert any(
        d.code == "INF-GEN-006" and d.severity == ErrorSeverity.ERROR for d in res.diagnostics
    )
    sqlglot.parse_one(strip_jinja_for_sqlglot(sql), read="duckdb")


def test_aggregator_constants_groupby_expressions_and_unconnected_io_convert_cleanly() -> None:
    m = _agg_mapping(
        [
            _p("OUT_DEPT", "OUTPUT", expression="UPPER(DEPT)"),
            _p("DEPT", "INPUT/OUTPUT", expression_type="GROUPBY"),
            _p("AMT", "INPUT/OUTPUT", dt="integer"),
            _p("OUT_TAG", "OUTPUT", expression="'ACTIVE'"),
            _p("TOT_AMT", "OUTPUT", dt="integer", expression="SUM(AMT)"),
        ],
        tgt_ports=[
            _p("OUT_DEPT", "INPUT"),
            _p("OUT_TAG", "INPUT"),
            _p("TOT_AMT", "INPUT", dt="integer"),
        ],
        agg_to_tgt=[
            ("OUT_DEPT", "OUT_DEPT"),
            ("OUT_TAG", "OUT_TAG"),
            ("TOT_AMT", "TOT_AMT"),
        ],
    )
    res, sql = _convert_mart(m, dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert not any(d.code in ("INF-GEN-002", "INF-GEN-006") for d in res.diagnostics)
    assert "any_value(" not in sql.lower()

    con = duckdb.connect()
    try:
        con.execute(
            "create table src as select * from (values "
            "('eng', 'n1', 10, 0), ('eng', 'n2', 20, 0), ('ops', 'n3', 50, 0)) "
            "t(dept, note, amt, bonus)"
        )
        rows = sorted(con.execute(_render_sql(sql)).fetchall())
        assert rows == [("ENG", "ACTIVE", 30), ("OPS", "ACTIVE", 50)]
    finally:
        con.close()


def test_aggregator_groupby_on_input_only_port_preserves_grouping_duckdb() -> None:
    m = _agg_mapping(
        [
            _p("DEPT", "INPUT", expression_type="GROUPBY"),
            _p("AMT", "INPUT", dt="integer"),
            _p("TOT_AMT", "OUTPUT", dt="integer", expression="SUM(AMT)"),
        ],
        tgt_ports=[_p("TOT_AMT", "INPUT", dt="integer")],
        agg_to_tgt=[("TOT_AMT", "TOT_AMT")],
    )
    res, sql = _convert_mart(m, dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert "group by dept" in sql.lower()

    con = duckdb.connect()
    try:
        con.execute(
            "create table src as select * from (values "
            "('eng', 'n1', 10, 0), ('eng', 'n2', 20, 0), ('ops', 'n3', 50, 0)) "
            "t(dept, note, amt, bonus)"
        )
        rows = sorted(con.execute(_render_sql(sql)).fetchall())
        assert rows == [(30,), (50,)]
    finally:
        con.close()


def test_aggregator_groupby_on_input_port_with_derived_output_duckdb() -> None:
    m = _agg_mapping(
        [
            _p("DEPT", "INPUT", expression_type="GROUPBY"),
            _p("AMT", "INPUT", dt="integer"),
            _p("OUT_DEPT", "OUTPUT", expression="UPPER(DEPT)"),
            _p("TOT_AMT", "OUTPUT", dt="integer", expression="SUM(AMT)"),
        ],
        tgt_ports=[_p("OUT_DEPT", "INPUT"), _p("TOT_AMT", "INPUT", dt="integer")],
        agg_to_tgt=[("OUT_DEPT", "OUT_DEPT"), ("TOT_AMT", "TOT_AMT")],
    )
    res, sql = _convert_mart(m, dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert "group by dept" in sql.lower()

    con = duckdb.connect()
    try:
        con.execute(
            "create table src as select * from (values "
            "('eng', 'n1', 10, 0), ('eng', 'n2', 20, 0), ('ops', 'n3', 50, 0)) "
            "t(dept, note, amt, bonus)"
        )
        rows = sorted(con.execute(_render_sql(sql)).fetchall())
        assert rows == [("ENG", 30), ("OPS", 50)]
    finally:
        con.close()


def test_aggregator_groupby_on_local_variable_port_duckdb_and_oracle() -> None:
    m = _agg_mapping(
        [
            _p("DEPT", "INPUT"),
            _p("AMT", "INPUT", dt="integer"),
            _p(
                "v_dept_key",
                "LOCAL VARIABLE",
                expression="UPPER(LTRIM(RTRIM(DEPT)))",
                expression_type="GROUPBY",
            ),
            _p("OUT_KEY", "OUTPUT", expression="v_dept_key"),
            _p("TOT_AMT", "OUTPUT", dt="integer", expression="SUM(AMT)"),
        ],
        tgt_ports=[_p("OUT_KEY", "INPUT"), _p("TOT_AMT", "INPUT", dt="integer")],
        agg_to_tgt=[("OUT_KEY", "OUT_KEY"), ("TOT_AMT", "TOT_AMT")],
    )
    res, sql = _convert_mart(m, dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert "group by upper(ltrim(rtrim(dept)))" in sql.lower()

    res_ora, sql_ora = _convert_mart(m, dialect="oracle")
    assert res_ora.status == "CONVERTED", [d.message for d in res_ora.diagnostics]
    sqlglot.parse_one(strip_jinja_for_sqlglot(sql_ora), read="oracle")
    assert "group by upper(ltrim(rtrim(dept)))" in sql_ora.lower()

    con = duckdb.connect()
    try:
        con.execute(
            "create table src as select * from (values "
            "(' eng ', 'n1', 10, 0), ('ENG', 'n2', 20, 0), ('ops', 'n3', 50, 0)) "
            "t(dept, note, amt, bonus)"
        )
        rows = sorted(con.execute(_render_sql(sql)).fetchall())
        assert rows == [("ENG", 30), ("OPS", 50)]
    finally:
        con.close()


def test_aggregator_groupby_local_variable_does_not_allow_raw_ungrouped_input() -> None:
    m = _agg_mapping(
        [
            _p("DEPT", "INPUT/OUTPUT"),
            _p("AMT", "INPUT", dt="integer"),
            _p("v_dept_key", "LOCAL VARIABLE", expression="UPPER(DEPT)", expression_type="GROUPBY"),
            _p("TOT_AMT", "OUTPUT", dt="integer", expression="SUM(AMT)"),
        ],
        tgt_ports=[_p("DEPT", "INPUT"), _p("TOT_AMT", "INPUT", dt="integer")],
        agg_to_tgt=[("DEPT", "DEPT"), ("TOT_AMT", "TOT_AMT")],
    )
    res, sql = _convert_mart(m, dialect="duckdb")
    assert res.status == "PARTIAL"
    assert has_todo_marker(sql)
    assert any(
        d.code == "INF-GEN-006" and d.severity == ErrorSeverity.ERROR and "DEPT" in d.message
        for d in res.diagnostics
    )


def test_aggregator_groupby_on_local_variable_without_output_reference_duckdb(
    tmp_path: Path,
) -> None:
    xml = """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="FIN" SHARED="NOTSHARED">
      <SOURCE NAME="TXN" DATABASETYPE="Oracle">
        <SOURCEFIELD NAME="DEPT" DATATYPE="string" PRECISION="20" SCALE="0"/>
        <SOURCEFIELD NAME="AMT" DATATYPE="integer" PRECISION="10" SCALE="0"/>
      </SOURCE>
      <TARGET NAME="DEPT_SUMS" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="TOT_AMT" DATATYPE="integer" PRECISION="10" SCALE="0"/>
      </TARGET>
      <MAPPING NAME="m_var_gb">
        <TRANSFORMATION NAME="SQ_TXN" TYPE="Source Qualifier">
          <TRANSFORMFIELD NAME="DEPT" DATATYPE="string" PORTTYPE="INPUT/OUTPUT"
                          PRECISION="20" SCALE="0"/>
          <TRANSFORMFIELD NAME="AMT" DATATYPE="integer" PORTTYPE="INPUT/OUTPUT"
                          PRECISION="10" SCALE="0"/>
        </TRANSFORMATION>
        <TRANSFORMATION NAME="AGG_TXN" TYPE="Aggregator">
          <TRANSFORMFIELD NAME="DEPT" DATATYPE="string" PORTTYPE="INPUT"
                          EXPRESSIONTYPE="GENERAL" PRECISION="20" SCALE="0"/>
          <TRANSFORMFIELD NAME="AMT" DATATYPE="integer" PORTTYPE="INPUT"
                          EXPRESSIONTYPE="GENERAL" PRECISION="10" SCALE="0"/>
          <TRANSFORMFIELD NAME="v_grp" DATATYPE="string" PORTTYPE="LOCAL VARIABLE"
                          EXPRESSION="UPPER(DEPT)" EXPRESSIONTYPE="GROUPBY"
                          PRECISION="20" SCALE="0"/>
          <TRANSFORMFIELD NAME="TOT_AMT" DATATYPE="integer" PORTTYPE="OUTPUT"
                          EXPRESSION="SUM(AMT)" EXPRESSIONTYPE="GENERAL"
                          PRECISION="10" SCALE="0"/>
        </TRANSFORMATION>
        <INSTANCE NAME="TXN" TRANSFORMATION_NAME="TXN"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="SQ_TXN" TRANSFORMATION_NAME="SQ_TXN"
                  TRANSFORMATION_TYPE="Source Qualifier" TYPE="TRANSFORMATION">
          <ASSOCIATED_SOURCE_INSTANCE NAME="TXN"/>
        </INSTANCE>
        <INSTANCE NAME="AGG_TXN" TRANSFORMATION_NAME="AGG_TXN"
                  TRANSFORMATION_TYPE="Aggregator" TYPE="TRANSFORMATION"/>
        <INSTANCE NAME="DEPT_SUMS" TRANSFORMATION_NAME="DEPT_SUMS"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
        <CONNECTOR FROMINSTANCE="TXN" FROMFIELD="DEPT"
                   TOINSTANCE="SQ_TXN" TOFIELD="DEPT"/>
        <CONNECTOR FROMINSTANCE="TXN" FROMFIELD="AMT"
                   TOINSTANCE="SQ_TXN" TOFIELD="AMT"/>
        <CONNECTOR FROMINSTANCE="SQ_TXN" FROMFIELD="DEPT"
                   TOINSTANCE="AGG_TXN" TOFIELD="DEPT"/>
        <CONNECTOR FROMINSTANCE="SQ_TXN" FROMFIELD="AMT"
                   TOINSTANCE="AGG_TXN" TOFIELD="AMT"/>
        <CONNECTOR FROMINSTANCE="AGG_TXN" FROMFIELD="TOT_AMT"
                   TOINSTANCE="DEPT_SUMS" TOFIELD="TOT_AMT"/>
      </MAPPING>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""
    xml_path = tmp_path / "agg_var_gb.xml"
    xml_path.write_text(xml, encoding="utf-8")
    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(xml_path))])
    res, sql = _convert_mart(corpus.mappings[0], dialect="duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert "group by upper(dept)" in sql.lower()

    con = duckdb.connect()
    try:
        con.execute(
            "create table txn as select * from (values "
            "('a', 10), ('A', 25), ('b', 40)) t(dept, amt)"
        )
        rows = sorted(con.execute(_render_sql(sql)).fetchall())
        assert rows == [(35,), (40,)]
    finally:
        con.close()


def test_aggregator_invalid_groupby_local_variable_blocks_fail_closed() -> None:
    m_empty = _agg_mapping(
        [
            _p("AMT", "INPUT", dt="integer"),
            _p("v_empty", "LOCAL VARIABLE", expression=None, expression_type="GROUPBY"),
            _p("TOT_AMT", "OUTPUT", dt="integer", expression="SUM(AMT)"),
        ],
        tgt_ports=[_p("TOT_AMT", "INPUT", dt="integer")],
        agg_to_tgt=[("TOT_AMT", "TOT_AMT")],
    )
    res_e, sql_e = _convert_mart(m_empty, dialect="duckdb")
    assert res_e.status == "PARTIAL"
    assert has_todo_marker(sql_e)
    assert any(d.code == "INF-GEN-006" for d in res_e.diagnostics)

    m_agg_gb = _agg_mapping(
        [
            _p("AMT", "INPUT", dt="integer"),
            _p("v_bad", "LOCAL VARIABLE", expression="SUM(AMT)", expression_type="GROUPBY"),
            _p("TOT_AMT", "OUTPUT", dt="integer", expression="SUM(AMT)"),
        ],
        tgt_ports=[_p("TOT_AMT", "INPUT", dt="integer")],
        agg_to_tgt=[("TOT_AMT", "TOT_AMT")],
    )
    res_a, sql_a = _convert_mart(m_agg_gb, dialect="duckdb")
    assert res_a.status == "PARTIAL"
    assert has_todo_marker(sql_a)
    assert any(d.code == "INF-GEN-006" for d in res_a.diagnostics)


@pytest.mark.parametrize(
    ("cond", "policy", "override", "lkp_ports"),
    [
        ("LK = in_K", "Use Any Value", "", None),
        ("LK = in_K", "Use First Value", "", None),
        ("LK = in_K", "Use Last Value", "", None),
        ("LK = in_K", "Use All Values", "", None),
        ("START_D <= in_D AND END_D >= in_D", "Use Any Value", "", None),
        ("START_D <= in_D AND END_D >= in_D", "Use All Values", "", None),
        ("LK = in_K", "Use Any Value", "SELECT LK, LV FROM LKP_TBL", None),
        (
            "1 = 1",
            "Use All Values",
            "",
            [_p("in_K", "INPUT"), _p("in_D", "INPUT", dt="date/time")],
        ),
        (
            "LK = in_K",
            "Use Any Value",
            "",
            [
                _p("in_K", "INPUT"),
                _p("in_D", "INPUT", dt="date/time"),
                _p("LK", "LOOKUP"),
                _p("LV", "LOOKUP", default_value="'NONE'"),
                _p("LKP_HIT__", "LOOKUP"),
                _p("LKP_RN__", "LOOKUP"),
            ],
        ),
    ],
)
def test_oracle_19c_lookup_identifiers_and_qualified_star_all_modes(
    cond: str,
    policy: str,
    override: str,
    lkp_ports: list[PortIR] | None,
) -> None:
    m = _lookup_mapping(cond, policy=policy, override=override, lkp_ports=lkp_ports)
    res, sql = _convert_mart(m, dialect="oracle")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    _assert_oracle19c_lookup_clean(sql)


def test_oracle_19c_hhs_comptime_lookup_sql_compiles_cleanly() -> None:
    xml_path = FIXTURES_DIR / "hhs_comptime.xml"
    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(xml_path))])
    prop = plan_corpus_hierarchies(corpus.mappings, corpus.workflows)[0]
    m_daily = next(
        m for m in corpus.mappings if m.mapping_name == "m_COMPTIME_Load_COMP_TIME_DAILY_TBL"
    )
    res = DeterministicConversionEngine().convert(
        m_daily, prop, "oracle", ProjectConfig(target_dialect="oracle")
    )
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    mart = next(f for f in res.files if f.relative_path.name == "comp_time_daily_tbl.sql")
    _assert_oracle19c_lookup_clean(mart.content)
    low = mart.content.lower()
    assert "1 as lkp_hit__" in low
    assert "select lkp_src.*," in low
    assert "as lkp_rn__" in low
    assert ") lkp_ranked" in low
    assert "where lkp_rn__ = 1" in low


def test_oracle_19c_empty_base_uses_dual_and_no_leading_underscore() -> None:
    tgt = NodeIR(
        instance_name="TGT",
        transformation_name="TGT",
        node_type="Target Definition",
        ports=[_p("ID", "INPUT", dt="integer")],
    )
    m = MappingIR(
        source_file="empty.xml",
        source_sha256="8" * 64,
        folder_name="F",
        mapping_name="m_empty",
        nodes=[tgt],
        connectors=[],
    )
    _, sql_ora = _convert_mart(m, dialect="oracle")
    _assert_oracle19c_lookup_clean(sql_ora)
    assert "select 1 as placeholder from dual where 1 = 0" in sql_ora.lower()

