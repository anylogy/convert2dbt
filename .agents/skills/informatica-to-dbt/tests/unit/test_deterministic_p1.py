from __future__ import annotations

import duckdb
import jinja2
import pytest
import yaml

from inf2dbt.convert.deterministic import DeterministicConversionEngine, built_relation_index
from inf2dbt.models.config import ProjectConfig
from inf2dbt.models.ir import ConnectorIR, MappingIR, NodeIR, PortIR
from inf2dbt.propose.hierarchy_planner import plan_workflow_hierarchy


def _p(name: str, ptype: str = "INPUT/OUTPUT", dt: str = "string", **kw: object) -> PortIR:
    return PortIR(name=name, datatype=dt, port_type=ptype, precision=kw.pop("precision", 10),
                  **kw)


def _c(a: str, af: str, b: str, bf: str) -> ConnectorIR:
    return ConnectorIR(from_instance=a, from_field=af, to_instance=b, to_field=bf)


def _lookup_mapping(cond: str, *, cached: str = "YES", table: str = "LKP_TBL",
                    tgt_name: str = "TGT", lv_dt: str = "string",
                    lv_default: str = "'NONE'") -> MappingIR:
    src = NodeIR(instance_name="SRC", transformation_name="SRC", node_type="Source Definition",
                 ports=[_p("K"), _p("D", dt="date/time")])
    sq = NodeIR(instance_name="SQ_SRC", transformation_name="SQ_SRC",
                node_type="Source Qualifier", associated_sources=["SRC"],
                ports=[_p("K"), _p("D", dt="date/time")])
    lkp = NodeIR(
        instance_name="LKP",
        transformation_name="LKP",
        node_type="Lookup Procedure",
        attributes={
            "Lookup table name": table,
            "Lookup condition": cond,
            "Lookup policy on multiple match": "Use Any Value",
            "Lookup caching enabled": cached,
        },
        ports=[
            _p("in_K", "INPUT"),
            _p("in_D", "INPUT", dt="date/time"),
            _p("LK", "LOOKUP"),
            _p("LV", "LOOKUP", dt=lv_dt, default_value=lv_default),
            _p("START_D", "LOOKUP", dt="date/time"),
            _p("END_D", "LOOKUP", dt="date/time"),
        ],
    )
    tgt = NodeIR(instance_name=tgt_name, transformation_name=tgt_name,
                 node_type="Target Definition",
                 ports=[_p("K", "INPUT"), _p("LV", "INPUT")])
    return MappingIR(
        source_file="t.xml", source_sha256="0" * 64, folder_name="F", mapping_name="m_lkp",
        nodes=[src, sq, lkp, tgt],
        connectors=[
            _c("SRC", "K", "SQ_SRC", "K"), _c("SRC", "D", "SQ_SRC", "D"),
            _c("SQ_SRC", "K", "LKP", "in_K"), _c("SQ_SRC", "D", "LKP", "in_D"),
            _c("SQ_SRC", "K", tgt_name, "K"), _c("LKP", "LV", tgt_name, "LV"),
        ],
    )


def _convert(mapping: MappingIR, *, built: dict[str, str] | None = None):
    prop = plan_workflow_hierarchy(None, [mapping], {}, workflow_name_fallback="wf_t")
    cfg = ProjectConfig(built_relations=built or {})
    res = DeterministicConversionEngine().convert(mapping, prop, "duckdb", cfg)
    mart = next(f for f in res.files if f.relative_path.parts[1] == "marts"
                and f.relative_path.suffix == ".sql")
    return res, mart.content


def _run(sql: str) -> list[tuple]:
    con = duckdb.connect()
    con.execute("create table src as select * from (values ('1', date '2024-01-15'), "
                "('2', date '2024-01-15'), (null, date '2024-03-01')) t(k, d)")
    con.execute(
        "create table lkp_tbl as select * from (values "
        "('1', 'b', date '2024-01-01', date '2024-12-31'),"
        "('1', 'a', date '2024-01-01', date '2024-01-31'),"
        "(null, 'n', date '2023-01-01', date '2023-12-31')) t(lk, lv, start_d, end_d)"
    )
    rendered = jinja2.Environment(undefined=jinja2.StrictUndefined).from_string(sql).render(
        config=lambda **_k: "",
        ref=lambda name: "src" if name.startswith("stg_") else name,
        source=lambda _s, t: t,
        var=lambda k, d=None: d,
    )
    return sorted(con.execute(rendered).fetchall(), key=lambda r: (r[0] is None, r))


def test_cached_equality_lookup_matches_null_keys_picks_one_row_and_applies_default() -> None:
    res, sql = _convert(_lookup_mapping("LK = in_K"))
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert _run(sql) == [("1", "a"), ("2", "NONE"), (None, "n")]


def test_uncached_lookup_does_not_match_null_keys() -> None:
    _, sql = _convert(_lookup_mapping("LK = in_K", cached="NO"))
    assert _run(sql) == [("1", "a"), ("2", "NONE"), (None, "NONE")]


def test_range_lookup_returns_one_row_per_input_row() -> None:
    res, sql = _convert(_lookup_mapping("START_D <= in_D AND END_D >= in_D"))
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert _run(sql) == [("1", "a"), ("2", "a"), (None, "b")]


def test_lookup_on_built_table_uses_ref_and_self_lookup_blocks() -> None:
    _, sql = _convert(_lookup_mapping("LK = in_K"), built={"lkp_tbl": "dim_lkp"})
    assert "ref('dim_lkp')" in sql and "source('f', 'lkp_tbl')" not in sql

    res, sql = _convert(_lookup_mapping("LK = in_K", table="TGT"))
    assert res.status == "PARTIAL"
    assert any("self lookup" in d.message for d in res.diagnostics)
    assert "TODO(inf2dbt)" in sql


def test_built_relation_index_maps_target_tables_to_models() -> None:
    m = _lookup_mapping("LK = in_K", tgt_name="DIM_X")
    prop = plan_workflow_hierarchy(None, [m], {}, workflow_name_fallback="wf_t")
    index = built_relation_index([prop], [m])
    assert list(index) == ["dim_x"]
    assert index["dim_x"] in {pm.model_name for pm in prop.models}


def _router_mapping(
    ref_field: str | None, out_name: str, group_expr: str = "NOT ISNULL(ERR_1)"
) -> MappingIR:
    src = NodeIR(instance_name="SRC", transformation_name="SRC", node_type="Source Definition",
                 ports=[_p("ERR_1")])
    sq = NodeIR(instance_name="SQ_SRC", transformation_name="SQ_SRC",
                node_type="Source Qualifier", associated_sources=["SRC"], ports=[_p("ERR_1")])
    rtr = NodeIR(
        instance_name="RTR",
        transformation_name="RTR",
        node_type="Router",
        attributes={"group_expression:G1": group_expr},
        ports=[
            _p("ERR_1", "INPUT", group_name="INPUT"),
            _p(out_name, "OUTPUT", group_name="G1", ref_field=ref_field),
        ],
    )
    tgt = NodeIR(instance_name="TGT", transformation_name="TGT", node_type="Target Definition",
                 ports=[_p("E", "INPUT")])
    return MappingIR(
        source_file="t.xml", source_sha256="0" * 64, folder_name="F", mapping_name="m_rtr",
        nodes=[src, sq, rtr, tgt],
        connectors=[
            _c("SRC", "ERR_1", "SQ_SRC", "ERR_1"),
            _c("SQ_SRC", "ERR_1", "RTR", "ERR_1"),
            _c("RTR", out_name, "TGT", "E"),
        ],
    )


def test_router_output_ports_follow_ref_field() -> None:
    res, sql = _convert(_router_mapping("ERR_1", "ERR_11"))
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert "err_1 as err_11" in sql

    res, sql = _convert(_router_mapping("NO_SUCH_PORT", "ERR_11"))
    assert res.status == "PARTIAL"
    assert "TODO(inf2dbt)" in sql


def test_final_select_casts_typed_columns_and_flags_unconnected_ones() -> None:
    m = _lookup_mapping("LK = in_K")
    tgt = next(n for n in m.nodes if n.node_type == "Target Definition")
    tgt = tgt.model_copy(
        update={
            "ports": [
                _p("K", "INPUT", key_type="PRIMARY KEY"),
                _p("LV", "INPUT", key_type="PRIMARY KEY", precision=5),
                _p("AMT", "INPUT", dt="decimal", precision=12, scale=2),
                _p("NOTE", "INPUT", precision=40),
            ]
        }
    )
    m = m.model_copy(
        update={
            "nodes": [*(n for n in m.nodes if n.node_type != "Target Definition"), tgt],
            "connectors": [*m.connectors, _c("SQ_SRC", "K", "TGT", "AMT")],
        }
    )
    prop = plan_workflow_hierarchy(None, [m], {}, workflow_name_fallback="wf_t")
    res = DeterministicConversionEngine().convert(m, prop, "postgres", ProjectConfig())
    mart = next(f for f in res.files if f.relative_path.name == "tgt.sql").content
    assert "as numeric(12, 2)) as amt" in mart
    assert "cast(lkp__lv as" not in mart
    assert "cast(null as varchar(40)) as note" in mart
    warn = [d for d in res.diagnostics if "'NOTE' is not connected" in d.message]
    assert warn and warn[0].severity.value == "WARNING"

    yml = next(f for f in res.files if f.relative_path.name.endswith("__models.yml"))
    model = next(mm for mm in yaml.safe_load(yml.content)["models"] if mm["name"] == "tgt")
    cols = {c["name"]: c for c in model["columns"]}
    assert cols["lv"]["data_type"] == "varchar(5)"
    assert "unique" not in cols["k"].get("data_tests", [])
    assert model["data_tests"] == [
        {"dbt_utils.unique_combination_of_columns": {"combination_of_columns": ["k", "lv"]}}
    ]


@pytest.mark.parametrize("dialect", ["oracle", "teradata"])
def test_null_safe_lookup_equality_is_portable(dialect: str) -> None:
    m = _lookup_mapping("LK = in_K")
    prop = plan_workflow_hierarchy(None, [m], {}, workflow_name_fallback="wf_t")
    res = DeterministicConversionEngine().convert(m, prop, dialect, ProjectConfig())
    mart = next(f for f in res.files if f.relative_path.name == "tgt.sql").content
    assert "is not distinct from" not in mart
    assert "is null and" in mart


def _with_sq_override(sql: str) -> MappingIR:
    m = _lookup_mapping("LK = in_K")
    nodes = [
        n.model_copy(update={"attributes": {"Sql Query": sql}})
        if n.node_type == "Source Qualifier" else n
        for n in m.nodes
    ]
    return m.model_copy(update={"nodes": nodes})


def test_sq_override_columns_bind_to_connected_ports_by_position() -> None:
    res, sql = _convert(_with_sq_override("SELECT s.K AS X, s.D AS WHATEVER FROM SRC s"))
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert "source('f', 'src')" in sql
    assert _run(sql) == [("1", "a"), ("2", "NONE"), (None, "n")]


@pytest.mark.parametrize(
    ("override", "reason"),
    [
        ("SELECT s.K FROM SRC s", "selects 1 columns but the Source Qualifier has 2"),
        ("SELECT * FROM SRC", "SELECT *"),
        ("SELECT o.K, o.D FROM OTHER_TBL o", "no mapping defines as a source or target"),
        ("SELECT t.K, t.LV FROM TGT t", "reads its own target table"),
    ],
)
def test_sq_override_that_cannot_be_bound_or_resolved_blocks(override: str, reason: str) -> None:
    res, sql = _convert(_with_sq_override(override))
    assert res.status == "PARTIAL"
    assert any(reason in d.message for d in res.diagnostics), [d.message for d in res.diagnostics]
    assert "TODO(inf2dbt)" in sql


def test_pm_builtins_and_session_start_time_translate_to_literals() -> None:
    from inf2dbt.convert.expr_translator import translate_expression, use_session_timezone

    r = translate_expression("$PMMappingName || '-' || $PMFooBar", target_dialect="postgres",
                             pm_builtins={"pmmappingname": "m_x"})
    assert "'m_x'" in r.sql
    assert "var('pmfoobar')" in r.sql.replace('"', "'")
    with use_session_timezone("UTC"):
        r = translate_expression("SESSSTARTTIME", target_dialect="postgres")
    assert "run_started_at" in r.sql


def test_unset_vars_take_the_powercenter_datatype_default() -> None:
    from inf2dbt.convert.deterministic import collect_var_values
    from inf2dbt.models.ir import MappingVariableIR

    m = _lookup_mapping("LK = in_K").model_copy(update={"variables": [
        MappingVariableIR(name="$$S", datatype="string", is_param=True),
        MappingVariableIR(name="$$N", datatype="integer", is_param=True),
        MappingVariableIR(name="$$I", datatype="integer", is_param=True, default_value="7"),
    ]})
    values = collect_var_values([m])
    assert set(values["s"]) == {""}
    assert set(values["n"]) == {"0"}
    assert set(values["i"]) == {"7"}


def _run_id_blocked(res, sql: str) -> bool:
    return (
        any(d.code == "INF-GEN-006" and "invocation_id" in d.message for d in res.diagnostics)
        and "TODO(inf2dbt): INF-GEN-006 run id as number" in sql
        and "invocation_id" not in sql
    )


def test_run_id_as_default_of_integer_lookup_port_is_blocked() -> None:
    res, sql = _convert(
        _lookup_mapping("LK = in_K", lv_dt="integer", lv_default="$PMWorkflowRunId")
    )
    assert res.status == "PARTIAL"
    assert _run_id_blocked(res, sql)


def test_run_id_as_default_of_string_lookup_port_is_kept() -> None:
    res, sql = _convert(_lookup_mapping("LK = in_K", lv_default="$PMWorkflowRunId"))
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert "'{{ invocation_id }}'" in sql


def test_run_id_compared_in_lookup_condition_is_blocked() -> None:
    res, sql = _convert(_lookup_mapping("LK = in_K AND in_K = $PMWorkflowRunId"))
    assert res.status == "PARTIAL"
    assert _run_id_blocked(res, sql)


@pytest.mark.parametrize(
    "cond",
    ["ERR_1 = $PMWorkflowRunId", "$PMWorkflowRunId > 0", "$PMWorkflowRunId + 1 = 2",
     "ERR_1 IN ($PMWorkflowRunId, 'x')", "$PMWorkflowRunId = 'x'"],
)
def test_run_id_as_number_in_router_group_is_blocked(cond: str) -> None:
    res, sql = _convert(_router_mapping("ERR_1", "ERR_11", group_expr=cond))
    assert res.status == "PARTIAL"
    assert _run_id_blocked(res, sql)


@pytest.mark.parametrize(
    "cond", ["ERR_1 = 'run-' || $PMWorkflowRunId", "NOT ISNULL('run-' || $PMWorkflowRunId)"]
)
def test_run_id_as_text_in_router_group_is_kept(cond: str) -> None:
    res, sql = _convert(_router_mapping("ERR_1", "ERR_11", group_expr=cond))
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert "'{{ invocation_id }}'" in sql
