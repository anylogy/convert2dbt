"""Row order recorded in overrides.yml lets row-dependent logic convert, and only then."""

from __future__ import annotations

from typing import Any

import duckdb
import pytest
import sqlglot
from pydantic import ValidationError
from test_issue38_transformations import _c, _convert_mart, _p, _render_sql

from inf2dbt.convert.expr_translator import has_todo_marker, strip_jinja_for_sqlglot
from inf2dbt.convert.row_state import RowStateError, plan_row_state
from inf2dbt.models.config import OverridesConfig, ProjectConfig
from inf2dbt.models.diagnostics import ConversionResult
from inf2dbt.models.ir import MappingIR, NodeIR, PortIR
from inf2dbt.propose.hierarchy_planner import row_order_errors

KEY = "HR/m_rows/t"
SRC_PORTS = [
    _p("ID", dt="decimal", scale=0),
    _p("K"),
    _p("V"),
    _p("AMT", dt="decimal", scale=2),
]
# (id, k, v, amt), stored out of order on purpose.
ROWS = "(3,'b','z',5.00),(1,'a','x',1.50),(5,'b',null,null),(2,'a','y',2.00),(4,'b','w',1.00)"


def _var(name: str, expr: str, dt: str = "decimal", **kw: Any) -> PortIR:
    return _p(name, "LOCAL VARIABLE", dt, expression=expr, **kw)


def _out(name: str, expr: str, dt: str = "decimal", **kw: Any) -> PortIR:
    return _p(name, "OUTPUT", dt, expression=expr, **kw)


def _mapping(node_type: str, ports: list[PortIR], outputs: list[str]) -> MappingIR:
    names = [p.name for p in SRC_PORTS]
    return MappingIR(
        source_file="m_rows.xml",
        source_sha256="a" * 64,
        folder_name="HR",
        mapping_name="m_rows",
        nodes=[
            NodeIR(
                instance_name="SRC",
                node_type="Source Definition",
                transformation_name="SRC",
                ports=SRC_PORTS,
            ),
            NodeIR(
                instance_name="SQ",
                node_type="Source Qualifier",
                transformation_name="SQ",
                ports=SRC_PORTS,
            ),
            NodeIR(instance_name="t", node_type=node_type, transformation_name="t", ports=ports),
            NodeIR(
                instance_name="TGT",
                node_type="Target Definition",
                transformation_name="TGT",
                ports=[
                    p.model_copy(update={"port_type": "INPUT", "expression": None})
                    for o in outputs
                    for p in ports
                    if p.name == o
                ],
            ),
        ],
        connectors=[
            *[_c("SRC", n, "SQ", n) for n in names],
            *[_c("SQ", n, "t", n) for n in names if n in {p.name for p in ports}],
            *[_c("t", o, "TGT", o) for o in outputs],
        ],
    )


def _expr(*ports: PortIR) -> MappingIR:
    return _mapping(
        "Expression",
        [*SRC_PORTS, *ports],
        ["ID", *[p.name for p in ports if p.port_type == "OUTPUT"]],
    )


def _convert(
    m: MappingIR, order: list[str] | None, dialect: str = "duckdb"
) -> tuple[ConversionResult, str]:
    ov = OverridesConfig(row_order={KEY: order} if order else {})
    return _convert_mart(
        m, dialect=dialect, cfg=ProjectConfig(target_dialect=dialect, overrides=ov)
    )


def _run(sql: str) -> list[tuple[Any, ...]]:
    con = duckdb.connect()
    con.execute(
        "create table src(id decimal(10,0), k varchar, v varchar, amt decimal(10,2));"
        f"insert into src values {ROWS}"
    )
    return con.execute(f"select * from ({_render_sql(sql)}) order by 1").fetchall()


def _values(m: MappingIR, order: list[str]) -> list[tuple[Any, ...]]:
    """Convert for DuckDB and run; also check that the Oracle SQL parses without a TODO."""
    ora, ora_sql = _convert(m, order, "oracle")
    assert ora.status == "CONVERTED", [d.message for d in ora.diagnostics]
    sqlglot.parse_one(strip_jinja_for_sqlglot(ora_sql), read="oracle")
    res, sql = _convert(m, order)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert "INF-GEN-024" in {d.code for d in res.diagnostics}
    return _run(sql)


def _column(rows: list[tuple[Any, ...]], i: int = 1) -> list[Any]:
    return [r[i] for r in rows]


GROUP_COUNTER = [
    _var("v_NEW", "IIF(K != v_PREV, 1, 0)"),
    _var("v_N", "DECODE(TRUE, v_NEW = 1, 1, v_NEW = 0, v_N + 1 -- next, row\n)"),
    _var("v_PREV", "K", "string"),
]


def test_without_row_order_it_blocks_and_names_the_override() -> None:
    res, sql = _convert(_expr(*GROUP_COUNTER, _out("N", "v_N")), None)
    assert res.status != "CONVERTED"
    assert any("overrides.yml row_order" in d.message for d in res.diagnostics)
    assert has_todo_marker(sql) or any(d.code == "INF-GEN-006" for d in res.diagnostics)


def test_counter_restarts_on_each_new_key() -> None:
    assert _column(_values(_expr(*GROUP_COUNTER, _out("N", "v_N")), ["ID"])) == [1, 2, 1, 2, 3]


def test_descending_order_is_used() -> None:
    m = _expr(*GROUP_COUNTER, _out("N", "v_N"))
    assert _column(_values(m, ["ID desc"])) == [2, 1, 3, 2, 1]


@pytest.mark.parametrize(
    ("expr", "want"),
    [
        ("IIF(ISNULL(v_N) OR v_N = 0, 1, v_N + 1)", [1, 2, 3, 4, 5]),
        ("IIF(v_N = 0, 10, v_N + 5)", [10, 15, 20, 25, 30]),
        ("v_N + 1", [1, 2, 3, 4, 5]),
        ("IIF(K = 'b', v_N + 1, v_N)", [0, 0, 1, 2, 3]),
        ("IIF(ID = 3, 100, v_N - 1)", [-1, -2, 100, 99, 98]),
    ],
)
def test_counters(expr: str, want: list[int]) -> None:
    assert _column(_values(_expr(_var("v_N", expr), _out("N", "v_N")), ["ID"])) == want


def test_double_counter_and_oracle_flags() -> None:
    m = _expr(_var("v_N", "IIF(K = 'b', 0, v_N + 1)", "double"), _out("N", "v_N", "double"))
    assert _column(_values(m, ["ID"])) == [1, 2, 0, 0, 0]
    flag = _expr(_var("v_F", "IIF(K = 'b', TRUE, v_F)", "integer"), _out("F", "v_F", "integer"))
    assert _convert(flag, ["ID"], "oracle")[0].status == "CONVERTED"


def test_running_total_goes_null_after_a_null_amount() -> None:
    m = _expr(_var("v_T", "v_T + AMT", scale=2), _out("T", "v_T", scale=2))
    got = _column(_values(m, ["ID"]))
    assert [None if g is None else float(g) for g in got] == [1.5, 3.5, 8.5, 9.5, None]


def test_value_is_kept_until_the_next_set() -> None:
    m = _expr(_var("v_L", "IIF(V = 'y' OR V = 'w', V, v_L)", "string"), _out("L", "v_L", "string"))
    rows = _values(m, ["ID"])
    assert _column(rows) == ["", "y", "y", "w", "w"]


def test_previous_row_value_starts_at_zero() -> None:
    m = _expr(_var("v_D", "ID - v_P"), _var("v_P", "ID"), _out("D", "v_D"))
    assert _column(_values(m, ["ID desc"])) == [-1, -1, -1, -1, 5]


def test_pivot_reads_another_kept_variable() -> None:
    m = _expr(
        *GROUP_COUNTER[:2],
        _var("v_1", "DECODE(TRUE, v_NEW = 1 AND v_N = 1, ID, v_N > 1, v_1)"),
        _var("v_2", "DECODE(TRUE, v_NEW = 1, 0, v_N = 2, ID, v_2)"),
        GROUP_COUNTER[2],
        _out("A", "v_1"),
        _out("B", "v_2"),
    )
    rows = _values(m, ["ID"])
    assert [(r[1], r[2]) for r in rows] == [(1, 0), (1, 2), (3, 0), (3, 4), (3, 4)]


@pytest.mark.parametrize(
    "ports",
    [
        [_var("v", "v || K", "string"), _out("O", "v", "string")],
        [_var("v", "IIF(v > 3, 1, v + 1)"), _out("O", "v")],
        [_var("v", "v * 2"), _out("O", "v")],
        [_var("v", "IIF(K = 'a', v)"), _out("O", "v")],
        [_var("v", "v + AMT", scale=0), _out("O", "v")],
        [_var("v", "v + AMT", "double"), _out("O", "v")],
        [_var("a", "b + 1"), _var("b", "a + 1"), _out("O", "a")],
        [_var("v", "IIF(K = 'a', TRUE, v)"), _out("O", "v")],
    ],
)
def test_other_shapes_stay_blocked_with_a_row_order(ports: list[PortIR]) -> None:
    res, _ = _convert(_expr(*ports), ["ID"])
    assert res.status != "CONVERTED"
    assert any("shape that the recorded row_order does not cover" in d.message
               for d in res.diagnostics)


def test_oracle_blocks_where_the_initial_empty_string_would_show() -> None:
    m = _expr(_var("v_O", "v_P || K", "string"), _var("v_P", "K", "string"),
              _out("O", "v_O", "string"))
    assert _convert(m, ["ID"], "oracle")[0].status != "CONVERTED"
    assert _convert(m, ["ID"], "duckdb")[0].status == "CONVERTED"


def test_oracle_first_row_differs_from_any_key() -> None:
    _, sql = _convert(_expr(*GROUP_COUNTER, _out("N", "v_N")), ["ID"], "oracle")
    assert "chr(0)" in sql
    assert "select *," not in sql


def _agg(*ports: PortIR, k: str = "GROUPBY") -> MappingIR:
    key = _p("K", expression="K", expression_type=k)
    inputs = [_p(p.name, "INPUT", p.datatype, scale=p.scale) for p in SRC_PORTS if p.name != "K"]
    return _mapping("Aggregator", [key, *inputs, *ports], ["K", *[p.name for p in ports]])


def test_aggregator_last_row_first_and_last() -> None:
    m = _agg(
        _out("LASTV", "V", "string"),
        _out("LV", "LAST(V)", "string"),
        _out("FV", "FIRST(V)", "string"),
        _out("LC", "LAST(V, AMT > 1)", "string"),
    )
    assert _convert(m, None)[0].status != "CONVERTED"
    # The plain port keeps the last row's NULL; FIRST and LAST skip NULLs.
    assert _values(m, ["ID"]) == [("a", "y", "y", "x", "y"), ("b", None, "w", "z", "z")]
    assert _values(m, ["K", "ID desc"])[0] == ("a", "x", "x", "y", "x")
    _, sql = _convert(m, ["ID"], "oracle")
    assert "keep (dense_rank last order by" in sql.lower()


def test_aggregator_mixing_an_aggregate_and_a_plain_port_stays_blocked() -> None:
    m = _agg(_out("X", "SUM(AMT) + ID"))
    assert _convert(m, ["ID"])[0].status != "CONVERTED"


def test_comment_at_the_end_of_a_variable_does_not_block_it() -> None:
    m = _expr(
        _var("v_A", "IIF(K = 'a--b', 1, 2) -- 1 or 2, see 'spec'", "decimal"),
        _out("O", "v_A + 1 // plus one"),
    )
    res, sql = _convert(m, None)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert _column(_run(sql)) == [3, 3, 3, 3, 3]


def test_override_keys_and_ports_are_checked() -> None:
    m = _expr(_out("O", "ID"))
    ok = OverridesConfig(row_order={KEY: ["ID", "K desc"]})
    assert row_order_errors(ok, [m]) == []
    bad = OverridesConfig(row_order={"HR/m_rows/nope": ["ID"], KEY: ["O"]})
    assert len(row_order_errors(bad, [m])) == 2
    for value in ({"HR/m_rows": ["ID"]}, {KEY: []}, {KEY: ["ID; drop"]}, {KEY: ["ID", "id"]}):
        with pytest.raises(ValidationError):
            OverridesConfig(row_order=value)


def test_unconnected_order_port_blocks() -> None:
    m = _expr(*GROUP_COUNTER, _out("N", "v_N"))
    m.connectors = [c for c in m.connectors if c.to_field != "AMT"]
    res, _ = _convert(m, ["AMT"])
    assert res.status != "CONVERTED"


def test_plan_rejects_duplicate_variable_names() -> None:
    node = NodeIR(
        instance_name="t",
        node_type="Expression",
        transformation_name="t",
        ports=[_var("v", "v + 1"), _var("V", "1")],
    )
    with pytest.raises(RowStateError):
        plan_row_state(node)


@pytest.mark.parametrize("step", ["v_N + 1", "v_N + AMT", "IIF(K = 'b', v_N + 1, v_N)"])
def test_oracle_sql_has_no_untyped_null_column(step: str) -> None:
    """Oracle refuses to add a number to a bare NULL column (ORA-00932)."""
    m = _expr(_var("v_N", step, scale=2), _out("N", "v_N", scale=2))
    res, sql = _convert(m, ["ID"], "oracle")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert "set_to" not in sql
    assert "null) as" not in sql.lower()


def test_oracle_previous_value_of_a_trimmed_key_keeps_blank_apart_from_null() -> None:
    m = _expr(
        _var("v_K", "LTRIM(RTRIM(K))", "string"),
        _var("v_NEW", "IIF(v_K != v_PREV, 1, 0)"),
        _var("v_PREV", "v_K", "string"),
        _out("N", "v_NEW"),
    )
    res, sql = _convert(m, ["ID"], "oracle")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert sql.count("CHR(0)") == 2  # the stored previous value and the current one
    m = _expr(
        _var("v_NEW", "IIF(v_PREV = '', 1, 0)"), _var("v_PREV", "K", "string"), _out("N", "v_NEW")
    )
    res, _ = _convert(m, ["ID"], "oracle")
    assert any("compared with ''" in d.message for d in res.diagnostics)
