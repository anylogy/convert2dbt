"""Unconnected Lookups become joins; a recorded Sequence Generator continues from the target."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import duckdb
import jinja2
import pytest
import sqlglot
from pydantic import ValidationError
from test_issue38_transformations import _c, _convert_mart, _p

from inf2dbt.convert.expr_translator import has_todo_marker
from inf2dbt.models.config import OverridesConfig, ProjectConfig
from inf2dbt.models.diagnostics import ConversionResult
from inf2dbt.models.ir import ConnectorIR, MappingIR, NodeIR, PortIR
from inf2dbt.propose.hierarchy_planner import row_order_errors
from inf2dbt.validate.static_validator import validate_emitted_files

EXP = "HR/m_keys/t"
SEQ = "HR/m_keys/SEQ"
SRC = [_p("ID", dt="decimal", scale=0), _p("K"), _p("N", dt="decimal", scale=0)]
# The usual key pattern: read the highest key once, then count on from it.
MAX_KEY = [
    ("v_ROW", "IIF(v_ROW = 0 OR ISNULL(v_ROW), 1, v_ROW + 1)"),
    ("v_MAX", "IIF(v_ROW = 1, :LKP.lkp_max(1), v_MAX)"),
    ("v_KEY", "IIF(v_PREV = 0 OR ISNULL(v_PREV), v_MAX + 1, v_KEY + 1)"),
    ("v_PREV", "v_KEY"),
]


def _num(name: str, ptype: str, **kw: Any) -> PortIR:
    return _p(name, ptype, "decimal", scale=0, **kw)


def _node(name: str, kind: str, ports: list[PortIR], **attrs: str) -> NodeIR:
    return NodeIR(
        instance_name=name,
        node_type=kind,
        transformation_name=name,
        ports=ports,
        attributes={k.replace("_", " "): v for k, v in attrs.items()},
    )


def _dim_lookup(**attrs: str) -> NodeIR:
    """Return NAME of table DIM for a code and a number; the default must have no effect."""
    return _node(
        "LKP_DIM",
        "Lookup Procedure",
        [
            _p("IN_CODE", "INPUT"),
            _num("IN_N", "INPUT"),
            _p("CODE", "OUTPUT", raw_port_type="LOOKUP/OUTPUT"),
            _num("LOW", "OUTPUT", raw_port_type="LOOKUP"),
            _p("NAME", "OUTPUT", raw_port_type="LOOKUP/OUTPUT/RETURN", default_value="'none'"),
        ],
        **{
            "Lookup_table_name": "DIM",
            "Lookup_condition": "CODE = IN_CODE AND LOW <= IN_N",
            "Lookup_policy_on_multiple_match": "Use Last Value",
            **attrs,
        },
    )


def _max_lookup(**attrs: str) -> NodeIR:
    return _node(
        "lkp_max",
        "Lookup Procedure",
        [
            _num("IN_KEY", "INPUT"),
            _num("KEY", "OUTPUT", raw_port_type="LOOKUP/RETURN/OUTPUT"),
            _num("ID", "OUTPUT", raw_port_type="LOOKUP"),
        ],
        **{
            "Lookup_table_name": "TGT",
            "Lookup_Sql_Override": "SELECT MAX(TGT.KEY) AS KEY FROM TGT",
            "Lookup_condition": "KEY >= IN_KEY",
            "Lookup_policy_on_multiple_match": "Use First Value",
            "Connection_Information": "$Target",
            **attrs,
        },
    )


def _mapping(
    exprs: list[tuple[str, str, str]],
    *extra: NodeIR,
    links: list[ConnectorIR] | None = None,
    load: str = "NO",
    **seq_attrs: str,
) -> MappingIR:
    """``exprs`` holds (name, expression, datatype); names with ``v_`` are variables."""
    ports = [
        _p(n, "LOCAL VARIABLE" if n.startswith("v_") else "OUTPUT", dt, expression=e, scale=0)
        for n, e, dt in exprs
    ]
    outputs = [p for p in ports if p.port_type == "OUTPUT"]
    sequence = links is not None
    target = [
        _num("ID", "INPUT"),
        *[p.model_copy(update={"port_type": "INPUT", "expression": None}) for p in outputs],
    ]
    if sequence:
        target.append(_num("SEQ_NO", "INPUT"))
    nodes = [
        _node("SRC", "Source Definition", SRC),
        _node("SQ", "Source Qualifier", SRC),
        _node("t", "Expression", [*SRC, _num("NUM", "INPUT/OUTPUT"), *ports]),
        _node("TGT", "Target Definition", target),
        *extra,
    ]
    if sequence:
        attrs = {"Current_Value": "7", "Increment_By": "1", **seq_attrs}
        nodes.append(
            _node(
                "SEQ",
                "Sequence",
                [_num("NEXTVAL", "OUTPUT"), _num("CURRVAL", "OUTPUT")],
                **attrs,
            )
        )
    return MappingIR(
        source_file="m_keys.xml",
        source_sha256="a" * 64,
        folder_name="HR",
        mapping_name="m_keys",
        nodes=nodes,
        connectors=[
            *[_c("SRC", p.name, "SQ", p.name) for p in SRC],
            *[_c("SQ", p.name, "t", p.name) for p in SRC],
            _c("t", "ID", "TGT", "ID"),
            *[_c("t", p.name, "TGT", p.name) for p in outputs],
            *(links or []),
        ],
        session_overrides={
            "__session__": {"Treat source rows as": "Insert"},
            "TGT": {"Truncate target table option": load, "Insert": "YES"},
        },
    )


THROUGH_T = [_c("SEQ", "NEXTVAL", "t", "NUM"), _c("t", "NUM", "TGT", "SEQ_NO")]
TO_TARGET = [_c("SEQ", "NEXTVAL", "TGT", "SEQ_NO")]


def _key_mapping() -> MappingIR:
    return _mapping(
        [*[(n, e, "decimal") for n, e in MAX_KEY], ("KEY", "NVL(v_KEY, 100 + ID)", "decimal")],
        _max_lookup(),
    )


def _convert(
    m: MappingIR, dialect: str = "duckdb", **overrides: Any
) -> tuple[ConversionResult, str]:
    ov = OverridesConfig(**overrides)
    res, sql = _convert_mart(
        m, dialect=dialect, cfg=ProjectConfig(target_dialect=dialect, overrides=ov)
    )
    if res.status == "CONVERTED":
        report = validate_emitted_files(res.files, target_dialect=dialect, mappings=[m])
        assert not [d.message for d in report.diagnostics if d.severity == "ERROR"]
        assert not has_todo_marker(sql)
    return res, sql


def _render(sql: str, *, incremental: bool) -> str:
    return (
        jinja2.Environment(undefined=jinja2.StrictUndefined)
        .from_string(sql)
        .render(
            config=lambda **_k: "",
            ref=lambda name: "src",
            source=lambda _s, t: t,
            is_incremental=lambda: incremental,
            this="tgt",
        )
    )


def _parse_oracle(sql: str) -> None:
    for incremental in (False, True):
        sqlglot.parse_one(_render(sql, incremental=incremental), read="oracle")


def _load(
    execute: Callable[[str], Any], sql: str, runs: list[str], *, dual: str = ""
) -> list[list[tuple[Any, ...]]]:
    """Load the target like dbt does: create it, then append to it. Return it after each run."""
    results = []
    for i, rows in enumerate(runs):
        execute("drop table if exists src")
        selects = " union all ".join(f"select {r}{dual}" for r in rows.split(";"))
        execute(f"create table src as {selects}")
        body = _render(sql, incremental=i > 0)
        execute(f"create table tgt as {body}" if i == 0 else f"insert into tgt {body}")
        results.append(execute("select * from tgt order by id"))
    return results


def _duck(sql: str, runs: list[str], setup: str = "") -> list[list[tuple[Any, ...]]]:
    con = duckdb.connect()
    if setup:
        con.execute(setup)
    return _load(lambda q: con.execute(q).fetchall(), sql, runs)


def _errors(res: ConversionResult) -> str:
    return "\n".join(d.message for d in res.diagnostics if d.severity == "ERROR")


SRC_COLS = "{} as id, {} as k, {} as n"
RUN_1 = ";".join(SRC_COLS.format(*r) for r in [(2, "'b'", 5), (1, "'a'", 5), (3, "'a'", 1)])
RUN_2 = ";".join(SRC_COLS.format(*r) for r in [(5, "'a'", 9), (4, "'b'", 0)])
DIM = (
    "create table dim(code varchar(5), low decimal(5,0), name varchar(9));"
    "insert into dim values ('a', 1, 'low'), ('a', 3, 'mid'), ('a', 8, 'top'), ('b', 2, null)"
)


def test_lookup_joins_on_its_arguments_and_misses_give_null() -> None:
    m = _mapping(
        [
            ("v_CODE", "LOWER(K)", "string"),
            ("NAME", "IIF(N > 1, :LKP.LKP_DIM(v_CODE, N + 1), 'skipped')", "string"),
            ("SAME", "NVL(:lkp.lkp_dim(v_CODE, N + 1), '?')", "string"),
            ("OTHER", ":LKP.LKP_DIM('b', 2)", "string"),
        ],
        _dim_lookup(),
        load="YES",
    )
    res, sql = _convert(m)
    assert res.status == "CONVERTED", _errors(res)
    assert sql.count("left join") == 2, "the same call must join once"
    assert _duck(sql, [RUN_1], DIM) == [
        [
            (1, "mid", "mid", None),
            (2, None, "?", None),
            (3, "skipped", "low", None),
        ]
    ]
    _, oracle_sql = _convert(m, "oracle")
    _parse_oracle(oracle_sql)


def test_nested_calls_and_text_that_looks_like_a_call() -> None:
    m = _mapping(
        [
            ("NAME", "NVL(:LKP.LKP_DIM(SUBSTR(:LKP.LKP_DIM(K, 1), 9), 9), '-')", "string"),
            ("TXT", "':LKP.LKP_DIM(1)' -- :LKP.nope(2)", "string"),
        ],
        _dim_lookup(),
        load="YES",
    )
    res, sql = _convert(m)
    assert res.status == "CONVERTED", _errors(res)
    assert _duck(sql, [RUN_1], DIM)[0][0] == (1, "-", ":LKP.LKP_DIM(1)")


@pytest.mark.parametrize(
    ("expr", "attrs", "message"),
    [
        (":LKP.LKP_DIM(K)", {}, "2 input ports and the call passes 1 arguments"),
        (":LKP.NOPE(K, N)", {}, "matches 0 Lookup"),
        (
            ":LKP.LKP_DIM(K, N)",
            {"Lookup_policy_on_multiple_match": "Use All Values"},
            "more than one row",
        ),
        (
            ":LKP.LKP_DIM(K, N)",
            {"Lookup_policy_on_multiple_match": "Report Error"},
            "Report Error",
        ),
        (":LKP.LKP_DIM(K, N)", {"Lookup_cache_persistent": "YES"}, "persistent"),
        (":LKP.LKP_DIM(K, N)", {"Dynamic_Lookup_Cache": "YES"}, "dynamic cache"),
        (":LKP.LKP_DIM(K, v_SUM)", {}, "keeps state across rows"),
        (":LKP.LKP_DIM(TO_CHAR(SESSSTARTTIME), N)", {}, "session_timezone"),
    ],
)
def test_calls_without_an_exact_join_stay_blocked(
    expr: str, attrs: dict[str, str], message: str
) -> None:
    m = _mapping(
        [("v_SUM", "v_SUM + N", "decimal"), ("NAME", expr, "string")],
        _dim_lookup(**attrs),
        load="YES",
    )
    res, _ = _convert(m, row_order={EXP: ["ID"]})
    assert res.status != "CONVERTED"
    assert message in _errors(res)


def test_key_continues_from_the_rows_already_in_the_target() -> None:
    m = _key_mapping()
    res, sql = _convert(m, row_order={EXP: ["ID"]})
    assert res.status == "CONVERTED", _errors(res)
    assert "INF-GEN-030" in {d.code for d in res.diagnostics}
    first, second = _duck(sql, [RUN_1, RUN_2])
    # The table is empty on the first run, so MAX() is NULL and the key falls back.
    assert first == [(1, 101), (2, 102), (3, 103)]
    assert second[3:] == [(4, 104), (5, 105)]
    _, oracle_sql = _convert(m, "oracle", row_order={EXP: ["ID"]})
    _parse_oracle(oracle_sql)


def test_lookup_without_an_override_reads_the_target_too() -> None:
    lookup = _max_lookup(Lookup_Sql_Override="", Lookup_condition="KEY = IN_KEY")
    m = _mapping(
        [("KEY", "ID", "decimal"), ("SEEN", "NVL(:LKP.lkp_max(ID - 3), 0)", "decimal")], lookup
    )
    res, sql = _convert(m)
    assert res.status == "CONVERTED", _errors(res)
    first, second = _duck(sql, [RUN_1, RUN_2])
    assert [r[2] for r in first] == [0, 0, 0]
    assert [r[2] for r in second[3:]] == [1, 2]


@pytest.mark.parametrize(
    ("load", "attrs", "message"),
    [
        ("YES", {}, "rebuilds the table on every run"),
        ("NO", {"Connection_Information": "OTHER_DB"}, "connection 'OTHER_DB'"),
        ("NO", {"Connection_Information": ""}, "not known to be the target's"),
        ("NO", {"Lookup_caching_enabled": "NO"}, "no cache"),
        (
            "NO",
            {"Lookup_Sql_Override": "SELECT MAX(KEY) AS KEY FROM ARCH.TGT"},
            "reads its own target table",
        ),
    ],
)
def test_reading_the_target_needs_its_earlier_rows(
    load: str, attrs: dict[str, str], message: str
) -> None:
    m = _mapping([("KEY", ":LKP.lkp_max(1)", "decimal")], _max_lookup(**attrs), load=load)
    res, _ = _convert(m)
    assert res.status != "CONVERTED"
    assert message in _errors(res)


@pytest.mark.parametrize("links", [THROUGH_T, TO_TARGET])
def test_sequence_continues_after_the_highest_stored_number(links: list[ConnectorIR]) -> None:
    m = _mapping([("OUT_K", "K", "string")], links=links)
    receiver = EXP if links is THROUGH_T else "HR/m_keys/TGT"
    overrides = {"row_order": {receiver: ["ID desc"]}, "sequences": {SEQ: {"next_value": 50}}}
    assert row_order_errors(OverridesConfig(**overrides), [m]) == []
    res, sql = _convert(m, **overrides)
    assert res.status == "CONVERTED", _errors(res)
    assert "INF-GEN-031" in {d.code for d in res.diagnostics}
    first, second = _duck(sql, [RUN_1, RUN_2])
    assert [r[2] for r in first] == [52, 51, 50]
    assert [r[2] for r in second[3:]] == [54, 53]
    _, oracle_sql = _convert(m, "oracle", **overrides)
    _parse_oracle(oracle_sql)


def test_sequence_step_and_reset() -> None:
    entry = {"row_order": {EXP: ["ID"]}, "sequences": {SEQ: {"next_value": 50}}}
    _, sql = _convert(_mapping([], links=THROUGH_T, Increment_By="10"), **entry)
    assert [r[1] for r in _duck(sql, [RUN_1, RUN_2])[1]] == [50, 60, 70, 80, 90]
    # With Reset every session starts again, also when the target is emptied first.
    for load in ("YES", "NO"):
        res, sql = _convert(_mapping([], links=THROUGH_T, Reset="YES", load=load), **entry)
        assert res.status == "CONVERTED", _errors(res)
        assert [r[1] for r in _duck(sql, [RUN_1, RUN_2])[1]] == [50, 51, 52, 50, 51]


@pytest.mark.parametrize(
    ("links", "attrs", "overrides", "message"),
    [
        (THROUGH_T, {}, {"sequences": {}}, "Record its next_value in overrides.yml sequences"),
        (THROUGH_T, {}, {"row_order": {}}, "needs the order in which 't' reads its rows"),
        (THROUGH_T, {"Cycle": "YES"}, {}, "Cycle=YES"),
        (THROUGH_T, {"Is_Current_Value_Shared": "YES"}, {}, "is shared"),
        (THROUGH_T, {"Increment_By": "-1"}, {}, "only a positive step"),
        (THROUGH_T, {"load": "YES"}, {}, "rebuilds the table on every run"),
        ([*THROUGH_T, *TO_TARGET[:1]], {}, {}, "feeds 2 transformations"),
        ([_c("SEQ", "CURRVAL", "t", "NUM"), THROUGH_T[1]], {}, {}, "CURRVAL"),
        ([THROUGH_T[0]], {}, {}, "not stored unchanged"),
    ],
)
def test_sequences_that_cannot_continue_stay_blocked(
    links: list[ConnectorIR], attrs: dict[str, str], overrides: dict[str, Any], message: str
) -> None:
    base = {"row_order": {EXP: ["ID"]}, "sequences": {SEQ: {"next_value": 50}}}
    res, _ = _convert(_mapping([], links=links, **attrs), **{**base, **overrides})
    assert res.status != "CONVERTED"
    assert message in _errors(res)


def test_sequence_that_numbers_two_targets_stays_blocked() -> None:
    m = _mapping([], links=THROUGH_T)
    second = m.nodes[3].model_copy(
        update={"instance_name": "TGT2", "transformation_name": "TGT2"}
    )
    m = m.model_copy(
        update={
            "nodes": [*m.nodes, second],
            "connectors": [*m.connectors, _c("t", "NUM", "TGT2", "SEQ_NO")],
        }
    )
    res, _ = _convert(
        m, row_order={EXP: ["ID"]}, sequences={SEQ: {"next_value": 50}}
    )
    assert res.status != "CONVERTED"
    assert "Sequence Generator 'SEQ'" in _errors(res)


def test_override_entries_are_checked() -> None:
    for bad in ({"SEQ": {"next_value": 1}}, {SEQ: {"next_value": -1}}, {SEQ: {}}, {SEQ: 5}):
        with pytest.raises(ValidationError):
            OverridesConfig(sequences=bad)
    m = _mapping([], links=THROUGH_T)
    ov = OverridesConfig(sequences={"HR/m_keys/t": {"next_value": 1}})
    assert "matched no Sequence Generator" in row_order_errors(ov, [m])[0]
    # The target reads its numbers from the Expression, so an order on it has no effect.
    ov = OverridesConfig(row_order={"HR/m_keys/TGT": ["ID"]})
    assert "matched no Expression" in row_order_errors(ov, [m])[0]


@pytest.mark.parametrize(
    ("start", "want"),
    [
        ("N + 1", [6, 7, 8]),
        ("IIF(ID < 2, NULL, N)", [None, 5, 6]),
        ("IIF(ID < 2, 0, ID * 10)", [0, 20, 21]),
    ],
)
def test_counter_with_a_computed_start(start: str, want: list[int | None]) -> None:
    exprs = [
        ("v_KEY", f"IIF(ISNULL(v_PREV) OR v_PREV = 0, {start}, v_KEY + 1)", "decimal"),
        ("v_PREV", "v_KEY", "decimal"),
        ("KEY", "v_KEY", "decimal"),
    ]
    res, sql = _convert(_mapping(exprs, load="YES"), row_order={EXP: ["ID"]})
    assert res.status == "CONVERTED", _errors(res)
    assert [r[1] for r in _duck(sql, [RUN_1])[0]] == want


def test_counter_that_could_reach_zero_fails_instead_of_guessing() -> None:
    exprs = [
        ("v_KEY", "IIF(ISNULL(v_KEY) OR v_KEY = 0, N - 7, v_KEY + 1)", "decimal"),
        ("KEY", "v_KEY", "decimal"),
    ]
    _, sql = _convert(_mapping(exprs, load="YES"), row_order={EXP: ["ID"]})
    with pytest.raises(duckdb.ConversionException, match="negative start"):
        _duck(sql, [RUN_1])
