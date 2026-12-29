"""A reviewed fixed-width source is read by Oracle as text; dbt decodes it and keeps the logic."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import duckdb
import pytest

from inf2dbt.analyze.complexity import assess_mapping
from inf2dbt.analyze.fixed_width import (
    FixedField,
    RecordLayout,
    decode_expression,
    landed_sources,
    parse_layout,
    split_fixed_width_sources,
)
from inf2dbt.convert.deterministic import DeterministicConversionEngine, emit_project_scaffolding
from inf2dbt.convert.expr_translator import translate_expression
from inf2dbt.ingest.normalizer import normalize_bundles
from inf2dbt.ingest.splitter import split_powermart_xml
from inf2dbt.ingest.xml_loader import load_powermart_xml
from inf2dbt.models.config import OverridesConfig, ProjectConfig
from inf2dbt.models.ir import MappingIR, NodeIR
from inf2dbt.propose.hierarchy_planner import plan_corpus_hierarchies
from tests.unit.test_issue38_transformations import _c, _p, _render_sql

FIXTURES = Path(__file__).resolve().parents[5] / "tests" / "fixtures" / "informatica"
KEY = "HR/PAY"


def _raw(name: str, offset: int, length: int, picture: str, usage: str = "", **kw: str) -> dict:
    datatype = "string" if picture.startswith("X") or not picture else "number"
    return {
        "name": name,
        "datatype": datatype,
        "offset": str(offset),
        "length": str(length),
        "picture": picture,
        "usage": usage,
        "occurs": "0",
        **kw,
    }


FIELDS = [
    _raw("REC", 0, 1, "X", "TRAILING_SIGN"),
    _raw("NAME", 1, 4, "X(4)", "TRAILING_SIGN"),
    _raw("AMT", 5, 6, "+9(3)V9(2)", "SIGNED,SEPARATE_SIGN"),
    _raw("ZON", 11, 4, "S9(2)V99", "SIGNED,TRAILING_SIGN"),
    _raw("CNT", 15, 2, "9(2)", "TRAILING_SIGN"),
]


def _mapping(fields: list[dict[str, str]] | None = None, **attrs: str) -> MappingIR:
    raw = FIELDS if fields is None else fields
    ports = [
        _p(f["name"], dt="string" if f["datatype"] == "string" else "decimal", scale=2)
        for f in raw
    ]
    names = [f["name"] for f in raw]
    source = NodeIR(
        instance_name="PAY",
        node_type="Source Definition",
        transformation_name="PAY",
        ports=[_p("REC_GROUP", "OUTPUT", "")],
        attributes={
            "database_type": "VSAM",
            "dbdname": "PAY.TXT",
            "flatfile_delimited": "NO",
            "flatfile_codepage": "MS1252",
            "flatfile_linesequential": "NO",
            "flatfile_null_character": " ",
            "flatfile_nullchartype": "ASCII",
            "flatfile_repeatable": "YES",
            "flatfile_padbytes": "1",
            "flatfile_skiprows": "0",
            "flatfile_layout": json.dumps({"record_length": 20, "fields": raw}),
            **attrs,
        },
    )
    return MappingIR(
        source_file="pay.xml",
        source_sha256="a" * 64,
        folder_name="HR",
        mapping_name="m_pay",
        nodes=[
            source,
            NodeIR(
                instance_name="nrm",
                node_type="Normalizer",
                transformation_name="nrm",
                ports=ports,
            ),
            NodeIR(
                instance_name="fil",
                node_type="Filter",
                transformation_name="fil",
                ports=ports,
                attributes={"Filter Condition": "REC = 'D'"},
            ),
            NodeIR(
                instance_name="TGT",
                node_type="Target Definition",
                transformation_name="TGT",
                ports=[p.model_copy(update={"port_type": "INPUT"}) for p in ports],
                attributes={"database_type": "Oracle"},
            ),
        ],
        connectors=[
            _c(a, n, b, n) for a, b in (("PAY", "nrm"), ("nrm", "fil"), ("fil", "TGT"))
            for n in names
        ],
    )


def _overrides(key: str = KEY) -> OverridesConfig:
    return OverridesConfig(fixed_width_sources=[key])


def _convert(m: MappingIR, dialect: str) -> tuple[Any, dict[str, str]]:
    ov = _overrides()
    cfg = ProjectConfig(target_dialect=dialect, overrides=ov)
    props = plan_corpus_hierarchies([m], [], overrides=ov)
    [split] = split_fixed_width_sources([m], ov)
    res = DeterministicConversionEngine().convert(split, props[0], dialect, cfg)
    files = [
        *res.files,
        *emit_project_scaffolding(props, [split], target_dialect=dialect, project_config=cfg),
    ]
    return res, {f.relative_path.as_posix(): f.content for f in files}


def test_default_stays_offloaded_and_names_the_override() -> None:
    m = _mapping()
    assessment, diags = assess_mapping(m)
    assert assessment.route == "OFFLOAD_ETL"
    assert any("fixed_width_sources" in d.message and KEY in d.message for d in diags)
    assert plan_corpus_hierarchies([m], [])[0].offload_tasks == ["m_pay"]


def test_split_mapping_converts_and_decodes_like_the_file_reader() -> None:
    res, files = _convert(_mapping(), "duckdb")
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert "INF-GEN-025" in {d.code for d in res.diagnostics}
    mart = next(c for p, c in files.items() if p.startswith("models/marts") and p.endswith("sql"))
    con = duckdb.connect()
    con.execute("create table pay(rec text, name text, amt text, zon text, cnt text)")
    con.executemany(
        "insert into pay values (?, ?, ?, ?, ?)",
        [
            ("H", "2026", "HEADER", "XXXX", "??"),
            ("D", "Ann ", "+01250", "123D", "07"),
            ("D", "    ", "-00005", "123M", "00"),
            ("D", "Bob ", "      ", "1230", "x1"),
        ],
    )
    body = _render_sql(mart, table_map={"int_pay__staged": "pay"})
    query = f"select * from ({body}) order by cnt desc nulls last"
    rows = con.execute(query).fetchall()
    got = [
        (r[0], r[1], *[None if v is None else round(float(v), 2) for v in r[2:]]) for r in rows
    ]
    assert got == [
        ("D", "Ann ", 12.5, 12.34, 7),
        ("D", None, -0.05, -12.34, 0),
        ("D", "Bob ", None, 12.3, None),
    ]


def test_oracle_external_table_matches_the_layout() -> None:
    res, files = _convert(
        _mapping(
            flatfile_reader_command_type="Command Generating File List",
            flatfile_reader_command="ls -1 a&b|sort",
        ),
        "oracle",
    )
    assert res.status == "CONVERTED"
    [ddl] = [c for p, c in files.items() if p.startswith("landing/")]
    for text in (
        "create table pay_txt.PAY (",
        "amt varchar2(6 byte)",
        "records fixed 21",
        "characterset WE8MSWIN1252",
        "zon position(12:15) char(4)",
        "reject limit 0;",
        "--   ls -1 a(and)b|sort",
    ):
        assert text in ddl
    assert not any(p.startswith("landing/") for p in _convert(_mapping(), "duckdb")[1])


@pytest.mark.parametrize(
    ("field", "text", "want"),
    [
        (FixedField("f", 0, 1, 1, 0, "last_digit"), "}", 0),
        (FixedField("f", 0, 1, 1, 0, "last_digit"), "r", -2),
        (FixedField("f", 0, 3, 3, 0, "last_digit"), "12{", 120),
        (FixedField("f", 0, 3, 3, 0, "last_digit"), "1Z2", None),
        (FixedField("f", 0, 3, 3, 3, ""), "125", 0.125),
        (FixedField("f", 0, 3, 2, 0, "leading"), "012", None),
    ],
)
def test_number_decoding(field: FixedField, text: str, want: float | None) -> None:
    layout = RecordLayout((field,), "US7ASCII", True, 3, 0, " ", True, False, "", "")
    for dialect in ("duckdb", "oracle"):
        res = translate_expression(
            decode_expression(field, "raw_f", layout), target_dialect=dialect
        )
        assert res.diagnostics == []
        if dialect == "duckdb":
            query = f"select {res.sql} from (select ? as raw_f)"
            [(got,)] = duckdb.execute(query, [text]).fetchall()
            assert (None if got is None else float(got)) == want


def test_single_null_character_at_the_start_means_null() -> None:
    field = FixedField("f", 0, 3, 0, 0, "")
    layout = RecordLayout((field,), "US7ASCII", True, 3, 0, "*", False, True, "", "")
    sql = translate_expression(
        decode_expression(field, "raw_f", layout), target_dialect="duckdb"
    ).sql
    rows = duckdb.execute(f"select {sql} from (values ('*ab'), ('a* ')) t(raw_f)").fetchall()
    assert rows == [(None,), ("a*",)]


@pytest.mark.parametrize(
    ("field", "reason"),
    [
        (_raw("A", 0, 4, "9(7)", "COMP-3"), "not as text"),
        (_raw("A", 0, 4, "X(4)", occurs="3"), "OCCURS"),
        (_raw("A", 0, 3, "9(4)"), "does not fit"),
        (_raw("A", 0, 4, "S9(4)"), "does not fit"),
        (_raw("A B", 0, 4, "X(4)"), "plain SQL identifier"),
        (_raw("A", 0, 8, "", datatype="date"), "has type"),
    ],
)
def test_layouts_that_cannot_be_split_are_refused(field: dict[str, str], reason: str) -> None:
    with pytest.raises(ValueError, match=reason):
        split_fixed_width_sources([_mapping([field])], _overrides())


@pytest.mark.parametrize(
    "attrs",
    [
        {"flatfile_codepage": "IBM037"},
        {"flatfile_nullchartype": "Binary"},
        {"flatfile_reader_command_type": "Command Generating Data"},
    ],
)
def test_file_settings_that_cannot_be_split_are_refused(attrs: dict[str, str]) -> None:
    with pytest.raises(ValueError, match="cannot be split"):
        split_fixed_width_sources([_mapping(**attrs)], _overrides())


def test_unknown_source_and_fixed_width_target_are_errors() -> None:
    with pytest.raises(ValueError, match="matched no fixed-width source"):
        split_fixed_width_sources([_mapping()], _overrides("HR/NOPE"))
    m = _mapping()
    m.nodes[-1].attributes["flatfile_delimited"] = "NO"
    with pytest.raises(ValueError, match="also write a fixed-width file"):
        split_fixed_width_sources([m], _overrides())


def test_cobol_layout_is_read_from_a_real_export() -> None:
    bundle = split_powermart_xml(load_powermart_xml(FIXTURES / "hhs_les.xml"))
    mappings = normalize_bundles([bundle]).mappings
    m = next(x for x in mappings if x.mapping_name == "m_LES_Load_LES_EMP_DETAIL_RECTYPE_2_TBL")
    src = next(n for n in m.nodes if n.transformation_name == "EMP_REC_TYPE_2")
    layout = parse_layout(m, src)
    assert [(f.name, f.offset, f.length) for f in layout.fields[:2]] == [
        ("WS_LES_REC_TYPE2", 0, 2),
        ("WS_LES_NETPAY_FINORG", 2, 27),
    ]
    assert layout.legacy_command.endswith("ls -1|sort")
    [split] = split_fixed_width_sources(
        [m], _overrides(f"{m.folder_name}/EMP_REC_TYPE_2")
    )
    assert [n.instance_name for n in landed_sources(split)] == ["EMP_REC_TYPE_2"]
