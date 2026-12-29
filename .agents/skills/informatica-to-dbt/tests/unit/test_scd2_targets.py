"""An SCD Type 2 target recorded in overrides.yml becomes input, snapshot and history view."""

from __future__ import annotations

import subprocess
from pathlib import Path
from typing import Any

import duckdb
import pytest
import sqlglot
from pydantic import ValidationError
from test_issue38_transformations import _c, _p, _render_sql

from inf2dbt.analyze.scd2 import apply_scd2_targets
from inf2dbt.convert.deterministic import DeterministicConversionEngine, built_relation_index
from inf2dbt.convert.expr_translator import has_todo_marker, strip_jinja_for_sqlglot
from inf2dbt.models.config import OverridesConfig, ProjectConfig
from inf2dbt.models.diagnostics import ConversionResult
from inf2dbt.models.ir import MappingIR, NodeIR, PortIR
from inf2dbt.propose.hierarchy_planner import plan_corpus_hierarchies
from inf2dbt.validate.dbt_validator import find_dbt_executable
from inf2dbt.validate.static_validator import validate_emitted_files

KEY = "CRM/m_dim_cust/DIM_INS"
ENTRY: dict[str, Any] = {
    "natural_key": ["CUST_ID"],
    "tracked": ["CITY"],
    "valid_from": "EFF_START_DATE",
    "valid_to": "EFF_END_DATE",
    "open_end": "2400-01-01",
    "current_flag": "CURRENT_FLAG",
    "current_flag_values": ["Y", "N"],
    "surrogate_key": "CUST_KEY",
    "replaced_instances": ["DIM_CHG", "DIM_OLD"],
}
TABLE = [
    _p("CUST_KEY", "INPUT", "decimal", scale=0, key_type="PRIMARY KEY", nullable="NOTNULL"),
    _p("CUST_ID", "INPUT", "decimal", scale=0),
    _p("CITY", "INPUT"),
    _p("EFF_START_DATE", "INPUT", "date/time"),
    _p("EFF_END_DATE", "INPUT", "date/time"),
    _p("CURRENT_FLAG", "INPUT"),
]
STREAM = [
    _p("CUST_ID", dt="decimal", scale=0),
    _p("CITY"),
    _p("OLD_KEY", dt="decimal", scale=0),
    _p("OLD_CITY"),
]


def _node(name: str, kind: str, ports: list[PortIR], table: str = "", **attrs: str) -> NodeIR:
    return NodeIR(
        instance_name=name,
        node_type=kind,
        transformation_name=table or name,
        ports=ports,
        attributes={k.replace("_", " "): v for k, v in attrs.items()},
    )


def _links(src: str, dst: str, *names: str) -> list[Any]:
    return [_c(src, n, dst, n) for n in names]


def _mapping(**lookup_attrs: str) -> MappingIR:
    """The usual design: look up the current row, insert new keys, version changed ones."""
    src = [_p("CUST_ID", dt="decimal", scale=0), _p("CITY")]
    lookup = [
        _p("CUST_KEY", "OUTPUT", "decimal", scale=0, raw_port_type="LOOKUP/OUTPUT"),
        _p("DIM_CUST_ID", "OUTPUT", "decimal", scale=0, raw_port_type="LOOKUP/OUTPUT"),
        _p("DIM_CITY", "OUTPUT", raw_port_type="LOOKUP/OUTPUT"),
        _p("CUST_ID", "INPUT", "decimal", scale=0),
    ]
    expr = [
        *STREAM,
        _p("START_DT", "OUTPUT", "date/time", expression="SYSDATE"),
        _p("FLAG", "OUTPUT", expression="'Y'"),
        _p("CITY_CLEAN", "OUTPUT", expression="UPPER(CITY)"),
    ]
    row = [
        *STREAM,
        _p("CITY_CLEAN"),
        _p("START_DT", dt="date/time"),
        _p("FLAG"),
    ]
    names = [p.name for p in row]
    changed = "NOT ISNULL(OLD_KEY) AND OLD_CITY != CITY_CLEAN"
    nodes = [
        _node("CUST", "Source Definition", src),
        _node("SQ", "Source Qualifier", src),
        _node(
            "LKP",
            "Lookup Procedure",
            lookup,
            **{
                "Lookup_table_name": "DIM_CUST",
                "Lookup_condition": "DIM_CUST_ID = CUST_ID",
                "Lookup_Source_Filter": "DIM_CUST.CURRENT_FLAG = 'Y'",
                **lookup_attrs,
            },
        ),
        _node("EXP", "Expression", expr),
        _node("FIL_NEW", "Filter", row, Filter_Condition="ISNULL(OLD_KEY)"),
        _node("FIL_CHG", "Filter", row, Filter_Condition=changed),
        _node("UPD_NEW", "Update Strategy", row, Update_Strategy_Expression="DD_INSERT"),
        _node("UPD_OLD", "Update Strategy", row, Update_Strategy_Expression="DD_UPDATE"),
        _node("SEQ", "Sequence", [_p("NEXTVAL", "OUTPUT", "decimal", scale=0)]),
        *[
            _node(name, "Target Definition", TABLE, "DIM_CUST")
            for name in ("DIM_INS", "DIM_CHG", "DIM_OLD")
        ],
    ]
    to_target = {
        "CUST_ID": "CUST_ID",
        "CITY_CLEAN": "CITY",
        "START_DT": "EFF_START_DATE",
        "FLAG": "CURRENT_FLAG",
    }
    connectors = [
        *_links("CUST", "SQ", "CUST_ID", "CITY"),
        *_links("SQ", "LKP", "CUST_ID"),
        *_links("SQ", "EXP", "CUST_ID", "CITY"),
        _c("LKP", "CUST_KEY", "EXP", "OLD_KEY"),
        _c("LKP", "DIM_CITY", "EXP", "OLD_CITY"),
        *_links("EXP", "FIL_NEW", *names),
        *_links("EXP", "FIL_CHG", *names),
        *_links("FIL_NEW", "UPD_NEW", *names),
        *_links("FIL_CHG", "UPD_OLD", *names),
        *[_c("UPD_NEW", s, "DIM_INS", t) for s, t in to_target.items()],
        *[_c("FIL_CHG", s, "DIM_CHG", t) for s, t in to_target.items()],
        _c("UPD_OLD", "OLD_KEY", "DIM_OLD", "CUST_KEY"),
        _c("UPD_OLD", "START_DT", "DIM_OLD", "EFF_END_DATE"),
        _c("SEQ", "NEXTVAL", "DIM_INS", "CUST_KEY"),
        _c("SEQ", "NEXTVAL", "DIM_CHG", "CUST_KEY"),
    ]
    return MappingIR(
        source_file="m_dim_cust.xml",
        source_sha256="a" * 64,
        folder_name="CRM",
        mapping_name="m_dim_cust",
        nodes=nodes,
        connectors=connectors,
        session_overrides={"__session__": {"Treat source rows as": "Data driven"}},
    )


def _convert(
    mapping: MappingIR, entry: Any, dialect: str = "oracle", **overrides: Any
) -> tuple[ConversionResult, dict[str, str]]:
    ov = OverridesConfig(scd2_targets={KEY: entry} if entry is not None else {}, **overrides)
    prop = plan_corpus_hierarchies([mapping], [], overrides=ov)[0]
    rewritten = apply_scd2_targets([mapping], ov)[0]
    cfg = ProjectConfig(target_dialect=dialect, overrides=ov)
    res = DeterministicConversionEngine().convert(rewritten, prop, dialect, cfg)
    report = validate_emitted_files(res.files, target_dialect=dialect, mappings=[mapping])
    if res.status == "CONVERTED":
        assert not [
            d.message
            for d in report.diagnostics
            if d.severity == "ERROR" or "scd2_input" in d.message
        ]
    return res, {f.relative_path.stem: f.content for f in res.files}


def test_recorded_history_table_converts() -> None:
    res, files = _convert(_mapping(), ENTRY)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    note = next(d.message for d in res.diagnostics if d.code == "INF-GEN-026")
    assert "Load the existing history" in note and "CUST_KEY is now" in note
    snap = files["snp_dim_cust"]
    assert "ref('dim_cust__scd2_input')" in snap.replace('"', "'")
    assert '["CITY"]' in snap.upper() and "check_cols='all'" not in snap
    assert "materialized=\"table\"" in files["dim_cust__scd2_input"].replace("'", '"')
    view = files["dim_cust"]
    for name in ("dim_cust", "dim_cust__scd2_input"):
        assert not has_todo_marker(files[name])
        sqlglot.parse_one(strip_jinja_for_sqlglot(files[name]), read="oracle")
    assert "dbt_scd_id as CUST_KEY".lower() in view.lower()


def test_snapshot_schema_can_be_chosen() -> None:
    def target_schema(**overrides: Any) -> str:
        snap = _convert(_mapping(), ENTRY, **overrides)[-1]["snp_dim_cust"]
        return next(x for x in snap.splitlines() if "target_schema" in x).strip()

    assert target_schema() == "target_schema='snapshots',"
    assert target_schema(snapshot_schema="dwh_hist") == "target_schema='dwh_hist',"
    assert target_schema(snapshot_schema="{{target.schema}}") == "target_schema=target.schema,"
    for bad in ("", "a.b", "x'y", "{{ env_var('X') }}"):
        with pytest.raises(ValidationError):
            OverridesConfig(snapshot_schema=bad)


def test_input_holds_one_row_per_source_row_and_view_restores_the_layout() -> None:
    _, files = _convert(_mapping(), ENTRY, "duckdb")
    con = duckdb.connect()
    con.execute("create table cust(cust_id decimal(10,0), city varchar)")
    con.execute("insert into cust values (1,'rome'),(2,null)")
    sql = _render_sql(files["dim_cust__scd2_input"], table_map={"int_dim_cust__staged": "cust"})
    rows = con.execute(f"select * from ({sql}) order by 1")
    assert [d[0].lower() for d in rows.description] == ["cust_id", "city"]
    assert [(int(a), b) for a, b in rows.fetchall()] == [(1, "ROME"), (2, None)]

    con.execute(
        "create table snp_dim_cust as select * from (values "
        "('k1', 1, 'OSLO', timestamp '2026-01-01', timestamp '2026-02-01'),"
        "('k2', 1, 'ROME', timestamp '2026-02-01', null)"
        ") t(dbt_scd_id, cust_id, city, dbt_valid_from, dbt_valid_to)"
    )
    view = con.execute(f"select * from ({_render_sql(files['dim_cust'])}) order by 1")
    assert [d[0].upper() for d in view.description] == [p.name for p in TABLE]
    got = [(r[0], r[2], str(r[3])[:10], str(r[4])[:10], r[5]) for r in view.fetchall()]
    assert got == [
        ("k1", "OSLO", "2026-01-01", "2026-02-01", "N"),
        ("k2", "ROME", "2026-02-01", "2400-01-01", "Y"),
    ]


def test_lookup_override_on_the_history_table_only() -> None:
    own = "SELECT CUST_KEY, CUST_ID AS DIM_CUST_ID, CITY AS DIM_CITY FROM DIM_CUST"
    res, _ = _convert(_mapping(Lookup_Sql_Override=own), ENTRY)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    res, _ = _convert(_mapping(Lookup_Sql_Override=own + ", OTHER_TABLE"), ENTRY)
    assert res.status != "CONVERTED"


def test_without_an_entry_it_stays_blocked_and_false_drops_the_snapshot() -> None:
    res, files = _convert(_mapping(), None)
    assert res.status != "CONVERTED"
    assert any("scd2_targets under" in d.message for d in res.diagnostics)
    assert any(name.startswith("snp_") for name in files)
    # The other two instances still look like history tables; only this one is dismissed.
    res, _ = _convert(_mapping(), False)
    assert not any(KEY in d.message for d in res.diagnostics)


def test_other_mappings_read_the_history_view() -> None:
    ov = OverridesConfig(scd2_targets={KEY: ENTRY})
    props = plan_corpus_hierarchies([_mapping()], [], overrides=ov)
    index = built_relation_index(props, apply_scd2_targets([_mapping()], ov))
    assert index["dim_cust"] == "dim_cust"


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"tracked": ["CITYY"]}, "does not have: CITYY; gives no role to: CITY"),
        ({"replaced_instances": ["DIM_OLD"]}, "DIM_CHG"),
    ],
)
def test_unusable_entries_stop_the_run(change: dict[str, Any], message: str) -> None:
    ov = OverridesConfig(scd2_targets={KEY: {**ENTRY, **change}})
    with pytest.raises(ValueError, match=message):
        apply_scd2_targets([_mapping()], ov)


def test_the_instance_must_insert_and_must_exist() -> None:
    wrong = {"CRM/m_dim_cust/DIM_OLD": {**ENTRY, "replaced_instances": ["DIM_CHG", "DIM_INS"]}}
    with pytest.raises(ValueError, match="gets no value for"):
        apply_scd2_targets([_mapping()], OverridesConfig(scd2_targets=wrong))
    with pytest.raises(ValueError, match="matched no target instance"):
        apply_scd2_targets([_mapping()], OverridesConfig(scd2_targets={"CRM/x/y": False}))


def test_dropped_logic_with_side_effects_is_refused() -> None:
    m = _mapping()
    upd = next(n for n in m.nodes if n.instance_name == "UPD_OLD")
    upd.attributes["Post SQL"] = "DELETE FROM AUDIT_LOG"
    with pytest.raises(ValueError, match="UPD_OLD"):
        apply_scd2_targets([m], OverridesConfig(scd2_targets={KEY: ENTRY}))


@pytest.mark.parametrize(
    "change",
    [
        {"natural_key": []},
        {"tracked": ["CUST_ID"]},
        {"open_end": "31/12/9999"},
        {"current_flag_values": None},
        {"current_flag_values": ["Y", "Y"]},
        {"current_flag_values": ["{{ 1 }}", "N"]},
        {"valid_to": "END DATE"},
        {"unknown": 1},
    ],
)
def test_invalid_entries_are_rejected(change: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        OverridesConfig(scd2_targets={KEY: {**ENTRY, **change}})


def test_dbt_builds_versions_from_changed_rows(tmp_path: Path) -> None:
    """Two real dbt runs: a changed row closes its version, an unchanged one stays as it is."""
    dbt = find_dbt_executable()
    assert dbt is not None, "dbt-core v1 must be installed (#4)"
    _, files = _convert(_mapping(), ENTRY, "duckdb")
    project = tmp_path / "p"
    for folder in ("models", "snapshots"):
        (project / folder).mkdir(parents=True)
    (project / "dbt_project.yml").write_text("name: p\nversion: '1.0'\nprofile: p\n")
    db = tmp_path / "w.duckdb"
    (project / "profiles.yml").write_text(
        f"p:\n  target: t\n  outputs:\n    t: {{type: duckdb, path: '{db}'}}\n"
    )
    (project / "models" / "int_dim_cust__staged.sql").write_text("select * from main.cust")
    for name in ("dim_cust", "dim_cust__scd2_input"):
        (project / "models" / f"{name}.sql").write_text(files[name])
    (project / "snapshots" / "snp_dim_cust.sql").write_text(files["snp_dim_cust"])

    def build(rows: str) -> list[tuple[Any, ...]]:
        with duckdb.connect(str(db)) as con:
            con.execute(
                "create or replace table cust as "
                f"select * from (values {rows}) t(cust_id, city)"
            )
        run = subprocess.run(
            [str(dbt), "build", "--project-dir", str(project), "--profiles-dir", str(project)],
            capture_output=True,
            text=True,
        )
        assert run.returncode == 0, run.stdout
        with duckdb.connect(str(db)) as con:
            return con.execute(
                "select cust_id::int, city, current_flag, year(eff_end_date) = 2400 "
                "from dim_cust order by 1, 2"
            ).fetchall()

    assert build("(1, 'oslo'), (2, 'rome')") == [(1, 'OSLO', 'Y', True), (2, 'ROME', 'Y', True)]
    assert build("(1, 'paris'), (2, 'rome')") == [
        (1, "OSLO", "N", False),
        (1, "PARIS", "Y", True),
        (2, "ROME", "Y", True),
    ]
