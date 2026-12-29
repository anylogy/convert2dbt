"""An SCD Type 2 target recorded in overrides.yml becomes input, snapshot and history view."""

from __future__ import annotations

import subprocess
from pathlib import Path
from typing import Any

import duckdb
import pytest
import sqlglot
from pydantic import ValidationError
from test_deterministic_duckdb import _a, _c, _compile, _mapping, _src, _tgt

from odi2dbt.convert.blocking import TODO_MARKER
from odi2dbt.convert.deterministic import DeterministicOdiEngine
from odi2dbt.models.config import OverridesConfig, ProjectConfig
from odi2dbt.models.ir import KnowledgeModuleIR, MappingIR
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal
from odi2dbt.validate.dbt_validator import find_dbt_executable

ENTRY: dict[str, Any] = {
    "natural_key": ["CUST_ID"],
    "tracked": ["CITY"],
    "valid_from": "EFF_DT",
    "valid_to": "END_DT",
    "open_end": "2400-01-01",
    "current_flag": "CURRENT_RECORD",
    "current_flag_values": [1, 0],
    "surrogate_key": "CUST_DIM_ID",
}


def _scd(city_role: str | None = "IR", **options: str) -> MappingIR:
    km = KnowledgeModuleIR(
        km_type="IKM", name="IKM Oracle Slowly Changing Dimension", options=options
    )
    # The codes an ODI 12c export holds in SnpCol.ScdColType.
    target = _tgt(
        "DIM_CUST",
        _a("CUST_DIM_ID", "NUMBER", 10, is_pk=True, scd_behavior="SK", expression="SEQ.NEXTVAL"),
        _a("CUST_ID", "NUMBER", 10, scd_behavior="NK", expression="CUST.ID"),
        _a("CITY", scd_behavior=city_role, expression="UPPER(CUST.CITY)"),
        _a("EFF_DT", "DATE", None, scd_behavior="ST", expression="SYSDATE"),
        _a("END_DT", "DATE", None, scd_behavior="ET"),
        _a("CURRENT_RECORD", "NUMBER", 1, scd_behavior="CR"),
        kms=[km],
    )
    return _mapping([_src("CUST", _a("ID", "NUMBER", 10), _a("CITY")), target], [_c("CUST", "DIM_CUST")])


def _convert(
    m: MappingIR, entry: dict[str, Any] | None, dialect: str = "oracle", **overrides: Any
) -> Any:
    ov = OverridesConfig(scd2_targets={"DIM_CUST": entry} if entry else {}, **overrides)
    prop = build_hierarchy_proposal(m, target_dialect=dialect, overrides=ov)
    cfg = ProjectConfig(target_dialect=dialect, overrides=ov)
    res = DeterministicOdiEngine().convert(m, prop, cfg)
    return prop, res, {f.relative_path.stem: f.content for f in res.files}


def test_recorded_history_table_converts() -> None:
    prop, res, files = _convert(_scd(), ENTRY)
    assert res.status == "CONVERTED", [d.message for d in res.diagnostics]
    assert [d.code for d in res.diagnostics if "Load the existing history" in d.message] == [
        "ODI-GEN-015"
    ]
    assert prop.snapshots[0].upstream_ref == "dim_cust__scd2_input"
    assert "CITY" in files["snp_dim_cust"] and "EFF_DT" not in files["snp_dim_cust"]
    for name in ("dim_cust", "dim_cust__scd2_input", "snp_dim_cust"):
        assert TODO_MARKER not in files[name]
    for name in ("dim_cust", "dim_cust__scd2_input"):
        sqlglot.parse_one(_compile(files[name]), read="oracle")


def test_snapshot_schema_can_be_chosen() -> None:
    def target_schema(**overrides: Any) -> str:
        snap = _convert(_scd(), ENTRY, **overrides)[-1]["snp_dim_cust"]
        return next(x for x in snap.splitlines() if "target_schema" in x).strip()

    assert target_schema() == "target_schema='snapshots_fld',"
    assert target_schema(snapshot_schema="dwh_hist") == "target_schema='dwh_hist',"
    assert target_schema(snapshot_schema="{{target.schema}}") == "target_schema=target.schema,"
    for bad in ("", "a.b", "x'y", "{{ env_var('X') }}"):
        with pytest.raises(ValidationError):
            OverridesConfig(snapshot_schema=bad)


def test_input_and_view_run() -> None:
    _, _, files = _convert(_scd(), ENTRY, "duckdb")
    con = duckdb.connect()
    con.execute("create table srcm__cust(ID decimal(10,0), CITY varchar)")
    con.execute("insert into srcm__cust values (1,'rome'),(2,null)")
    staging = next(name for name in files if name.startswith("stg_"))
    con.execute(f"create view {staging} as {_compile(files[staging])}")
    rows = con.execute(f"select * from ({_compile(files['dim_cust__scd2_input'])}) order by 1")
    assert [d[0] for d in rows.description] == ["CUST_ID", "CITY"]
    assert [(int(a), b) for a, b in rows.fetchall()] == [(1, "ROME"), (2, None)]

    con.execute(
        "create table snp_dim_cust as select * from (values "
        "('k1', 1, 'OSLO', timestamp '2026-01-01', timestamp '2026-02-01'),"
        "('k2', 1, 'ROME', timestamp '2026-02-01', null)"
        ") t(dbt_scd_id, cust_id, city, dbt_valid_from, dbt_valid_to)"
    )
    view = con.execute(f"select * from ({_compile(files['dim_cust'])}) order by 1").fetchall()
    assert [(r[0], r[2], str(r[4])[:10], int(r[5])) for r in view] == [
        ("k1", "OSLO", "2026-02-01", 0),
        ("k2", "ROME", "2400-01-01", 1),
    ]


def test_without_an_entry_the_draft_reads_the_odi_codes() -> None:
    prop, res, _ = _convert(_scd(), None)
    assert prop.snapshots[0].unique_key == ["CUST_ID"]
    assert prop.snapshots[0].check_cols == ["CITY"]
    message = next(d.message for d in res.diagnostics if d.code == "ODI-GEN-003")
    assert "natural_key: CUST_ID; tracked: CITY; valid_from: EFF_DT" in message
    assert res.status == "PARTIAL"


def test_a_column_that_odi_overwrites_has_no_suggested_role() -> None:
    _, res, _ = _convert(_scd(city_role="??"), None)
    assert any("no known role: CITY" in d.message for d in res.diagnostics)


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"tracked": ["TOWN"]}, "gives no role to: CITY"),
        (
            {"tracked": ["CUST_ID"], "natural_key": ["CITY"]},
            "records CUST_ID as tracked, but the ODI model says natural_key",
        ),
    ],
)
def test_unusable_entries_stop_the_run(change: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        _convert(_scd(), {**ENTRY, **change})


def test_ikm_options_that_change_the_history_stay_blocked() -> None:
    _, res, files = _convert(_scd(TRUNCATE_TARGET_TABLE="true"), ENTRY)
    assert res.status == "PARTIAL"
    assert TODO_MARKER in files["dim_cust__scd2_input"]


def test_dbt_builds_versions_from_changed_rows(tmp_path: Path) -> None:
    """Two real dbt runs: a changed row closes its version, an unchanged one stays as it is."""
    dbt = find_dbt_executable()
    assert dbt is not None, "dbt-core v1 must be installed (#4)"
    _, _, files = _convert(_scd(), ENTRY, "duckdb", snapshot_schema="{{ target.schema }}")
    project = tmp_path / "p"
    for folder in ("models", "snapshots"):
        (project / folder).mkdir(parents=True)
    (project / "dbt_project.yml").write_text("name: p\nversion: '1.0'\nprofile: p\n")
    db = tmp_path / "w.duckdb"
    (project / "profiles.yml").write_text(
        f"p:\n  target: t\n  outputs:\n    t: {{type: duckdb, path: '{db}'}}\n"
    )
    (project / "models" / "stg_srcm__cust.sql").write_text("select * from main.cust")
    for name in ("dim_cust", "dim_cust__scd2_input"):
        (project / "models" / f"{name}.sql").write_text(files[name])
    (project / "snapshots" / "snp_dim_cust.sql").write_text(files["snp_dim_cust"])

    def build(rows: str) -> list[tuple[Any, ...]]:
        with duckdb.connect(str(db)) as con:
            con.execute(f"create or replace table cust as select * from (values {rows}) t(id, city)")
        run = subprocess.run(
            [str(dbt), "build", "--project-dir", str(project), "--profiles-dir", str(project)],
            capture_output=True,
            text=True,
        )
        assert run.returncode == 0, run.stdout
        with duckdb.connect(str(db)) as con:
            return con.execute(
                "select cust_id::int, city, current_record::int, year(end_dt) = 2400 from dim_cust order by 1, 2"
            ).fetchall()

    assert build("(1, 'oslo'), (2, 'rome')") == [(1, 'OSLO', 1, True), (2, 'ROME', 1, True)]
    assert build("(1, 'paris'), (2, 'rome')") == [(1, 'OSLO', 0, False), (1, 'PARIS', 1, True), (2, 'ROME', 1, True)]
