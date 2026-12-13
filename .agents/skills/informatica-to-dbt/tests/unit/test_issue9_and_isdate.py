from __future__ import annotations

import re
from datetime import datetime
from pathlib import Path

import duckdb
import pytest
import sqlglot

from inf2dbt.convert.deterministic import DeterministicConversionEngine
from inf2dbt.convert.expr_translator import (
    UnknownDatatypeError,
    map_informatica_datatype,
    translate_expression,
)
from inf2dbt.models.config import OverridesConfig, ProjectConfig
from inf2dbt.models.ir import ConnectorIR, MappingIR, NodeIR, PortIR
from inf2dbt.propose.hierarchy_planner import plan_corpus_hierarchies
from inf2dbt.validate.dbt_validator import run_offline_duckdb_explain

_FIXED_DECIMAL_DIALECTS = ("teradata", "spark", "trino", "tsql", "duckdb")
_DECIMAL_TYPES = ("decimal", "number", "number(p,s)")


def _duck_eval(expr: str, value_sql: str) -> object:
    res = translate_expression(expr, target_dialect="duckdb")
    assert res.diagnostics == [], res.diagnostics
    return duckdb.sql(f"SELECT {res.sql} FROM (SELECT {value_sql} AS x) AS t").fetchall()[0][0]


def _unsized_decimal_mapping(
    *, precision: int | None = None, scale: int | None = None
) -> MappingIR:
    return MappingIR(
        source_file="unsized_dec.xml",
        source_sha256="a" * 64,
        folder_name="FIN",
        mapping_name="m_unsized_dec",
        nodes=[
            NodeIR(
                instance_name="SRC",
                transformation_name="SRC",
                node_type="Source Definition",
                ports=[
                    PortIR(name="ID", datatype="integer", port_type="OUTPUT"),
                    PortIR(
                        name="AMT",
                        datatype="decimal",
                        port_type="OUTPUT",
                        precision=precision,
                        scale=scale,
                    ),
                ],
            ),
            NodeIR(
                instance_name="SQ_SRC",
                transformation_name="SQ_SRC",
                node_type="Source Qualifier",
                associated_sources=["SRC"],
                ports=[
                    PortIR(name="ID", datatype="integer", port_type="INPUT/OUTPUT"),
                    PortIR(
                        name="AMT",
                        datatype="decimal",
                        port_type="INPUT/OUTPUT",
                        precision=precision,
                        scale=scale,
                    ),
                ],
            ),
            NodeIR(
                instance_name="TGT",
                transformation_name="TGT",
                node_type="Target Definition",
                ports=[
                    PortIR(name="ID", datatype="integer", port_type="INPUT"),
                    PortIR(
                        name="AMT",
                        datatype="decimal",
                        port_type="INPUT",
                        precision=precision,
                        scale=scale,
                    ),
                ],
            ),
        ],
        connectors=[
            ConnectorIR(from_instance="SRC", from_field="ID", to_instance="SQ_SRC", to_field="ID"),
            ConnectorIR(
                from_instance="SRC", from_field="AMT", to_instance="SQ_SRC", to_field="AMT"
            ),
            ConnectorIR(from_instance="SQ_SRC", from_field="ID", to_instance="TGT", to_field="ID"),
            ConnectorIR(
                from_instance="SQ_SRC", from_field="AMT", to_instance="TGT", to_field="AMT"
            ),
        ],
    )


@pytest.mark.parametrize(
    ("dialect", "expected"),
    [
        ("postgres", "numeric(12, 2)"),
        ("oracle", "number(12, 2)"),
        ("duckdb", "decimal(12, 2)"),
        ("teradata", "decimal(12, 2)"),
        ("spark", "decimal(12, 2)"),
        ("trino", "decimal(12, 2)"),
        ("tsql", "decimal(12, 2)"),
    ],
)
@pytest.mark.parametrize("infa_type", _DECIMAL_TYPES)
def test_issue9_sized_decimal_kept_exact(
    dialect: str, expected: str, infa_type: str
) -> None:
    assert map_informatica_datatype(infa_type, dialect, precision=12, scale=2) == expected


@pytest.mark.parametrize(("dialect", "expected"), [("postgres", "numeric"), ("oracle", "number")])
@pytest.mark.parametrize("infa_type", _DECIMAL_TYPES)
@pytest.mark.parametrize("precision", [None, 0])
def test_issue9_unbounded_dialects_keep_unbounded_decimal(
    dialect: str, expected: str, infa_type: str, precision: int | None
) -> None:
    assert map_informatica_datatype(infa_type, dialect, precision=precision) == expected


@pytest.mark.parametrize("dialect", _FIXED_DECIMAL_DIALECTS)
@pytest.mark.parametrize("infa_type", _DECIMAL_TYPES)
@pytest.mark.parametrize("precision", [None, 0, -1])
def test_issue9_unsized_decimal_raises_without_override(
    dialect: str, infa_type: str, precision: int | None
) -> None:
    with pytest.raises(UnknownDatatypeError, match="datatype_overrides"):
        map_informatica_datatype(infa_type, dialect, precision=precision)


@pytest.mark.parametrize("dialect", _FIXED_DECIMAL_DIALECTS)
@pytest.mark.parametrize("infa_type", _DECIMAL_TYPES)
def test_issue9_datatype_overrides_honored_for_unsized_decimal(
    dialect: str, infa_type: str
) -> None:
    mapped = map_informatica_datatype(
        infa_type,
        dialect,
        precision=0,
        datatype_overrides={infa_type.upper(): "decimal(20, 4)"},
    )
    assert mapped == "decimal(20, 4)"


@pytest.mark.parametrize("dialect", _FIXED_DECIMAL_DIALECTS)
def test_issue9_deterministic_convert_blocks_unsized_decimal_with_inf_gen_006(
    dialect: str,
) -> None:
    mapping = _unsized_decimal_mapping(precision=None, scale=None)
    prop = plan_corpus_hierarchies([mapping], [])[0]
    engine = DeterministicConversionEngine()

    blocked = engine.convert(mapping, prop, dialect, ProjectConfig(target_dialect=dialect))
    assert blocked.status == "PARTIAL"
    gen006 = [d for d in blocked.diagnostics if d.code == "INF-GEN-006"]
    assert any("AMT" in d.message and "datatype_overrides" in d.message for d in gen006), gen006
    mart_blocked = next(f for f in blocked.files if f.relative_path.name == "tgt.sql").content
    assert "TODO(inf2dbt): INF-GEN-006 unmapped datatype AMT" in mart_blocked

    ov = OverridesConfig(datatype_overrides={"decimal": "decimal(18, 4)"})
    resolved = engine.convert(
        mapping,
        prop,
        dialect,
        ProjectConfig(target_dialect=dialect, overrides=ov),
    )
    assert resolved.status == "CONVERTED", resolved.diagnostics
    mart_resolved = next(f for f in resolved.files if f.relative_path.name == "tgt.sql").content
    assert "TODO(inf2dbt)" not in mart_resolved
    assert "as decimal(18, 4)" in mart_resolved.lower()

    sized_mapping = _unsized_decimal_mapping(precision=10, scale=2)
    sized_prop = plan_corpus_hierarchies([sized_mapping], [])[0]
    sized = engine.convert(
        sized_mapping, sized_prop, dialect, ProjectConfig(target_dialect=dialect)
    )
    assert sized.status == "CONVERTED", sized.diagnostics
    mart_sized = next(f for f in sized.files if f.relative_path.name == "tgt.sql").content
    assert "as decimal(10, 2)" in mart_sized.lower()


@pytest.mark.parametrize(
    ("expr", "value_sql", "expected"),
    [
        ("IS_DATE(x, 'YYYYMMDD')", "'20261201'", True),
        ("IS_DATE(x, 'YYYYMMDD')", "'BADDATE'", False),
        ("IS_DATE(x, 'YYYYMMDD')", "'20260230'", False),
        ("IS_DATE(x, 'YYYYMMDD')", "''", False),
        ("IS_DATE(x, 'YYYYMMDD')", "'   '", False),
        ("IS_DATE(x, 'YYYYMMDD')", "CAST(NULL AS VARCHAR)", False),
        ("IS_DATE(x, 'MM/DD/YYYY')", "'12/01/2026'", True),
        ("IS_DATE(x, 'MM/DD/YYYY')", "'13/45/2026'", False),
        ("IS_DATE(x, 'YYYY-MM-DD')", "'2026-12-01'", True),
        ("IS_DATE(x, 'YYYY-MM-DD')", "'not-a-date'", False),
        ("IS_DATE(x)", "'12/01/2026 14:30:00'", True),
        ("IS_DATE(x)", "'BADDATE'", False),
    ],
)
def test_is_date_duckdb_runtime_semantics(
    expr: str, value_sql: str, expected: bool
) -> None:
    assert _duck_eval(expr, value_sql) is expected


def test_is_date_guards_to_date_on_baddate_in_duckdb() -> None:
    expr = "IIF(IS_DATE(x, 'YYYYMMDD'), TO_DATE(x, 'YYYYMMDD'))"
    assert _duck_eval(expr, "'20261201'") == datetime(2026, 12, 1, 0, 0)
    assert _duck_eval(expr, "'BADDATE'") is None
    assert _duck_eval(expr, "'20260230'") is None
    assert _duck_eval(expr, "''") is None
    assert _duck_eval(expr, "CAST(NULL AS VARCHAR)") is None


@pytest.mark.parametrize(
    ("dialect", "expected_token"),
    [
        ("duckdb", "TRY_STRPTIME"),
        ("oracle", "VALIDATE_CONVERSION"),
        ("trino", "TRY(DATE_PARSE("),
        ("spark", "TRY_TO_TIMESTAMP"),
        ("teradata", "TRYCAST"),
        ("tsql", "TRY_CONVERT"),
        ("postgres", "~"),
    ],
)
def test_is_date_emits_safe_dialect_sql_and_parses(dialect: str, expected_token: str) -> None:
    res = translate_expression("IS_DATE(daily_date_earned, 'YYYYMMDD')", target_dialect=dialect)
    assert res.diagnostics == [], (dialect, res.diagnostics)
    assert expected_token in res.sql.upper(), (dialect, res.sql)
    sqlglot.parse_one(res.sql, read=dialect)


def test_is_date_oracle_guards_null_and_uses_sized_varchar2() -> None:
    res = translate_expression("IS_DATE(dt, 'YYYYMMDD')", target_dialect="oracle")
    assert res.diagnostics == []
    sql_upper = res.sql.upper()
    assert "DT IS NOT NULL" in sql_upper
    assert "VALIDATE_CONVERSION(CAST(DT AS VARCHAR2(4000)) AS DATE, 'YYYYMMDD') = 1" in sql_upper
    assert "<> ''" not in res.sql

    ts_res = translate_expression(
        "IS_DATE(dt, 'YYYY-MM-DD HH24:MI:SS.FF6')", target_dialect="oracle"
    )
    assert ts_res.diagnostics == []
    assert "AS TIMESTAMP" in ts_res.sql.upper()


def test_is_date_postgres_regex_rejects_bad_dates_and_bad_calendar_days() -> None:
    res = translate_expression("IS_DATE(x, 'YYYYMMDD')", target_dialect="postgres")
    assert res.diagnostics == []
    match = re.search(r"~ '([^']+)'", res.sql)
    assert match is not None, res.sql
    pat = re.compile(match.group(1))
    assert pat.match("20261201") is not None
    assert pat.match("BADDATE") is None
    assert pat.match("") is None
    assert pat.match("20261301") is None
    assert pat.match("20260230") is None
    assert pat.match("20260431") is None


@pytest.mark.parametrize(
    ("expr", "dialect"),
    [
        ("IS_DATE()", "duckdb"),
        ("IS_DATE(x, 'YYYYMMDD', 'extra')", "duckdb"),
        ("IS_DATE(x, fmt_col)", "duckdb"),
        ("IS_DATE(x, '')", "duckdb"),
        ("IS_DATE(x, 'DD-MON-YYYY')", "tsql"),
        ("IS_DATE(x, 'BOGUS_TOKEN')", "postgres"),
    ],
)
def test_is_date_invalid_arguments_fail_closed(expr: str, dialect: str) -> None:
    res = translate_expression(expr, target_dialect=dialect)
    assert any(d.code == "INF-PRS-002" for d in res.diagnostics), (expr, dialect, res.diagnostics)
    assert "TODO(inf2dbt): INF-PRS-002" in res.sql


def test_oracle_validate_conversion_binds_in_offline_duckdb_explain(tmp_path: Path) -> None:
    dbt_dir = tmp_path / "dbt_ora"
    (dbt_dir / "models" / "staging" / "src").mkdir(parents=True)
    (dbt_dir / "models" / "marts" / "demo").mkdir(parents=True)
    (dbt_dir / "dbt_project.yml").write_text("name: demo\nversion: 1.0.0\n", encoding="utf-8")
    (dbt_dir / "models" / "staging" / "src" / "_src__sources.yml").write_text(
        "version: 2\nsources:\n  - name: src\n    tables:\n      - name: raw_dates\n"
        "        columns:\n          - name: dt_str\n            data_type: varchar2(20)\n",
        encoding="utf-8",
    )
    is_date_sql = translate_expression(
        "IIF(IS_DATE(dt_str, 'YYYYMMDD'), TO_DATE(dt_str, 'YYYYMMDD'))",
        target_dialect="oracle",
    ).sql
    (dbt_dir / "models" / "marts" / "demo" / "fct_dates.sql").write_text(
        f"select {is_date_sql} as parsed_dt from {{{{ source('src', 'raw_dates') }}}}\n",
        encoding="utf-8",
    )
    report = run_offline_duckdb_explain(dbt_dir, target_dialect="oracle")
    assert report.passed, [d.message for d in report.diagnostics]
    assert report.models_explained == 1
