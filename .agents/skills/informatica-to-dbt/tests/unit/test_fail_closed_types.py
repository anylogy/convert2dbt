from __future__ import annotations

from pathlib import Path

import pytest
import toon_format
import yaml
from signing_helpers import approve_proposal_file

from inf2dbt.cli import main
from inf2dbt.convert.deterministic import translate_expression, transpile_sql_override
from inf2dbt.convert.expr_translator import (
    _INFA_TYPE_MAP,
    UnknownDatatypeError,
    map_informatica_datatype,
)

REPO_ROOT = Path(__file__).resolve().parents[5]
FIXTURE = REPO_ROOT / "tests" / "fixtures" / "informatica" / "wf_m_employees_load.XML"
MD5_PORT = (
    'DATATYPE ="integer" DEFAULTVALUE ="ERROR(&apos;transformation error&apos;)" '
    'DESCRIPTION ="" EXPRESSION ="MD5(department_nm)"'
)
DEPT_NAME_TARGET = (
    'DATATYPE ="varchar" DESCRIPTION ="" FIELDNUMBER ="2" KEYTYPE ="NOT A KEY" NAME ="dept_name"'
)
MD5_EXPR = 'EXPRESSION ="MD5(department_nm)"'
LENGTH_EXPR = 'EXPRESSION ="LENGTH(department_nm)"'


def _convert(
    work: Path, xml_text: str, capsys: pytest.CaptureFixture[str], overrides: dict | None = None
) -> tuple[int, list[str], str]:
    work.mkdir(parents=True, exist_ok=True)
    xml = work / "wf.XML"
    xml.write_text(xml_text, encoding="windows-1252")
    ir, prop, dbt, db = work / "ir", work / "prop", work / "dbt", work / "s.db"
    extra: list[str] = []
    if overrides is not None:
        ov = work / "overrides.yml"
        ov.write_text(yaml.safe_dump(overrides), encoding="utf-8")
        extra = ["--overrides", str(ov)]
    common = ["--state-db", str(db), "--format", "toon"]
    assert main(["ingest", "--input", str(xml), "--out-ir", str(ir), *common]) == 0
    assert main(["propose", "--ir-dir", str(ir), "--out-proposal", str(prop), *extra, *common]) == 0
    for p in prop.glob("*.yml"):
        approve_proposal_file(p, overrides=overrides)
    capsys.readouterr()
    convert = ["convert", "--proposal", str(prop), "--ir-dir", str(ir)]
    convert += ["--target-dialect", "postgres", "--dbt-dir", str(dbt), "--mode", "deterministic"]
    rc = main([*convert, "--schema-freeze", "true", *extra, *common])
    out = toon_format.decode(capsys.readouterr().out)
    gen006 = [str(d) for d in out.get("diagnostics", []) if "INF-GEN-006" in str(d)]
    mart = next(dbt.rglob("dim_departments.sql")).read_text(encoding="utf-8")
    return rc, gen006, mart


@pytest.fixture()
def fixture_text() -> str:
    text = FIXTURE.read_text(encoding="windows-1252")
    assert MD5_PORT in text and DEPT_NAME_TARGET in text, "fixture changed"
    return text


def test_md5_into_integer_port_is_blocked(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], fixture_text: str
) -> None:
    rc, gen006, mart = _convert(tmp_path, fixture_text, capsys)
    assert rc == 1
    assert any("dept_hash" in d and "numeric" in d for d in gen006), gen006
    assert "TODO(inf2dbt): INF-GEN-006 string into numeric port dept_hash" in mart
    assert "md5(" not in mart.lower()


def test_numeric_expression_into_integer_port_converts(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], fixture_text: str
) -> None:
    rc, gen006, mart = _convert(tmp_path, fixture_text.replace(MD5_EXPR, LENGTH_EXPR), capsys)
    assert rc == 0, gen006
    assert "TODO(inf2dbt)" not in mart


def test_string_port_into_numeric_target_is_blocked(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], fixture_text: str
) -> None:
    string_port = MD5_PORT.replace('DATATYPE ="integer"', 'DATATYPE ="string"').replace(
        MD5_EXPR, 'EXPRESSION ="department_nm"'
    )
    rc, gen006, mart = _convert(tmp_path, fixture_text.replace(MD5_PORT, string_port), capsys)
    assert rc == 1
    assert any("dept_id" in d and "numeric" in d for d in gen006), gen006
    assert "TODO(inf2dbt): INF-GEN-006 string into numeric dept_id" in mart


def test_unknown_datatype_is_blocked_and_override_resolves_it(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], fixture_text: str
) -> None:
    text = fixture_text.replace(MD5_EXPR, LENGTH_EXPR)
    text = text.replace(DEPT_NAME_TARGET, DEPT_NAME_TARGET.replace('"varchar"', '"xmltype"'))
    rc, gen006, mart = _convert(tmp_path / "a", text, capsys)
    assert rc == 1
    assert any("xmltype" in d for d in gen006), gen006
    assert "unmapped datatype dept_name" in mart

    overrides = {"datatype_overrides": {"xmltype": "text"}}
    rc, gen006, mart = _convert(tmp_path / "b", text, capsys, overrides=overrides)
    assert rc == 0, gen006
    assert "as text" in mart


def test_every_dialect_maps_every_datatype() -> None:
    keys = set().union(*_INFA_TYPE_MAP.values())
    for dialect, table in _INFA_TYPE_MAP.items():
        assert keys <= set(table), (dialect, sorted(keys - set(table)))


@pytest.mark.parametrize("dialect", ["teradata", "spark", "trino", "tsql", "duckdb"])
def test_unsized_decimal_fails_closed_without_precision(dialect: str) -> None:
    with pytest.raises(UnknownDatatypeError, match="datatype_overrides"):
        map_informatica_datatype("number(p,s)", dialect)
    assert map_informatica_datatype("number(p,s)", dialect, precision=12, scale=2) == (
        "decimal(12, 2)"
    )


def test_unknown_datatype_and_dialect_raise() -> None:
    with pytest.raises(UnknownDatatypeError):
        map_informatica_datatype("xmltype", "postgres")
    with pytest.raises(UnknownDatatypeError):
        map_informatica_datatype("string", "db2")
    mapped = map_informatica_datatype("xmltype", "postgres", datatype_overrides={"XMLTYPE": "text"})
    assert mapped == "text"


@pytest.mark.parametrize(
    "expr", ["$PMWorkflowRunId", "$PMWorkflowRunId + 0", "TO_INTEGER($PMWorkflowRunId)"]
)
def test_run_id_into_integer_port_is_blocked(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], fixture_text: str, expr: str
) -> None:
    rc, gen006, mart = _convert(
        tmp_path, fixture_text.replace(MD5_EXPR, f'EXPRESSION ="{expr}"'), capsys
    )
    assert rc == 1
    assert any("dept_hash" in d and "invocation_id" in d for d in gen006), gen006
    assert "TODO(inf2dbt): INF-GEN-006 run id as number in port dept_hash" in mart
    assert "invocation_id" not in mart and "pmworkflowrunid" not in mart.lower()


def test_run_id_string_port_into_numeric_target_names_the_run_id(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], fixture_text: str
) -> None:
    string_port = MD5_PORT.replace('DATATYPE ="integer"', 'DATATYPE ="string"').replace(
        MD5_EXPR, 'EXPRESSION ="$PMWorkflowRunId"'
    )
    rc, gen006, mart = _convert(tmp_path, fixture_text.replace(MD5_PORT, string_port), capsys)
    assert rc == 1
    assert any("dept_id" in d and "invocation_id" in d for d in gen006), gen006
    assert "TODO(inf2dbt): INF-GEN-006 string into numeric dept_id" in mart


def test_run_id_as_text_is_invocation_id() -> None:
    res = translate_expression("'run ' || $PMWorkflowRunId", target_dialect="postgres")
    assert "'{{ invocation_id }}'" in res.sql
    assert "pmworkflowrunid" not in res.sql.lower()
    assert not any(d.severity == "ERROR" for d in res.diagnostics)


def test_run_id_in_sql_override_is_blocked() -> None:
    res = transpile_sql_override(
        "SELECT a FROM t WHERE run_id = $PMWorkflowRunId",
        source_dialect="oracle",
        target_dialect="postgres",
    )
    assert any(d.code == "INF-GEN-006" and "PMWorkflowRunId" in d.message for d in res.diagnostics)
    assert "TODO(inf2dbt): INF-GEN-006" in res.sql


def test_string_parameter_into_integer_port_is_blocked(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], fixture_text: str
) -> None:
    rc, gen006, mart = _convert(
        tmp_path, fixture_text.replace(MD5_EXPR, 'EXPRESSION ="$$VAR100"'), capsys
    )
    assert rc == 1
    assert any("dept_hash" in d and "numeric" in d for d in gen006), gen006
    assert "TODO(inf2dbt): INF-GEN-006 string into numeric port dept_hash" in mart


AGG_COUNT_EXPR = 'EXPRESSION ="count(dpt_nm)"'


@pytest.mark.parametrize(
    "expr", ["max($PMWorkflowRunId)", "sum($PMWorkflowRunId)", "$PMWorkflowRunId"]
)
def test_run_id_into_integer_aggregator_port_is_blocked(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], fixture_text: str, expr: str
) -> None:
    assert fixture_text.count(AGG_COUNT_EXPR) == 1, "fixture changed"
    text = fixture_text.replace(MD5_EXPR, LENGTH_EXPR).replace(
        AGG_COUNT_EXPR, f'EXPRESSION ="{expr}"'
    )
    rc, gen006, mart = _convert(tmp_path, text, capsys)
    assert rc == 1
    assert any("out_count" in d and "invocation_id" in d for d in gen006), gen006
    assert "TODO(inf2dbt): INF-GEN-006 run id as number in port out_count" in mart
    assert "invocation_id" not in mart


def test_run_id_summed_in_string_aggregator_port_is_blocked(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], fixture_text: str
) -> None:
    line = next(x for x in fixture_text.splitlines() if AGG_COUNT_EXPR in x)
    string_line = line.replace('DATATYPE ="integer"', 'DATATYPE ="string"').replace(
        AGG_COUNT_EXPR, 'EXPRESSION ="TO_CHAR(sum($PMWorkflowRunId))"'
    )
    text = fixture_text.replace(MD5_EXPR, LENGTH_EXPR).replace(line, string_line)
    rc, gen006, mart = _convert(tmp_path, text, capsys)
    assert rc == 1
    assert any("out_count" in d and "invocation_id" in d for d in gen006), gen006
    assert "invocation_id" not in mart


def test_run_id_in_string_aggregator_port_is_kept(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], fixture_text: str
) -> None:
    line = next(x for x in fixture_text.splitlines() if AGG_COUNT_EXPR in x)
    string_line = line.replace('DATATYPE ="integer"', 'DATATYPE ="string"').replace(
        AGG_COUNT_EXPR, 'EXPRESSION ="max($PMWorkflowRunId)"'
    )
    text = fixture_text.replace(MD5_EXPR, LENGTH_EXPR).replace(line, string_line)
    _, gen006, mart = _convert(tmp_path, text, capsys)
    assert not any("out_count" in d and "invocation_id" in d for d in gen006), gen006
    assert "'{{ invocation_id }}'" in mart


FILTER_COND = "first_name != $$VAR100"


def test_run_id_compared_in_filter_condition_is_blocked(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], fixture_text: str
) -> None:
    assert fixture_text.count(FILTER_COND) == 1, "fixture changed"
    text = fixture_text.replace(MD5_EXPR, LENGTH_EXPR).replace(
        FILTER_COND, "first_name != $$VAR100 and LENGTH(first_name) != $PMWorkflowRunId"
    )
    rc, gen006, mart = _convert(tmp_path, text, capsys)
    assert rc == 1
    assert any("invocation_id" in d and "condition" in d for d in gen006), gen006
    assert "TODO(inf2dbt): INF-GEN-006 run id as number in condition" in mart
    assert "invocation_id" not in mart
