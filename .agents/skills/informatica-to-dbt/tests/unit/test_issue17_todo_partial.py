from __future__ import annotations

import io
import json
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Any

import pytest
import sqlglot
from corpus_conversion import CorpusConversion
from signing_helpers import approve_proposal_file

import inf2dbt.convert.deterministic as det_mod
from inf2dbt.cli import main
from inf2dbt.convert.deterministic import DeterministicConversionEngine
from inf2dbt.convert.expr_translator import (
    TODO_MARKER,
    TranslationResult,
    has_todo_marker,
    translate_expression,
)
from inf2dbt.models.config import ProjectConfig
from inf2dbt.models.diagnostics import (
    DIAGNOSTIC_CATALOG,
    ConversionDiagnostic,
    ErrorSeverity,
)
from inf2dbt.models.ir import ConnectorIR, MappingIR, NodeIR, PortIR
from inf2dbt.propose.hierarchy_planner import plan_workflow_hierarchy


def _run_cli_json(argv: list[str]) -> tuple[int, dict[str, Any]]:
    stdout_buf = io.StringIO()
    stderr_buf = io.StringIO()
    with redirect_stdout(stdout_buf), redirect_stderr(stderr_buf):
        rc = main(argv)
    raw = stdout_buf.getvalue().strip()
    return rc, (json.loads(raw) if raw else {})


def _run_full_convert(xml_path: Path, work_dir: Path, *, dialect: str = "duckdb") -> tuple[
    int, dict[str, Any], Path
]:
    ir_dir = work_dir / "ir"
    prop_dir = work_dir / "proposals"
    dbt_dir = work_dir / "dbt"
    db_path = work_dir / "state.db"

    rc_ing, _ = _run_cli_json(
        [
            "ingest",
            "--input",
            str(xml_path),
            "--out-ir",
            str(ir_dir),
            "--state-db",
            str(db_path),
            "--format",
            "json",
        ]
    )
    assert rc_ing == 0

    rc_prop, _ = _run_cli_json(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--out-proposal",
            str(prop_dir),
            "--state-db",
            str(db_path),
            "--format",
            "json",
        ]
    )
    assert rc_prop == 0

    for prop_file in sorted(prop_dir.glob("*.yml")):
        approve_proposal_file(prop_file)

    rc_conv, payload = _run_cli_json(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            dialect,
            "--dbt-dir",
            str(dbt_dir),
            "--mode",
            "deterministic",
            "--schema-freeze",
            "true",
            "--packages-mode",
            "local",
            "--state-db",
            str(db_path),
            "--format",
            "json",
        ]
    )
    return rc_conv, payload, dbt_dir


def _port(name: str, ptype: str = "INPUT/OUTPUT", dt: str = "string", **kw: Any) -> PortIR:
    return PortIR(name=name, datatype=dt, port_type=ptype, precision=kw.pop("precision", 20), **kw)


def _conn(a: str, af: str, b: str, bf: str) -> ConnectorIR:
    return ConnectorIR(from_instance=a, from_field=af, to_instance=b, to_field=bf)


def _simple_expr_mapping(
    *,
    expr_ports: list[PortIR],
    filter_cond: str | None = None,
    mapping_name: str = "m_expr_todo",
) -> MappingIR:
    src = NodeIR(
        instance_name="SRC",
        transformation_name="SRC",
        node_type="Source Definition",
        ports=[_port("ID", "OUTPUT", "integer"), _port("CODE", "OUTPUT", "string")],
    )
    sq = NodeIR(
        instance_name="SQ_SRC",
        transformation_name="SQ_SRC",
        node_type="Source Qualifier",
        associated_sources=["SRC"],
        ports=[_port("ID", "INPUT/OUTPUT", "integer"), _port("CODE", "INPUT/OUTPUT", "string")],
    )
    exp_node = NodeIR(
        instance_name="EXP_MAIN",
        transformation_name="EXP_MAIN",
        node_type="Expression",
        ports=[
            _port("ID", "INPUT/OUTPUT", "integer"),
            _port("CODE", "INPUT", "string"),
            *expr_ports,
        ],
    )
    tgt = NodeIR(
        instance_name="TGT",
        transformation_name="TGT",
        node_type="Target Definition",
        ports=[
            _port("ID", "INPUT", "integer", key_type="PRIMARY KEY"),
            _port("OUT_VAL", "INPUT", "string"),
        ],
    )
    nodes = [src, sq, exp_node]
    conns = [
        _conn("SRC", "ID", "SQ_SRC", "ID"),
        _conn("SRC", "CODE", "SQ_SRC", "CODE"),
        _conn("SQ_SRC", "ID", "EXP_MAIN", "ID"),
        _conn("SQ_SRC", "CODE", "EXP_MAIN", "CODE"),
    ]
    if filter_cond is not None:
        flt = NodeIR(
            instance_name="FIL_MAIN",
            transformation_name="FIL_MAIN",
            node_type="Filter",
            attributes={"Filter Condition": filter_cond},
            ports=[
                _port("ID", "INPUT/OUTPUT", "integer"),
                _port("OUT_VAL", "INPUT/OUTPUT", "string"),
            ],
        )
        nodes.append(flt)
        conns.extend(
            [
                _conn("EXP_MAIN", "ID", "FIL_MAIN", "ID"),
                _conn("EXP_MAIN", "OUT_VAL", "FIL_MAIN", "OUT_VAL"),
                _conn("FIL_MAIN", "ID", "TGT", "ID"),
                _conn("FIL_MAIN", "OUT_VAL", "TGT", "OUT_VAL"),
            ]
        )
    else:
        conns.extend(
            [
                _conn("EXP_MAIN", "ID", "TGT", "ID"),
                _conn("EXP_MAIN", "OUT_VAL", "TGT", "OUT_VAL"),
            ]
        )
    nodes.append(tgt)
    return MappingIR(
        source_file="issue17.xml",
        source_sha256="1" * 64,
        folder_name="F",
        mapping_name=mapping_name,
        nodes=nodes,
        connectors=conns,
    )


def _convert_mapping(mapping: MappingIR, *, dialect: str = "duckdb"):
    prop = plan_workflow_hierarchy(None, [mapping], {}, workflow_name_fallback="wf_issue17")
    prop = prop.model_copy(update={"approval_status": "APPROVED"})
    cfg = ProjectConfig(target_dialect=dialect)
    return DeterministicConversionEngine().convert(mapping, prop, dialect, cfg)


def test_inf_gen_001_is_error_and_unconnected_lkp_sanitizes_comment() -> None:
    assert DIAGNOSTIC_CATALOG["INF-GEN-001"][1] == ErrorSeverity.ERROR

    res = translate_expression(":LKP.LKP_EMP('*/\nfoo')", target_dialect="duckdb")
    assert any(
        d.code == "INF-GEN-001" and d.severity == ErrorSeverity.ERROR for d in res.diagnostics
    )
    assert has_todo_marker(res.sql)
    assert "* /" in res.sql
    sqlglot.parse_one(res.sql, read="duckdb")


@pytest.mark.parametrize("dialect", ["duckdb", "oracle"])
def test_e2e_convert_unconnected_lookup_is_partial_and_exits_one(
    employees_xml_path: Path,
    employees_numeric_key_xml_path: Path,
    tmp_path: Path,
    dialect: str,
) -> None:
    rc_clean, clean_payload, clean_dbt = _run_full_convert(
        employees_numeric_key_xml_path, tmp_path / f"clean_{dialect}", dialect=dialect
    )
    assert rc_clean == 0, clean_payload
    assert clean_payload["status"] == "PASS"
    assert clean_payload["conversions"][0]["status"] == "CONVERTED"
    assert not any(
        has_todo_marker(p.read_text(encoding="utf-8")) for p in clean_dbt.rglob("*.sql")
    )

    raw_xml = employees_xml_path.read_text(encoding="windows-1252")
    patched_xml = raw_xml.replace(
        'EXPRESSION ="MD5(department_nm)"',
        'EXPRESSION =":LKP.LKP_DEPT(department_nm)"',
    )
    assert patched_xml != raw_xml
    lkp_xml = tmp_path / f"wf_unconn_lkp_{dialect}.XML"
    lkp_xml.write_text(patched_xml, encoding="windows-1252")

    rc_lkp, payload, dbt_dir = _run_full_convert(
        lkp_xml, tmp_path / f"lkp_{dialect}", dialect=dialect
    )
    assert rc_lkp == 1
    assert payload["status"] == "FAIL"
    assert payload["errors"] >= 1
    assert payload["incomplete_mappings"] == 1
    assert payload["conversions"][0]["status"] == "PARTIAL"
    assert any(
        d["code"] == "INF-GEN-001"
        and d["severity"] == "ERROR"
        and "Unconnected lookup" in d["message"]
        for d in payload.get("diagnostics", [])
    )
    todo_sql_files = [
        p for p in dbt_dir.rglob("*.sql") if has_todo_marker(p.read_text(encoding="utf-8"))
    ]
    assert todo_sql_files, "expected emitted mart SQL to contain TODO(inf2dbt) placeholder"


def test_unconnected_lookup_in_output_local_var_and_filter_all_mark_partial() -> None:
    cases = [
        _simple_expr_mapping(
            expr_ports=[
                _port("OUT_VAL", "OUTPUT", "string", expression=":LKP.LKP_RATE(CODE)"),
            ],
            mapping_name="m_lkp_output",
        ),
        _simple_expr_mapping(
            expr_ports=[
                _port("v_rate", "LOCAL VARIABLE", "string", expression=":LKP.LKP_RATE(CODE)"),
                _port("OUT_VAL", "OUTPUT", "string", expression="v_rate"),
            ],
            mapping_name="m_lkp_local_var",
        ),
        _simple_expr_mapping(
            expr_ports=[
                _port("OUT_VAL", "OUTPUT", "string", expression="CODE"),
            ],
            filter_cond=":LKP.LKP_ACTIVE(CODE) = 'Y'",
            mapping_name="m_lkp_filter",
        ),
    ]
    for mapping in cases:
        res = _convert_mapping(mapping)
        assert res.status == "PARTIAL", mapping.mapping_name
        assert any(has_todo_marker(ef.content) for ef in res.files), mapping.mapping_name
        assert any(
            d.code == "INF-GEN-001" and d.severity == ErrorSeverity.ERROR for d in res.diagnostics
        ), mapping.mapping_name


@pytest.mark.parametrize(
    ("placeholder_sql", "warning_only"),
    [
        (f"NULL /* {TODO_MARKER}: synthetic warning-only placeholder */", True),
        ("NULL /* todo(inf2dbt): lowercase placeholder without diagnostics */", False),
    ],
)
def test_structural_guard_rejects_converted_when_any_file_has_todo(
    monkeypatch: pytest.MonkeyPatch,
    placeholder_sql: str,
    warning_only: bool,
) -> None:
    clean_mapping = _simple_expr_mapping(
        expr_ports=[_port("OUT_VAL", "OUTPUT", "string", expression="UPPER(CODE)")],
        mapping_name="m_structural_guard",
    )
    baseline = _convert_mapping(clean_mapping)
    assert baseline.status == "CONVERTED"
    assert not any(has_todo_marker(ef.content) for ef in baseline.files)

    real_translate = det_mod.translate_expression

    def _fake_translate(expression: str, **kwargs: Any) -> TranslationResult:
        if "UPPER" in expression:
            diags: list[ConversionDiagnostic] = []
            if warning_only:
                diags.append(
                    ConversionDiagnostic.from_code(
                        "INF-GEN-002",
                        source_artifact=str(kwargs.get("source_artifact", "")),
                        node_name=kwargs.get("node_name"),
                        severity=ErrorSeverity.WARNING,
                        message="Synthetic warning accompanying a TODO placeholder.",
                    )
                )
            return TranslationResult(sql=placeholder_sql, diagnostics=diags)
        return real_translate(expression, **kwargs)

    monkeypatch.setattr(det_mod, "translate_expression", _fake_translate)
    guarded = _convert_mapping(clean_mapping)
    todo_paths = {ef.relative_path for ef in guarded.files if has_todo_marker(ef.content)}
    assert todo_paths, "expected synthetic TODO placeholder in emitted file"
    assert guarded.status == "PARTIAL"
    assert any(
        d.severity == ErrorSeverity.ERROR and d.target_path in todo_paths
        for d in guarded.diagnostics
    )


def test_corpus_never_emits_todo_marker_with_converted_status(
    corpus_conversion: CorpusConversion,
) -> None:
    results = corpus_conversion.engine_results
    checked = 0
    saw_hhs_les_unconn_lkp = 0

    for name, run in corpus_conversion.fixtures.items():
        for dialect, (_, conv) in run.convert.items():
            reported = sorted(str(r["artifact_id"]) for r in conv.get("conversions", []))
            recorded = sorted(
                r.artifact_id for r in results if r.fixture == name and r.dialect == dialect
            )
            assert recorded == reported, (name, dialect)
    assert {r.dialect for r in results} == {"duckdb", "oracle"}

    for res in results:
        checked += 1
        if res.todo_files:
            assert res.status != "CONVERTED", (
                f"{res.fixture} [{res.dialect}] {res.artifact_id} returned CONVERTED "
                f"with TODO marker in {list(res.todo_files)}"
            )
            assert res.status == "PARTIAL"
            assert any(sev == ErrorSeverity.ERROR.value for _, sev, _ in res.diagnostics), (
                f"{res.fixture} [{res.dialect}] {res.artifact_id} emitted TODO "
                "marker without an ERROR diagnostic"
            )
        if any(
            code == "INF-GEN-001"
            and sev == ErrorSeverity.ERROR.value
            and "Unconnected lookup" in message
            for code, sev, message in res.diagnostics
        ):
            saw_hhs_les_unconn_lkp += 1

    assert checked > 0
    assert saw_hhs_les_unconn_lkp >= 8
