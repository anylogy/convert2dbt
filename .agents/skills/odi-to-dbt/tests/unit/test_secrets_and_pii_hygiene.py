from __future__ import annotations

import json
import subprocess
import sys
from importlib.machinery import ModuleSpec
from pathlib import Path
from types import ModuleType, SimpleNamespace

import duckdb
import pytest
import yaml

import odi2dbt.reconcile.runner as recon_runner
from odi2dbt.analyze.token_budget import detect_unredacted_sensitive_literals
from odi2dbt.cli import main
from odi2dbt.convert.egress_guard import (
    EgressBlockedError,
    redact_url,
    sanitize_diagnostic_text,
    validate_egress_url,
)
from odi2dbt.convert.llm_engine import HybridLlmEngine, _make_request_guard
from odi2dbt.models.config import ProjectConfig
from odi2dbt.models.ir import (
    AttributeIR,
    ComponentIR,
    ConnectionIR,
    CorpusManifest,
    KnowledgeModuleIR,
    MappingIR,
)
from odi2dbt.propose.hierarchy_planner import build_hierarchy_proposal
from odi2dbt.reconcile.runner import (
    ReconcileSuiteConfig,
    ReconcileTableConfig,
    run_duckdb_reconciliation,
    run_reconciliation_suite,
)
from odi2dbt.state.ledger import StateLedger

SECRET = "SuperSecretPass99!"
SSN = "123-45-6789"
EMAIL = "alice.secret@corp.example"
SENSITIVE_VALUES = (SECRET, SSN, EMAIL)


def _assert_no_leaks(text: str | bytes, *, context: str) -> None:
    if isinstance(text, bytes):
        for needle in SENSITIVE_VALUES:
            assert needle.encode("utf-8") not in text, f"{needle!r} leaked into {context}"
    else:
        for needle in SENSITIVE_VALUES:
            assert needle not in text, f"{needle!r} leaked into {context}"


def _mapping_with_secrets() -> MappingIR:
    return MappingIR(
        source_file="secret_odi.xml",
        source_sha256="b" * 64,
        folder_name="SEC",
        mapping_name="MAP_SECRET_CUSTOMER",
        resolved_vars={
            "#SEC.V_DB_PASSWORD": SECRET,
            "#SEC.V_CONTACT_EMAIL": EMAIL,
            "#SEC.V_SAMPLE_SSN": SSN,
        },
        components=[
            ComponentIR(
                comp_id="1",
                name="SRC_CUST",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="RAW",
                table_name="CUSTOMERS",
                properties={
                    "DB_PASSWORD": SECRET,
                    "CONN_URL": f"postgresql://svc:{SECRET}@db.corp.internal:5432/prod",
                },
                attributes=[
                    AttributeIR(attr_id="s1", name="CUST_ID", datatype="NUMBER"),
                    AttributeIR(attr_id="s2", name="EMAIL", datatype="VARCHAR2"),
                    AttributeIR(attr_id="s3", name="SSN", datatype="VARCHAR2"),
                ],
            ),
            ComponentIR(
                comp_id="2",
                name="TGT_CUST",
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW",
                table_name="DIM_CUSTOMERS",
                knowledge_modules=[
                    KnowledgeModuleIR(
                        km_type="IKM",
                        name="IKM Oracle Merge",
                        options={
                            "PASSWORD": SECRET,
                            "FILTER_EXPR": f"email = '{EMAIL}' AND ssn = '{SSN}'",
                        },
                    )
                ],
                attributes=[
                    AttributeIR(attr_id="t1", name="CUST_ID", datatype="NUMBER", is_pk=True),
                    AttributeIR(
                        attr_id="t2",
                        name="EMAIL",
                        datatype="VARCHAR2",
                        expression=f"COALESCE(SRC_CUST.EMAIL, '{EMAIL}')",
                    ),
                    AttributeIR(
                        attr_id="t3",
                        name="SSN",
                        datatype="VARCHAR2",
                        expression=f"COALESCE(SRC_CUST.SSN, '{SSN}')",
                    ),
                    AttributeIR(
                        attr_id="t4",
                        name="AUTH_HINT",
                        datatype="VARCHAR2",
                        expression=f"CONCAT('password=', '{SECRET}')",
                    ),
                ],
            ),
        ],
        connections=[
            ConnectionIR(from_comp="SRC_CUST", from_cp="O", to_comp="TGT_CUST", to_cp="I")
        ],
    )


def _write_odi_ir(ir_dir: Path, mapping: MappingIR) -> None:
    (ir_dir / "mappings").mkdir(parents=True, exist_ok=True)
    (ir_dir / "packages").mkdir(parents=True, exist_ok=True)
    fname = "SEC__MAP_SECRET_CUSTOMER__12345678.json"
    (ir_dir / "mappings" / fname).write_text(mapping.model_dump_json(indent=2), encoding="utf-8")
    manifest = CorpusManifest(run_id="run_test", files_parsed=1, mappings=[fname])
    (ir_dir / "manifest.json").write_text(manifest.model_dump_json(indent=2), encoding="utf-8")


@pytest.mark.parametrize(
    "bad_url",
    [
        f"https://svc:{SECRET}@llm-gateway.example.internal/v1",
        f"https://:{SECRET}@llm-gateway.example.internal/v1",
        f"https://{SECRET}@llm-gateway.example.internal/v1",
        f"http://llm-gateway.example.internal/v1?api_key={SECRET}",
        f"https://evil.example.net/v1?token={SECRET}#secret={SECRET}",
        f"https://svc:{SECRET}@evil.example.net/v1;api_key={SECRET}",
        f"ftp://svc:{SECRET}@llm-gateway.example.internal/v1",
        f"not-a-url:{SECRET}@host/v1",
        f"https://svc:{SECRET}@[invalid/v1",
    ],
)
def test_endpoint_url_redaction_never_leaks_credentials(
    bad_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("LLM_ALLOWED_HOSTS", raising=False)
    assert SECRET not in redact_url(bad_url)
    with pytest.raises(EgressBlockedError) as exc_info:
        validate_egress_url(bad_url, allowed_hosts=["llm-gateway.example.internal"])
    assert exc_info.value.diagnostic.code == "ODI-SEC-001"
    _assert_no_leaks(str(exc_info.value), context="EgressBlockedError")
    _assert_no_leaks(exc_info.value.diagnostic.message, context="ODI-SEC-001 diagnostic")


def test_request_guard_redacts_redirect_and_base_urls() -> None:
    guard = _make_request_guard(
        f"https://llm-gateway.example.internal/v1?api_key={SECRET}",
        allowed_hosts=["llm-gateway.example.internal", "other.example.internal"],
        allow_external_egress=False,
        source_artifact="SEC/MAP_SECRET_CUSTOMER",
    )
    with pytest.raises(EgressBlockedError) as exc_info:
        guard(SimpleNamespace(url=f"https://other.example.internal/v1?token={SECRET}"))
    assert exc_info.value.diagnostic.code == "ODI-SEC-001"
    _assert_no_leaks(str(exc_info.value), context="request_guard exception")
    _assert_no_leaks(exc_info.value.diagnostic.message, context="request_guard diagnostic")


def test_odi_sec_002_reports_kinds_and_counts_only_never_values(tmp_path: Path) -> None:
    payload = (
        f"SELECT * FROM t WHERE ssn = '{SSN}' "
        f"AND email = '{EMAIL}' AND password = '{SECRET}'"
    )
    diags = detect_unredacted_sensitive_literals(payload, source_artifact="SEC/MAP_SECRET")
    assert len(diags) == 1
    diag = diags[0]
    assert diag.code == "ODI-SEC-002"
    assert "ssn=1" in diag.message
    assert "email=1" in diag.message
    assert "credential=1" in diag.message
    _assert_no_leaks(diag.message, context="ODI-SEC-002 message")

    db_path = tmp_path / "state.db"
    with StateLedger(db_path) as ledger:
        run_id = ledger.start_run("convert")
        ledger.record_diagnostics(run_id, diags)
    _assert_no_leaks(db_path.read_bytes(), context="state.db after ODI-SEC-002")


def test_hybrid_engine_no_redaction_blocks_without_leaking_values() -> None:
    mapping = _mapping_with_secrets()
    prop = build_hierarchy_proposal(mapping, target_dialect="duckdb")
    calls: list[object] = []

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(
            completions=SimpleNamespace(create=lambda **kw: calls.append(kw))
        )
    )
    engine = HybridLlmEngine(
        base_url="https://llm-gateway.example.internal/v1",
        allowed_hosts=["llm-gateway.example.internal"],
        redact_literals=False,
        client=fake_client,
    )
    res = engine.convert(mapping, prop, ProjectConfig(target_dialect="duckdb"))
    assert calls == []
    assert any(d.code == "ODI-SEC-002" for d in res.diagnostics)
    for d in res.diagnostics:
        _assert_no_leaks(d.message, context="hybrid engine diagnostic")


def test_reladiff_driver_error_never_leaks_dsn_password_or_pii_to_outputs_or_ledger(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    src_uri = f"postgresql://svc:{SECRET}@legacy.corp.internal:5432/prod?sslmode=require"
    tgt_uri = f"postgresql://svc:{SECRET}@target.corp.internal:5432/dw?token={SECRET}"

    def _forbid_subprocess(*args: object, **kwargs: object) -> object:
        raise AssertionError("odi2dbt reladiff must not spawn a subprocess with URI argv")

    monkeypatch.setattr(subprocess, "run", _forbid_subprocess)
    monkeypatch.setattr(subprocess, "Popen", _forbid_subprocess)

    fake_reladiff = ModuleType("reladiff")
    fake_reladiff.__spec__ = ModuleSpec("reladiff", None)

    def _connect_boom(uri: str, table: str, keys: list[str]) -> object:
        raise RuntimeError(
            f"connection failed to {uri} (password={SECRET}, "
            f"jdbc:oracle:thin:svc/{SECRET}@ora.corp.internal:1521:orcl) "
            f"for {EMAIL} ssn={SSN}"
        )

    fake_reladiff.connect_to_table = _connect_boom
    monkeypatch.setitem(sys.modules, "reladiff", fake_reladiff)

    cfg_path = tmp_path / "recon_reladiff.yml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "engine": "reladiff",
                "tier": "data",
                "source_uri": src_uri,
                "target_uri": tgt_uri,
                "tables": [
                    {
                        "model_name": "dim_customers",
                        "source_table": "legacy.customers",
                        "target_table": "dbt.customers",
                        "join_columns": ["id"],
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    state_db = tmp_path / "state.db"
    rc = main(
        [
            "reconcile",
            "--config",
            str(cfg_path),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    out = capsys.readouterr()
    assert rc == 1
    _assert_no_leaks(out.out, context="odi2dbt reladiff error stdout")
    _assert_no_leaks(out.err, context="odi2dbt reladiff error stderr")
    _assert_no_leaks(state_db.read_bytes(), context="odi2dbt reladiff error state.db")
    parsed = json.loads(out.out)
    assert any(d["code"] == "ODI-REC-006" for d in parsed["diagnostics"])


def test_reladiff_runner_scrubs_raw_exception_directly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    src_uri = f"postgresql://svc:{SECRET}@legacy.corp.internal:5432/prod"
    tgt_uri = f"postgresql://svc:{SECRET}@target.corp.internal:5432/dw"
    monkeypatch.setattr(recon_runner, "is_reladiff_available", lambda: True)

    def _raw_boom(**_kwargs: object) -> dict[str, object]:
        raise RuntimeError(f"driver failed on {src_uri} for {EMAIL} ssn={SSN}")

    monkeypatch.setattr(recon_runner, "run_reladiff_table", _raw_boom)
    suite = ReconcileSuiteConfig(
        engine="reladiff",
        tier="data",
        source_uri=src_uri,
        target_uri=tgt_uri,
        tables=[
            ReconcileTableConfig(
                model_name="dim_customers",
                source_table="legacy.customers",
                target_table="dbt.customers",
                join_columns=["id"],
            )
        ],
    )
    res = run_reconciliation_suite(suite)
    assert res.passed is False
    assert any(d.code == "ODI-REC-006" for d in res.diagnostics)
    for d in res.diagnostics:
        _assert_no_leaks(d.message, context="runner reladiff exception diagnostic")
    for tr in res.tier_results:
        _assert_no_leaks(json.dumps(tr.details), context="runner reladiff tier details")


def test_duckdb_reconcile_error_scrubs_credentials_and_pii(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    con = duckdb.connect(":memory:")

    class _ExplodingCon:
        def execute(self, sql: str) -> object:
            if "TimeZone" in sql:
                return con.execute(sql)
            raise duckdb.InvalidInputException(
                f"ATTACH postgresql://svc:{SECRET}@db.corp.internal:5432/dw "
                f"failed on email={EMAIL} ssn={SSN}"
            )

    suite = ReconcileSuiteConfig(
        engine="duckdb",
        tier="all",
        tables=[
            ReconcileTableConfig(
                model_name="dim_customers",
                source_table="legacy.customers",
                target_table="dbt.customers",
                join_columns=["id"],
            )
        ],
    )
    res = run_duckdb_reconciliation(suite, con=_ExplodingCon())
    con.close()
    assert res.passed is False
    assert any(d.code == "ODI-REC-006" for d in res.diagnostics)
    for d in res.diagnostics:
        _assert_no_leaks(d.message, context="duckdb error diagnostic")
    for tr in res.tier_results:
        _assert_no_leaks(json.dumps(tr.details), context="duckdb error tier details")


def test_sanitize_diagnostic_text_scrubs_urls_dsns_kv_and_pii() -> None:
    raw = (
        f"conn=postgresql://svc:{SECRET}@db.corp.internal:5432/prod?token={SECRET} "
        f"jdbc:oracle:thin:svc/{SECRET}@ora.corp.internal:1521:orcl "
        f"password='{SECRET}' email={EMAIL} ssn={SSN}"
    )
    cleaned = sanitize_diagnostic_text(raw)
    _assert_no_leaks(cleaned, context="sanitize_diagnostic_text")
    assert "db.corp.internal" in cleaned


def test_cli_reconcile_masks_pii_samples_by_default_and_honors_show_sample_values(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    db_file = tmp_path / "recon.duckdb"
    con = duckdb.connect(str(db_file))
    con.execute("CREATE SCHEMA legacy; CREATE SCHEMA dbt_target;")
    con.execute("CREATE TABLE legacy.customers (ssn VARCHAR, email VARCHAR, note VARCHAR)")
    con.execute("CREATE TABLE dbt_target.customers (ssn VARCHAR, email VARCHAR, note VARCHAR)")
    con.execute("INSERT INTO legacy.customers VALUES (?, ?, ?)", [SSN, EMAIL, SECRET])
    con.execute(
        "INSERT INTO dbt_target.customers VALUES (?, ?, ?)",
        [SSN, "changed@corp.example", "other"],
    )
    con.close()

    cfg_path = tmp_path / "reconcile.yml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "engine": "duckdb",
                "tier": "all",
                "duckdb_path": str(db_file),
                "tables": [
                    {
                        "model_name": "dim_customers",
                        "source_table": "legacy.customers",
                        "target_table": "dbt_target.customers",
                        "join_columns": ["ssn"],
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    state_masked = tmp_path / "state_masked.db"
    rc_masked = main(
        [
            "reconcile",
            "--config",
            str(cfg_path),
            "--state-db",
            str(state_masked),
            "--format",
            "json",
        ]
    )
    out_masked = capsys.readouterr()
    assert rc_masked == 1
    _assert_no_leaks(out_masked.out, context="odi2dbt reconcile stdout (default masked)")
    _assert_no_leaks(out_masked.err, context="odi2dbt reconcile stderr (default masked)")
    _assert_no_leaks(state_masked.read_bytes(), context="odi2dbt state.db (default masked)")
    parsed = json.loads(out_masked.out)
    assert parsed["samples_masked"] is True

    state_raw = tmp_path / "state_raw.db"
    rc_raw = main(
        [
            "reconcile",
            "--config",
            str(cfg_path),
            "--show-sample-values",
            "--state-db",
            str(state_raw),
            "--format",
            "json",
        ]
    )
    out_raw = capsys.readouterr()
    assert rc_raw == 1
    parsed_raw = json.loads(out_raw.out)
    assert parsed_raw["samples_masked"] is False
    assert SSN in out_raw.out
    assert SSN.encode("utf-8") in state_raw.read_bytes()


def test_cli_reconcile_reladiff_masks_row_list_samples_by_default(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    src_uri = f"postgresql://svc:{SECRET}@legacy.corp.internal:5432/prod"
    tgt_uri = f"postgresql://svc:{SECRET}@target.corp.internal:5432/dw"

    fake_reladiff = ModuleType("reladiff")
    fake_reladiff.__spec__ = ModuleSpec("reladiff", None)
    fake_reladiff.connect_to_table = lambda uri, tbl, keys: (tbl, keys)
    fake_reladiff.diff_tables = lambda t1, t2: [
        ("-", (1, SSN, EMAIL, SECRET)),
        ("+", (1, "999-99-9999", "other@corp.example", "other")),
    ]
    monkeypatch.setitem(sys.modules, "reladiff", fake_reladiff)

    cfg_path = tmp_path / "recon_reladiff_diff.yml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "engine": "reladiff",
                "tier": "data",
                "source_uri": src_uri,
                "target_uri": tgt_uri,
                "tables": [
                    {
                        "model_name": "dim_customers",
                        "source_table": "legacy.customers",
                        "target_table": "dbt.customers",
                        "join_columns": ["id"],
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    state_db = tmp_path / "reladiff_diff.db"
    rc = main(
        [
            "reconcile",
            "--config",
            str(cfg_path),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    out = capsys.readouterr()
    assert rc == 1
    _assert_no_leaks(out.out, context="odi2dbt reladiff diff stdout")
    _assert_no_leaks(out.err, context="odi2dbt reladiff diff stderr")
    _assert_no_leaks(state_db.read_bytes(), context="odi2dbt reladiff diff state.db")
    parsed = json.loads(out.out)
    data_row = next(r for r in parsed["results"] if r["tier"] == "data")
    assert data_row["samples"][0]["sign"] == "-"
    assert all(str(v).startswith("h:") for v in data_row["samples"][0]["row"])


@pytest.mark.parametrize("extra_flags", [[], ["--redact-literals"]])
def test_cli_inspect_redacts_secrets_and_pii_by_default(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    extra_flags: list[str],
) -> None:
    ir_dir = tmp_path / "ir"
    mapping = _mapping_with_secrets()
    _write_odi_ir(ir_dir, mapping)

    rc = main(
        [
            "inspect",
            "--ir-dir",
            str(ir_dir),
            "--mapping",
            mapping.mapping_name,
            *extra_flags,
            "--format",
            "json",
        ]
    )
    captured = capsys.readouterr()
    assert rc == 0
    _assert_no_leaks(captured.out, context="odi2dbt inspect stdout")
    _assert_no_leaks(captured.err, context="odi2dbt inspect stderr")
    parsed = json.loads(captured.out)
    assert parsed["redacted_literals"] >= 3

    rc_raw = main(
        [
            "inspect",
            "--ir-dir",
            str(ir_dir),
            "--mapping",
            mapping.mapping_name,
            "--no-redact-literals",
            "--format",
            "json",
        ]
    )
    raw_out = capsys.readouterr().out
    assert rc_raw == 0
    assert SECRET in raw_out
    assert SSN in raw_out
    assert EMAIL in raw_out
