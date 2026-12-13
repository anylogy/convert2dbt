from __future__ import annotations

from pathlib import Path

import pytest
from signing_helpers import sign_approval_requests

from inf2dbt.analyze.token_budget import LiteralRedactor
from inf2dbt.cli import main
from inf2dbt.convert.egress_guard import check_prompt_for_leaks, sanitize_diagnostic_text
from inf2dbt.ingest.session_overrides import sanitize_sql_comment
from inf2dbt.models.diagnostics import ConversionDiagnostic

FIXTURES_DIR = Path(__file__).resolve().parents[5] / "tests" / "fixtures" / "informatica"

CREDENTIAL_FORMS = [
    ("ALTER USER etl IDENTIFIED BY Sup3rS3cretPw1", "Sup3rS3cretPw1", "IDENTIFIED BY <redacted>"),
    ('CONNECT TO u IDENTIFIED BY "Tiger123Secret" USING x', "Tiger123Secret", "BY <redacted>"),
    ("alter user etl identified by Lower9Secret;", "Lower9Secret", "identified by <redacted>"),
    ("ALTER USER a IDENTIFIED BY VALUES 'S:0A1B2C3D4E5F;T:9'", "0A1B2C3D4E5F", "VALUES <redacted>"),
    ("ALTER USER a IDENTIFIED BY NewPw1Secret REPLACE OldPw2Secret", "OldPw2Secret", "REPLACE"),
    ("jdbc etl/Tiger123Secret@//db.corp.test:1521/svc", "Tiger123Secret", "etl/<credentials"),
    ("jdbc:oracle:thin:etl/JdbcPw77Secret@db.corp.test:1521:orcl", "JdbcPw77Secret", "db.corp"),
    ("etl/TnsPw1Secret@(DESCRIPTION=(ADDRESS=(HOST=db)(PORT=1521)))", "TnsPw1Secret", "DESCRIP"),
    ('scott/"Quoted Pw1"@orcl', "Quoted Pw1", "scott/<credentials-removed>@orcl"),
    ("CONNECT etl/SqlPlusPw1Secret", "SqlPlusPw1Secret", "CONNECT etl/"),
    ("sqlplus -s etl/SqlPlusPw2Secret@orcl @run.sql", "SqlPlusPw2Secret", "sqlplus -s etl/"),
    (".LOGON tdprod/etl,TdPw44Secret;", "TdPw44Secret", ".LOGON tdprod/etl,<redacted>"),
    ("CONNECT TO sample USER db2inst1 USING Db2Pw1Secret", "Db2Pw1Secret", "USING <redacted>"),
    ("Driver={x};Server=db;Uid=etl;Pwd=OdbcPw1Secret;", "OdbcPw1Secret", "Pwd=<redacted>"),
    ("CREATE USER x WITH PASSWORD 'PgPw1Secret'", "PgPw1Secret", "PASSWORD <redacted>"),
    ("UserPassword = 'TptPw1Secret'", "TptPw1Secret", "UserPassword = <redacted>"),
    ("postgresql://svc:UrlPw1Secret@db.corp.internal:5432/dw", "UrlPw1Secret", "db.corp.internal"),
]


@pytest.mark.parametrize(("raw", "secret", "kept"), CREDENTIAL_FORMS)
def test_scrubber_redacts_every_credential_form(raw: str, secret: str, kept: str) -> None:
    cleaned = sanitize_diagnostic_text(raw)
    assert secret not in cleaned
    assert kept in cleaned
    assert secret not in sanitize_sql_comment(raw)
    assert secret not in ConversionDiagnostic.from_code(
        "INF-GEN-006", source_artifact="a", message=raw
    ).message
    red = LiteralRedactor()
    masked = red.redact_text(raw)
    assert secret not in masked
    assert red.restore_text(masked) == raw
    assert check_prompt_for_leaks(raw, enforce_redaction=False)
    assert check_prompt_for_leaks(masked, enforce_redaction=True) == []


def test_issue_repro_is_scrubbed() -> None:
    raw = (
        "ALTER USER etl IDENTIFIED BY Sup3rS3cretPw1; "
        "jdbc etl/Tiger123Secret@//db.corp.test:1521/svc"
    )
    assert sanitize_diagnostic_text(raw) == (
        "ALTER USER etl IDENTIFIED BY <redacted>; "
        "jdbc etl/<credentials-removed>@//db.corp.test:1521/svc"
    )


@pytest.mark.parametrize(
    "harmless",
    [
        "SELECT a/b FROM t",
        "CONNECT BY PRIOR emp_id = mgr_id",
        "JOIN t2 USING (id)",
        "ALTER USER x IDENTIFIED EXTERNALLY",
        "ALTER USER x PASSWORD EXPIRE",
    ],
)
def test_scrubber_leaves_ordinary_sql_alone(harmless: str) -> None:
    assert sanitize_diagnostic_text(harmless) == harmless


_PRE_SQL = (
    "ALTER USER etl IDENTIFIED BY Sup3rS3cretPw1; CREATE DATABASE LINK x CONNECT TO u "
    "IDENTIFIED BY &quot;Tiger123Secret&quot; USING 'svc'"
)
_POST_SQL = (
    "ALTER USER app IDENTIFIED BY VALUES 'S:0A1B2C3D4E5F;HashVal9Secret'; "
    "-- jdbc:oracle:thin:etl/JdbcPw77Secret@//db.corp.test:1521/svc"
)
_TARGET_PRE_SQL = ".LOGON tdprod/etl,TdPw44Secret; CONNECT etl/SqlPlusPw1Secret"
_TARGET_POST_SQL = "BEGIN dbms_x.run('etl/MapPostPw1Secret@db.corp.test:1521/orcl'); END;"
PLANTED = (
    "Sup3rS3cretPw1",
    "Tiger123Secret",
    "HashVal9Secret",
    "0A1B2C3D4E5F",
    "JdbcPw77Secret",
    "TdPw44Secret",
    "SqlPlusPw1Secret",
    "MapPostPw1Secret",
    "ConnPw55Secret",
    "SrcConnPw56Secret",
)


def _planted_export(tmp_path: Path) -> Path:
    xml = (FIXTURES_DIR / "wf_m_employees_load.XML").read_text(encoding="cp1252")
    session_hooks = (
        '<ATTRIBUTE NAME ="Reject filename" VALUE ="dim_party.bad"/>\n'
        f'                <ATTRIBUTE NAME ="Pre SQL" VALUE ="{_PRE_SQL}"/>\n'
        f'                <ATTRIBUTE NAME ="Post SQL" VALUE ="{_POST_SQL}"/>'
    )
    replacements = [
        ('<ATTRIBUTE NAME ="Reject filename" VALUE ="dim_party.bad"/>', session_hooks),
        (
            '<ATTRIBUTE NAME ="$Target connection value" VALUE =""/>',
            '<ATTRIBUTE NAME ="$Target connection value" '
            'VALUE ="etl/ConnPw55Secret@db.corp.test:1521/orcl"/>',
        ),
        (
            '<ATTRIBUTE NAME ="$Source connection value" VALUE =""/>',
            '<ATTRIBUTE NAME ="$Source connection value" '
            'VALUE ="jdbc:oracle:thin:src/SrcConnPw56Secret@//db.corp.test:1521/svc"/>',
        ),
        (
            '<TABLEATTRIBUTE NAME ="Pre SQL" VALUE =""/>',
            f'<TABLEATTRIBUTE NAME ="Pre SQL" VALUE ="{_TARGET_PRE_SQL}"/>',
        ),
        (
            '<TABLEATTRIBUTE NAME ="Post SQL" VALUE =""/>',
            f'<TABLEATTRIBUTE NAME ="Post SQL" VALUE ="{_TARGET_POST_SQL}"/>',
        ),
    ]
    for old, new in replacements:
        assert xml.count(old) >= 1, old
        xml = xml.replace(old, new, 1)
    src = tmp_path / "export" / "planted.xml"
    src.parent.mkdir()
    src.write_text(xml, encoding="cp1252")
    return src


def _leaks(data: bytes) -> list[str]:
    return [s for s in PLANTED if s.encode("utf-8") in data]


def test_cli_run_never_writes_planted_secrets(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    src = _planted_export(tmp_path)
    ws = tmp_path / "ws"
    st = ["--state-db", str(ws / "state.db"), "--format", "json"]
    ir, prop, dbt = str(ws / "ir"), str(ws / "prop"), str(ws / "dbt")
    outputs: list[str] = []

    def run(argv: list[str]) -> int:
        rc = main(argv)
        captured = capsys.readouterr()
        outputs.append(captured.out + captured.err)
        return rc

    assert run(["ingest", "--input", str(src), "--out-ir", ir, *st]) == 0
    assert run(["propose", "--ir-dir", ir, "--out-proposal", prop, *st]) == 0
    assert run(["approve", "--proposal", prop, *st]) == 1
    assert sign_approval_requests(Path(prop))
    assert run(["approve", "--proposal", prop, *st]) == 0
    convert = ["convert", "--proposal", prop, "--ir-dir", ir, "--dbt-dir", dbt, *st]
    assert run([*convert, "--target-dialect", "postgres"]) == 1
    run(["validate", "--dbt-dir", dbt, "--target-dialect", "postgres", *st])
    assert run(["inspect", "--ir-dir", ir, "--mapping", "m_employees_load", *st[2:]]) == 0
    assert run(["status", *st]) == 0

    convert_out = outputs[4]
    assert "INF-GEN-006" in convert_out and "IDENTIFIED BY <redacted>" in convert_out
    for i, out in enumerate(outputs):
        assert _leaks(out.encode("utf-8")) == [], f"command {i} printed a planted secret"

    written = [p for p in ws.rglob("*") if p.is_file() and Path(ir) not in p.parents]
    assert any(p.name == "state.db" for p in written)
    assert any(p.suffix == ".jsonl" for p in written)
    models = [p.read_bytes() for p in written if p.suffix == ".sql"]
    assert any(b"IDENTIFIED BY <redacted>" in m for m in models), "TODO carries a scrubbed excerpt"
    leaked = {str(p.relative_to(ws)): _leaks(p.read_bytes()) for p in written}
    assert {k: v for k, v in leaked.items() if v} == {}
