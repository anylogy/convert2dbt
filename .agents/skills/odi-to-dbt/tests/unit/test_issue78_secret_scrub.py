from __future__ import annotations

from pathlib import Path

import pytest
from signing_helpers import sign_approval_requests

from odi2dbt.analyze.token_budget import LiteralRedactor, scrub_pii_for_diagnostics
from odi2dbt.cli import main
from odi2dbt.convert.egress_guard import check_prompt_for_leaks, sanitize_diagnostic_text
from odi2dbt.models.diagnostics import ConversionDiagnostic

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
    assert secret not in scrub_pii_for_diagnostics(raw)
    assert (
        secret
        not in ConversionDiagnostic.from_code("ODI-PRS-002", source_artifact="a", message=raw).message
    )
    red = LiteralRedactor()
    masked = red.redact_text(raw)
    assert secret not in masked
    assert red.restore_text(masked) == raw
    assert check_prompt_for_leaks(raw, enforce_redaction=False)
    assert check_prompt_for_leaks(masked, enforce_redaction=True) == []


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


PLANTED = (
    "ExprPw88Secret",
    "FilterPw99Secret",
    "Sup3rS3cretPw1",
    "Tiger123Secret",
    "0A1B2C3D4E5F",
    "JdbcPw77Secret",
    "TdPw44Secret",
)


def _obj(cls: str, **fields: str) -> str:
    body = "".join(
        f'<Field name="{k}" type="{"com.sunopsis.sql.DbInt" if k.startswith("I") else "java.lang.String"}">'
        f"<![CDATA[{v}]]></Field>"
        for k, v in fields.items()
    )
    return f'<Object class="com.sunopsis.dwg.dbobj.{cls}">{body}</Object>'


def _planted_export(tmp_path: Path) -> Path:
    objs = [
        _obj("SnpProject", IProject="1", ProjectCode="HR", ProjectName="HR"),
        _obj("SnpFolder", IFolder="1", FolderName="F", IProject="1"),
        _obj("SnpMapping", IMapping="1", Name="M1", IFolder="1", IsReusable="N", GlobalId="g-m1"),
        _obj("SnpMapComp", IMapComp="10", IOwnerMapping="1", Name="S", TypeName="DATASTORE"),
        _obj("SnpMapComp", IMapComp="13", IOwnerMapping="1", Name="T", TypeName="DATASTORE"),
        _obj("SnpMapCp", IMapCp="100", IOwnerMapComp="10", Name="OUTPUT1", Direction="O"),
        _obj("SnpMapCp", IMapCp="105", IOwnerMapComp="13", Name="INPUT1", Direction="I"),
        _obj("SnpMapAttr", IMapAttr="1000", IOwnerMapCp="100", Name="ID"),
        _obj("SnpMapAttr", IMapAttr="1003", IOwnerMapCp="105", Name="ID"),
        _obj("SnpMapAttr", IMapAttr="1004", IOwnerMapCp="105", Name="CODE"),
        _obj("SnpMapConn", IMapConn="1", IOwnerMapping="1", IStartMapCp="100", IEndMapCp="105"),
        _obj(
            "SnpMapExpr",
            IMapExpr="90",
            IOwnerMapAttr="1003",
            Txt="LEGACY_DECRYPT('etl/ExprPw88Secret@//db.corp.test:1521/svc', S.ID)",
        ),
        _obj(
            "SnpMapExpr",
            IMapExpr="91",
            IOwnerMapAttr="1004",
            Txt="LEGACY_LOOKUP('CONNECT etl/FilterPw99Secret', S.ID)",
        ),
        _obj("SnpDeploySpec", IDeploySpec="51", IOwnerMapping="1", Name="Physical"),
        _obj(
            "SnpMapProp",
            IMapProp="70",
            IOwnerMapping="1",
            IDeploySpec="51",
            Name="BEGIN_MAPPING_CMD",
            PropType="E",
        ),
        _obj(
            "SnpMapExpr",
            IMapExpr="71",
            IOwnerMapProp="70",
            Txt=(
                "ALTER USER etl IDENTIFIED BY Sup3rS3cretPw1; CREATE DATABASE LINK x "
                "CONNECT TO u IDENTIFIED BY \"Tiger123Secret\" USING 'svc'"
            ),
        ),
        _obj(
            "SnpMapProp",
            IMapProp="72",
            IOwnerMapping="1",
            IDeploySpec="51",
            Name="END_MAPPING_CMD",
            PropType="E",
        ),
        _obj(
            "SnpMapExpr",
            IMapExpr="73",
            IOwnerMapProp="72",
            Txt=(
                "ALTER USER app IDENTIFIED BY VALUES 'S:0A1B2C3D4E5F'; "
                "-- jdbc:oracle:thin:etl/JdbcPw77Secret@//db.corp.test:1521/svc; "
                ".LOGON tdprod/etl,TdPw44Secret;"
            ),
        ),
    ]
    doc = (
        '<?xml version="1.0" encoding="ISO-8859-1"?>\n<SunopsisExport>'
        '<Admin RepositoryVersion="05.02.02.07"/>' + "".join(objs) + "</SunopsisExport>"
    )
    src = tmp_path / "export" / "planted.xml"
    src.parent.mkdir()
    src.write_bytes(doc.encode("latin-1"))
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
    dialect = ["--target-dialect", "duckdb"]
    outputs: list[str] = []

    def run(argv: list[str]) -> int:
        rc = main(argv)
        captured = capsys.readouterr()
        outputs.append(captured.out + captured.err)
        return rc

    assert run(["ingest", "--input", str(src), "--out-ir", ir, *st]) == 0
    assert run(["propose", "--ir-dir", ir, "--out-proposal", prop, *dialect, *st]) == 0
    assert run(["approve", "--proposal", prop, "--ir-dir", ir, *st]) == 1
    assert sign_approval_requests(Path(prop))
    assert run(["approve", "--proposal", prop, "--ir-dir", ir, *st]) == 0
    convert = ["convert", "--proposal", prop, "--ir-dir", ir, "--dbt-dir", dbt, *dialect, *st]
    assert run(convert) == 1
    run(["validate", "--dbt-dir", dbt, *dialect, *st])
    assert run(["inspect", "--ir-dir", ir, "--mapping", "M1", *st[2:]]) == 0
    run(["status", *st])

    convert_out = outputs[4]
    assert "ODI-PRS-002" in convert_out and "etl/<credentials-removed>@//db" in convert_out
    for i, out in enumerate(outputs):
        assert _leaks(out.encode("utf-8")) == [], f"command {i} printed a planted secret"

    written = [p for p in ws.rglob("*") if p.is_file() and Path(ir) not in p.parents]
    assert any(p.name == "state.db" for p in written)
    assert any(p.suffix == ".jsonl" for p in written)
    models = [p.read_bytes() for p in written if p.suffix == ".sql"]
    assert any(b"<credentials-removed>" in m for m in models), "TODO carries a scrubbed excerpt"
    leaked = {str(p.relative_to(ws)): _leaks(p.read_bytes()) for p in written}
    assert {k: v for k, v in leaked.items() if v} == {}
