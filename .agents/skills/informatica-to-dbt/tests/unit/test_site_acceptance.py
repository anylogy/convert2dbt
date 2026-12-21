"""Offline unit tests for scripts/site_acceptance.py (identical in both skills)."""

from __future__ import annotations

import importlib.util
import json
import shutil
import socket
import subprocess
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest
import yaml

SKILL_DIR = Path(__file__).resolve().parents[2]
SCRIPT_PATH = SKILL_DIR / "scripts" / "site_acceptance.py"
SECRET_KEY = "sk-site-secret-0123456789abcdef"
KEY_HASH = "0123456789abcdef" * 4
SECRET_DSN = "exadata-uat.internal.test:2484/DWHUAT"
SECRET_USER = "recon_ro_user"
SECRET_PW = "Sup3rS3cr3tPw!"
GW_HOST = "litellm.team.corp.internal"
GW_URL = f"https://{GW_HOST}/v1"


def _load_mod() -> ModuleType:
    spec = importlib.util.spec_from_file_location("site_acceptance", SCRIPT_PATH)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    import sys

    sys.modules["site_acceptance"] = mod
    spec.loader.exec_module(mod)
    return mod


SA = _load_mod()


def _ctx() -> Any:
    return SA.load_skill_context(SKILL_DIR)


def _set_env(monkeypatch: pytest.MonkeyPatch, ctx: Any, *, wallet: bool = False) -> None:
    for key in (
        "LLM_API_BASE_URL",
        "LLM_API_KEY",
        "LLM_ALLOWED_HOSTS",
        "LLM_MODEL",
        "LLM_CA_BUNDLE",
        "ORACLE_DSN",
        "ORACLE_USER",
        "ORACLE_PASSWORD",
        "TNS_ADMIN",
        f"{ctx.env_prefix}_ORACLE_DSN",
        f"{ctx.env_prefix}_ORACLE_USER",
        f"{ctx.env_prefix}_ORACLE_PASSWORD",
        f"{ctx.env_prefix}_ORACLE_WALLET_DIR",
    ):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("LLM_API_BASE_URL", GW_URL)
    monkeypatch.setenv("LLM_API_KEY", SECRET_KEY)
    monkeypatch.setenv("LLM_ALLOWED_HOSTS", f"{GW_HOST},backup.other.internal")
    monkeypatch.setenv("LLM_MODEL", "qwen3-coder-30b")
    monkeypatch.setenv("ORACLE_DSN", SECRET_DSN)
    if wallet:
        monkeypatch.setenv("TNS_ADMIN", "/opt/oracle/wallet")
    else:
        monkeypatch.setenv("ORACLE_USER", SECRET_USER)
        monkeypatch.setenv("ORACLE_PASSWORD", SECRET_PW)


def _read_report(work_dir: Path) -> dict[str, Any]:
    return json.loads((work_dir / "report.json").read_text(encoding="utf-8"))


def _ok_proc(
    cmd: list[str], stdout: str = "", stderr: str = ""
) -> subprocess.CompletedProcess[str]:
    return subprocess.CompletedProcess(cmd, 0, stdout, stderr)


def _reconcile_stdout(pkg: str, verdicts: dict[str, str]) -> str:
    rows = [{"tier": t, "verdict": v} for t, v in verdicts.items()]
    if pkg == "inf2dbt":
        return json.dumps(
            {
                "status": "PASS" if all(v == "PASS" for v in verdicts.values()) else "FAIL",
                "reconciliations": rows,
            }
        )
    return json.dumps({"passed": all(v == "PASS" for v in verdicts.values()), "results": rows})


def _make_smoke_reconcile_runner(
    pkg: str,
    *,
    equal: dict[str, str] | None = None,
    equal_rc: int = 0,
    changed: dict[str, str] | None = None,
    changed_rc: int = 1,
    empty: dict[str, str] | None = None,
    empty_rc: int = 1,
    raise_on: str | None = None,
) -> tuple[list[list[str]], Any]:
    calls: list[list[str]] = []
    eq_v = equal or {"schema": "PASS", "count": "PASS", "row": "PASS", "data": "PASS"}
    ch_v = changed or {"schema": "PASS", "count": "FAIL", "row": "FAIL", "data": "FAIL"}
    em_v = empty or {"schema": "PASS", "count": "NOT_RUN", "row": "NOT_RUN", "data": "NOT_RUN"}

    def _run(cmd: list[str], _cwd: Path, _env: dict[str, str]) -> subprocess.CompletedProcess[str]:
        calls.append(cmd)
        cycle_idx = cmd.index("--cycle-id") + 1
        cycle_id = cmd[cycle_idx]
        if raise_on and raise_on in cycle_id:
            raise RuntimeError(f"boom during {raise_on}")
        if cycle_id.endswith("-equal"):
            return subprocess.CompletedProcess(cmd, equal_rc, _reconcile_stdout(pkg, eq_v), "")
        if cycle_id.endswith("-changed_value"):
            return subprocess.CompletedProcess(cmd, changed_rc, _reconcile_stdout(pkg, ch_v), "")
        return subprocess.CompletedProcess(cmd, empty_rc, _reconcile_stdout(pkg, em_v), "")

    return calls, _run


@dataclass
class _FakeCursor:
    conn: _FakeConn
    rows: list[tuple[Any, ...]] = None  # type: ignore[assignment]

    def execute(self, sql: str) -> None:
        self.conn.executed.append(sql)
        if self.conn.raise_create_at and sql.startswith("CREATE TABLE"):
            if self.conn.raise_create_at in sql:
                raise RuntimeError(f"ORA-01031 cannot create {self.conn.raise_create_at}")
        if self.conn.raise_drop_for and sql.startswith("DROP TABLE"):
            if self.conn.raise_drop_for in sql:
                raise RuntimeError(f"ORA-00942 drop failed for {SECRET_DSN} {SECRET_USER}")
        if sql.startswith("CREATE TABLE"):
            self.conn.created.append(sql.split('"')[3])
        elif sql.startswith("DROP TABLE"):
            self.conn.dropped.append(sql.split('"')[3])
        self.rows = []

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self.rows or []

    def close(self) -> None:
        pass


class _FakeConn:
    def __init__(
        self,
        *,
        raise_create_at: str | None = None,
        raise_drop_for: str | None = None,
    ) -> None:
        self.executed: list[str] = []
        self.created: list[str] = []
        self.dropped: list[str] = []
        self.committed = 0
        self.raise_create_at = raise_create_at
        self.raise_drop_for = raise_drop_for

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self)

    def commit(self) -> None:
        self.committed += 1


class _FakeOracleExecutor:
    def __init__(
        self,
        *,
        version: str = "19.23.0.0.0",
        cell_count: int | Exception = 3,
        existing_tables: list[str] | None = None,
        raise_create_at: str | None = None,
        raise_drop_for: str | None = None,
    ) -> None:
        self.version = version
        self.cell_count = cell_count
        self.existing_tables = existing_tables or []
        self.connection = _FakeConn(
            raise_create_at=raise_create_at,
            raise_drop_for=raise_drop_for,
        )
        self.closed = False

    def fetch(self, sql: str) -> tuple[list[str], list[tuple[Any, ...]]]:
        low = sql.lower()
        if "product_component_version" in low or "v$version" in low:
            return ["VERSION"], [(self.version,)]
        if "v$cell" in low:
            if isinstance(self.cell_count, Exception):
                raise self.cell_count
            return ["CNT"], [(self.cell_count,)]
        if "all_tables" in low:
            return ["TABLE_NAME"], [(t,) for t in self.existing_tables]
        return [], []

    def close(self) -> None:
        self.closed = True


def _fake_gateway_mods(
    tmp_skill_ctx: Any,
    *,
    cassette_content: dict[str, dict[str, Any]] | None = None,
    raw_override: dict[str, str] | None = None,
    record_error: Exception | None = None,
) -> tuple[ModuleType, ModuleType]:
    scenarios = {
        "convert": SimpleNamespace(name="convert"),
        "fix": SimpleNamespace(name="fix"),
        "rejected": SimpleNamespace(name="rejected"),
    }

    @dataclass(frozen=True)
    class _GS:
        base_url: str
        allowed_hosts: list[str]
        model: str
        ca_bundle: str | None = None
        api_key: str | None = None

    def _record_scenarios(
        sc_list: list[Any], settings: _GS, *, out_dir: Path, skill: str
    ) -> list[Path]:
        if record_error is not None:
            raise record_error
        out_dir.mkdir(parents=True, exist_ok=True)
        written: list[Path] = []
        for sc in sc_list:
            path = out_dir / f"recorded_{sc.name}.yml"
            if raw_override and sc.name in raw_override:
                text = raw_override[sc.name]
            else:
                doc = (cassette_content or {}).get(
                    sc.name,
                    {
                        "source": "recorded",
                        "skill": skill,
                        "scenario": sc.name,
                        "model": settings.model,
                        "interactions": [
                            {
                                "request": {"method": "POST", "path": "/v1/chat/completions"},
                                "response": {"status": 200, "json": {"ok": True}},
                            }
                        ],
                    },
                )
                text = yaml.safe_dump(doc, sort_keys=False)
            path.write_text(text, encoding="utf-8")
            written.append(path)
        return written

    rec_mod = SimpleNamespace(
        RECORDED_PREFIX="recorded_",
        GatewaySettings=_GS,
        record_scenarios=_record_scenarios,
    )
    sc_mod = SimpleNamespace(SCENARIOS=scenarios, SKILL=tmp_skill_ctx.skill)
    return rec_mod, sc_mod


def _make_fake_skill(tmp_path: Path, *, with_tests: bool = True) -> Path:
    root = tmp_path / "skill"
    (root / "scripts").mkdir(parents=True)
    (root / "scripts" / "check_airgap_ready.sh").write_text("#!/bin/sh\nexit 0\n")
    if with_tests:
        (root / "tests" / "unit" / "gateway_cassettes").mkdir(parents=True)
    return root


def _make_parity_files(tmp_path: Path, *, default_target: str = "uat") -> dict[str, Path]:
    dbt_dir = tmp_path / "dbt"
    ir_dir = tmp_path / "ir"
    profiles_dir = tmp_path / "profiles"
    dbt_dir.mkdir(parents=True)
    ir_dir.mkdir(parents=True)
    profiles_dir.mkdir(parents=True)
    (dbt_dir / "dbt_project.yml").write_text("name: pilot\nprofile: corp_dwh\n", encoding="utf-8")
    (profiles_dir / "profiles.yml").write_text(
        yaml.safe_dump(
            {
                "corp_dwh": {
                    "target": default_target,
                    "outputs": {default_target: {"type": "oracle", "user": "x", "schema": "S"}},
                }
            }
        ),
        encoding="utf-8",
    )
    cfg = tmp_path / "reconcile.yml"
    cfg.write_text(
        yaml.safe_dump(
            {
                "engine": "oracle",
                "tier": "all",
                "tables": [
                    {
                        "model_name": "fct_pilot",
                        "source_table": "LEGACY.FCT_PILOT",
                        "target_table": "DBT.FCT_PILOT",
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    state_db = tmp_path / "state.db"
    state_db.write_bytes(b"")
    return {
        "dbt_dir": dbt_dir,
        "ir_dir": ir_dir,
        "profiles_dir": profiles_dir,
        "config": cfg,
        "state_db": state_db,
    }


def _parity_args(work_dir: Path, files: dict[str, Path], **over: Any) -> list[str]:
    opts = {
        "target": "uat",
        "select": "fct_pilot",
        "cycle_id": "2026-12-01",
        "confirm_build": True,
    }
    opts.update(over)
    argv = [
        "oracle-parity",
        "--work-dir",
        str(work_dir),
        "--reconcile-config",
        str(files["config"]),
        "--dbt-dir",
        str(files["dbt_dir"]),
        "--ir-dir",
        str(files["ir_dir"]),
        "--profiles-dir",
        str(files["profiles_dir"]),
        "--target",
        opts["target"],
        "--select",
        opts["select"],
        "--cycle-id",
        opts["cycle_id"],
        "--state-db",
        str(files["state_db"]),
    ]
    if opts["confirm_build"]:
        argv.append("--confirm-build")
    return argv


def test_detect_skill_fails_closed_when_ambiguous_or_missing(tmp_path: Path) -> None:
    empty = tmp_path / "empty"
    empty.mkdir()
    with pytest.raises(RuntimeError, match="Expected exactly one"):
        SA.detect_skill(empty)

    both = tmp_path / "both"
    (both / "src" / "inf2dbt").mkdir(parents=True)
    (both / "src" / "odi2dbt").mkdir(parents=True)
    with pytest.raises(RuntimeError, match="Expected exactly one"):
        SA.detect_skill(both)

    skill, pkg = SA.detect_skill(SKILL_DIR)
    assert skill in ("informatica-to-dbt", "odi-to-dbt")
    assert pkg in ("inf2dbt", "odi2dbt")


def test_preflight_pass_and_names_only_and_wallet(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    ctx = _ctx()
    _set_env(monkeypatch, ctx, wallet=True)
    work_dir = tmp_path / "work"
    runner = lambda cmd, _cwd, _env: _ok_proc(cmd, "ALL AIR-GAP PREFLIGHT CHECKS PASSED")  # noqa: E731
    rc = SA.main(
        ["preflight", "--work-dir", str(work_dir)], skill_dir=SKILL_DIR, subprocess_runner=runner
    )
    out = capsys.readouterr().out
    assert rc == 0
    assert SECRET_KEY not in out and SECRET_DSN not in out
    assert "LLM_API_KEY: SET" in out
    assert "TNS_ADMIN" in out
    assert _read_report(work_dir)["steps"]["preflight"]["status"] == "PASS"


def test_preflight_refuses_missing_env_or_tests_and_replaces_old_pass(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ctx = _ctx()
    _set_env(monkeypatch, ctx)
    work_dir = tmp_path / "work"
    ok_runner = lambda cmd, _cwd, _env: _ok_proc(cmd, "ok")  # noqa: E731
    assert (
        SA.main(
            ["preflight", "--work-dir", str(work_dir)],
            skill_dir=SKILL_DIR,
            subprocess_runner=ok_runner,
        )
        == 0
    )

    monkeypatch.delenv("LLM_MODEL")
    monkeypatch.delenv("ORACLE_PASSWORD")
    bad_runner = lambda cmd, _cwd, _env: subprocess.CompletedProcess(cmd, 1, "", "boom")  # noqa: E731
    rc = SA.main(
        ["preflight", "--work-dir", str(work_dir)],
        skill_dir=SKILL_DIR,
        subprocess_runner=bad_runner,
    )
    assert rc == 1
    entry = _read_report(work_dir)["steps"]["preflight"]
    assert entry["status"] == "FAIL"
    assert "missing LLM_MODEL" in entry["reason"]
    assert "Oracle credentials" in entry["reason"]

    fake_skill = _make_fake_skill(tmp_path, with_tests=False)
    monkeypatch.setattr(
        SA,
        "load_skill_context",
        lambda _d=None: SimpleNamespace(**{**ctx.__dict__, "skill_dir": fake_skill}),
    )
    _set_env(monkeypatch, ctx)
    rc2 = SA.main(
        ["preflight", "--work-dir", str(work_dir)],
        skill_dir=fake_skill,
        subprocess_runner=ok_runner,
    )
    assert rc2 == 1
    assert "tests/unit is missing" in _read_report(work_dir)["steps"]["preflight"]["reason"]


def test_gateway_record_clean_prints_model_review_and_refuses_tests_dir(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    ctx = _ctx()
    _set_env(monkeypatch, ctx)
    rec_mod, sc_mod = _fake_gateway_mods(ctx)
    monkeypatch.setattr(SA, "_load_gateway_modules", lambda _d: (rec_mod, sc_mod))

    bad_work = SKILL_DIR / "tests" / "unit"
    assert SA.main(["gateway-record", "--work-dir", str(bad_work)], skill_dir=SKILL_DIR) == 1
    assert not (bad_work / "report.json").exists()

    work_dir = tmp_path / "work"
    rc = SA.main(["gateway-record", "--work-dir", str(work_dir)], skill_dir=SKILL_DIR)
    out = capsys.readouterr().out
    assert rc == 0
    assert "REVIEW: recorded model name (becomes public): qwen3-coder-30b" in out
    assert "LEAK:" not in out
    assert _read_report(work_dir)["steps"]["gateway-record"]["status"] == "PASS"


@pytest.mark.parametrize(
    ("leak_text", "expected_kind", "deny_terms"),
    [
        (SECRET_KEY, "api_key", ()),
        (KEY_HASH, "key_hash", ()),
        (KEY_HASH.upper(), "key_hash", ()),
        (GW_HOST, "gateway_host", ()),
        ("other.corp.internal", "parent_domain", ()),
        ("backup.other.internal", "allowed_host", ()),
        ("HOST_MARKER", "local_hostname", ()),
        ("USER_MARKER", "local_username", ()),
        ("10.22.33.44", "ipv4", ()),
        ("alice@example.org", "email", ()),
        ("TR330006100519786457841326", "iban", ()),
        ("secret-project-codename", "deny_term", ("Project-Codename",)),
    ],
)
def test_gateway_record_leak_scan_catches_every_kind_without_mutating(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    leak_text: str,
    expected_kind: str,
    deny_terms: tuple[str, ...],
) -> None:
    ctx = _ctx()
    _set_env(monkeypatch, ctx)
    monkeypatch.setattr(socket, "gethostname", lambda: "mybox.localnet")
    monkeypatch.setattr(socket, "getfqdn", lambda: "mybox.localnet")
    monkeypatch.setattr(SA, "_local_username", lambda: "opuser")
    value = leak_text.replace("HOST_MARKER", "mybox").replace("USER_MARKER", "opuser")

    doc = {
        "source": "recorded",
        "skill": ctx.skill,
        "scenario": "convert",
        "model": "qwen3-coder-30b",
        "interactions": [{"response": {"status": 200, "json": {"msg": value}}}],
    }
    rec_mod, sc_mod = _fake_gateway_mods(ctx, cassette_content={"convert": doc})
    monkeypatch.setattr(SA, "_load_gateway_modules", lambda _d: (rec_mod, sc_mod))

    argv = ["gateway-record", "--work-dir", str(tmp_path / "work")]
    for term in deny_terms:
        argv.extend(["--deny-term", term])
    rc = SA.main(argv, skill_dir=SKILL_DIR)
    captured = capsys.readouterr()
    assert rc == 1
    assert expected_kind in captured.out
    assert value not in captured.out and value not in captured.err
    saved = (tmp_path / "work" / "gateway" / "recorded_convert.yml").read_text(encoding="utf-8")
    assert value in saved
    report_text = (tmp_path / "work" / "report.json").read_text(encoding="utf-8")
    assert value not in report_text


def test_gateway_record_flags_invalid_yaml(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    ctx = _ctx()
    _set_env(monkeypatch, ctx)
    rec_mod, sc_mod = _fake_gateway_mods(ctx, raw_override={"convert": "model: [unclosed\n"})
    monkeypatch.setattr(SA, "_load_gateway_modules", lambda _d: (rec_mod, sc_mod))
    rc = SA.main(["gateway-record", "--work-dir", str(tmp_path / "work")], skill_dir=SKILL_DIR)
    assert rc == 1
    diags = _read_report(tmp_path / "work")["steps"]["gateway-record"]["diagnostics"]
    assert any("invalid_yaml" in d for d in diags)


def test_gateway_record_failure_scrubs_api_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    ctx = _ctx()
    _set_env(monkeypatch, ctx)
    key_hash = KEY_HASH
    rec_mod, sc_mod = _fake_gateway_mods(
        ctx, record_error=RuntimeError(f"bad key {SECRET_KEY} hash {key_hash}")
    )
    monkeypatch.setattr(SA, "_load_gateway_modules", lambda _d: (rec_mod, sc_mod))
    rc = SA.main(["gateway-record", "--work-dir", str(tmp_path / "work")], skill_dir=SKILL_DIR)
    err = capsys.readouterr().err
    assert rc == 1
    assert SECRET_KEY not in err and key_hash not in err
    report_text = (tmp_path / "work" / "report.json").read_text(encoding="utf-8")
    assert SECRET_KEY not in report_text and key_hash not in report_text


def test_leak_scan_catches_folded_yaml_json_and_dict_keys(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    ctx = _ctx()
    monkeypatch.setattr(socket, "gethostname", lambda: "mybox.localnet")
    monkeypatch.setattr(socket, "getfqdn", lambda: "mybox.localnet")
    monkeypatch.setattr(SA, "_local_username", lambda: "opuser")

    deny_phrase = "secret project codename"
    prefix = "x" * 75
    doc = {
        "source": "recorded",
        "skill": ctx.skill,
        "scenario": "convert",
        "model": "qwen3-coder-30b",
        "interactions": [{"response": {"status": 200, "json": {"msg": f"{prefix} {deny_phrase}"}}}],
    }
    raw_folded = yaml.safe_dump(doc, sort_keys=False, allow_unicode=True, width=100)
    assert not any(deny_phrase in line.lower() for line in raw_folded.splitlines())
    folded_file = tmp_path / "recorded_convert.yml"
    folded_file.write_text(raw_folded, encoding="utf-8")

    findings, _models = SA.scan_cassettes(
        ctx,
        [folded_file],
        api_key=SECRET_KEY,
        base_url=GW_URL,
        allowed_hosts=[GW_HOST],
        deny_terms=[deny_phrase],
    )
    assert any(
        isinstance(loc, str) and loc.startswith("$.interactions[0]") and kind == "deny_term"
        for _p, loc, kind in findings
    )

    json_payload = '{"note": "secret\\u0020project\\u0020codename"}'
    assert deny_phrase not in json_payload.lower()
    json_doc = {
        "source": "recorded",
        "skill": ctx.skill,
        "scenario": "fix",
        "model": "qwen3-coder-30b",
        "interactions": [{"response": {"status": 200, "json": {"content": json_payload}}}],
    }
    json_file = tmp_path / "recorded_fix.yml"
    raw_json_yml = yaml.safe_dump(json_doc, sort_keys=False, allow_unicode=True, width=100)
    assert not any(deny_phrase in line.lower() for line in raw_json_yml.splitlines())
    json_file.write_text(raw_json_yml, encoding="utf-8")

    json_findings, _ = SA.scan_cassettes(
        ctx,
        [json_file],
        api_key=SECRET_KEY,
        base_url=GW_URL,
        allowed_hosts=[GW_HOST],
        deny_terms=[deny_phrase],
    )
    assert any(
        isinstance(loc, str) and "<json>.note" in loc and kind == "deny_term"
        for _p, loc, kind in json_findings
    )

    key_secret = "secret-key-token-99"
    key_json_doc = {
        "source": "recorded",
        "skill": ctx.skill,
        "scenario": "rejected",
        "model": "qwen3-coder-30b",
        "interactions": [
            {
                "response": {
                    "status": 400,
                    "json": {'{"inner": "secret\\u002dkey\\u002dtoken\\u002d99"}': "ok"},
                }
            }
        ],
    }
    key_file = tmp_path / "recorded_rejected.yml"
    raw_key_yml = yaml.safe_dump(key_json_doc, sort_keys=False, allow_unicode=True, width=100)
    assert not any(key_secret in line.lower() for line in raw_key_yml.splitlines())
    key_file.write_text(raw_key_yml, encoding="utf-8")

    key_findings, _ = SA.scan_cassettes(
        ctx,
        [key_file],
        api_key=SECRET_KEY,
        base_url=GW_URL,
        allowed_hosts=[GW_HOST],
        deny_terms=[key_secret],
    )
    SA._print_scan_summary(key_findings, [])
    out = capsys.readouterr().out
    assert any(
        isinstance(loc, str) and "<key[0]>" in loc and kind == "deny_term"
        for _p, loc, kind in key_findings
    )
    assert key_secret not in out


@pytest.mark.parametrize(
    "missing_var",
    ["LLM_API_KEY", "LLM_API_BASE_URL", "LLM_ALLOWED_HOSTS"],
)
def test_gateway_record_and_accept_refuse_missing_llm_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, missing_var: str
) -> None:
    ctx = _ctx()
    _set_env(monkeypatch, ctx)
    fake_skill = _make_fake_skill(tmp_path)
    fake_ctx = SimpleNamespace(**{**ctx.__dict__, "skill_dir": fake_skill})
    monkeypatch.setattr(SA, "load_skill_context", lambda _d=None: fake_ctx)
    rec_mod, sc_mod = _fake_gateway_mods(ctx)
    monkeypatch.setattr(SA, "_load_gateway_modules", lambda _d: (rec_mod, sc_mod))

    work_dir = tmp_path / "work"
    assert SA.main(["gateway-record", "--work-dir", str(work_dir)]) == 0

    monkeypatch.delenv(missing_var)
    assert SA.main(["gateway-accept", "--work-dir", str(work_dir), "--reviewed-by", "Ada"]) == 1
    assert missing_var in _read_report(work_dir)["steps"]["gateway-accept"]["reason"]

    monkeypatch.setenv(missing_var, "   ")
    assert SA.main(["gateway-record", "--work-dir", str(work_dir)]) == 1
    assert missing_var in _read_report(work_dir)["steps"]["gateway-record"]["reason"]
    assert SA.main(["gateway-accept", "--work-dir", str(work_dir), "--reviewed-by", "Ada"]) == 1


def test_gateway_deny_terms_saved_merged_and_corrupt_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ctx = _ctx()
    _set_env(monkeypatch, ctx)
    fake_skill = _make_fake_skill(tmp_path)
    fake_ctx = SimpleNamespace(**{**ctx.__dict__, "skill_dir": fake_skill})
    monkeypatch.setattr(SA, "load_skill_context", lambda _d=None: fake_ctx)
    rec_mod, sc_mod = _fake_gateway_mods(ctx)
    monkeypatch.setattr(SA, "_load_gateway_modules", lambda _d: (rec_mod, sc_mod))

    work_dir = tmp_path / "work"
    assert (
        SA.main(
            ["gateway-record", "--work-dir", str(work_dir), "--deny-term", "alpha-codename"]
        )
        == 0
    )
    saved_path = work_dir / "deny-terms.json"
    assert json.loads(saved_path.read_text(encoding="utf-8")) == {
        "deny_terms": ["alpha-codename"]
    }

    fix_file = work_dir / "gateway" / "recorded_fix.yml"
    orig_fix = fix_file.read_text(encoding="utf-8")
    fix_file.write_text(orig_fix + "\n# leaked alpha-codename\n", encoding="utf-8")
    assert SA.main(["gateway-accept", "--work-dir", str(work_dir), "--reviewed-by", "Ada"]) == 1
    assert "leak scan failed" in _read_report(work_dir)["steps"]["gateway-accept"]["reason"]

    fix_file.write_text(orig_fix + "\n# leaked beta-codename\n", encoding="utf-8")
    assert (
        SA.main(
            [
                "gateway-accept",
                "--work-dir",
                str(work_dir),
                "--reviewed-by",
                "Ada",
                "--deny-term",
                "beta-codename",
            ]
        )
        == 1
    )

    fix_file.write_text(orig_fix, encoding="utf-8")
    for bad in ("{not-json", "[]", "{}", '{"deny_terms": [123]}', '{"deny_terms": [" "]}'):
        saved_path.write_text(bad, encoding="utf-8")
        assert SA.main(["gateway-accept", "--work-dir", str(work_dir), "--reviewed-by", "Ada"]) == 1
        assert "corrupt deny-terms.json" in _read_report(work_dir)["steps"]["gateway-accept"][
            "reason"
        ]

    saved_path.unlink()
    assert SA.main(["gateway-accept", "--work-dir", str(work_dir), "--reviewed-by", "Ada"]) == 1
    assert "missing deny-terms.json" in _read_report(work_dir)["steps"]["gateway-accept"]["reason"]


def test_gateway_record_drops_previous_gateway_accept_result(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ctx = _ctx()
    _set_env(monkeypatch, ctx)
    fake_skill = _make_fake_skill(tmp_path)
    fake_ctx = SimpleNamespace(**{**ctx.__dict__, "skill_dir": fake_skill})
    monkeypatch.setattr(SA, "load_skill_context", lambda _d=None: fake_ctx)
    rec_mod, sc_mod = _fake_gateway_mods(ctx)
    monkeypatch.setattr(SA, "_load_gateway_modules", lambda _d: (rec_mod, sc_mod))

    work_dir = tmp_path / "work"
    pass_runner = lambda cmd, _cwd, _env: _ok_proc(cmd, "ok")  # noqa: E731
    assert SA.main(["gateway-record", "--work-dir", str(work_dir)]) == 0
    assert (
        SA.main(
            ["gateway-accept", "--work-dir", str(work_dir), "--reviewed-by", "Ada"],
            subprocess_runner=pass_runner,
        )
        == 0
    )
    SA._write_step_result(fake_ctx, work_dir, "oracle-smoke", "PASS", "ok")
    SA._write_step_result(fake_ctx, work_dir, "oracle-parity", "PASS", "ok")
    assert SA.main(["report", "--work-dir", str(work_dir)]) == 0

    assert SA.main(["gateway-record", "--work-dir", str(work_dir)]) == 0
    assert "gateway-accept" not in _read_report(work_dir)["steps"]
    assert "| gateway-accept | NOT_RUN |" in (work_dir / "report.md").read_text(encoding="utf-8")
    assert SA.main(["report", "--work-dir", str(work_dir)]) == 1

    assert (
        SA.main(
            ["gateway-accept", "--work-dir", str(work_dir), "--reviewed-by", "Ada"],
            subprocess_runner=pass_runner,
        )
        == 0
    )
    monkeypatch.delenv("LLM_API_KEY")
    assert SA.main(["gateway-record", "--work-dir", str(work_dir)]) == 1
    assert "gateway-accept" not in _read_report(work_dir)["steps"]
    assert SA.main(["report", "--work-dir", str(work_dir)]) == 1


def test_gateway_accept_restores_on_keyboard_interrupt_and_report_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ctx = _ctx()
    _set_env(monkeypatch, ctx)
    fake_skill = _make_fake_skill(tmp_path)
    cassette_dir = fake_skill / "tests" / "unit" / "gateway_cassettes"
    prev_convert = cassette_dir / "recorded_convert.yml"
    prev_convert.write_text("old-convert\n", encoding="utf-8")
    fake_ctx = SimpleNamespace(**{**ctx.__dict__, "skill_dir": fake_skill})
    monkeypatch.setattr(SA, "load_skill_context", lambda _d=None: fake_ctx)
    rec_mod, sc_mod = _fake_gateway_mods(ctx)
    monkeypatch.setattr(SA, "_load_gateway_modules", lambda _d: (rec_mod, sc_mod))

    work_dir = tmp_path / "work"
    assert SA.main(["gateway-record", "--work-dir", str(work_dir)]) == 0

    def _interrupt_runner(
        _cmd: list[str], _cwd: Path, _env: dict[str, str]
    ) -> subprocess.CompletedProcess[str]:
        assert (cassette_dir / "recorded_fix.yml").is_file()
        raise KeyboardInterrupt()

    with pytest.raises(KeyboardInterrupt):
        SA.main(
            ["gateway-accept", "--work-dir", str(work_dir), "--reviewed-by", "Ada"],
            subprocess_runner=_interrupt_runner,
        )
    assert prev_convert.read_text(encoding="utf-8") == "old-convert\n"
    assert not (cassette_dir / "recorded_fix.yml").exists()

    real_copyfile = shutil.copyfile
    copied = 0

    def _interrupt_copy(src: Path, dst: Path) -> Any:
        nonlocal copied
        copied += 1
        if copied == 2:
            raise KeyboardInterrupt()
        return real_copyfile(src, dst)

    monkeypatch.setattr(shutil, "copyfile", _interrupt_copy)
    with pytest.raises(KeyboardInterrupt):
        SA.main(
            ["gateway-accept", "--work-dir", str(work_dir), "--reviewed-by", "Ada"],
            subprocess_runner=lambda cmd, _cwd, _env: _ok_proc(cmd, "ok"),
        )
    monkeypatch.setattr(shutil, "copyfile", real_copyfile)
    assert prev_convert.read_text(encoding="utf-8") == "old-convert\n"
    assert not (cassette_dir / "recorded_fix.yml").exists()

    real_write = SA._write_step_result

    def _fail_pass_write(*args: Any, **kwargs: Any) -> Any:
        if args[3] == "PASS":
            raise OSError("disk full")
        return real_write(*args, **kwargs)

    monkeypatch.setattr(SA, "_write_step_result", _fail_pass_write)
    rc = SA.main(
        ["gateway-accept", "--work-dir", str(work_dir), "--reviewed-by", "Ada"],
        subprocess_runner=lambda cmd, _cwd, _env: _ok_proc(cmd, "ok"),
    )
    assert rc == 1
    assert prev_convert.read_text(encoding="utf-8") == "old-convert\n"
    assert not (cassette_dir / "recorded_fix.yml").exists()


def test_gateway_accept_refuses_missing_leak_and_restores_on_replay_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ctx = _ctx()
    _set_env(monkeypatch, ctx)
    fake_skill = _make_fake_skill(tmp_path)
    cassette_dir = fake_skill / "tests" / "unit" / "gateway_cassettes"
    prev_convert = cassette_dir / "recorded_convert.yml"
    prev_convert.write_text("old-convert-content\n", encoding="utf-8")
    fake_ctx = SimpleNamespace(**{**ctx.__dict__, "skill_dir": fake_skill})
    monkeypatch.setattr(SA, "load_skill_context", lambda _d=None: fake_ctx)
    rec_mod, sc_mod = _fake_gateway_mods(ctx)
    monkeypatch.setattr(SA, "_load_gateway_modules", lambda _d: (rec_mod, sc_mod))

    work_dir = tmp_path / "work"
    assert SA.main(["gateway-accept", "--work-dir", str(work_dir), "--reviewed-by", " "]) == 1
    assert SA.main(["gateway-accept", "--work-dir", str(work_dir), "--reviewed-by", "Ada"]) == 1

    assert SA.main(["gateway-record", "--work-dir", str(work_dir)]) == 0
    fix_file = work_dir / "gateway" / "recorded_fix.yml"
    orig_fix = fix_file.read_text(encoding="utf-8")
    fix_file.write_text(orig_fix + "\n# leaked: bob@example.com\n", encoding="utf-8")
    assert SA.main(["gateway-accept", "--work-dir", str(work_dir), "--reviewed-by", "Ada"]) == 1
    assert prev_convert.read_text(encoding="utf-8") == "old-convert-content\n"

    fix_file.write_text(orig_fix, encoding="utf-8")
    calls: list[list[str]] = []

    def _fail_pytest(
        cmd: list[str], _cwd: Path, _env: dict[str, str]
    ) -> subprocess.CompletedProcess[str]:
        calls.append(cmd)
        assert (cassette_dir / "recorded_fix.yml").is_file()
        return subprocess.CompletedProcess(cmd, 1, "", "replay failed")

    rc = SA.main(
        ["gateway-accept", "--work-dir", str(work_dir), "--reviewed-by", "Ada"],
        subprocess_runner=_fail_pytest,
    )
    assert rc == 1
    assert prev_convert.read_text(encoding="utf-8") == "old-convert-content\n"
    assert not (cassette_dir / "recorded_fix.yml").exists()
    assert not any("git" in c[0] for c in calls)

    def _pass_pytest(
        cmd: list[str], _cwd: Path, _env: dict[str, str]
    ) -> subprocess.CompletedProcess[str]:
        calls.append(cmd)
        return _ok_proc(cmd, "2 passed")

    rc_ok = SA.main(
        ["gateway-accept", "--work-dir", str(work_dir), "--reviewed-by", "Ada"],
        subprocess_runner=_pass_pytest,
    )
    assert rc_ok == 0
    assert (cassette_dir / "recorded_fix.yml").is_file()
    assert "test_gateway_recordings.py" in " ".join(calls[-1])
    assert "test_gateway_replay.py" in " ".join(calls[-1])
    assert not any("git" in c[0] for c in calls)
    assert _read_report(work_dir)["steps"]["gateway-accept"]["status"] == "PASS"

    def _raise_pytest(
        _c: list[str], _d: Path, _e: dict[str, str]
    ) -> subprocess.CompletedProcess[str]:
        raise OSError("pytest crashed")

    prev_fix = (cassette_dir / "recorded_fix.yml").read_bytes()
    fix_file.write_text(orig_fix.replace("qwen3-coder-30b", "other-model"), encoding="utf-8")
    assert (
        SA.main(
            ["gateway-accept", "--work-dir", str(work_dir), "--reviewed-by", "Ada"],
            subprocess_runner=_raise_pytest,
        )
        == 1
    )
    assert (cassette_dir / "recorded_fix.yml").read_bytes() == prev_fix


def test_oracle_smoke_refusals_and_version_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ctx = _ctx()
    _set_env(monkeypatch, ctx)
    work_dir = tmp_path / "work"
    assert (
        SA.main(
            [
                "oracle-smoke",
                "--work-dir",
                str(work_dir),
                "--schema",
                "bad;schema",
                "--allow-create-tables",
            ]
        )
        == 1
    )
    assert SA.main(["oracle-smoke", "--work-dir", str(work_dir), "--schema", "UAT_SMOKE"]) == 1

    monkeypatch.setattr(
        SA,
        "load_skill_context",
        lambda _d=None: SimpleNamespace(**{**ctx.__dict__, "resolve_oracle_config": lambda: None}),
    )
    assert (
        SA.main(
            [
                "oracle-smoke",
                "--work-dir",
                str(work_dir),
                "--schema",
                "UAT_SMOKE",
                "--allow-create-tables",
            ]
        )
        == 1
    )

    fake_ex = _FakeOracleExecutor(version="23.4.0.0.0")
    monkeypatch.setattr(
        SA,
        "load_skill_context",
        lambda _d=None: SimpleNamespace(**{**ctx.__dict__, "connect_oracle": lambda _c: fake_ex}),
    )
    assert (
        SA.main(
            [
                "oracle-smoke",
                "--work-dir",
                str(work_dir),
                "--schema",
                "UAT_SMOKE",
                "--allow-create-tables",
            ]
        )
        == 1
    )
    assert fake_ex.connection.created == []
    assert fake_ex.closed

    fake_ex2 = _FakeOracleExecutor(existing_tables=["C2D_EXISTING"])
    monkeypatch.setattr(
        SA,
        "load_skill_context",
        lambda _d=None: SimpleNamespace(**{**ctx.__dict__, "connect_oracle": lambda _c: fake_ex2}),
    )
    assert (
        SA.main(
            [
                "oracle-smoke",
                "--work-dir",
                str(work_dir),
                "--schema",
                "UAT_SMOKE",
                "--allow-create-tables",
            ]
        )
        == 1
    )
    assert fake_ex2.connection.created == []
    assert fake_ex2.connection.dropped == []


def test_oracle_smoke_pass_exadata_not_checked_and_no_secret_leak(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    ctx = _ctx()
    _set_env(monkeypatch, ctx)
    fake_ex = _FakeOracleExecutor(cell_count=RuntimeError("ORA-00942 table or view does not exist"))
    monkeypatch.setattr(
        SA,
        "load_skill_context",
        lambda _d=None: SimpleNamespace(**{**ctx.__dict__, "connect_oracle": lambda _c: fake_ex}),
    )
    calls, runner = _make_smoke_reconcile_runner(ctx.pkg)
    work_dir = tmp_path / "work"
    rc = SA.main(
        [
            "oracle-smoke",
            "--work-dir",
            str(work_dir),
            "--schema",
            "UAT_SMOKE",
            "--allow-create-tables",
        ],
        subprocess_runner=runner,
    )
    out = capsys.readouterr().out
    assert rc == 0
    assert len(calls) == 3
    assert all("--engine" in c and "oracle" in c for c in calls)
    assert len(fake_ex.connection.created) == 3
    assert all(len(t) <= 30 for t in fake_ex.connection.created)
    assert set(fake_ex.connection.dropped) == set(fake_ex.connection.created)
    assert fake_ex.connection.committed == 1
    assert fake_ex.closed
    step = _read_report(work_dir)["steps"]["oracle-smoke"]
    assert step["status"] == "PASS"
    assert step["db_version"] == "19.23.0.0.0"
    assert step["details"]["exadata"] == "not checked"
    assert "not checked" in out
    report_blob = (work_dir / "report.json").read_text(encoding="utf-8") + (
        work_dir / "report.md"
    ).read_text(encoding="utf-8")
    for secret in (SECRET_DSN, SECRET_USER, SECRET_PW):
        assert secret not in report_blob and secret not in out


@pytest.mark.parametrize(
    ("kwargs", "label"),
    [
        (
            {
                "changed": {"schema": "PASS", "count": "PASS", "row": "PASS", "data": "PASS"},
                "changed_rc": 0,
            },
            "changed_value",
        ),
        (
            {
                "changed": {
                    "schema": "PASS",
                    "count": "NOT_RUN",
                    "row": "NOT_RUN",
                    "data": "NOT_RUN",
                },
                "changed_rc": 1,
            },
            "changed_value",
        ),
        (
            {
                "empty": {"schema": "PASS", "count": "PASS", "row": "PASS", "data": "PASS"},
                "empty_rc": 0,
            },
            "empty_window",
        ),
        (
            {
                "empty": {"schema": "PASS", "count": "FAIL", "row": "FAIL", "data": "FAIL"},
                "empty_rc": 1,
            },
            "empty_window",
        ),
    ],
)
def test_oracle_smoke_negative_controls_fail_when_not_triggered(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kwargs: dict[str, Any], label: str
) -> None:
    ctx = _ctx()
    _set_env(monkeypatch, ctx)
    fake_ex = _FakeOracleExecutor(cell_count=4)
    monkeypatch.setattr(
        SA,
        "load_skill_context",
        lambda _d=None: SimpleNamespace(**{**ctx.__dict__, "connect_oracle": lambda _c: fake_ex}),
    )
    _calls, runner = _make_smoke_reconcile_runner(ctx.pkg, **kwargs)
    work_dir = tmp_path / "work"
    rc = SA.main(
        [
            "oracle-smoke",
            "--work-dir",
            str(work_dir),
            "--schema",
            "UAT_SMOKE",
            "--allow-create-tables",
        ],
        subprocess_runner=runner,
    )
    assert rc == 1
    step = _read_report(work_dir)["steps"]["oracle-smoke"]
    assert step["status"] == "FAIL"
    assert step["details"]["exadata"] == "yes (4 cell(s))"
    assert label in step["reason"]
    assert set(fake_ex.connection.dropped) == set(fake_ex.connection.created)


def test_oracle_smoke_cleanup_on_raise_and_failed_drop_reported(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ctx = _ctx()
    _set_env(monkeypatch, ctx)
    work_dir = tmp_path / "work"

    ex_raise_create = _FakeOracleExecutor(raise_create_at="_EQ")
    monkeypatch.setattr(
        SA,
        "load_skill_context",
        lambda _d=None: SimpleNamespace(
            **{**ctx.__dict__, "connect_oracle": lambda _c: ex_raise_create}
        ),
    )
    rc1 = SA.main(
        [
            "oracle-smoke",
            "--work-dir",
            str(work_dir),
            "--schema",
            "UAT_SMOKE",
            "--allow-create-tables",
        ]
    )
    assert rc1 == 1
    assert len(ex_raise_create.connection.created) == 1
    assert ex_raise_create.connection.dropped == ex_raise_create.connection.created
    assert ex_raise_create.closed

    ex_raise_run = _FakeOracleExecutor(raise_drop_for="_DIFF")
    monkeypatch.setattr(
        SA,
        "load_skill_context",
        lambda _d=None: SimpleNamespace(
            **{**ctx.__dict__, "connect_oracle": lambda _c: ex_raise_run}
        ),
    )
    _calls, runner = _make_smoke_reconcile_runner(ctx.pkg, raise_on="changed_value")
    rc2 = SA.main(
        [
            "oracle-smoke",
            "--work-dir",
            str(work_dir),
            "--schema",
            "UAT_SMOKE",
            "--allow-create-tables",
        ],
        subprocess_runner=runner,
    )
    assert rc2 == 1
    step = _read_report(work_dir)["steps"]["oracle-smoke"]
    assert len(step["details"]["failed_drops"]) == 1
    assert "could not drop table(s)" in step["reason"]
    assert SECRET_DSN not in (work_dir / "report.json").read_text(encoding="utf-8")
    assert SECRET_USER not in (work_dir / "report.json").read_text(encoding="utf-8")
    assert ex_raise_run.closed


@pytest.mark.parametrize("bad_target", ["prod", "PRD", "production", "live"])
def test_oracle_parity_refusals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, bad_target: str
) -> None:
    ctx = _ctx()
    _set_env(monkeypatch, ctx)
    monkeypatch.setattr(
        SA,
        "load_skill_context",
        lambda _d=None: SimpleNamespace(
            **{**ctx.__dict__, "find_dbt_executable": lambda: "/opt/dbt/bin/dbt"}
        ),
    )
    files = _make_parity_files(tmp_path)
    work_dir = tmp_path / "work"
    assert SA.main(_parity_args(work_dir, files, confirm_build=False)) == 1
    assert SA.main(_parity_args(work_dir, files, target=bad_target)) == 1
    assert SA.main(_parity_args(work_dir, files, select="  ")) == 1
    assert SA.main(_parity_args(work_dir, files, cycle_id="  ")) == 1
    assert SA.main(_parity_args(work_dir, files, target="sit")) == 1
    step = _read_report(work_dir)["steps"]["oracle-parity"]
    assert step["status"] == "FAIL"
    assert "does not match" in step["reason"]

    monkeypatch.setattr(
        SA,
        "load_skill_context",
        lambda _d=None: SimpleNamespace(**{**ctx.__dict__, "find_dbt_executable": lambda: None}),
    )
    assert SA.main(_parity_args(work_dir, files)) == 1
    assert "dbt executable not found" in _read_report(work_dir)["steps"]["oracle-parity"]["reason"]

    missing_db = tmp_path / "typo-state.db"
    assert SA.main(_parity_args(work_dir, {**files, "state_db": missing_db})) == 1
    assert not missing_db.exists()
    assert (
        "state database not found" in _read_report(work_dir)["steps"]["oracle-parity"]["reason"]
    )


def test_oracle_parity_resolves_relative_paths_from_caller_cwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ctx = _ctx()
    _set_env(monkeypatch, ctx)
    monkeypatch.setattr(
        SA,
        "load_skill_context",
        lambda _d=None: SimpleNamespace(
            **{**ctx.__dict__, "find_dbt_executable": lambda: "/opt/dbt/bin/dbt"}
        ),
    )
    caller_dir = tmp_path / "caller"
    caller_dir.mkdir()
    files = _make_parity_files(caller_dir)
    monkeypatch.chdir(caller_dir)

    seen_cmds: list[list[str]] = []
    val_ok = json.dumps({"status" if ctx.pkg == "inf2dbt" else "overall": "PASS"})
    rec_ok = json.dumps({"status": "PASS"} if ctx.pkg == "inf2dbt" else {"passed": True})
    st_ok = json.dumps({"ledger_integrity": "OK", "failing": []})

    def _runner(
        cmd: list[str], _cwd: Path, _env: dict[str, str]
    ) -> subprocess.CompletedProcess[str]:
        seen_cmds.append(cmd)
        if "validate" in cmd:
            return _ok_proc(cmd, val_ok)
        if cmd[0] == "/opt/dbt/bin/dbt":
            return _ok_proc(cmd, "ok")
        if "reconcile" in cmd:
            return _ok_proc(cmd, rec_ok)
        return _ok_proc(cmd, st_ok)

    rc = SA.main(
        [
            "oracle-parity",
            "--work-dir",
            "work",
            "--reconcile-config",
            "reconcile.yml",
            "--dbt-dir",
            "dbt",
            "--ir-dir",
            "ir",
            "--profiles-dir",
            "profiles",
            "--target",
            "uat",
            "--select",
            "fct_pilot",
            "--cycle-id",
            "2026-12-01",
            "--state-db",
            "state.db",
            "--confirm-build",
        ],
        subprocess_runner=_runner,
    )
    assert rc == 0
    assert (caller_dir / "work" / "report.json").is_file()
    validate_cmd, build_cmd, reconcile_cmd, status_cmd = seen_cmds
    assert validate_cmd[validate_cmd.index("--dbt-dir") + 1] == str(files["dbt_dir"].resolve())
    assert validate_cmd[validate_cmd.index("--ir-dir") + 1] == str(files["ir_dir"].resolve())
    assert validate_cmd[validate_cmd.index("--profiles-dir") + 1] == str(
        files["profiles_dir"].resolve()
    )
    assert validate_cmd[validate_cmd.index("--state-db") + 1] == str(files["state_db"].resolve())
    assert build_cmd[build_cmd.index("--project-dir") + 1] == str(files["dbt_dir"].resolve())
    assert build_cmd[build_cmd.index("--profiles-dir") + 1] == str(files["profiles_dir"].resolve())
    assert reconcile_cmd[reconcile_cmd.index("--config") + 1] == str(files["config"].resolve())
    assert reconcile_cmd[reconcile_cmd.index("--dbt-dir") + 1] == str(files["dbt_dir"].resolve())
    assert reconcile_cmd[reconcile_cmd.index("--state-db") + 1] == str(files["state_db"].resolve())
    assert status_cmd[status_cmd.index("--state-db") + 1] == str(files["state_db"].resolve())

    # Default --state-db (omitted) also resolves against caller cwd and refuses when missing.
    rc_default = SA.main(
        [
            "oracle-parity",
            "--work-dir",
            "work",
            "--reconcile-config",
            "reconcile.yml",
            "--dbt-dir",
            "dbt",
            "--ir-dir",
            "ir",
            "--profiles-dir",
            "profiles",
            "--target",
            "uat",
            "--select",
            "fct_pilot",
            "--cycle-id",
            "2026-12-01",
            "--confirm-build",
        ],
        subprocess_runner=_runner,
    )
    expected_default = (caller_dir / f".{ctx.pkg}" / "state.db").resolve()
    assert rc_default == 1
    assert not expected_default.exists()
    assert str(expected_default) in _read_report(caller_dir / "work")["steps"]["oracle-parity"][
        "reason"
    ]


def test_oracle_parity_runs_in_order_and_stops_at_first_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ctx = _ctx()
    _set_env(monkeypatch, ctx)
    monkeypatch.setattr(
        SA,
        "load_skill_context",
        lambda _d=None: SimpleNamespace(
            **{**ctx.__dict__, "find_dbt_executable": lambda: "/opt/dbt/bin/dbt"}
        ),
    )
    files = _make_parity_files(tmp_path)
    work_dir = tmp_path / "work"

    seen: list[tuple[list[str], dict[str, str]]] = []
    val_ok = json.dumps({"status" if ctx.pkg == "inf2dbt" else "overall": "PASS"})
    rec_ok = json.dumps({"status": "PASS"} if ctx.pkg == "inf2dbt" else {"passed": True})
    st_ok = json.dumps({"ledger_integrity": "OK", "failing": []})

    def _pass_runner(
        cmd: list[str], _cwd: Path, env: dict[str, str]
    ) -> subprocess.CompletedProcess[str]:
        seen.append((cmd, env))
        assert SECRET_PW not in " ".join(cmd)
        if "validate" in cmd:
            return _ok_proc(cmd, val_ok)
        if cmd[0] == "/opt/dbt/bin/dbt":
            assert env["DBT_SEND_ANONYMOUS_USAGE_STATS"] == "false"
            assert env["DO_NOT_TRACK"] == "1"
            return _ok_proc(cmd, "ok")
        if "reconcile" in cmd:
            return _ok_proc(cmd, rec_ok)
        return _ok_proc(cmd, st_ok)

    rc = SA.main(_parity_args(work_dir, files), subprocess_runner=_pass_runner)
    assert rc == 0
    assert [c[0] for c in [x[0] for x in seen]][1] == "/opt/dbt/bin/dbt"
    assert ["validate", "build", "reconcile", "status"] == [
        next(tok for tok in cmd if tok in ("validate", "build", "reconcile", "status"))
        for cmd, _ in seen
    ]
    step = _read_report(work_dir)["steps"]["oracle-parity"]
    assert step["status"] == "PASS"
    assert step["reconcile_config_sha256"] and len(step["reconcile_config_sha256"]) == 64

    seen.clear()

    def _fail_build(
        cmd: list[str], _cwd: Path, _env: dict[str, str]
    ) -> subprocess.CompletedProcess[str]:
        seen.append((cmd, {}))
        if "validate" in cmd:
            return _ok_proc(cmd, val_ok)
        return subprocess.CompletedProcess(cmd, 1, "", "dbt error")

    rc_fail = SA.main(_parity_args(work_dir, files), subprocess_runner=_fail_build)
    assert rc_fail == 1
    assert len(seen) == 2
    substeps = _read_report(work_dir)["steps"]["oracle-parity"]["details"]["substeps"]
    assert substeps == {
        "validate": "PASS",
        "dbt_build": "FAIL",
        "reconcile": "NOT_RUN",
        "status": "NOT_RUN",
    }

    seen.clear()

    def _broken_status(
        cmd: list[str], _cwd: Path, _env: dict[str, str]
    ) -> subprocess.CompletedProcess[str]:
        seen.append((cmd, {}))
        if "validate" in cmd:
            return _ok_proc(cmd, val_ok)
        if cmd[0] == "/opt/dbt/bin/dbt":
            return _ok_proc(cmd, "ok")
        if "reconcile" in cmd:
            return _ok_proc(cmd, rec_ok)
        return _ok_proc(cmd, json.dumps({"ledger_integrity": "BROKEN", "failing": []}))

    assert SA.main(_parity_args(work_dir, files), subprocess_runner=_broken_status) == 1
    assert (
        _read_report(work_dir)["steps"]["oracle-parity"]["details"]["substeps"]["status"] == "FAIL"
    )


def test_report_exit_codes_and_fail_replaces_pass(tmp_path: Path) -> None:
    ctx = _ctx()
    work_dir = tmp_path / "work"
    assert SA.main(["report", "--work-dir", str(work_dir)], skill_dir=SKILL_DIR) == 1

    for step in ("gateway-accept", "oracle-smoke"):
        SA._write_step_result(ctx, work_dir, step, "PASS", "ok")
    assert SA.main(["report", "--work-dir", str(work_dir)], skill_dir=SKILL_DIR) == 1

    SA._write_step_result(ctx, work_dir, "oracle-parity", "PASS", "ok")
    assert SA.main(["report", "--work-dir", str(work_dir)], skill_dir=SKILL_DIR) == 0

    SA._write_step_result(ctx, work_dir, "oracle-smoke", "FAIL", "regressed")
    assert SA.main(["report", "--work-dir", str(work_dir)], skill_dir=SKILL_DIR) == 1

    (work_dir / "report.json").write_text("{not-json", encoding="utf-8")
    assert SA.main(["report", "--work-dir", str(work_dir)], skill_dir=SKILL_DIR) == 1


def test_key_hash_scan_ignores_the_synthetic_source_hash(tmp_path: Path) -> None:
    ctx = SA.load_skill_context(SKILL_DIR)
    path = tmp_path / "recorded_x.yml"
    path.write_text(f"a: {'d' * 64}\n", encoding="utf-8")
    kwargs = {"api_key": "k", "base_url": None, "allowed_hosts": [], "deny_terms": []}
    assert "key_hash" not in {k for _, _, k in SA.scan_cassettes(ctx, [path], **kwargs)[0]}
    path.write_text(f"a: {KEY_HASH}\n", encoding="utf-8")
    assert "key_hash" in {k for _, _, k in SA.scan_cassettes(ctx, [path], **kwargs)[0]}
