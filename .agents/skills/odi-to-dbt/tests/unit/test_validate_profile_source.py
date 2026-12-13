from __future__ import annotations

import json
from pathlib import Path

import pytest

from odi2dbt.cli import main


def _fake_dbt(tmp_path: Path) -> tuple[Path, Path]:
    log = tmp_path / "dbt-calls.log"
    exe = tmp_path / "bin" / "dbt"
    exe.parent.mkdir()
    exe.write_text(
        "#!/bin/sh\n"
        f'printf "%s\\n" "$*" >> "{log}"\n'
        'if [ "$1" = "--version" ]; then printf "Core:\\n  - installed: 1.12.8\\n"; fi\n'
        "exit 0\n",
        encoding="utf-8",
    )
    exe.chmod(0o755)
    return exe, log


def _project(root: Path) -> Path:
    (root / "models").mkdir(parents=True)
    (root / "dbt_project.yml").write_text(
        'name: "odi_migrated"\nversion: "1.0.0"\nconfig-version: 2\nprofile: "corporate_dwh"\n',
        encoding="utf-8",
    )
    return root


@pytest.fixture
def production_profile(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    dot_dbt = tmp_path / "home" / ".dbt"
    dot_dbt.mkdir(parents=True)
    (dot_dbt / "profiles.yml").write_text(
        "corporate_dwh:\n  target: prod\n  outputs:\n    prod:\n      type: oracle\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("DBT_PROFILES_DIR", str(dot_dbt))
    return dot_dbt


def _validate(tmp_path: Path, exe: Path, *extra: str) -> int:
    return main(
        [
            "validate", "--dbt-dir", str(_project(tmp_path / "dbt")),
            "--ir-dir", str(tmp_path / "no-ir"), "--target-dialect", "oracle", "--dbt-compile",
            "--dbt-executable", str(exe), "--state-db", str(tmp_path / "state.db"),
            "--format", "json", *extra,
        ]
    )  # fmt: skip


def test_validate_without_a_profile_source_never_runs_dbt(
    tmp_path: Path, production_profile: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    exe, log = _fake_dbt(tmp_path)
    rc = _validate(tmp_path, exe)
    out = json.loads(capsys.readouterr().out)

    assert rc == 1
    assert out["dbt_parse_status"] == "NOT_RUN"
    assert out["dbt_compile_status"] == "NOT_RUN"
    messages = " ".join(d["message"] for d in out["diagnostics"])
    assert "--offline-stubs" in messages and "--profiles-dir" in messages
    assert set(log.read_text(encoding="utf-8").splitlines()) == {"--version"}


def test_validate_passes_only_the_explicit_profiles_dir_to_dbt(
    tmp_path: Path, production_profile: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    exe, log = _fake_dbt(tmp_path)
    profiles = tmp_path / "validate-profiles"
    profiles.mkdir()
    (profiles / "profiles.yml").write_text("corporate_dwh:\n  target: uat\n", encoding="utf-8")

    _validate(tmp_path, exe, "--profiles-dir", str(profiles))
    out = json.loads(capsys.readouterr().out)

    assert out["dbt_parse_status"] == "PASS"
    assert out["dbt_compile_status"] == "PASS"
    dbt_runs = [c for c in log.read_text(encoding="utf-8").splitlines() if c != "--version"]
    assert [c.split()[0] for c in dbt_runs] == ["parse", "compile"]
    assert all(c.endswith(f"--profiles-dir {profiles.resolve()}") for c in dbt_runs)
    assert str(production_profile) not in log.read_text(encoding="utf-8")


def test_profiles_dir_without_profiles_yml_is_not_run(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    exe, log = _fake_dbt(tmp_path)
    empty = tmp_path / "empty-profiles"
    empty.mkdir()

    rc = _validate(tmp_path, exe, "--profiles-dir", str(empty))
    out = json.loads(capsys.readouterr().out)

    assert rc == 1
    assert out["dbt_parse_status"] == "NOT_RUN"
    assert any("has no profiles.yml" in d["message"] for d in out["diagnostics"])
    assert set(log.read_text(encoding="utf-8").splitlines()) == {"--version"}


def test_offline_stubs_and_profiles_dir_are_mutually_exclusive(tmp_path: Path) -> None:
    exe, _ = _fake_dbt(tmp_path)
    with pytest.raises(SystemExit) as exc:
        _validate(tmp_path, exe, "--offline-stubs", "--profiles-dir", str(tmp_path))
    assert exc.value.code == 2
