from __future__ import annotations

from pathlib import Path

import pytest
from gateway_replay import GATEWAY_HOST, GATEWAY_URL, replay_gateway
from test_fix_loop_scope import _convert_args, _make_project

import odi2dbt.cli as odi_cli
from odi2dbt.cli import main
from odi2dbt.convert.llm_engine import HybridLlmEngine


@pytest.mark.parametrize(
    ("env_timeout", "cli_extra", "expected_timeout"),
    [
        (None, (), 90.0),
        ("42.5", (), 42.5),
        ("42.5", ("--llm-timeout", "15"), 15.0),
    ],
    ids=["default_90s", "env_passthrough", "cli_overrides_env"],
)
def test_convert_hybrid_llm_timeout_env_and_cli_override(
    odi_fixtures_dir: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    env_timeout: str | None,
    cli_extra: tuple[str, ...],
    expected_timeout: float,
) -> None:
    paths = _make_project(odi_fixtures_dir, tmp_path, hybrid_route=True)
    if env_timeout is None:
        monkeypatch.delenv("LLM_TIMEOUT_SECONDS", raising=False)
    else:
        monkeypatch.setenv("LLM_TIMEOUT_SECONDS", env_timeout)

    constructed: list[HybridLlmEngine] = []
    real_engine = odi_cli.HybridLlmEngine

    def _capture_engine(*args: object, **kwargs: object) -> HybridLlmEngine:
        inst = real_engine(*args, **kwargs)
        constructed.append(inst)
        return inst

    monkeypatch.setattr(odi_cli, "HybridLlmEngine", _capture_engine)
    gateway = replay_gateway(monkeypatch, "join_mapping_convert")
    capsys.readouterr()

    rc = main(
        _convert_args(
            paths,
            "--mode",
            "hybrid",
            "--max-fix-attempts",
            "0",
            "--llm-base-url",
            GATEWAY_URL,
            "--allowed-api-hosts",
            GATEWAY_HOST,
            *cli_extra,
        )
    )
    capsys.readouterr()

    assert rc == 0
    assert len(gateway.requests) == 1 and gateway.remaining == 0 and gateway.unexpected == []
    assert len(constructed) == 1
    assert constructed[0].timeout == pytest.approx(expected_timeout)


def test_convert_hybrid_refuses_force_with_fix_loop(
    odi_fixtures_dir: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths = _make_project(odi_fixtures_dir, tmp_path, hybrid_route=True)
    gateway = replay_gateway(monkeypatch, [])
    capsys.readouterr()

    with pytest.raises(ValueError, match=r"--force cannot be combined with the hybrid auto-fix loop"):
        main(
            _convert_args(
                paths,
                "--mode",
                "hybrid",
                "--max-fix-attempts",
                "2",
                "--force",
                "--llm-base-url",
                GATEWAY_URL,
                "--allowed-api-hosts",
                GATEWAY_HOST,
            )
        )
    assert gateway.requests == []


def test_convert_hybrid_allows_force_when_fix_loop_disabled(
    odi_fixtures_dir: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths = _make_project(odi_fixtures_dir, tmp_path, hybrid_route=True)
    gateway = replay_gateway(monkeypatch, "join_mapping_convert")
    capsys.readouterr()

    rc = main(
        _convert_args(
            paths,
            "--mode",
            "hybrid",
            "--max-fix-attempts",
            "0",
            "--force",
            "--llm-base-url",
            GATEWAY_URL,
            "--allowed-api-hosts",
            GATEWAY_HOST,
        )
    )
    capsys.readouterr()

    assert rc == 0
    assert len(gateway.requests) == 1 and gateway.remaining == 0 and gateway.unexpected == []


def test_convert_refuses_packages_mode_hub_without_allow_external_egress(
    odi_fixtures_dir: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths = _make_project(odi_fixtures_dir, tmp_path, hybrid_route=False)
    packages_yml = paths["dbt"] / "packages.yml"
    before = packages_yml.read_text(encoding="utf-8")
    capsys.readouterr()

    with pytest.raises(ValueError, match=r"allow-external-egress"):
        main(_convert_args(paths, "--packages-mode", "hub"))

    assert packages_yml.read_text(encoding="utf-8") == before


def test_convert_allows_packages_mode_hub_with_allow_external_egress(
    odi_fixtures_dir: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = _make_project(odi_fixtures_dir, tmp_path, hybrid_route=False)
    capsys.readouterr()
    monkeypatch.setenv("LLM_ALLOW_EXTERNAL_EGRESS", "1")

    rc = main(_convert_args(paths, "--packages-mode", "hub", "--allow-external-egress"))
    capsys.readouterr()

    assert rc == 0
    packages_text = (paths["dbt"] / "packages.yml").read_text(encoding="utf-8")
    assert "dbt-labs/dbt_utils" in packages_text
