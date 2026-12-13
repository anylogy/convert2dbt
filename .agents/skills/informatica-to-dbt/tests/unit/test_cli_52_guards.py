from __future__ import annotations

from pathlib import Path

import openai
import pytest
from gateway_replay import GATEWAY_HOST, GATEWAY_URL, replay_gateway
from signing_helpers import approve_proposal_file

import inf2dbt.cli as infa_cli
from inf2dbt.cli import main
from inf2dbt.ingest.splitter import write_ir_directory
from inf2dbt.models.ir import MappingIR, NodeIR, PortIR
from inf2dbt.propose.hierarchy_planner import plan_corpus_hierarchies, write_proposal_yaml

_HYBRID_FORCE_ERROR = (
    "--force cannot be combined with the hybrid auto-fix loop; fix human-edited files first."
)
_HUMAN_SENTINEL = "-- human-edited model\nselect 42 as keep_me\n"
_LITERAL = "10.99.88.77"


def _stateful_mapping() -> MappingIR:
    return MappingIR(
        source_file="stateful.xml",
        source_sha256="f" * 64,
        folder_name="FIN",
        mapping_name="m_fin_delta",
        nodes=[
            NodeIR(
                instance_name="exp_delta",
                transformation_name="exp_delta",
                node_type="Expression",
                attributes={"Filter Condition": f"host_ip = '{_LITERAL}'"},
                ports=[
                    PortIR(name="acct_id", datatype="integer", port_type="INPUT"),
                    PortIR(
                        name="v_diff",
                        datatype="decimal",
                        port_type="LOCAL VARIABLE",
                        expression="amount - v_prev",
                    ),
                    PortIR(
                        name="v_prev",
                        datatype="decimal",
                        port_type="LOCAL VARIABLE",
                        expression="amount",
                    ),
                ],
            ),
            NodeIR(
                instance_name="fct_delta",
                transformation_name="fct_delta",
                node_type="Target Definition",
                ports=[
                    PortIR(name="acct_id", datatype="integer", port_type="INPUT"),
                    PortIR(name="o_delta", datatype="decimal", port_type="INPUT"),
                    PortIR(name="source_host", datatype="string", port_type="INPUT"),
                ],
            ),
        ],
    )


def _setup_approved_project(tmp_path: Path) -> dict[str, Path]:
    ir_dir = tmp_path / "ir"
    prop_dir = tmp_path / "prop"
    dbt_dir = tmp_path / "dbt"
    state_db = tmp_path / "state.db"
    mapping = _stateful_mapping()
    write_ir_directory(ir_dir, [mapping], [])
    prop = plan_corpus_hierarchies([mapping], [], ir_dir=ir_dir)[0]
    approve_proposal_file(write_proposal_yaml(prop, prop_dir), ir_dir=ir_dir)
    return {"ir": ir_dir, "prop": prop_dir, "dbt": dbt_dir, "state": state_db}


def _hybrid_base_args(paths: dict[str, Path], *extra: str) -> list[str]:
    return [
        "convert",
        "--proposal",
        str(paths["prop"]),
        "--ir-dir",
        str(paths["ir"]),
        "--target-dialect",
        "postgres",
        "--dbt-dir",
        str(paths["dbt"]),
        "--mode",
        "hybrid",
        "--llm-base-url",
        GATEWAY_URL,
        "--allowed-api-hosts",
        GATEWAY_HOST,
        "--state-db",
        str(paths["state"]),
        "--format",
        "json",
        *extra,
    ]


def test_convert_hybrid_force_with_fix_loop_refused_without_overwriting(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths = _setup_approved_project(tmp_path)
    human_file = paths["dbt"] / "models" / "marts" / "fin" / "fct_delta.sql"
    human_file.parent.mkdir(parents=True)
    human_file.write_text(_HUMAN_SENTINEL, encoding="utf-8")

    gateway = replay_gateway(monkeypatch, [])
    rc = main(_hybrid_base_args(paths, "--max-fix-attempts", "2", "--force"))
    captured = capsys.readouterr()

    assert rc == 1
    assert captured.out == ""
    assert captured.err.strip() == f"error: {_HYBRID_FORCE_ERROR}"
    assert gateway.requests == []
    assert human_file.read_text(encoding="utf-8") == _HUMAN_SENTINEL
    assert [p.relative_to(paths["dbt"]) for p in paths["dbt"].rglob("*") if p.is_file()] == [
        Path("models/marts/fin/fct_delta.sql")
    ]
    assert not paths["state"].exists()


def test_convert_hybrid_force_allowed_when_max_fix_attempts_zero(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths = _setup_approved_project(tmp_path)
    human_file = paths["dbt"] / "models" / "marts" / "fin" / "fct_delta.sql"
    human_file.parent.mkdir(parents=True)
    human_file.write_text(_HUMAN_SENTINEL, encoding="utf-8")

    gateway = replay_gateway(monkeypatch, "stateful_convert")
    monkeypatch.setattr(infa_cli, "find_dbt_executable", lambda _e=None: None)
    rc = main(_hybrid_base_args(paths, "--max-fix-attempts", "0", "--force"))
    captured = capsys.readouterr()

    assert rc == 0
    assert captured.err == ""
    assert len(gateway.requests) == 1 and gateway.remaining == 0 and gateway.unexpected == []
    rewritten = human_file.read_text(encoding="utf-8")
    assert "keep_me" not in rewritten
    assert "o_delta" in rewritten
    assert _LITERAL in rewritten


def test_convert_packages_mode_hub_refused_without_allow_external_egress(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths = _setup_approved_project(tmp_path)
    rc = main(
        [
            "convert",
            "--proposal",
            str(paths["prop"]),
            "--ir-dir",
            str(paths["ir"]),
            "--target-dialect",
            "postgres",
            "--dbt-dir",
            str(paths["dbt"]),
            "--packages-mode",
            "hub",
            "--state-db",
            str(paths["state"]),
        ]
    )
    captured = capsys.readouterr()

    assert rc == 1
    assert captured.out == ""
    assert "--packages-mode hub" in captured.err
    assert "--allow-external-egress" in captured.err
    assert not paths["dbt"].exists()
    assert not paths["state"].exists()


def test_convert_packages_mode_hub_allowed_with_allow_external_egress(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths = _setup_approved_project(tmp_path)
    gateway = replay_gateway(monkeypatch, "stateful_convert")
    monkeypatch.setattr(infa_cli, "find_dbt_executable", lambda _e=None: None)
    monkeypatch.setenv("LLM_ALLOW_EXTERNAL_EGRESS", "1")
    rc = main(_hybrid_base_args(paths, "--packages-mode", "hub", "--allow-external-egress"))
    captured = capsys.readouterr()

    assert rc == 0
    assert captured.err == ""
    assert len(gateway.requests) == 1 and gateway.remaining == 0 and gateway.unexpected == []
    packages_yml = (paths["dbt"] / "packages.yml").read_text(encoding="utf-8")
    assert "package: dbt-labs/dbt_utils" in packages_yml
    assert not (paths["dbt"] / "vendor" / "dbt_packages").exists()


@pytest.mark.parametrize(
    ("env_timeout", "extra_args", "expected_timeout"),
    [
        (None, [], 120.0),
        ("45", [], 45.0),
        ("45", ["--llm-timeout", "15"], 15.0),
    ],
)
def test_convert_llm_timeout_honors_env_and_cli_override(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    env_timeout: str | None,
    extra_args: list[str],
    expected_timeout: float,
) -> None:
    paths = _setup_approved_project(tmp_path)
    if env_timeout is None:
        monkeypatch.delenv("LLM_TIMEOUT_SECONDS", raising=False)
    else:
        monkeypatch.setenv("LLM_TIMEOUT_SECONDS", env_timeout)

    gateway = replay_gateway(monkeypatch, "stateful_convert")
    replayed_client = openai.DefaultHttpxClient
    observed_timeouts: list[object] = []

    def _recording_client(*args: object, **kwargs: object) -> object:
        observed_timeouts.append(kwargs.get("timeout"))
        return replayed_client(*args, **kwargs)

    monkeypatch.setattr(openai, "DefaultHttpxClient", _recording_client)
    monkeypatch.setattr(infa_cli, "find_dbt_executable", lambda _e=None: None)

    rc = main(_hybrid_base_args(paths, *extra_args))
    captured = capsys.readouterr()

    assert rc == 0
    assert captured.err == ""
    assert len(gateway.requests) == 1 and gateway.remaining == 0 and gateway.unexpected == []
    assert observed_timeouts == [expected_timeout]
