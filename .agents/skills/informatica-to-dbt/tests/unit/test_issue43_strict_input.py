from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import pytest
import yaml
from pydantic import ValidationError
from signing_helpers import approve_proposal_file, cli_approve

from inf2dbt.cli import build_parser, main
from inf2dbt.convert.dbt_packages import check_project_packages
from inf2dbt.core import (
    SUPPORTED_DIALECTS,
    DuplicateKeyError,
    load_yaml_strict,
    parse_strict_bool,
    validate_override_usage,
)
from inf2dbt.ingest.normalizer import normalize_bundles
from inf2dbt.ingest.splitter import split_powermart_xml, write_ir_directory
from inf2dbt.ingest.xml_loader import load_powermart_xml
from inf2dbt.models.config import (
    LlmGatewayConfig,
    OverridesConfig,
    ProjectConfig,
    ReconcileConfig,
)
from inf2dbt.models.diagnostics import EmittedFile
from inf2dbt.models.proposal import (
    HierarchyProposal,
    OffloadTaskSpec,
    ProposedModel,
    SelectorSpec,
)
from inf2dbt.propose.hierarchy_planner import (
    load_overrides,
    load_proposals,
    plan_corpus_hierarchies,
    write_proposal_yaml,
)
from inf2dbt.reconcile.query_builder import (
    PartitionWindow,
    ReconcileSuiteConfig,
    TableReconcileSpec,
    ThresholdRule,
    load_reconcile_config,
)
from inf2dbt.validate.static_validator import validate_emitted_files


def _ingest_employees(tmp_path: Path, employees_xml_path: Path) -> tuple[Path, Path]:
    ir_dir = tmp_path / "ir"
    state_db = tmp_path / "state.db"
    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(employees_xml_path))])
    write_ir_directory(ir_dir, corpus.mappings, corpus.workflows, corpus.mapplets)
    return ir_dir, state_db


def _approve_all(prop_dir: Path, *, overrides: OverridesConfig | None = None) -> None:
    for pf in sorted(prop_dir.glob("*.yml")):
        approve_proposal_file(pf, overrides=overrides)


def test_duplicate_key_error_is_value_error_and_rejects_all_depths(tmp_path: Path) -> None:
    assert issubclass(DuplicateKeyError, ValueError)

    assert load_yaml_strict("") is None
    assert load_yaml_strict("a: 1\nb:\n  c: 2\n") == {"a": 1, "b": {"c": 2}}
    merged = load_yaml_strict("base: &base\n  x: 1\n  y: 2\nchild:\n  <<: *base\n  y: 3\n")
    assert merged["child"] == {"x": 1, "y": 3}

    with pytest.raises(DuplicateKeyError, match="Duplicate YAML key 'a'"):
        load_yaml_strict("a: 1\na: 2\n")

    with pytest.raises(DuplicateKeyError, match="Duplicate YAML key 'abs_tol'"):
        load_yaml_strict(
            "tables:\n"
            "  - model_name: m1\n"
            "    threshold_columns:\n"
            "      amt:\n"
            "        abs_tol: 0.01\n"
            "        abs_tol: 0.5\n"
        )

    with pytest.raises(DuplicateKeyError, match="Duplicate YAML key 'k'"):
        load_yaml_strict("nested: {k: 1, k: 2}\n")

    dup_file = tmp_path / "dup.yml"
    dup_file.write_text("foo: 1\nfoo: 2\n", encoding="utf-8")
    with pytest.raises(DuplicateKeyError, match=str(dup_file)):
        load_yaml_strict(dup_file)


def test_loaders_and_validators_reject_duplicate_yaml_keys(
    tmp_path: Path,
    employees_xml_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    bad_ov = tmp_path / "overrides.yml"
    bad_ov.write_text(
        "model_name_overrides:\n  dim_party: mart_a\n  dim_party: mart_b\n",
        encoding="utf-8",
    )
    with pytest.raises(DuplicateKeyError, match="dim_party"):
        load_overrides(bad_ov)

    bad_prop = tmp_path / "prop.yml"
    bad_prop.write_text(
        "workflow_name: wf_x\napproval_status: PROPOSED\napproval_status: APPROVED\n",
        encoding="utf-8",
    )
    with pytest.raises(DuplicateKeyError, match="approval_status"):
        load_proposals(bad_prop)

    bad_rec = tmp_path / "reconcile.yml"
    bad_rec.write_text(
        "engine: duckdb\ntables:\n  - model_name: m\n    source_table: s\n"
        "    target_table: t\n    target_table: t2\n",
        encoding="utf-8",
    )
    with pytest.raises(DuplicateKeyError, match="target_table"):
        load_reconcile_config(bad_rec)

    report = validate_emitted_files(
        [
            EmittedFile(
                relative_path=Path("models/marts/hr/_hr__models.yml"),
                content="version: 2\nmodels:\n  - name: m\n    name: m2\n",
                file_kind="schema_yml",
            )
        ],
        target_dialect="postgres",
        schema_freeze=False,
    )
    assert not report.passed
    assert any(
        d.code == "INF-VAL-003" and "Duplicate YAML key" in d.message for d in report.diagnostics
    )

    pkg_root = tmp_path / "dbt_pkg"
    pkg_root.mkdir()
    (pkg_root / "packages.yml").write_text(
        "packages:\n  - local: vendor/dbt_utils\npackages:\n  - local: vendor/audit_helper\n",
        encoding="utf-8",
    )
    problems = check_project_packages(pkg_root, packages_mode="local")
    assert any("DuplicateKeyError" in p for p in problems), problems

    ir_dir, state_db = _ingest_employees(tmp_path, employees_xml_path)
    rc_app = cli_approve(
        main,
        [
            "approve",
            "--proposal",
            str(bad_prop),
            "--state-db",
            str(state_db),
        ],
        principal="alice",
    )
    err = capsys.readouterr().err
    assert rc_app == 1
    assert "Duplicate YAML key" in err

    rc_prop = main(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--overrides",
            str(bad_ov),
            "--out-proposal",
            str(tmp_path / "out_prop"),
            "--state-db",
            str(state_db),
        ]
    )
    err_prop = capsys.readouterr().err
    assert rc_prop == 1
    assert "Duplicate YAML key" in err_prop


@pytest.mark.parametrize("raw", ["true", "True", " TRUE ", "1", "yes", "YES", "y", "Y"])
def test_parse_strict_bool_accepts_true_values(raw: str) -> None:
    assert parse_strict_bool(raw, flag="--schema-freeze") is True


@pytest.mark.parametrize("raw", ["false", "False", " FALSE ", "0", "no", "NO", "n", "N"])
def test_parse_strict_bool_accepts_false_values(raw: str) -> None:
    assert parse_strict_bool(raw, flag="--schema-freeze") is False


@pytest.mark.parametrize("raw", ["ture", "flase", "2", "", "  ", "on", "off", "yup", "nope"])
def test_parse_strict_bool_rejects_typos_and_unknown_values(raw: str) -> None:
    with pytest.raises(ValueError, match="--schema-freeze"):
        parse_strict_bool(raw, flag="--schema-freeze")


@pytest.mark.parametrize("subcmd", ["convert", "validate"])
def test_cli_schema_freeze_rejects_typo_ture(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    subcmd: str,
) -> None:
    argv = [subcmd, "--target-dialect", "postgres", "--dbt-dir", str(tmp_path / "dbt")]
    if subcmd == "convert":
        argv.extend(["--proposal", str(tmp_path / "prop.yml")])
    argv.extend(["--schema-freeze", "ture"])
    with pytest.raises(SystemExit) as exc_info:
        main(argv)
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "--schema-freeze" in err
    assert "ture" in err


def test_proposal_models_forbid_extra_keys_and_declare_issue44_fields(tmp_path: Path) -> None:
    prop = HierarchyProposal(
        proposal_id="prop_wf_x",
        workflow_name="wf_x",
        folder_name="HR",
        approval_status="APPROVED",
        source_sha256="a" * 64,
        plan_sha256="b" * 64,
        overrides_sha256="c" * 64,
        approved_by="alice.reviewer",
        approved_at="2026-12-13T10:00:00+00:00",
        approval_note="LGTM",
        models=[
            ProposedModel(
                model_name="dim_x",
                layer="marts",
                relative_path=Path("models/marts/hr/dim_x.sql"),
                materialization="table",
                source_mapping="m_x",
            )
        ],
    )
    saved = write_proposal_yaml(prop, tmp_path / "prop_wf_x.yml")
    reloaded = load_proposals(saved)[0]
    assert reloaded == prop
    assert reloaded.source_sha256 == "a" * 64
    assert reloaded.plan_sha256 == "b" * 64
    assert reloaded.overrides_sha256 == "c" * 64
    assert reloaded.approved_by == "alice.reviewer"
    assert reloaded.approved_at == "2026-12-13T10:00:00+00:00"
    assert reloaded.approval_note == "LGTM"

    with pytest.raises(ValidationError):
        HierarchyProposal.model_validate({"workflow_name": "wf_x", "approved_status": "APPROVED"})

    with pytest.raises(ValidationError):
        ProposedModel.model_validate(
            {
                "model_name": "dim_x",
                "layer": "marts",
                "relative_path": "models/marts/hr/dim_x.sql",
                "materialization": "table",
                "source_mapping": "m_x",
                "unknown_field": True,
            }
        )
    with pytest.raises(ValidationError):
        OffloadTaskSpec.model_validate(
            {
                "mapping_name": "m_off",
                "folder_name": "F",
                "reason": "VSAM",
                "manifest_path": "offload/wf.yml",
                "extra_opt": 1,
            }
        )
    with pytest.raises(ValidationError):
        SelectorSpec.model_validate({"name": "wf_x", "typo": "nope"})

    bad_yaml = tmp_path / "bad_prop.yml"
    bad_yaml.write_text("workflow_name: wf_x\nunknown_key: 123\n", encoding="utf-8")
    with pytest.raises(ValidationError):
        load_proposals(bad_yaml)


def test_reconcile_and_config_models_forbid_extra_keys(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(ValidationError):
        TableReconcileSpec.model_validate(
            {
                "model_name": "dim_x",
                "source_table": "s.dim_x",
                "target_table": "t.dim_x",
                "join_columms": ["id"],
            }
        )
    with pytest.raises(ValidationError):
        ReconcileSuiteConfig.model_validate({"engine": "duckdb", "parallel_deg": 4})
    with pytest.raises(ValidationError):
        ThresholdRule.model_validate({"abs_tolerance": 0.01})
    with pytest.raises(ValidationError):
        PartitionWindow.model_validate({"start": "2026-01-01", "end": "2026-01-02", "step": "day"})
    with pytest.raises(ValidationError):
        LlmGatewayConfig.model_validate({"base_url": "", "extra_flag": True})
    with pytest.raises(ValidationError):
        ReconcileConfig.model_validate({"engine": "duckdb", "unknown": 1})
    with pytest.raises(ValidationError):
        ProjectConfig.model_validate({"target_dialect": "postgres", "bogus": "x"})

    bad_cfg = tmp_path / "bad_reconcile.yml"
    bad_cfg.write_text(
        "engine: duckdb\ntables:\n  - model_name: dim_x\n"
        "    source_table: s.dim_x\n    target_table: t.dim_x\n"
        "    join_columms: [id]\n",
        encoding="utf-8",
    )
    with pytest.raises(ValidationError):
        load_reconcile_config(bad_cfg)

    rc = main(["reconcile", "--config", str(bad_cfg), "--state-db", str(tmp_path / "s.db")])
    err = capsys.readouterr().err
    assert rc == 1
    assert "join_columms" in err


def test_target_dialect_is_required_with_choices_on_convert_and_validate(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert SUPPORTED_DIALECTS == (
        "postgres",
        "duckdb",
        "oracle",
        "teradata",
        "spark",
        "trino",
        "tsql",
    )

    parser = build_parser()
    subparsers = next(a for a in parser._actions if isinstance(a, argparse._SubParsersAction))
    for cmd in ("convert", "validate"):
        td_action = next(
            a for a in subparsers.choices[cmd]._actions if "--target-dialect" in a.option_strings
        )
        assert td_action.required is True
        assert tuple(td_action.choices or ()) == SUPPORTED_DIALECTS

    with pytest.raises(SystemExit) as exc_conv:
        main(["convert", "--proposal", str(tmp_path / "p.yml"), "--dbt-dir", str(tmp_path / "d")])
    assert exc_conv.value.code == 2
    assert "--target-dialect" in capsys.readouterr().err

    with pytest.raises(SystemExit) as exc_val:
        main(["validate", "--dbt-dir", str(tmp_path / "d")])
    assert exc_val.value.code == 2
    assert "--target-dialect" in capsys.readouterr().err

    with pytest.raises(SystemExit) as exc_bad_conv:
        main(
            [
                "convert",
                "--proposal",
                str(tmp_path / "p.yml"),
                "--dbt-dir",
                str(tmp_path / "d"),
                "--target-dialect",
                "snowflake",
            ]
        )
    assert exc_bad_conv.value.code == 2
    assert "invalid choice" in capsys.readouterr().err

    with pytest.raises(SystemExit) as exc_bad_val:
        main(
            [
                "validate",
                "--dbt-dir",
                str(tmp_path / "d"),
                "--target-dialect",
                "bogus_sql",
            ]
        )
    assert exc_bad_val.value.code == 2
    assert "invalid choice" in capsys.readouterr().err


def test_not_run_exits_1_consistently_for_reconcile_and_validate(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cfg = tmp_path / "recon.yml"
    cfg.write_text(
        yaml.safe_dump(
            {
                "engine": "audit-helper-ext",
                "tables": [
                    {
                        "model_name": "dim_party",
                        "source_table": "legacy.dim_party",
                        "target_table": "main.dim_party",
                        "join_columns": ["party_id"],
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    rc_mode_a = main(
        [
            "reconcile",
            "--config",
            str(cfg),
            "--engine",
            "audit-helper-ext",
            "--out-dir",
            str(tmp_path / "out"),
            "--state-db",
            str(tmp_path / "state_a.db"),
            "--format",
            "json",
        ]
    )
    out_a = json.loads(capsys.readouterr().out)
    assert rc_mode_a == 1
    assert out_a["status"] == "NOT_RUN"

    monkeypatch.setattr("inf2dbt.reconcile.oracle_adapter.is_oracledb_available", lambda: False)
    rc_ora = main(
        [
            "reconcile",
            "--config",
            str(cfg),
            "--engine",
            "oracle",
            "--oracle-dsn",
            "exa.corp.internal:1521/DWH",
            "--state-db",
            str(tmp_path / "state_o.db"),
            "--format",
            "json",
        ]
    )
    out_o = json.loads(capsys.readouterr().out)
    assert rc_ora == 1
    assert out_o["status"] == "NOT_RUN"

    dbt_dir = tmp_path / "dbt_min"
    (dbt_dir / "models" / "marts").mkdir(parents=True)
    (dbt_dir / "models" / "marts" / "dim_x.sql").write_text("select 1 as id\n", encoding="utf-8")
    rc_val = main(
        [
            "validate",
            "--dbt-dir",
            str(dbt_dir),
            "--target-dialect",
            "postgres",
            "--schema-freeze",
            "true",
            "--state-db",
            str(tmp_path / "state_v.db"),
            "--format",
            "json",
        ]
    )
    out_v = json.loads(capsys.readouterr().out)
    assert rc_val == 1
    assert any(d["code"] == "INF-VAL-006" for d in out_v.get("diagnostics", []))


def test_validate_override_usage_unit_rules() -> None:
    valid_ov = OverridesConfig(
        schema_mappings={"HR_SRC": "hr", "Conversion_From_Infa": "hr_domain"},
        model_name_overrides={"dim_party": "mart_dim_party"},
        layer_overrides={"mart_dim_party": "marts"},
        materialization_overrides={"mart_dim_party": "incremental"},
        session_variants={"Conversion_From_Infa/m_employees_load": "s_m_employees_load"},
    )
    assert (
        validate_override_usage(
            valid_ov,
            known_models={"stg_hr__employees", "dim_party", "dim_departments"},
            known_folders={"Conversion_From_Infa"},
            known_dbdnames={"HR_SRC"},
            known_components={"Conversion_From_Infa/m_employees_load"},
        )
        == []
    )

    bad_ov = OverridesConfig(
        schema_mappings={"NO_SUCH_DB": "hr"},
        model_name_overrides={"dim_partty": "mart_dim_party"},
        layer_overrides={"mart_dim_party": "marts", "ghost_layer": "staging"},
        materialization_overrides={"ghost_mat": "table"},
        session_variants={"m_employees_load": "s_1"},
    )
    errs = validate_override_usage(
        bad_ov,
        known_models={"dim_party"},
        known_folders={"Conversion_From_Infa"},
        known_dbdnames={"HR_SRC"},
        known_components={"Conversion_From_Infa/m_employees_load"},
    )
    assert any("schema_mappings" in e and "NO_SUCH_DB" in e for e in errs), errs
    assert any("model_name_overrides" in e and "dim_partty" in e for e in errs), errs
    assert any("layer_overrides" in e and "mart_dim_party" in e for e in errs), errs
    assert any("layer_overrides" in e and "ghost_layer" in e for e in errs), errs
    assert any("materialization_overrides" in e and "ghost_mat" in e for e in errs), errs
    assert any("session_variants" in e and "m_employees_load" in e for e in errs), errs


@pytest.mark.parametrize(
    ("override_payload", "expected_fragment"),
    [
        ({"model_name_overrides": {"dim_party_typo": "mart_dim_party"}}, "dim_party_typo"),
        ({"layer_overrides": {"dim_party_typo": "intermediate"}}, "dim_party_typo"),
        ({"materialization_overrides": {"dim_party_typo": "incremental"}}, "dim_party_typo"),
        ({"schema_mappings": {"NONEXISTENT_DBD": "hr"}}, "NONEXISTENT_DBD"),
        ({"session_variants": {"Conversion_From_Infa/m_missing": "s_a"}}, "m_missing"),
    ],
)
def test_cli_propose_and_convert_reject_unmatched_override_keys(
    tmp_path: Path,
    employees_xml_path: Path,
    capsys: pytest.CaptureFixture[str],
    override_payload: dict[str, Any],
    expected_fragment: str,
) -> None:
    ir_dir, state_db = _ingest_employees(tmp_path, employees_xml_path)
    bad_ov = tmp_path / "bad_overrides.yml"
    bad_ov.write_text(yaml.safe_dump(override_payload, sort_keys=False), encoding="utf-8")

    prop_bad = tmp_path / "prop_bad"
    rc_prop = main(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--overrides",
            str(bad_ov),
            "--out-proposal",
            str(prop_bad),
            "--state-db",
            str(state_db),
        ]
    )
    err_prop = capsys.readouterr().err
    assert rc_prop == 1
    assert expected_fragment in err_prop
    assert not prop_bad.exists()

    prop_ok = tmp_path / "prop_ok"
    assert (
        main(
            [
                "propose",
                "--ir-dir",
                str(ir_dir),
                "--out-proposal",
                str(prop_ok),
                "--state-db",
                str(state_db),
            ]
        )
        == 0
    )
    _approve_all(prop_ok)
    capsys.readouterr()

    dbt_out = tmp_path / "dbt_out"
    rc_conv = main(
        [
            "convert",
            "--proposal",
            str(prop_ok),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "postgres",
            "--dbt-dir",
            str(dbt_out),
            "--overrides",
            str(bad_ov),
            "--state-db",
            str(state_db),
        ]
    )
    err_conv = capsys.readouterr().err
    assert rc_conv == 1
    assert expected_fragment in err_conv
    assert not dbt_out.exists()


def test_cli_propose_and_convert_accept_matched_overrides_round_trip(
    tmp_path: Path,
    employees_xml_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ir_dir, state_db = _ingest_employees(tmp_path, employees_xml_path)
    good_ov = tmp_path / "good_overrides.yml"
    good_ov.write_text(
        yaml.safe_dump(
            {
                "schema_mappings": {"Conversion_From_Infa": "hr_clean"},
                "model_name_overrides": {"dim_party": "mart_dim_party"},
                "layer_overrides": {"mart_dim_party": "marts"},
                "materialization_overrides": {"mart_dim_party": "incremental"},
                "session_variants": {"Conversion_From_Infa/m_employees_load": "s_m_employees_load"},
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    prop_dir = tmp_path / "prop"
    rc_prop = main(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--overrides",
            str(good_ov),
            "--out-proposal",
            str(prop_dir),
            "--state-db",
            str(state_db),
        ]
    )
    assert rc_prop == 0, capsys.readouterr().err
    _approve_all(prop_dir, overrides=load_overrides(good_ov))
    capsys.readouterr()

    dbt_dir = tmp_path / "dbt"
    main(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "postgres",
            "--dbt-dir",
            str(dbt_dir),
            "--overrides",
            str(good_ov),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    captured = capsys.readouterr()
    assert captured.err == ""
    assert (dbt_dir / "models" / "marts" / "hr_clean" / "mart_dim_party.sql").is_file()


def test_plan_corpus_hierarchies_rejects_unmatched_overrides_directly(
    employees_xml_path: Path,
) -> None:
    corpus = normalize_bundles([split_powermart_xml(load_powermart_xml(employees_xml_path))])
    bad = OverridesConfig(materialization_overrides={"does_not_exist": "table"})
    with pytest.raises(ValueError, match="does_not_exist"):
        plan_corpus_hierarchies(corpus.mappings, corpus.workflows, overrides=bad)
