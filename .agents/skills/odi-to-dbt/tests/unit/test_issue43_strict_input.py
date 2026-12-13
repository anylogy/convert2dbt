from __future__ import annotations

import argparse
import json
from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError
from signing_helpers import cli_approve

from odi2dbt.cli import build_parser, main
from odi2dbt.convert.dbt_packages import check_project_packages
from odi2dbt.convert.dialects import resolve_target_datatype
from odi2dbt.convert.expr_translator import _normalize_dialect, translate_odi_expression
from odi2dbt.core.strict_yaml import (
    SUPPORTED_DIALECTS,
    DuplicateKeyError,
    load_yaml_strict,
    normalize_dialect,
    parse_strict_bool,
    validate_override_usage,
)
from odi2dbt.ingest.var_parser import VariableStore
from odi2dbt.models.config import OverridesConfig, ProjectConfig, ReconcileConfig
from odi2dbt.models.ir import (
    AttributeIR,
    ComponentIR,
    ConnectionIR,
    CorpusManifest,
    KnowledgeModuleIR,
    MappingIR,
)
from odi2dbt.models.proposal import (
    HierarchyProposal,
    OffloadTask,
    ProposedModel,
    ProposedSelector,
    ProposedSnapshot,
)
from odi2dbt.propose.hierarchy_planner import proposal_filename
from odi2dbt.reconcile.query_builder import PartitionWindow
from odi2dbt.reconcile.runner import (
    ColumnThresholdConfig,
    ReconcileSuiteConfig,
    ReconcileTableConfig,
)
from odi2dbt.validate.offline_sql import sqlglot_dialect
from odi2dbt.validate.static_validator import validate_dbt_project_static


def _flow_control_mapping(
    mapping_name: str,
    *,
    folder_name: str = "SALES",
    target_name: str = "TGT_ORDERS",
    flow_control: bool = True,
) -> MappingIR:
    km_opts = {"TRUNCATE_TARGET_TABLE": "true"}
    if flow_control:
        km_opts["FLOW_CONTROL"] = "true"
    else:
        km_opts["FLOW_CONTROL"] = "false"
    return MappingIR(
        source_file=f"{mapping_name.lower()}.xml",
        source_sha256="a" * 64,
        project_name="PRJ_SALES",
        folder_name=folder_name,
        mapping_name=mapping_name,
        source_technologies=["ORACLE"],
        components=[
            ComponentIR(
                comp_id="1",
                name="SRC_ORDERS",
                comp_type="DATASTORE",
                role="SOURCE",
                model_name="RAW_SRC",
                table_name="ORDERS",
                attributes=[
                    AttributeIR(attr_id="1", name="ORDER_ID", datatype="NUMBER", length=10, is_pk=True, nullable=False),
                    AttributeIR(attr_id="2", name="AMOUNT", datatype="NUMBER", length=12, scale=2),
                ],
            ),
            ComponentIR(
                comp_id="2",
                name=target_name,
                comp_type="DATASTORE",
                role="TARGET",
                model_name="DW_TGT",
                table_name=target_name,
                attributes=[
                    AttributeIR(
                        attr_id="3",
                        name="ORDER_ID",
                        datatype="NUMBER",
                        length=10,
                        is_pk=True,
                        nullable=False,
                        expression="SRC_ORDERS.ORDER_ID",
                    ),
                    AttributeIR(
                        attr_id="4",
                        name="AMOUNT",
                        datatype="NUMBER",
                        length=12,
                        scale=2,
                        expression="SRC_ORDERS.AMOUNT",
                    ),
                ],
                knowledge_modules=[
                    KnowledgeModuleIR(km_type="IKM", name="IKM Oracle Insert", options=km_opts)
                ],
            ),
        ],
        connections=[ConnectionIR(from_comp="SRC_ORDERS", from_cp="O", to_comp=target_name, to_cp="I")],
    )


def _write_ir_corpus(tmp_path: Path, mappings: list[MappingIR]) -> Path:
    ir_dir = tmp_path / "ir"
    (ir_dir / "mappings").mkdir(parents=True)
    (ir_dir / "packages").mkdir(parents=True)
    names: list[str] = []
    for idx, m in enumerate(mappings):
        fname = f"m_{idx}_{m.mapping_name.lower()}.json"
        (ir_dir / "mappings" / fname).write_text(m.model_dump_json(indent=2), encoding="utf-8")
        names.append(fname)
    manifest = CorpusManifest(run_id="run_test", files_parsed=len(mappings), mappings=names)
    (ir_dir / "manifest.json").write_text(manifest.model_dump_json(indent=2), encoding="utf-8")
    return ir_dir


def test_load_yaml_strict_accepts_valid_str_and_path(tmp_path: Path) -> None:
    text = "a: 1\nnested:\n  b: [1, 2]\n  c: true\n"
    assert load_yaml_strict(text) == {"a": 1, "nested": {"b": [1, 2], "c": True}}
    yml = tmp_path / "ok.yml"
    yml.write_text(text, encoding="utf-8")
    assert load_yaml_strict(yml) == {"a": 1, "nested": {"b": [1, 2], "c": True}}
    assert load_yaml_strict("") is None


@pytest.mark.parametrize(
    "bad_yaml",
    [
        "a: 1\na: 2\n",
        "top:\n  dup: 1\n  dup: 2\n",
        "a:\n  b:\n    c:\n      k: 1\n      k: 2\n",
        "tables:\n  - model_name: m1\n    join_columns: [id]\n    join_columns: [id2]\n",
        "foo: 1\n'foo': 2\n",
        "1: a\ntrue: b\n",
        "child:\n  <<: {x: 1, x: 2}\n  y: 3\n",
    ],
    ids=[
        "top_level",
        "depth_2",
        "depth_4",
        "inside_sequence",
        "mixed_quoting",
        "int_bool_collision",
        "inline_merge_dup",
    ],
)
def test_load_yaml_strict_rejects_duplicate_keys_at_any_depth(tmp_path: Path, bad_yaml: str) -> None:
    assert issubclass(DuplicateKeyError, ValueError)
    with pytest.raises(DuplicateKeyError):
        load_yaml_strict(bad_yaml)

    p = tmp_path / "dup.yml"
    p.write_text(bad_yaml, encoding="utf-8")
    with pytest.raises(DuplicateKeyError, match=r"dup\.yml"):
        load_yaml_strict(p)


def test_load_yaml_strict_allows_valid_yaml_anchor_merge_override() -> None:
    text = "base: &base\n  a: 1\n  b: 2\nchild:\n  <<: *base\n  a: 99\n"
    parsed = load_yaml_strict(text)
    assert parsed["child"] == {"a": 99, "b": 2}


def test_all_config_proposal_reconcile_var_and_validator_loaders_reject_duplicate_keys(
    tmp_path: Path,
) -> None:
    ov = tmp_path / "overrides.yml"
    ov.write_text("model_name_overrides:\n  TGT: a\n  TGT: b\n", encoding="utf-8")
    with pytest.raises(DuplicateKeyError):
        OverridesConfig.load(ov, required=True)

    prop = tmp_path / "proposal.yml"
    prop.write_text(
        "proposal_id: p1\nartifact_id: F/M\nmapping_name: M\nfolder_name: F\n"
        "cosmos_dag_path: d.py\nstatus: PROPOSED\nstatus: APPROVED\n",
        encoding="utf-8",
    )
    with pytest.raises(DuplicateKeyError):
        HierarchyProposal.from_yaml(prop)

    rec = tmp_path / "reconcile.yml"
    rec.write_text(
        "engine: duckdb\ntables:\n  - model_name: m1\n    source_table: s\n"
        "    target_table: t\n    join_columns: [id]\n    join_columns: [id2]\n",
        encoding="utf-8",
    )
    with pytest.raises(DuplicateKeyError):
        ReconcileSuiteConfig.from_yaml(rec)

    var_yml = tmp_path / "vars.yml"
    var_yml.write_text("GLOBAL.X: '1'\nGLOBAL.X: '2'\n", encoding="utf-8")
    with pytest.raises(DuplicateKeyError):
        VariableStore().load_file(var_yml)

    proj = tmp_path / "dbt_proj"
    proj.mkdir()
    (proj / "dbt_project.yml").write_text("name: p\nname: p2\n", encoding="utf-8")
    (proj / "packages.yml").write_text("packages: []\npackages: []\n", encoding="utf-8")
    pkg_problems = check_project_packages(proj)
    assert any("DuplicateKeyError" in p for p in pkg_problems)
    rep = validate_dbt_project_static(proj, target_dialect="duckdb", schema_freeze=False, explain=False)
    assert not rep.passed
    assert any(d.code == "ODI-VAL-003" and "Duplicate YAML key" in d.message for d in rep.diagnostics)


def test_approve_cli_rejects_duplicate_keys_in_proposal(tmp_path: Path) -> None:
    prop = tmp_path / "dup_prop.yml"
    prop.write_text(
        "proposal_id: p1\nartifact_id: F/M\nmapping_name: M\nfolder_name: F\n"
        "cosmos_dag_path: d.py\nstatus: PROPOSED\nstatus: APPROVED\n",
        encoding="utf-8",
    )
    with pytest.raises(DuplicateKeyError):
        cli_approve(main,["approve", "--proposal", str(prop), "--state-db", str(tmp_path / "s.db")], principal="alice")


def test_proposal_models_forbid_extra_fields_and_support_issue44_seal_fields(tmp_path: Path) -> None:
    with pytest.raises(ValidationError):
        ProposedModel(
            layer="marts",
            model_name="m",
            relative_path="models/marts/f/m.sql",
            materialization="table",
            typo_field="oops",
        )
    with pytest.raises(ValidationError):
        ProposedSnapshot(
            snapshot_name="s",
            relative_path="snapshots/f/s.sql",
            target_component="T",
            extra_key=1,
        )
    with pytest.raises(ValidationError):
        OffloadTask(
            task_name="t",
            engine="dlt",
            source_component="S",
            reason="r",
            manifest_path="m.yml",
            unknown_opt=True,
        )
    with pytest.raises(ValidationError):
        ProposedSelector(name="s", description="d", extra="x")

    bad_prop_yml = tmp_path / "bad_prop.yml"
    bad_prop_yml.write_text(
        yaml.safe_dump(
            {
                "proposal_id": "p1",
                "artifact_id": "F/M",
                "mapping_name": "M",
                "folder_name": "F",
                "target_dialect": "duckdb",
                "cosmos_dag_path": "airflow/dags/dag_m.py",
                "misspelled_key": "ignored_before",
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValidationError, match="misspelled_key"):
        HierarchyProposal.from_yaml(bad_prop_yml)

    sealed = HierarchyProposal(
        proposal_id="p_sealed",
        artifact_id="F/M",
        mapping_name="M",
        folder_name="F",
        target_dialect="duckdb",
        source_sha256="1" * 64,
        plan_sha256="2" * 64,
        overrides_sha256="3" * 64,
        approved_by="alice",
        approved_at="2026-04-01T00:00:00+00:00",
        approval_note="Reviewed for wave 1",
        cosmos_dag_path="airflow/dags/dag_m.py",
    )
    out_yml = tmp_path / "sealed.yml"
    out_yml.write_text(sealed.to_yaml(), encoding="utf-8")
    reloaded = HierarchyProposal.from_yaml(out_yml)
    assert reloaded.plan_sha256 == "2" * 64
    assert reloaded.overrides_sha256 == "3" * 64
    assert reloaded.approved_by == "alice"
    assert reloaded.approved_at == "2026-04-01T00:00:00+00:00"
    assert reloaded.approval_note == "Reviewed for wave 1"


def test_reconcile_and_project_config_models_forbid_extra_fields(tmp_path: Path) -> None:
    bad_rec = tmp_path / "bad_reconcile.yml"
    bad_rec.write_text(
        yaml.safe_dump(
            {
                "engine": "duckdb",
                "tables": [
                    {
                        "model_name": "fct_orders",
                        "source_table": "src_orders",
                        "target_table": "tgt_orders",
                        "join_colums": ["order_id"],
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValidationError, match="join_colums"):
        ReconcileSuiteConfig.from_yaml(bad_rec)

    with pytest.raises(ValidationError):
        ReconcileSuiteConfig(unknown_suite_key="x")
    with pytest.raises(ValidationError):
        ReconcileTableConfig(
            model_name="m", source_table="s", target_table="t", extra_tbl="x"
        )
    with pytest.raises(ValidationError):
        ColumnThresholdConfig(abs_tolerance=0.1)
    with pytest.raises(ValidationError):
        PartitionWindow(start="2026-01-01", end="2026-01-02", bad_field="x")
    with pytest.raises(ValidationError):
        ReconcileConfig(bad_key="x")
    with pytest.raises(ValidationError):
        ProjectConfig(bad_key="x")


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("true", True),
        ("TRUE", True),
        (" True ", True),
        ("1", True),
        ("yes", True),
        ("Y", True),
        ("false", False),
        ("FALSE", False),
        (" False ", False),
        ("0", False),
        ("no", False),
        ("N", False),
    ],
)
def test_parse_strict_bool_accepts_canonical_values(raw: str, expected: bool) -> None:
    assert parse_strict_bool(raw, flag="--schema-freeze") is expected


@pytest.mark.parametrize("raw", ["ture", "flase", "", "  ", "maybe", "2", "on", "off", "tru"])
def test_parse_strict_bool_rejects_typos(raw: str) -> None:
    with pytest.raises(ValueError, match="--schema-freeze"):
        parse_strict_bool(raw, flag="--schema-freeze")


@pytest.mark.parametrize(
    "argv",
    [
        ["propose", "--target-dialect", "duckdb", "--schema-freeze", "ture"],
        [
            "convert",
            "--proposal",
            "p.yml",
            "--dbt-dir",
            "dbt_out",
            "--target-dialect",
            "duckdb",
            "--schema-freeze",
            "ture",
        ],
        [
            "validate",
            "--dbt-dir",
            "dbt_out",
            "--target-dialect",
            "duckdb",
            "--schema-freeze",
            "ture",
        ],
    ],
    ids=["propose", "convert", "validate"],
)
def test_cli_schema_freeze_rejects_typos(argv: list[str], capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc_info:
        main(argv)
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "--schema-freeze" in err
    assert "ture" in err


def test_cli_parser_requires_target_dialect_with_supported_choices() -> None:
    parser = build_parser()
    subparsers = next(
        a for a in parser._actions if isinstance(a, argparse._SubParsersAction)
    )
    for cmd in ("propose", "convert", "validate"):
        sub = subparsers.choices[cmd]
        act = next(a for a in sub._actions if "--target-dialect" in a.option_strings)
        assert act.required is True
        assert tuple(act.choices or ()) == SUPPORTED_DIALECTS


@pytest.mark.parametrize(
    "argv",
    [
        ["propose", "--ir-dir", "ir"],
        ["convert", "--proposal", "p.yml", "--dbt-dir", "dbt_out"],
        ["validate", "--dbt-dir", "dbt_out"],
    ],
    ids=["propose_missing", "convert_missing", "validate_missing"],
)
def test_cli_omitting_target_dialect_fails(argv: list[str], capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc_info:
        main(argv)
    assert exc_info.value.code == 2
    assert "--target-dialect" in capsys.readouterr().err


@pytest.mark.parametrize(
    "argv",
    [
        ["propose", "--target-dialect", "not_a_dialect"],
        ["convert", "--proposal", "p.yml", "--dbt-dir", "dbt_out", "--target-dialect", "mysql"],
        ["validate", "--dbt-dir", "dbt_out", "--target-dialect", "bogus"],
    ],
    ids=["propose_unknown", "convert_unknown", "validate_unknown"],
)
def test_cli_unknown_target_dialect_fails(argv: list[str], capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc_info:
        main(argv)
    assert exc_info.value.code == 2
    assert "invalid choice" in capsys.readouterr().err


def test_dialect_normalization_is_fail_closed_everywhere() -> None:
    assert normalize_dialect("ORACLE") == "oracle"
    assert normalize_dialect("postgresql") == "postgres"
    assert normalize_dialect("sqlserver") == "tsql"
    for bad in ("unknown_db", "mysql", "", "   ", None):
        with pytest.raises(ValueError, match="Unsupported SQL dialect"):
            normalize_dialect(bad)
        with pytest.raises(ValueError, match="Unsupported SQL dialect"):
            _normalize_dialect(bad)
        with pytest.raises(ValueError, match="Unsupported SQL dialect"):
            sqlglot_dialect(bad)
    with pytest.raises(ValueError, match="Unsupported SQL dialect"):
        translate_odi_expression("NVL(A, 0)", source_dialect="oracle", target_dialect="unknown_db")
    with pytest.raises(ValueError, match="Unsupported SQL dialect"):
        resolve_target_datatype(AttributeIR(attr_id="1", name="X", datatype="VARCHAR2", length=10), "unknown_db")
    with pytest.raises(ValidationError, match="Unsupported SQL dialect"):
        ProjectConfig(target_dialect="unknown_db")


def test_ingest_and_validate_require_existing_overrides_file(tmp_path: Path) -> None:
    missing = tmp_path / "does_not_exist.yml"
    xml = tmp_path / "empty.xml"
    xml.write_text("<SunopsisExport/>", encoding="utf-8")

    with pytest.raises(FileNotFoundError, match="overrides file not found"):
        main(["ingest", "--input", str(xml), "--overrides", str(missing), "--state-db", str(tmp_path / "s.db")])

    dbt_dir = tmp_path / "dbt_proj"
    dbt_dir.mkdir()
    (dbt_dir / "dbt_project.yml").write_text("name: p\nprofile: p\n", encoding="utf-8")
    with pytest.raises(FileNotFoundError, match="overrides file not found"):
        main(
            [
                "validate",
                "--dbt-dir",
                str(dbt_dir),
                "--target-dialect",
                "duckdb",
                "--overrides",
                str(missing),
                "--state-db",
                str(tmp_path / "s.db"),
            ]
        )


def test_convert_refuses_target_dialect_mismatch_with_proposal(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    m = _flow_control_mapping("MAP_A", flow_control=False)
    ir_dir = _write_ir_corpus(tmp_path, [m])
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt_proj"
    state_db = tmp_path / "state.db"

    assert (
        main(
            [
                "propose",
                "--ir-dir",
                str(ir_dir),
                "--target-dialect",
                "duckdb",
                "--out-proposal",
                str(prop_dir),
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ]
        )
        == 0
    )
    capsys.readouterr()
    assert (
        cli_approve(main,
            [
                "approve", "--ir-dir", str(ir_dir),
                "--proposal",
                str(prop_dir),
                "--state-db",
                str(state_db),
                "--format",
                "json",
            ], principal="reviewer")
        == 0
    )
    capsys.readouterr()

    rc = main(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--dbt-dir",
            str(dbt_dir),
            "--target-dialect",
            "postgres",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    out = json.loads(capsys.readouterr().out)
    assert rc == 1
    assert out["result"] == "FAILED"
    assert out["files_written"] == 0
    assert any(
        d["code"] == "ODI-GEN-010" and "does not match proposal target_dialect" in d["message"]
        for d in out["diagnostics"]
    )
    assert not dbt_dir.exists() or list(dbt_dir.rglob("*.sql")) == []

    rc_ok = main(
        [
            "convert",
            "--proposal",
            str(prop_dir),
            "--ir-dir",
            str(ir_dir),
            "--dbt-dir",
            str(dbt_dir),
            "--target-dialect",
            "duckdb",
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    out_ok = json.loads(capsys.readouterr().out)
    assert rc_ok == 0, out_ok
    assert out_ok["result"] == "OK"


def test_validate_override_usage_unit_rules() -> None:
    known_kwargs = {
        "known_models": {"tgt_orders", "stg_raw_src__orders"},
        "known_folders": {"SALES"},
        "known_dbdnames": {"RAW_SRC"},
        "known_components": {"SALES/MAP_A/TGT_ORDERS", "SALES/MAP_B/TGT_ORDERS", "SALES/MAP_A/LKP_CUST"},
    }

    ok_ov = OverridesConfig(
        schema_overrides={"RAW_SRC": "raw"},
        model_name_overrides={"SALES/MAP_A/TGT_ORDERS": "fct_orders_a"},
        materialization_overrides={"tgt_orders": "table"},
        lookup_tiebreakers={"LKP_CUST": "CUST.ID DESC"},
        flow_control_acknowledged=["MAP_A::TGT_ORDERS"],
    )
    assert validate_override_usage(ok_ov, **known_kwargs) == []

    ambig_ov = OverridesConfig(flow_control_acknowledged=["TGT_ORDERS"])
    ambig_errs = validate_override_usage(ambig_ov, **known_kwargs)
    assert len(ambig_errs) == 1
    assert "<mapping>::<component>" in ambig_errs[0]
    assert "TGT_ORDERS" in ambig_errs[0]

    bad_ov = OverridesConfig(
        schema_overrides={"NO_SUCH_DBD": "raw"},
        model_name_overrides={"NO_SUCH_MODEL": "x"},
        materialization_overrides={"NO_SUCH_MAT": "table"},
        unique_key_overrides={"NO_SUCH_UK": ["ID"]},
        lookup_tiebreakers={"NO_SUCH_LKP": "ID ASC"},
        aggregate_overrides={"NO_SUCH_AGG": {"C": "MAX(X)"}},
        cdc_watermark_overrides={"NO_SUCH_CDC": "JRN_DATE"},
        unmapped_column_overrides={"NO_SUCH_UNM": {"C": "0"}},
        type_overrides={"NO_SUCH_TYPE": {"C": "integer"}},
        var_defaults={"NO_SUCH.VAR": "1"},
        refreshed_var_overrides={"NO_SUCH.REF_VAR": "rt_var"},
        flow_control_acknowledged=["NO_SUCH_FC"],
    )
    errs = validate_override_usage(bad_ov, **known_kwargs, known_variables={"SALES.LOAD_DATE"})
    assert len(errs) == 12
    for needle in (
        "schema_overrides",
        "model_name_overrides",
        "materialization_overrides",
        "unique_key_overrides",
        "lookup_tiebreakers",
        "aggregate_overrides",
        "cdc_watermark_overrides",
        "unmapped_column_overrides",
        "type_overrides",
        "var_defaults",
        "refreshed_var_overrides",
        "flow_control_acknowledged",
    ):
        assert any(needle in e for e in errs), f"Missing error for {needle}: {errs}"

    single_ov = OverridesConfig(flow_control_acknowledged=["TGT_ONLY"])
    assert (
        validate_override_usage(
            single_ov,
            known_models={"tgt_only"},
            known_folders={"SALES"},
            known_dbdnames={"RAW_SRC"},
            known_components={"SALES/MAP_ONLY/TGT_ONLY"},
        )
        == []
    )


def test_flow_control_acknowledged_requires_qualified_scoping_across_multiple_mappings(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    m_a = _flow_control_mapping("MAP_A", target_name="TGT_ORDERS", flow_control=True)
    m_b = _flow_control_mapping("MAP_B", target_name="TGT_ORDERS", flow_control=True)
    ir_dir = _write_ir_corpus(tmp_path, [m_a, m_b])
    prop_dir = tmp_path / "proposals"
    state_db = tmp_path / "state.db"

    ov_bare = tmp_path / "ov_bare.yml"
    ov_bare.write_text(yaml.safe_dump({"flow_control_acknowledged": ["TGT_ORDERS"]}), encoding="utf-8")
    with pytest.raises(ValueError, match=r"<mapping>::<component>"):
        main(
            [
                "propose",
                "--ir-dir",
                str(ir_dir),
                "--target-dialect",
                "duckdb",
                "--overrides",
                str(ov_bare),
                "--out-proposal",
                str(prop_dir),
                "--state-db",
                str(state_db),
            ]
        )

    ov_qual = tmp_path / "ov_qual.yml"
    ov_qual.write_text(yaml.safe_dump({"flow_control_acknowledged": ["MAP_A::TGT_ORDERS"]}), encoding="utf-8")
    rc = main(
        [
            "propose",
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            "--overrides",
            str(ov_qual),
            "--out-proposal",
            str(prop_dir),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    capsys.readouterr()
    assert rc == 0
    prop_a = HierarchyProposal.from_yaml(prop_dir / proposal_filename("SALES", "MAP_A"))
    prop_b = HierarchyProposal.from_yaml(prop_dir / proposal_filename("SALES", "MAP_B"))
    mart_a = next(pm for pm in prop_a.models if pm.layer == "marts")
    mart_b = next(pm for pm in prop_b.models if pm.layer == "marts")
    assert mart_a.review_blockers == []
    assert any("FLOW_CONTROL" in b for b in mart_b.review_blockers)


def test_unmatched_override_keys_fail_closed_in_propose_convert_and_validate(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    m = _flow_control_mapping("MAP_ONLY", target_name="TGT_ORDERS", flow_control=False)
    ir_dir = _write_ir_corpus(tmp_path, [m])
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt_proj"
    state_db = tmp_path / "state.db"

    bad_ov = tmp_path / "bad_ov.yml"
    bad_ov.write_text(
        yaml.safe_dump({"model_name_overrides": {"TYPO_TGT": "fct_orders"}}), encoding="utf-8"
    )

    with pytest.raises(ValueError, match="TYPO_TGT"):
        main(
            [
                "propose",
                "--ir-dir",
                str(ir_dir),
                "--target-dialect",
                "duckdb",
                "--overrides",
                str(bad_ov),
                "--out-proposal",
                str(prop_dir),
                "--state-db",
                str(state_db),
            ]
        )

    assert (
        main(
            [
                "propose",
                "--ir-dir",
                str(ir_dir),
                "--target-dialect",
                "duckdb",
                "--out-proposal",
                str(prop_dir),
                "--state-db",
                str(state_db),
            ]
        )
        == 0
    )
    capsys.readouterr()
    assert (
        cli_approve(main,
            [
                "approve", "--ir-dir", str(ir_dir),
                "--proposal",
                str(prop_dir),
                "--state-db",
                str(state_db),
            ], principal="reviewer")
        == 0
    )
    capsys.readouterr()

    with pytest.raises(ValueError, match="TYPO_TGT"):
        main(
            [
                "convert",
                "--proposal",
                str(prop_dir),
                "--ir-dir",
                str(ir_dir),
                "--dbt-dir",
                str(dbt_dir),
                "--target-dialect",
                "duckdb",
                "--overrides",
                str(bad_ov),
                "--state-db",
                str(state_db),
            ]
        )

    assert (
        main(
            [
                "convert",
                "--proposal",
                str(prop_dir),
                "--ir-dir",
                str(ir_dir),
                "--dbt-dir",
                str(dbt_dir),
                "--target-dialect",
                "duckdb",
                "--state-db",
                str(state_db),
            ]
        )
        == 0
    )
    capsys.readouterr()

    with pytest.raises(ValueError, match="TYPO_TGT"):
        main(
            [
                "validate",
                "--dbt-dir",
                str(dbt_dir),
                "--ir-dir",
                str(ir_dir),
                "--target-dialect",
                "duckdb",
                "--overrides",
                str(bad_ov),
                "--state-db",
                str(state_db),
            ]
        )


def test_not_run_exits_1_consistently_for_validate_reconcile_and_status(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    m = _flow_control_mapping("MAP_NR", target_name="TGT_ORDERS", flow_control=False)
    ir_dir = _write_ir_corpus(tmp_path, [m])
    prop_dir = tmp_path / "proposals"
    dbt_dir = tmp_path / "dbt_proj"
    state_db = tmp_path / "state.db"

    assert (
        main(
            [
                "propose",
                "--ir-dir",
                str(ir_dir),
                "--target-dialect",
                "duckdb",
                "--out-proposal",
                str(prop_dir),
                "--state-db",
                str(state_db),
            ]
        )
        == 0
    )
    capsys.readouterr()
    assert (
        cli_approve(main,
            [
                "approve", "--ir-dir", str(ir_dir),
                "--proposal",
                str(prop_dir),
                "--state-db",
                str(state_db),
            ], principal="reviewer")
        == 0
    )
    capsys.readouterr()
    assert (
        main(
            [
                "convert",
                "--proposal",
                str(prop_dir),
                "--ir-dir",
                str(ir_dir),
                "--dbt-dir",
                str(dbt_dir),
                "--target-dialect",
                "duckdb",
                "--state-db",
                str(state_db),
            ]
        )
        == 0
    )
    capsys.readouterr()

    rc_val = main(
        [
            "validate",
            "--dbt-dir",
            str(dbt_dir),
            "--ir-dir",
            str(ir_dir),
            "--target-dialect",
            "duckdb",
            "--dbt-executable",
            str(tmp_path / "no_such_dbt_bin"),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    val_out = json.loads(capsys.readouterr().out)
    assert rc_val == 1
    assert val_out["overall"] == "NOT_RUN"

    rc_st = main(["status", "--state-db", str(state_db), "--format", "json"])
    st_out = json.loads(capsys.readouterr().out)
    assert rc_st == 1
    assert any("NOT_RUN" in f for f in st_out["failing"])

    rec_cfg = tmp_path / "reconcile.yml"
    rec_cfg.write_text(
        yaml.safe_dump(
            {
                "engine": "audit-helper",
                "dbt_dir": str(dbt_dir),
                "tables": [
                    {
                        "model_name": "tgt_orders",
                        "source_table": "legacy.orders",
                        "target_table": "main.tgt_orders",
                        "join_columns": ["ORDER_ID"],
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    rc_rec = main(
        [
            "reconcile",
            "--config",
            str(rec_cfg),
            "--state-db",
            str(state_db),
            "--format",
            "json",
        ]
    )
    rec_out = json.loads(capsys.readouterr().out)
    assert rc_rec == 1
    assert rec_out["passed"] is False
    assert any(r["verdict"] == "NOT_RUN" for r in rec_out["results"])
