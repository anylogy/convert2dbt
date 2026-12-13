from __future__ import annotations

import copy
import io
import json
from contextlib import redirect_stdout
from pathlib import Path
from typing import Any

from odi2dbt.cli import main

REPO_ROOT = Path(__file__).resolve().parents[5]
TEMPLATE_XML = REPO_ROOT / "tests" / "fixtures" / "odi" / "odi_pkg_single_mapping.xml"


def _quiet_main(argv: list[str]) -> int:
    with redirect_stdout(io.StringIO()):
        return main(argv)


def _template_ir(work_dir: Path) -> tuple[dict[str, Any], dict[str, Any]]:
    ir_dir = work_dir / "template_ir"
    rc = _quiet_main(
        ["ingest", "--input", str(TEMPLATE_XML), "--out-ir", str(ir_dir),
         "--state-db", str(work_dir / "template_state.db")]
    )
    assert rc == 0, "ingest of the template export failed"
    (mapping_file,) = sorted((ir_dir / "mappings").glob("*.json"))
    (package_file,) = sorted((ir_dir / "packages").glob("*.json"))
    return (
        json.loads(mapping_file.read_text(encoding="utf-8")),
        json.loads(package_file.read_text(encoding="utf-8")),
    )


def write_estate_ir(work_dir: Path, mappings: int, sources: int) -> Path:
    mapping_tpl, package_tpl = _template_ir(work_dir)
    ir_dir = work_dir / "ir"
    (ir_dir / "mappings").mkdir(parents=True)
    (ir_dir / "packages").mkdir(parents=True)
    (ir_dir / "reusable_mappings").mkdir(parents=True)
    mapping_files: list[str] = []
    package_files: list[str] = []
    for idx in range(mappings):
        mapping_name = f"MAP_LOAD_{idx:04d}"
        package_name = f"PKG_LOAD_{idx:04d}"
        folder = f"SCALE_FOLDER_{idx % 8:02d}"
        mapping = copy.deepcopy(mapping_tpl)
        mapping.update(
            folder_name=folder,
            package_name=package_name,
            mapping_name=mapping_name,
            mapping_id=str(100000 + idx),
            global_id=f"00000000-0000-4000-8000-{idx:012d}",
        )
        for comp in mapping["components"]:
            if comp["role"] == "SOURCE":
                comp["table_name"] = f"SCALE_SRC_{idx % sources:04d}"
            elif comp["role"] == "TARGET":
                comp["table_name"] = f"SCALE_TGT_{idx:04d}"
        package = copy.deepcopy(package_tpl)
        package.update(
            folder_name=folder,
            package_name=package_name,
            mapping_name=mapping_name,
            mapping_folder_name=folder,
            global_id=f"00000000-0000-4000-9000-{idx:012d}",
        )
        for step in package["steps"]:
            step["name"] = mapping_name
            step["mapping_name"] = mapping_name
        stem = f"{folder}__{mapping_name}__{idx:08x}"
        (ir_dir / "mappings" / f"{stem}.json").write_text(json.dumps(mapping), encoding="utf-8")
        (ir_dir / "packages" / f"{stem}.json").write_text(json.dumps(package), encoding="utf-8")
        mapping_files.append(f"{stem}.json")
        package_files.append(f"{stem}.json")
    manifest = {
        "ir_version": "1.0",
        "run_id": "run_scale_estate",
        "files_parsed": mappings,
        "files_rejected": 0,
        "mappings": mapping_files,
        "reusable_mappings": [],
        "packages": package_files,
    }
    (ir_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    return ir_dir


def propose_and_approve(ir_dir: Path, proposals_dir: Path, state_db: Path) -> None:
    from signing_helpers import sign_proposal

    from odi2dbt.models.proposal import HierarchyProposal

    rc = _quiet_main(
        ["propose", "--ir-dir", str(ir_dir), "--target-dialect", "duckdb",
         "--out-proposal", str(proposals_dir), "--state-db", str(state_db)]
    )
    assert rc == 0, "propose failed for the synthetic estate"
    for prop_file in sorted(proposals_dir.glob("*.yml")):
        prop = HierarchyProposal.from_yaml(prop_file)
        prop = prop.model_copy(
            update={
                "models": [
                    m.model_copy(
                        update={
                            "review_blockers": [],
                            "materialization": (
                                "table" if m.materialization == "unresolved" else m.materialization
                            ),
                        }
                    )
                    for m in prop.models
                ]
            }
        )
        prop_file.write_text(sign_proposal(prop, ir_dir=ir_dir).to_yaml(), encoding="utf-8")


def convert(ir_dir: Path, proposals_dir: Path, state_db: Path, deploy_args: list[str]) -> str:
    out = io.StringIO()
    with redirect_stdout(out):
        rc = main(
            ["convert", "--proposal", str(proposals_dir), "--ir-dir", str(ir_dir),
             "--target-dialect", "duckdb", *deploy_args, "--mode", "deterministic",
             "--packages-mode", "local", "--schema-freeze", "true", "--state-db", str(state_db)]
        )
    assert rc == 0, f"convert failed for the synthetic estate (rc={rc}):\n{out.getvalue()[-4000:]}"
    return out.getvalue()
