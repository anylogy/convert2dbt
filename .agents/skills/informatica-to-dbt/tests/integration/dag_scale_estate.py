from __future__ import annotations

import copy
import io
import json
from contextlib import redirect_stdout
from pathlib import Path
from typing import Any

from inf2dbt.cli import main

REPO_ROOT = Path(__file__).resolve().parents[5]
TEMPLATE_XML = REPO_ROOT / "tests" / "fixtures" / "informatica" / "wf_m_employees_load.XML"
FOLDER = "Scale_Estate"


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
    (workflow_file,) = sorted((ir_dir / "workflows").glob("*.json"))
    return (
        json.loads(mapping_file.read_text(encoding="utf-8")),
        json.loads(workflow_file.read_text(encoding="utf-8")),
    )


def _workflow(tpl: dict[str, Any], name: str, mappings: list[str]) -> dict[str, Any]:
    (start,) = [t for t in tpl["tasks"] if t["task_type"] == "Start"]
    (session,) = [t for t in tpl["tasks"] if t["task_type"] == "Session"]
    wf = copy.deepcopy(tpl)
    wf.update(folder_name=FOLDER, workflow_name=name, variables={})
    wf["tasks"] = [copy.deepcopy(start)]
    wf["links"] = []
    previous = start["instance_name"]
    for mapping in mappings:
        task = copy.deepcopy(session)
        task.update(instance_name=f"s_{mapping}", mapping_name=mapping, session_name=f"s_{mapping}")
        wf["tasks"].append(task)
        wf["links"].append({"from_task": previous, "to_task": f"s_{mapping}", "condition": None})
        previous = f"s_{mapping}"
    return wf


def write_estate_ir(work_dir: Path, mappings: int, sources: int) -> Path:
    mapping_tpl, workflow_tpl = _template_ir(work_dir)
    ir_dir = work_dir / "ir"
    (ir_dir / "mappings").mkdir(parents=True)
    (ir_dir / "workflows").mkdir(parents=True)
    manifest: dict[str, Any] = {
        "ir_version": "1.0",
        "run_id": "run_scale_estate",
        "files_parsed": mappings,
        "files_rejected": 0,
        "mappings": [],
        "workflows": [],
        "mapplets": [],
    }
    names: list[str] = []
    for idx in range(mappings):
        name = f"m_scale_load_{idx:04d}"
        mapping = copy.deepcopy(mapping_tpl)
        mapping.update(folder_name=FOLDER, mapping_name=name, session_name=f"s_{name}")
        for node in mapping["nodes"]:
            if node["node_type"] == "Source Definition":
                node["transformation_name"] = f"Scale_Src_{idx % sources:04d}"
            elif node["node_type"] == "Target Definition":
                node["transformation_name"] = f"{node['transformation_name']}_{idx:04d}"
            for port in node["ports"]:
                if port["name"] == "dept_hash":
                    port["expression"] = "LENGTH(department_nm)"
        rel = f"mappings/{FOLDER.lower()}__{name}__{idx:08x}.json"
        (ir_dir / rel).write_text(json.dumps(mapping), encoding="utf-8")
        manifest["mappings"].append(
            {"artifact_id": f"{FOLDER}/{name}", "folder_name": FOLDER, "mapping_name": name,
             "path": rel}
        )
        names.append(name)
    groups: list[list[str]] = []
    pos = 0
    while pos < len(names):
        size = 1 if len(groups) % 2 == 0 else 2
        groups.append(names[pos : pos + size])
        pos += size
    for idx, group in enumerate(groups):
        name = f"wf_scale_{idx:04d}"
        rel = f"workflows/{FOLDER.lower()}__{name}__{idx:08x}.json"
        workflow = _workflow(workflow_tpl, name, group)
        (ir_dir / rel).write_text(json.dumps(workflow), encoding="utf-8")
        manifest["workflows"].append(
            {"artifact_id": f"{FOLDER}/{name}", "folder_name": FOLDER, "workflow_name": name,
             "path": rel}
        )
    (ir_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    return ir_dir


def propose_and_approve(ir_dir: Path, proposals_dir: Path, state_db: Path) -> None:
    from signing_helpers import approve_proposal_file

    rc = _quiet_main(
        ["propose", "--ir-dir", str(ir_dir), "--out-proposal", str(proposals_dir),
         "--state-db", str(state_db)]
    )
    assert rc == 0, "propose failed for the synthetic estate"
    for prop_file in sorted(proposals_dir.glob("*.yml")):
        approve_proposal_file(prop_file)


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
