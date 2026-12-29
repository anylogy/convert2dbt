"""ODI packages that run several mappings: one proposal and DAG for each mapping, and a package
DAG that starts them in step order."""

from __future__ import annotations

import io
import json
import shutil
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from signing_helpers import presigned_approve
from test_issue23_odi_package_dag import _Registry, run_odi_dag
from test_issue23_odi_package_dag import airflow_stubs as airflow_stubs

from odi2dbt.cli import main
from odi2dbt.convert.package_dag import build_package_dag_file, package_dag_diagnostics
from odi2dbt.core.approval import compute_plan_sha256
from odi2dbt.ingest.normalizer import ingest_odi_corpus
from odi2dbt.ingest.package_guard import validate_odi_document
from odi2dbt.ingest.xml_loader import load_odi_xml
from odi2dbt.models.ir import PackageIR, PackageStepIR
from odi2dbt.models.proposal import HierarchyProposal


@dataclass(frozen=True)
class Step:
    """One package step; ``mapping`` is a position in the mapping list, from 1."""

    name: str
    mapping: int | None = None
    ok: int | None = None
    ko: int | None = None
    type: str = "M"
    spec: str | None = None


# (mapping name, source table, target table)
A = ("MAP_A", "SRC_A", "TGT_A")
B = ("MAP_B", "SRC_B", "TGT_B")
C = ("MAP_C", "SRC_C", "TGT_C")
IN_ORDER = [Step("MAP_A", 1, ok=2), Step("MAP_B", 2, ok=3), Step("MAP_C", 3)]


def _obj(cls: str, **fields: object) -> str:
    body = "".join(
        f'<Field name="{k}" type="java.lang.String"><![CDATA[{v}]]></Field>'
        for k, v in fields.items()
        if v is not None
    )
    return f'<Object class="com.sunopsis.dwg.dbobj.{cls}">{body}</Object>'


def _mapping_objects(idx: int, name: str, source: str, target: str, tables: dict[str, int]) -> list[str]:
    def _id(n: int) -> int:
        return idx * 100 + n

    out = [
        _obj("SnpMapping", IMapping=idx, Name=name, IFolder=1, IsReusable="N", GlobalId=f"g-{name}"),
        _obj("SnpDeploySpec", IDeploySpec=_id(1), IOwnerMapping=idx, Name="Physical"),
        _obj(
            "SnpPhyNode", IPhyNode=_id(1), IOwnerDs=_id(1), Name=target, IMapComp=_id(2), ITgtCompKm=50
        ),
        _obj("SnpMapConn", IMapConn=idx, IOwnerMapping=idx, IStartMapCp=_id(1), IEndMapCp=_id(2)),
        _obj("SnpMapExpr", IMapExpr=idx, IOwnerMapAttr=_id(2), Txt=f"{source}.ID"),
    ]
    for n, table, cp, direction in ((1, source, "OUTPUT1", "O"), (2, target, "INPUT1", "I")):
        out += [
            _obj("SnpMapRef", IMapRef=_id(n), IRefId=tables[table], RefType="SnpTable"),
            _obj(
                "SnpMapComp",
                IMapComp=_id(n),
                IOwnerMapping=idx,
                Name=table,
                TypeName="DATASTORE",
                IMapRef=_id(n),
            ),
            _obj("SnpMapCp", IMapCp=_id(n), IOwnerMapComp=_id(n), Name=cp, Direction=direction),
            _obj(
                "SnpMapAttr", IMapAttr=_id(n), IOwnerMapCp=_id(n), Name="ID", SourceDt="NUMBER", Length=10
            ),
        ]
    return out


def write_export(
    path: Path,
    mappings: list[tuple[str, str, str]],
    packages: dict[str, list[Step]],
) -> Path:
    """An ODI export where ``Step.ok``/``Step.ko`` name steps by position in their package."""
    tables: dict[str, int] = {}
    for _name, source, target in mappings:
        for table in (source, target):
            tables.setdefault(table, len(tables) + 1)
    objs = [
        _obj("SnpProject", IProject=1, ProjectCode="DW", ProjectName="DW"),
        _obj("SnpFolder", IFolder=1, FolderName="SALES", IProject=1),
        _obj("SnpModel", IMod=1, ModName="DWH", CodMod="DWH"),
        _obj("SnpTrt", ITrt=50, TrtName="IKM Oracle Insert", TrtType="KI"),
        _obj("SnpUserExit", IUe=1, ITrt=50, UeName="TRUNCATE_TARGET_TABLE", ShortValue="true"),
    ]
    for table, i in tables.items():
        objs += [
            _obj("SnpTable", ITable=i, TableName=table, IMod=1),
            _obj("SnpCol", ICol=i, ColName="ID", ITable=i, SourceDt="NUMBER", Longc=10),
        ]
    for idx, spec in enumerate(mappings, start=1):
        objs += _mapping_objects(idx, *spec, tables)
    for pkg_id, (pkg_name, steps) in enumerate(packages.items(), start=1):
        objs.append(_obj("SnpPackage", IPackage=pkg_id, PackName=pkg_name, IFolder=1))
        for n, step in enumerate(steps, start=1):
            objs.append(
                _obj(
                    "SnpStep",
                    IPackage=pkg_id,
                    IStep=pkg_id * 1000 + n,
                    Nno=n,
                    StepName=step.name,
                    StepType=step.type,
                    IMapping=step.mapping,
                    IDeploySpec=step.spec or (step.mapping * 100 + 1 if step.mapping else None),
                    OkNextStep=pkg_id * 1000 + step.ok if step.ok else None,
                    KoNextStep=pkg_id * 1000 + step.ko if step.ko else None,
                )
            )
    path.write_text(
        '<?xml version="1.0" encoding="UTF-8"?><SunopsisExport>' + "".join(objs) + "</SunopsisExport>",
        encoding="utf-8",
    )
    return path


# --- ingest -----------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("steps", "code", "text"),
    [
        ([Step("Refresh", type="VR")], "ODI-ING-005", "0 mapping steps"),
        (
            [Step("MAP_A", 1, ok=2), Step("MAP_X", 99)],
            "ODI-ING-005",
            "step 'MAP_X' references IMapping=99",
        ),
        (
            [Step("first", 1, ok=2), Step("again", 1, spec="999")],
            "ODI-ING-005",
            "several steps with different deployment specs",
        ),
        ([Step("MAP_A", 1), Step("MAP_B", 2)], "ODI-ING-016", "2 entry steps (MAP_A, MAP_B)"),
        ([Step("MAP_A", 1, ok=2), Step("MAP_B", 2, ko=1)], "ODI-ING-016", "loop"),
        (
            [Step("MAP_A", 1, ok=2), Step("PRC_X", type="T", ok=3), Step("MAP_B", 2)],
            "ODI-ING-016",
            "'PRC_X' has type 'T'",
        ),
    ],
)
def test_guard_rejects_a_package_whose_order_or_content_is_unclear(
    tmp_path: Path, steps: list[Step], code: str, text: str
) -> None:
    guard = validate_odi_document(
        load_odi_xml(write_export(tmp_path / "x.xml", [A, B], {"PKG": steps}))
    )
    assert not guard.accepted
    assert [d.code for d in guard.diagnostics] == [code]
    assert text in guard.diagnostics[0].message


def test_guard_rejects_only_the_packages_with_a_problem(tmp_path: Path) -> None:
    xml = write_export(
        tmp_path / "x.xml",
        [A, B, C],
        {
            "PKG_BAD": [Step("MAP_A", 1, ok=2), Step("PRC_X", type="T")],
            "PKG_GOOD": [Step("MAP_B", 2, ok=2), Step("MAP_C", 3)],
        },
    )
    corpus = ingest_odi_corpus([xml])
    assert [p.package_name for p in corpus.packages] == ["PKG_GOOD"]
    assert sorted(m.mapping_name for m in corpus.mappings) == ["MAP_B", "MAP_C"]
    errors = [d for d in corpus.diagnostics if d.severity == "ERROR"]
    assert [d.code for d in errors] == ["ODI-ING-016"]
    assert "Mappings left out with this package: MAP_A." in errors[0].message


def test_a_mapping_that_two_packages_run_is_rejected_with_both(tmp_path: Path) -> None:
    xml = write_export(
        tmp_path / "x.xml",
        [A, B],
        {"P1": [Step("MAP_A", 1, ok=2), Step("MAP_B", 2)], "P2": [Step("MAP_A", 1)]},
    )
    guard = validate_odi_document(load_odi_xml(xml))
    assert not guard.accepted
    assert all("is run by 2 packages (P1, P2)" in d.message for d in guard.diagnostics)


def test_package_ir_keeps_every_mapping_step(tmp_path: Path) -> None:
    xml = write_export(
        tmp_path / "x.xml", [A, B, C], {"PKG": [Step("Refresh", type="VR", ok=2), Step("a", 1, ok=3), Step("b", 2)]}
    )
    corpus = ingest_odi_corpus([xml])
    (pkg,) = corpus.packages
    assert pkg.multi_mapping and pkg.mapping_name == ""
    assert [(s.name, s.mapping_name, s.mapping_folder_name) for s in pkg.steps] == [
        ("Refresh", None, None),
        ("a", "MAP_A", "SALES"),
        ("b", "MAP_B", "SALES"),
    ]
    assert {m.mapping_name: m.package_name for m in corpus.mappings} == {
        "MAP_A": "PKG",
        "MAP_B": "PKG",
        "MAP_C": None,
    }
    assert "ODI-ING-020" in {d.code for d in corpus.diagnostics}


def test_identical_copies_of_one_export_are_kept_once(tmp_path: Path) -> None:
    one = write_export(tmp_path / "one.xml", [A, B, C], {"PKG": IN_ORDER})
    shutil.copy(one, tmp_path / "two.xml")
    corpus = ingest_odi_corpus([one, tmp_path / "two.xml"])
    assert (len(corpus.mappings), len(corpus.packages)) == (3, 1)
    assert "ODI-ING-015" not in {d.code for d in corpus.diagnostics}


# --- package DAG --------------------------------------------------------------------------------


def _step(sid: int, mapping: str | None, ok: int | None = None, ko: int | None = None) -> PackageStepIR:
    return PackageStepIR(
        step_id=str(sid),
        name=mapping or f"VAR_{sid}",
        step_type="MAPPING" if mapping else "VARIABLE",
        mapping_name=mapping,
        mapping_folder_name="SALES" if mapping else None,
        ok_next_step=str(ok) if ok else None,
        ko_next_step=str(ko) if ko else None,
    )


def _package(*steps: PackageStepIR) -> PackageIR:
    return PackageIR(
        source_file="x.xml",
        source_sha256="a" * 64,
        folder_name="SALES",
        package_name="PKG",
        mapping_name="",
        multi_mapping=True,
        steps=list(steps),
    )


DAG_IDS = {("sales", f"map_{x}"): f"odi_map_{x}" for x in "abc"}


def test_package_dag_starts_the_mapping_dags_in_step_order(airflow_stubs: _Registry) -> None:
    # Steps are stored in another order than they run.
    pkg = _package(_step(3, "MAP_C"), _step(1, "MAP_A", ok=2), _step(2, "MAP_B", ok=3))
    content = build_package_dag_file(pkg, DAG_IDS).content
    states, executed = run_odi_dag(content, airflow_stubs)
    started = [airflow_stubs.nodes[n].kwargs["trigger_dag_id"] for n in executed]
    assert started == ["odi_map_a", "odi_map_b", "odi_map_c"]
    assert states["__dag_run__"] == "success"
    for node in airflow_stubs.nodes.values():
        assert node.kwargs["wait_for_completion"] is True
        assert node.kwargs["fail_when_dag_is_paused"] is True

    first = executed[0]
    states, executed = run_odi_dag(content, airflow_stubs, outcomes={first: "failed"})
    assert executed == [first]
    assert states["__dag_run__"] == "failed"


def test_package_dag_runs_the_ko_branch_after_a_failed_mapping(airflow_stubs: _Registry) -> None:
    pkg = _package(_step(1, "MAP_A", ok=2, ko=3), _step(2, "MAP_B"), _step(3, "MAP_C"))
    content = build_package_dag_file(pkg, DAG_IDS).content
    states, _ = run_odi_dag(content, airflow_stubs)
    assert (states["step_2_map_b"], states["step_3_map_c"]) == ("success", "skipped")
    assert states["__dag_run__"] == "success"

    states, _ = run_odi_dag(content, airflow_stubs, outcomes={"step_1_map_a": "failed"})
    assert (states["step_2_map_b"], states["step_3_map_c"]) == ("upstream_failed", "success")
    assert states["__dag_run__"] == "success"

    states, _ = run_odi_dag(content, airflow_stubs, outcomes={"step_2_map_b": "failed"})
    assert states["__dag_run__"] == "failed"


def test_variable_step_fails_until_it_is_implemented(airflow_stubs: _Registry) -> None:
    pkg = _package(_step(1, None, ok=2), _step(2, "MAP_A", ok=3), _step(3, "MAP_B"))
    states, executed = run_odi_dag(build_package_dag_file(pkg, DAG_IDS).content, airflow_stubs)
    assert executed == ["step_1_var_1"]
    assert states["__dag_run__"] == "failed"


def test_every_mapping_of_a_run_gets_the_same_run_id() -> None:
    from jinja2 import Environment

    pkg = _package(_step(1, "MAP_A", ok=2), _step(2, "MAP_B"))
    content = build_package_dag_file(pkg, DAG_IDS, run_id_var="odi_sess_no").content
    line = next(ln for ln in content.splitlines() if ln.startswith("MAPPING_RUN_CONF = "))
    ns: dict[str, Any] = {}
    exec(line, ns)

    class _Run:
        def __init__(self, conf: dict[str, Any] | None) -> None:
            from datetime import UTC, datetime

            self.conf = conf
            self.run_after = datetime(2026, 1, 1, tzinfo=UTC)

    template = Environment().from_string(ns["MAPPING_RUN_CONF"])
    assert json.loads(template.render(dag_run=_Run(None))) == {"odi_sess_no": 1767225600}
    assert json.loads(template.render(dag_run=_Run({"odi_sess_no": 0, "x": "y"}))) == {
        "odi_sess_no": 0,
        "x": "y",
    }
    with pytest.raises(ValueError, match="run_id_var"):
        build_package_dag_file(pkg, DAG_IDS, run_id_var="x') }}")


def test_package_dag_is_refused_for_a_loop() -> None:
    pkg = _package(_step(1, "MAP_A", ok=2), _step(2, "MAP_B", ok=1))
    assert [d.code for d in package_dag_diagnostics(pkg)] == ["ODI-DAG-001"]
    with pytest.raises(ValueError, match="loop|cycle"):
        build_package_dag_file(pkg, DAG_IDS)


# --- command line -------------------------------------------------------------------------------


class Work:
    """One working folder and the commands that run in it."""

    def __init__(self, root: Path) -> None:
        self.ir, self.proposals, self.dbt = root / "ir", root / "proposals", root / "dbt"
        self.db = root / "state.db"

    def run(self, *argv: str) -> tuple[int, dict[str, Any]]:
        out = io.StringIO()
        with redirect_stdout(out), redirect_stderr(io.StringIO()):
            db = [] if argv[0] == "verify-drift" else ["--state-db", str(self.db)]
            rc = main([*argv, *db, "--format", "json"])
        return rc, json.loads(out.getvalue() or "{}")

    def ingest_and_propose(self, xml: Path) -> dict[str, Any]:
        rc, out = self.run("ingest", "--input", str(xml), "--out-ir", str(self.ir))
        assert rc == 0, out
        rc, out = self.run(
            "propose", "--ir-dir", str(self.ir), "--out-proposal", str(self.proposals),
            "--target-dialect", "duckdb",
        )
        assert rc == 0, out
        return out

    def approve(self, proposal: Path | None = None) -> None:
        argv = ["approve", "--ir-dir", str(self.ir), "--proposal", str(proposal or self.proposals)]
        rc, out = self.run(*presigned_approve([*argv, "--state-db", str(self.db)]))
        assert rc == 0, out

    def convert(self, proposal: Path | None = None, *extra: str) -> tuple[int, dict[str, Any]]:
        return self.run(
            "convert", "--proposal", str(proposal or self.proposals), "--ir-dir", str(self.ir),
            "--target-dialect", "duckdb", "--dbt-dir", str(self.dbt), "--mode", "deterministic",
            "--packages-mode", "local", *extra,
        )

    @property
    def package_dag(self) -> Path:
        return self.dbt / "airflow" / "dags" / "dag_package_pkg_sales.py"


@pytest.fixture()
def work(tmp_path: Path) -> Work:
    work = Work(tmp_path)
    work.ingest_and_propose(
        write_export(tmp_path / "x.xml", [A, B, C], {"PKG_SALES": IN_ORDER})
    )
    return work


def _codes(out: dict[str, Any]) -> set[str]:
    return {d["code"] for d in out["diagnostics"]}


def test_convert_writes_one_dag_per_mapping_and_the_package_dag(
    work: Work, airflow_stubs: _Registry
) -> None:
    assert len(list(work.proposals.glob("*.yml"))) == 3
    prop = HierarchyProposal.from_yaml(next(work.proposals.glob("*map_b*.yml")))
    assert (prop.unit_name, prop.package_name) == ("MAP_B", "PKG_SALES")
    assert prop.package_dag_path == "airflow/dags/dag_package_pkg_sales.py"
    assert len(prop.package_steps) == 3
    markdown = prop.to_markdown_tree()
    assert "## Package Order" in markdown and "1. " + prop.package_steps[0] in markdown

    work.approve()
    rc, out = work.convert()
    assert rc == 0, out["diagnostics"]
    assert {c["status"] for c in out["conversions"]} == {"CONVERTED"}
    dags = {p.name for p in work.package_dag.parent.glob("dag_*.py")}
    assert {"dag_map_a.py", "dag_map_b.py", "dag_map_c.py", "dag_package_pkg_sales.py"} <= dags

    _, executed = run_odi_dag(work.package_dag.read_text(encoding="utf-8"), airflow_stubs)
    started = [airflow_stubs.nodes[n].kwargs["trigger_dag_id"] for n in executed]
    for dag_id, name in zip(started, "abc", strict=True):
        mapping_dag = (work.package_dag.parent / f"dag_map_{name}.py").read_text(encoding="utf-8")
        assert f'"{dag_id}"' in mapping_dag or f"'{dag_id}'" in mapping_dag

    # A second run changes nothing, and the package DAG is not reported as stale or drifted.
    rc, out = work.convert()
    assert rc == 0 and out["files_written"] == 0
    rc, drift = work.run("verify-drift", "--dbt-dir", str(work.dbt), "--ir-dir", str(work.ir))
    assert rc == 0, drift


def test_propose_package_plans_every_mapping_of_the_package(work: Work, tmp_path: Path) -> None:
    out_dir = tmp_path / "one_package"
    rc, out = work.run(
        "propose", "--ir-dir", str(work.ir), "--package", "PKG_SALES",
        "--out-proposal", str(out_dir), "--target-dialect", "duckdb",
    )
    assert rc == 0, out
    assert len(list(out_dir.glob("*.yml"))) == 3


def test_package_dag_waits_until_every_mapping_is_converted(work: Work) -> None:
    first, second, third = sorted(work.proposals.glob("*.yml"))
    work.approve(first)
    _, out = work.convert(first)
    (diag,) = [d for d in out["diagnostics"] if d["code"] == "ODI-DAG-004"]
    assert "2 of its mappings have no DAG" in diag["message"]
    assert not work.package_dag.exists()

    work.approve(second)
    work.approve(third)
    _, out = work.convert(second)
    assert "MAP_C (not converted)" in next(
        d["message"] for d in out["diagnostics"] if d["code"] == "ODI-DAG-004"
    )
    # The last one completes the package, although it is converted alone.
    rc, out = work.convert(third)
    assert rc == 0 and "ODI-DAG-004" not in _codes(out)
    assert work.package_dag.is_file()


def test_package_dag_follows_a_separate_dags_folder(work: Work, tmp_path: Path) -> None:
    work.approve()
    rc, out = work.convert(None, "--airflow-dags-dir", str(tmp_path / "airflow_home"))
    assert rc == 0, out["diagnostics"]
    assert list((tmp_path / "airflow_home").rglob("dag_package_pkg_sales.py"))
    assert not work.package_dag.exists()


def test_two_packages_with_one_file_name_do_not_overwrite_each_other(tmp_path: Path) -> None:
    work = Work(tmp_path)
    maps = [A, B, C, ("MAP_D", "SRC_D", "TGT_D")]
    packages = {
        "PKG SALES": [Step("MAP_A", 1, ok=2), Step("MAP_B", 2)],
        "PKG_SALES": [Step("MAP_C", 3, ok=2), Step("MAP_D", 4)],
    }
    work.ingest_and_propose(write_export(tmp_path / "x.xml", maps, packages))
    work.approve()
    rc, out = work.convert()
    assert rc != 0 and "ODI-GEN-008" in _codes(out)
    assert not work.package_dag.exists()


def test_validate_reports_a_package_dag_whose_mapping_dag_is_gone(work: Work) -> None:
    work.approve()
    work.convert()
    argv = ("validate", "--dbt-dir", str(work.dbt), "--ir-dir", str(work.ir), "--target-dialect", "duckdb")
    _, out = work.run(*argv)
    assert "ODI-VAL-011" not in _codes(out)
    (work.package_dag.parent / "dag_map_b.py").unlink()
    rc, out = work.run(*argv)
    assert rc != 0 and "ODI-VAL-011" in _codes(out)


def test_assess_warns_when_a_later_step_reads_what_an_earlier_step_loads(tmp_path: Path) -> None:
    work = Work(tmp_path)
    reads_a = ("MAP_B", "TGT_A", "TGT_B")
    work.ingest_and_propose(
        write_export(
            tmp_path / "x.xml", [A, reads_a], {"PKG": [Step("MAP_A", 1, ok=2), Step("MAP_B", 2)]}
        )
    )
    _, out = work.run("assess", "--ir-dir", str(work.ir))
    (diag,) = [d for d in out["diagnostics"] if d["code"] == "ODI-ASM-013"]
    assert "TGT_A (loaded by 'MAP_A')" in diag["message"]


def test_plan_hash_of_a_single_mapping_package_ignores_the_new_fields(work: Work) -> None:
    prop = HierarchyProposal.from_yaml(next(work.proposals.glob("*map_a*.yml")))
    single = prop.model_copy(update={"package_dag_path": None, "package_steps": []})
    old = single.model_dump(mode="json")
    del old["package_dag_path"], old["package_steps"]
    assert compute_plan_sha256(single) == compute_plan_sha256(old)
    assert compute_plan_sha256(prop) != compute_plan_sha256(single)
