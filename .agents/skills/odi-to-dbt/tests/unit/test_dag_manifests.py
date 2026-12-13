from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from dag_slice_stubs import slice_file_name as stub_slice_file_name

try:
    from odi2dbt.convert.dbt_emitter import render_template
    from odi2dbt.core import dag_manifests as dm
except ImportError:
    from inf2dbt.convert.dbt_emitter import render_template
    from inf2dbt.core import dag_manifests as dm

PROJECT = "proj"


def _model(name: str, sql: str, *, deps: list[str], mat: str = "table", **extra: Any) -> dict:
    return {
        "name": name,
        "resource_type": extra.pop("resource_type", "model"),
        "package_name": PROJECT,
        "original_file_path": f"models/{name}.sql",
        "raw_code": sql,
        "config": {"materialized": mat},
        "depends_on": {"nodes": deps, "macros": []},
        "relation_name": f'"db"."main"."{name}"',
        **extra,
    }


def _test(name: str, parents: list[str]) -> dict:
    return {
        "name": name,
        "resource_type": "test",
        "package_name": PROJECT,
        "original_file_path": "models/schema.yml",
        "raw_code": "",
        "config": {"materialized": "test"},
        "depends_on": {"nodes": parents, "macros": []},
    }


class _Project:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.nodes: dict[str, dict] = {}
        self.sources = {
            "source.proj.raw.orders": {"relation_name": '"db"."raw"."orders"'},
            "source.proj.raw.items": {"relation_name": '"db"."raw"."items"'},
        }
        (root / "models").mkdir(parents=True)
        (root / "models" / "schema.yml").write_text("version: 2\n", encoding="utf-8")
        (root / "dbt_project.yml").write_text("name: proj\n", encoding="utf-8")

    def add(self, node: dict) -> str:
        uid = f"{node['resource_type']}.{PROJECT}.{node['name']}"
        self.nodes[uid] = node
        if node["resource_type"] in ("model", "snapshot"):
            path = self.root / node["original_file_path"]
            path.write_text(node["raw_code"] + "\n", encoding="utf-8")
        return uid

    def manifest(self) -> dict:
        return {
            "metadata": {"project_name": PROJECT, "dbt_version": "1.12.8"},
            "nodes": json.loads(json.dumps(self.nodes)),
            "sources": self.sources,
        }


@pytest.fixture
def project(tmp_path: Path) -> _Project:
    p = _Project(tmp_path / "dbt")
    p.add(_model("stg_orders", "select * from {{ source('raw', 'orders') }}",
                 deps=["source.proj.raw.orders"], mat="view"))
    p.add(_model("int_orders", "select * from {{ ref('stg_orders') }}",
                 deps=["model.proj.stg_orders"], mat="ephemeral"))
    p.add(_model("orders_mart", "select * from {{ ref('int_orders') }}",
                 deps=["model.proj.int_orders"]))
    p.add(_test("not_null_orders_mart_id", ["model.proj.orders_mart"]))
    return p


def _group(dag_id: str, group_id: str, models: list[str], reads: list[str]) -> dm.GroupSpec:
    return dm.GroupSpec(dag_id, group_id, tuple(models), tuple(reads), f"dag_{dag_id}.py")


def _meta(result: dm.SliceResult, dag_id: str, group_id: str) -> dict:
    return result.files[dm.slice_file_name(dag_id, group_id)][dm.SLICE_KEY]


def test_slice_holds_the_group_models_and_tests_and_joins_through_ephemeral(
    project: _Project,
) -> None:
    group = _group("odi_orders", "dbt_orders", ["orders_mart"], ["stg_orders"])
    result = dm.build_slices(project.manifest(), project.root, [group])
    assert result.problems == []
    data = result.files[dm.slice_file_name("odi_orders", "dbt_orders")]
    assert set(data["nodes"]) == {"model.proj.orders_mart", "test.proj.not_null_orders_mart_id"}
    assert data["nodes"]["model.proj.orders_mart"]["depends_on"]["nodes"] == [
        "model.proj.stg_orders"
    ]
    meta = data[dm.SLICE_KEY]
    staging = result.files[dm.SHARED_STAGING_FILE][dm.SLICE_KEY]
    assert meta["models"] == ["orders_mart"]
    assert meta["reads"] == {"stg_orders": staging["views"]["stg_orders"]}
    assert staging["held_back"] == {}
    assert set(meta["files"]) == {
        "dbt_project.yml", "models/orders_mart.sql", "models/int_orders.sql",
        "models/schema.yml", "models/stg_orders.sql",
    }
    assert set(staging["files"]) == {"dbt_project.yml", "models/stg_orders.sql"}


def test_ephemeral_model_with_tests_stays_so_its_tests_still_run(project: _Project) -> None:
    project.add(_test("not_null_int_orders_id", ["model.proj.int_orders"]))
    group = _group("odi_orders", "dbt_orders", ["orders_mart"], ["stg_orders"])
    result = dm.build_slices(project.manifest(), project.root, [group])
    assert result.problems == []
    nodes = result.files[dm.slice_file_name("odi_orders", "dbt_orders")]["nodes"]
    assert "model.proj.int_orders" in nodes
    assert "test.proj.not_null_int_orders_id" in nodes
    assert nodes["model.proj.orders_mart"]["depends_on"]["nodes"] == ["model.proj.int_orders"]


@pytest.mark.parametrize(
    ("models", "reads", "expected"),
    [
        (["missing_model"], ["stg_orders"], "missing_model is not a model or snapshot"),
        (["int_orders"], ["stg_orders"], "int_orders is ephemeral"),
        (["orders_mart"], [], "does not declare in reads"),
    ],
)
def test_group_fails_closed_on_unknown_ephemeral_or_undeclared_read(
    project: _Project, models: list[str], reads: list[str], expected: str
) -> None:
    groups = [_group("odi_orders", "dbt_orders", models, reads)]
    project.add(_model("items_mart", "select * from {{ ref('stg_orders') }}",
                       deps=["model.proj.stg_orders"]))
    groups.append(_group("odi_items", "dbt_items", ["items_mart"], ["stg_orders"]))
    result = dm.build_slices(project.manifest(), project.root, groups)
    meta = _meta(result, "odi_orders", "dbt_orders")
    assert any(expected in reason for reason in meta["blocked"]), meta
    assert "nodes" not in result.files[dm.slice_file_name("odi_orders", "dbt_orders")]
    assert _meta(result, "odi_items", "dbt_items").get("blocked") is None
    assert result.blocked_groups == 1


def test_a_model_built_by_two_dags_blocks_both(project: _Project) -> None:
    groups = [
        _group("dag_a", "dbt_a", ["orders_mart"], ["stg_orders"]),
        _group("dag_b", "dbt_b", ["orders_mart"], ["stg_orders"]),
    ]
    result = dm.build_slices(project.manifest(), project.root, groups)
    pairs = (("dag_a", "dbt_a", "dag_b.dbt_b"), ("dag_b", "dbt_b", "dag_a.dbt_a"))
    for dag_id, group_id, other in pairs:
        assert _meta(result, dag_id, group_id)["blocked"] == [
            f"model orders_mart is also a task in {other}"
        ]


def test_a_model_that_no_dag_builds_blocks_its_readers(project: _Project) -> None:
    project.add(_model("report", "select * from {{ ref('orders_mart') }}",
                       deps=["model.proj.orders_mart"]))
    result = dm.build_slices(
        project.manifest(), project.root, [_group("dag_r", "dbt_r", ["report"], [])]
    )
    (reason,) = _meta(result, "dag_r", "dbt_r")["blocked"]
    assert "report needs orders_mart, which no DAG builds" in reason
    result = dm.build_slices(
        project.manifest(),
        project.root,
        [
            _group("dag_r", "dbt_r", ["report"], []),
            _group("odi_orders", "dbt_orders", ["orders_mart"], ["stg_orders"]),
        ],
    )
    assert result.problems == []


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ({"config": {"materialized": "table"}}, "materialized as table, not a view"),
        ({"raw_code": "select * from {{ source('raw', 'orders') }} where d = '{{ var(\"d\") }}'"},
         "uses var() or env_var()"),
        ({"raw_code": "select 1 -- TODO(odi2dbt): fix"}, "TODO placeholder"),
        ({"depends_on": {"nodes": ["model.proj.orders_mart"], "macros": []}},
         "reads orders_mart, not only sources"),
    ],
)
def test_a_view_that_cannot_be_built_once_is_held_back_and_blocks_readers(
    project: _Project, change: dict, expected: str
) -> None:
    node = project.nodes["model.proj.stg_orders"]
    node.update(change)
    project.add(node)
    result = dm.build_slices(
        project.manifest(),
        project.root,
        [_group("odi_orders", "dbt_orders", ["orders_mart"], ["stg_orders"])],
    )
    staging = result.files[dm.SHARED_STAGING_FILE][dm.SLICE_KEY]
    assert staging["views"] == {}
    assert expected in staging["held_back"]["stg_orders"]
    (reason,) = _meta(result, "odi_orders", "dbt_orders")["blocked"]
    assert reason.startswith("shared staging view stg_orders")
    assert expected in reason


def test_a_view_with_data_tests_or_built_as_a_task_is_held_back(project: _Project) -> None:
    project.add(_test("not_null_stg_orders_id", ["model.proj.stg_orders"]))
    result = dm.build_slices(
        project.manifest(),
        project.root,
        [_group("odi_orders", "dbt_orders", ["orders_mart"], ["stg_orders"])],
    )
    held = result.files[dm.SHARED_STAGING_FILE][dm.SLICE_KEY]["held_back"]
    assert "has data tests" in held["stg_orders"]
    project.nodes.pop("test.proj.not_null_stg_orders_id")
    result = dm.build_slices(
        project.manifest(),
        project.root,
        [
            _group("odi_orders", "dbt_orders", ["orders_mart"], ["stg_orders"]),
            _group("odi_stg", "dbt_stg", ["stg_orders"], []),
        ],
    )
    held = result.files[dm.SHARED_STAGING_FILE][dm.SLICE_KEY]["held_back"]
    assert held == {"stg_orders": "stg_orders is also a task in odi_stg.dbt_stg"}
    assert _meta(result, "odi_stg", "dbt_stg").get("blocked") is None


def test_a_model_file_newer_than_the_manifest_blocks_the_group(project: _Project) -> None:
    manifest = project.manifest()
    (project.root / "models" / "orders_mart.sql").write_text("select 2\n", encoding="utf-8")
    group = _group("odi_orders", "dbt_orders", ["orders_mart"], ["stg_orders"])
    result = dm.build_slices(manifest, project.root, [group])
    assert _meta(result, "odi_orders", "dbt_orders")["blocked"] == [
        "models/orders_mart.sql differs from the manifest"
    ]


def test_a_snapshot_matches_the_body_of_its_snapshot_block(project: _Project) -> None:
    body = "\n{{ config(unique_key='id') }}\nselect * from {{ ref('stg_orders') }}"
    node = _model("snp_orders", body, deps=["model.proj.stg_orders"], mat="snapshot",
                  resource_type="snapshot")
    uid = project.add(node)
    (project.root / "models" / "snp_orders.sql").write_text(
        "{% snapshot snp_orders %}" + body + "\n{% endsnapshot %}\n", encoding="utf-8"
    )
    assert uid == "snapshot.proj.snp_orders"
    result = dm.build_slices(
        project.manifest(), project.root, [_group("odi_s", "dbt_s", ["snp_orders"], ["stg_orders"])]
    )
    assert result.problems == []


def test_view_version_follows_what_decides_its_ddl(project: _Project) -> None:
    group = [_group("odi_orders", "dbt_orders", ["orders_mart"], ["stg_orders"])]

    def version() -> str:
        result = dm.build_slices(project.manifest(), project.root, group)
        return result.files[dm.SHARED_STAGING_FILE][dm.SLICE_KEY]["views"]["stg_orders"]

    first = version()
    assert version() == first
    project.sources["source.proj.raw.orders"]["relation_name"] = '"db"."raw2"."orders"'
    moved = version()
    assert moved != first
    node = project.nodes["model.proj.stg_orders"]
    node["raw_code"] += " where 1 = 1"
    project.add(node)
    assert version() not in (first, moved)


def test_read_dag_declarations(tmp_path: Path) -> None:
    def dag(name: str, body: str) -> tuple[Path, str]:
        path = tmp_path / name
        path.write_text(body, encoding="utf-8")
        return path, name

    files = [
        dag("a.py", "DAG_ID = 'dag_a'\nDBT_MANIFEST_SLICES = {'g': {'models': ['m1'], "
                    "'reads': ['stg_x']}}\n"),
        dag("blocked.py", "DAG_ID = 'dag_blocked'\nDBT_MANIFEST_SLICES = {}\n"),
        dag("other.py", "from airflow import DAG\n"),
        dag("dup1.py", "DAG_ID = 'dup'\nDBT_MANIFEST_SLICES = {'g': {'models': ['m'], "
                       "'reads': []}}\n"),
        dag("dup2.py", "DAG_ID = 'dup'\nDBT_MANIFEST_SLICES = {'g': {'models': ['n'], "
                       "'reads': []}}\n"),
        dag("bad_name.py", "DAG_ID = 'd'\nDBT_MANIFEST_SLICES = {'g': {'models': ['a b'], "
                           "'reads': []}}\n"),
        dag("no_id.py", "DBT_MANIFEST_SLICES = {'g': {'models': ['m'], 'reads': []}}\n"),
        dag("syntax.py", "DAG_ID = (\n"),
    ]
    groups, problems = dm.read_dag_declarations(files)
    assert groups == [dm.GroupSpec("dag_a", "g", ("m1",), ("stg_x",), "a.py")]
    assert sorted(p.dag_file for p in problems) == [
        "bad_name.py", "dup1.py", "dup2.py", "no_id.py", "syntax.py"
    ]


def test_write_slices_replaces_every_earlier_slice(tmp_path: Path) -> None:
    out = tmp_path / "target" / dm.SLICE_DIR_NAME
    dm.write_slices({"a.json": {"dag_slice": {"x": 1}}, "b.json": {"dag_slice": {"y": 2}}}, out)
    dm.write_slices({"b.json": {"dag_slice": {"y": 3}}}, out)
    assert sorted(p.name for p in out.iterdir()) == ["b.json"]
    written = json.loads((out / "b.json").read_text(encoding="utf-8"))
    assert written == dm.sealed({"dag_slice": {"y": 3}})
    assert written["dag_slice"]["y"] == 3
    assert [p.name for p in out.parent.iterdir()] == [dm.SLICE_DIR_NAME]


def test_slice_file_name_fits_any_airflow_dag_id() -> None:
    long_id = "d" * 250
    name = dm.slice_file_name(long_id, "g" * 250)
    assert len(name.encode()) <= 255
    assert name != dm.slice_file_name(long_id, "g" * 249)
    assert stub_slice_file_name("odi_x", "dbt_x") == dm.slice_file_name("odi_x", "dbt_x")


def test_a_lowercase_todo_marker_holds_a_view_back(project: _Project) -> None:
    node = project.nodes["model.proj.stg_orders"]
    node["raw_code"] += " /* todo(odi2dbt): unresolved */ /* todo(inf2dbt) */"
    project.add(node)
    group = _group("odi_orders", "dbt_orders", ["orders_mart"], ["stg_orders"])
    result = dm.build_slices(project.manifest(), project.root, [group])
    held = result.files[dm.SHARED_STAGING_FILE][dm.SLICE_KEY]["held_back"]
    assert held == {"stg_orders": "stg_orders still has a TODO placeholder"}
    assert _meta(result, "odi_orders", "dbt_orders")["blocked"]


def _write_manifest(project: _Project) -> Path:
    path = project.root / "target" / "manifest.json"
    path.parent.mkdir(exist_ok=True)
    path.write_text(json.dumps(project.manifest()), encoding="utf-8")
    return path


def _touch_after(path: Path, manifest: Path) -> None:
    later = manifest.stat().st_mtime_ns + 2_000_000_000
    os.utime(path, ns=(later, later))


@pytest.mark.parametrize("rel", ["models/schema.yml", "dbt_project.yml"])
def test_yaml_changed_after_dbt_parse_blocks_the_slice(project: _Project, rel: str) -> None:
    dag_dir = project.root / "airflow" / "dags"
    dag_dir.mkdir(parents=True)
    (dag_dir / "dag_orders.py").write_text(
        "DAG_ID = 'odi_orders'\nDBT_MANIFEST_SLICES = {'dbt_orders': {'models': "
        "['orders_mart'], 'reads': ['stg_orders']}}\n",
        encoding="utf-8",
    )
    manifest = _write_manifest(project)
    assert dm.slice_project(project.root, None).problems == []

    (project.root / rel).write_text("version: 2\n# edited after dbt parse\n", encoding="utf-8")
    _touch_after(project.root / rel, manifest)
    result = dm.slice_project(project.root, None)
    blocked = _meta(result, "odi_orders", "dbt_orders")["blocked"]
    assert any(f"{rel} changed after the dbt manifest was written" in b for b in blocked)
    if rel == "dbt_project.yml":
        held = result.files[dm.SHARED_STAGING_FILE][dm.SLICE_KEY]["held_back"]
        assert "changed after the dbt manifest was written" in held["stg_orders"]


def _slice_loader(project_dir: Path, dag_id: str, slices: dict) -> Callable[[str], Path]:
    code = render_template(
        "dag_manifest_slices.py.j2", tool="x2dbt", manifest_slices=slices, has_shared_reads=False
    )
    namespace: dict[str, Any] = {
        "DAG_ID": dag_id, "DBT_PROJECT_PATH": project_dir, "Path": Path,
        "hashlib": hashlib, "json": json,
    }
    exec(compile(code, "dag_manifest_slices.py.j2", "exec"), namespace)
    return namespace["_dbt_manifest_slice"]


def test_the_dag_refuses_a_slice_edited_after_dag_manifests(project: _Project) -> None:
    slices = {"dbt_orders": {"models": ["orders_mart"], "reads": ["stg_orders"]}}
    group = _group("odi_orders", "dbt_orders", ["orders_mart"], ["stg_orders"])
    out = project.root / "target" / dm.SLICE_DIR_NAME
    dm.write_slices(dm.build_slices(project.manifest(), project.root, [group]).files, out)
    load = _slice_loader(project.root, "odi_orders", slices)
    path = load("dbt_orders")
    data = json.loads(path.read_text(encoding="utf-8"))
    assert data[dm.SLICE_KEY][dm.SEAL_KEY] == dm.seal_digest(data)

    data["nodes"]["model.proj.stg_orders"] = project.nodes["model.proj.stg_orders"]
    path.write_text(json.dumps(data), encoding="utf-8")
    with pytest.raises(RuntimeError, match="was edited after it was written"):
        load("dbt_orders")
    blocked = dm.build_slices(
        project.manifest(), project.root, [_group("odi_orders", "dbt_orders", ["nope"], [])]
    )
    dm.write_slices(blocked.files, out)
    data = json.loads(path.read_text(encoding="utf-8"))
    assert data[dm.SLICE_KEY]["blocked"]
    del data[dm.SLICE_KEY]["blocked"]
    data[dm.SLICE_KEY].update(models=["orders_mart"], reads={"stg_orders": "v"}, files={})
    path.write_text(json.dumps(data), encoding="utf-8")
    with pytest.raises(RuntimeError, match="was edited after it was written"):
        load("dbt_orders")
