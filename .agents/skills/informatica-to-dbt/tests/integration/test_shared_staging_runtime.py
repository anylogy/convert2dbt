from __future__ import annotations

import json
import sys
import types
from pathlib import Path
from typing import Any

import pytest
from dag_scale_estate import convert, propose_and_approve, write_estate_ir
from test_airflow_dagbag_import import _compile_dbt_manifest, _deployment, _write_dag_manifests


class _FailError(Exception):
    pass


class _Anything:
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.args, self.kwargs = args, kwargs

    def __call__(self, *args: Any, **kwargs: Any) -> _Anything:
        return _Anything(*args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        if name.startswith("__"):
            raise AttributeError(name)
        return _Anything()

    def __rshift__(self, other: Any) -> Any:
        return other

    def __rrshift__(self, other: Any) -> Any:
        return self

    def __enter__(self) -> _Anything:
        return self

    def __exit__(self, *exc: object) -> bool:
        return False


class _Variables:
    store: dict[str, str] = {}

    @classmethod
    def get(cls, key: str, default: Any = None, deserialize_json: bool = False) -> Any:
        if key not in cls.store:
            return default
        return json.loads(cls.store[key]) if deserialize_json else cls.store[key]

    @classmethod
    def set(cls, key: str, value: Any, serialize_json: bool = False) -> None:
        cls.store[key] = json.dumps(value) if serialize_json else str(value)


@pytest.fixture
def airflow_stubs(monkeypatch: pytest.MonkeyPatch) -> type[_Variables]:
    def _mod(name: str, **attrs: Any) -> None:
        module = types.ModuleType(name)
        module.__dict__.update(attrs)
        monkeypatch.setitem(sys.modules, name, module)

    _mod("airflow")
    _mod("airflow.providers")
    _mod("airflow.providers.standard")
    _mod("airflow.sdk", DAG=_Anything())
    _mod("airflow.sdk.exceptions", AirflowFailException=_FailError, AirflowSkipException=Exception)
    sys.modules["airflow.sdk"].Variable = _Variables
    for name in ("airflow.providers.standard.operators", "airflow.providers.standard.sensors"):
        _mod(name)
    _mod("airflow.providers.standard.operators.python", PythonOperator=_Anything())
    _mod("airflow.providers.standard.operators.bash", BashOperator=_Anything())
    _mod("airflow.providers.standard.operators.empty", EmptyOperator=_Anything())
    _mod("airflow.providers.standard.sensors.python", PythonSensor=_Anything())
    _mod("airflow.providers.standard.sensors.filesystem", FileSensor=_Anything())
    sys.modules["airflow.sdk"].TriggerRule = _Anything()
    _mod("pendulum", datetime=_Anything())
    cosmos = ("DbtDag", "DbtTaskGroup", "ExecutionConfig", "ExecutionMode", "LoadMode",
              "ProfileConfig", "ProjectConfig", "RenderConfig")
    _mod("cosmos", **{name: _Anything() for name in cosmos})
    _Variables.store = {}
    return _Variables


def _run_dag_file(path: Path) -> dict[str, Any]:
    namespace: dict[str, Any] = {"__name__": "generated_dag"}
    exec(compile(path.read_bytes(), str(path), "exec"), namespace)
    return namespace


def _create_sources(dbt_dir: Path, db_file: Path) -> None:
    import duckdb

    manifest = json.loads((dbt_dir / "target" / "manifest.json").read_text(encoding="utf-8"))
    con = duckdb.connect(str(db_file))
    try:
        for src in manifest["sources"].values():
            schema, table = src["schema"], src.get("identifier") or src["name"]
            cols = [c.get("name") or k for k, c in (src.get("columns") or {}).items()]
            col_sql = ", ".join(f'"{c}" VARCHAR' for c in cols) or '"id" VARCHAR'
            con.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')
            con.execute(f'CREATE TABLE IF NOT EXISTS "{schema}"."{table}" ({col_sql})')
    finally:
        con.close()


def _drop_source_of(dbt_dir: Path, db_file: Path, view: str) -> None:
    import duckdb

    manifest = json.loads((dbt_dir / "target" / "manifest.json").read_text(encoding="utf-8"))
    node = next(n for n in manifest["nodes"].values() if n["name"] == view)
    (source_uid,) = node["depends_on"]["nodes"]
    src = manifest["sources"][source_uid]
    con = duckdb.connect(str(db_file))
    try:
        con.execute(f'DROP TABLE "{src["schema"]}"."{src.get("identifier") or src["name"]}"')
    finally:
        con.close()


def _views(db_file: Path) -> set[str]:
    import duckdb

    con = duckdb.connect(str(db_file), read_only=True)
    try:
        rows = con.execute("SELECT table_name FROM information_schema.tables "
                           "WHERE table_type = 'VIEW'").fetchall()
    finally:
        con.close()
    return {r[0].lower() for r in rows}


def test_shared_staging_dag_builds_each_view_once_and_releases_the_gate(
    tmp_path: Path,
    airflow_stubs: type[_Variables],
    capsys: pytest.CaptureFixture[str],
) -> None:
    ir_dir = write_estate_ir(tmp_path, 4, 2)
    propose_and_approve(ir_dir, tmp_path / "proposals", tmp_path / "state.db")
    deploy = _deployment(tmp_path)
    convert(ir_dir, tmp_path / "proposals", tmp_path / "state.db", deploy.convert_args())
    _compile_dbt_manifest(deploy)
    report = _write_dag_manifests(deploy)
    assert report["shared_staging_views"] == 2
    db_file = deploy.profiles_yml.parent / "dagbag_test.duckdb"
    _create_sources(deploy.dbt_dir, db_file)

    staging_file = deploy.dags_dir / "shared_staging_dag.py"
    consumers = sorted(deploy.dags_dir.glob("dag_*.py"))
    staging = _run_dag_file(staging_file)
    consumer = _run_dag_file(consumers[0])
    reads = consumer["_SHARED_STAGING_READS"]
    assert len(reads) == 1
    assert consumer["_shared_staging_built"]() is False
    capsys.readouterr()

    staging["_build_shared_staging"](dag_run=types.SimpleNamespace(conf={}))
    out = capsys.readouterr().out
    versions = json.loads(airflow_stubs.store[staging["SHARED_STAGING_VARIABLE"]])
    assert versions == staging["SHARED_STAGING"]["views"]
    assert set(versions) == {name.lower() for name in _views(db_file)}
    assert out.count("Running: ") == 1, "one dbt invocation builds every shared view"
    assert consumer["_shared_staging_built"]() is True

    staging["_build_shared_staging"](dag_run=types.SimpleNamespace(conf={}))
    assert "Running: " not in capsys.readouterr().out

    (changed,) = reads
    _drop_source_of(deploy.dbt_dir, db_file, changed)
    with pytest.raises(_FailError, match=f"not built: {changed}"):
        staging["_build_shared_staging"](dag_run=types.SimpleNamespace(conf={"rebuild_all": True}))
    recorded = json.loads(airflow_stubs.store[staging["SHARED_STAGING_VARIABLE"]])
    assert changed not in recorded
    assert len(recorded) == 1
    assert consumer["_shared_staging_built"]() is False
    _create_sources(deploy.dbt_dir, db_file)
    staging["_build_shared_staging"](dag_run=types.SimpleNamespace(conf={"rebuild_all": True}))
    assert consumer["_shared_staging_built"]() is True
    capsys.readouterr()

    staging_json = deploy.dbt_dir / "target" / "dag_manifests" / "shared_staging.json"
    original = staging_json.read_text(encoding="utf-8")
    data = json.loads(original)
    data["dag_slice"]["views"][changed] = "0" * 64
    staging_json.write_text(json.dumps(data), encoding="utf-8")
    with pytest.raises(RuntimeError, match="was edited after it was written"):
        _run_dag_file(staging_file)
    staging_json.write_text(original, encoding="utf-8")

    rel = f"{changed}.sql"
    (view_file,) = [p for p in deploy.dbt_dir.rglob(rel)]
    view_file.write_text(view_file.read_text(encoding="utf-8") + "\n-- changed\n", "utf-8")
    _compile_dbt_manifest(deploy)
    _write_dag_manifests(deploy)
    staging = _run_dag_file(staging_file)
    consumer = _run_dag_file(consumers[0])
    assert consumer["_shared_staging_built"]() is False
    staging["_build_shared_staging"](dag_run=types.SimpleNamespace(conf={}))
    run_line = next(ln for ln in capsys.readouterr().out.splitlines() if ln.startswith("Running: "))
    assert f"--select {changed} --project-dir" in run_line
    assert consumer["_shared_staging_built"]() is True

    view_file.write_text("select * from no_such_table\n", "utf-8")
    _compile_dbt_manifest(deploy)
    _write_dag_manifests(deploy)
    staging = _run_dag_file(staging_file)
    consumer = _run_dag_file(consumers[0])
    with pytest.raises(_FailError, match=f"not built: {changed}"):
        staging["_build_shared_staging"](dag_run=types.SimpleNamespace(conf={}))
    assert consumer["_shared_staging_built"]() is False
    recorded = json.loads(airflow_stubs.store[staging["SHARED_STAGING_VARIABLE"]])
    assert changed not in recorded
    assert len(recorded) == 1

    view_file.write_text("select 1 as x\n", "utf-8")
    with pytest.raises(RuntimeError, match="changed after"):
        _run_dag_file(staging_file)
    with pytest.raises(RuntimeError, match="changed after"):
        _run_dag_file(consumers[0])
