from __future__ import annotations

import importlib.util
import json
import os
import statistics
import subprocess
import sys
from pathlib import Path

import pytest
from dag_scale_estate import convert, propose_and_approve, write_estate_ir
from test_airflow_dagbag_import import _compile_dbt_manifest, _deployment, _write_dag_manifests

_MISSING_DEPS = [pkg for pkg in ("airflow", "cosmos") if importlib.util.find_spec(pkg) is None]
pytestmark = pytest.mark.skipif(
    bool(_MISSING_DEPS) and os.environ.get("REQUIRE_AIRFLOW_DAGBAG") != "1",
    reason=f"Skipping the Airflow DagBag scale test: missing {', '.join(_MISSING_DEPS)}.",
)

MAPPINGS = int(os.environ.get("DAG_SCALE_MAPPINGS", "500"))
MEDIAN_SECONDS = 0.05
P95_SECONDS = 0.25
MAX_SECONDS = 1.0
PEAK_RSS_MB = 1024
SLICE_BYTES = 100_000


def _percentile(values: list[float], fraction: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, round(fraction * (len(ordered) - 1)))]


def test_dagbag_parse_time_per_dag_file_stays_flat_at_scale(tmp_path: Path) -> None:
    ir_dir = write_estate_ir(tmp_path, MAPPINGS, max(1, MAPPINGS // 4))
    propose_and_approve(ir_dir, tmp_path / "proposals", tmp_path / "state.db")
    deploy = _deployment(tmp_path)
    convert(ir_dir, tmp_path / "proposals", tmp_path / "state.db", deploy.convert_args())
    _compile_dbt_manifest(deploy)
    report = _write_dag_manifests(deploy)
    assert report["blocked_groups"] == 0
    assert report["shared_staging_views"] == max(1, MAPPINGS // 4)

    manifest_bytes = (deploy.dbt_dir / "target" / "manifest.json").stat().st_size
    slice_dir = deploy.dbt_dir / "target" / "dag_manifests"
    slice_sizes = [p.stat().st_size for p in slice_dir.glob("*.json")]
    assert max(slice_sizes) <= SLICE_BYTES, (max(slice_sizes), manifest_bytes)

    probe = Path(__file__).with_name("dagbag_probe.py")
    env = {**os.environ, "AIRFLOW_HOME": str(tmp_path / "airflow_home")}
    proc = subprocess.run(
        [sys.executable, str(probe), str(deploy.dags_dir), "--warm"],
        env=env,
        capture_output=True,
        text=True,
        timeout=1800,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr[-3000:]
    data = json.loads(proc.stdout.strip().splitlines()[-1])
    assert data["import_errors"] == {}
    staging = [d for d in data["dag_ids"] if d.endswith("__shared_staging")]
    assert len(staging) == 1, data["dag_ids"][:5]
    dag_files = list(deploy.dags_dir.glob("dag_*.py"))
    assert len(data["dag_ids"]) == len(dag_files) + 1

    seconds = [f["seconds"] for f in data["files"]]
    summary = {
        "mappings": MAPPINGS,
        "dag_files": len(seconds),
        "median_s": round(statistics.median(seconds), 4),
        "p95_s": round(_percentile(seconds, 0.95), 4),
        "max_s": round(max(seconds), 4),
        "peak_rss_mb": round(data["peak_rss_mb"]),
        "wall_s": round(data["wall_seconds"], 1),
        "manifest_kb": manifest_bytes // 1000,
        "largest_slice_kb": max(slice_sizes) // 1000,
    }
    print(f"DagBag scale summary: {json.dumps(summary)}")
    assert summary["median_s"] <= MEDIAN_SECONDS, summary
    assert summary["p95_s"] <= P95_SECONDS, summary
    assert summary["max_s"] <= MAX_SECONDS, summary
    assert summary["peak_rss_mb"] <= PEAK_RSS_MB, summary
