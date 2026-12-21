from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

from odi2dbt.core.parallel import map_ordered, resolve_jobs


def _run_py(code: str, *args: str) -> dict[str, object]:
    proc = subprocess.run(
        [sys.executable, "-c", code, *args], capture_output=True, text=True, check=True
    )
    return json.loads(proc.stdout)


def test_order_kept_with_uneven_work_uses_child_pids() -> None:
    data = _run_py(
        "import json, os, time\n"
        "from odi2dbt.core.parallel import map_ordered\n"
        "def work(p): time.sleep(p[1]); return p[0], os.getpid()\n"
        "out = map_ordered(work, [(0, 0.08), (1, 0.04), (2, 0.01), (3, 0.0)], jobs=4)\n"
        "print(json.dumps({'parent': os.getpid(), 'out': out}))\n"
    )
    assert [idx for idx, _pid in data["out"]] == [0, 1, 2, 3]
    assert any(pid != data["parent"] for _idx, pid in data["out"])


def test_worker_error_propagates_original_type_and_message() -> None:
    data = _run_py(
        "import json\n"
        "from odi2dbt.core.parallel import map_ordered\n"
        "def work(i):\n"
        "    if i == 2: raise ValueError('boom on 2')\n"
        "    return i\n"
        "try: map_ordered(work, [0, 1, 2, 3], jobs=3)\n"
        "except Exception as exc:\n"
        "    print(json.dumps({'type': type(exc).__name__, 'msg': str(exc)}))\n"
    )
    assert data == {"type": "ValueError", "msg": "boom on 2"}


def test_killed_worker_recovers_complete_result_list(tmp_path: Path) -> None:
    data = _run_py(
        "import json, os, pathlib, sys\n"
        "from odi2dbt.core.parallel import map_ordered\n"
        "m = pathlib.Path(sys.argv[1]) / 'killed'\n"
        "def work(i):\n"
        "    if i == 1 and not m.exists(): m.write_text(str(os.getpid())); os._exit(9)\n"
        "    return i * 10, os.getpid()\n"
        "out = map_ordered(work, [0, 1, 2, 3], jobs=2)\n"
        "print(json.dumps({'parent': os.getpid(), 'killer': int(m.read_text()), 'out': out}))\n",
        str(tmp_path),
    )
    assert [val for val, _pid in data["out"]] == [0, 10, 20, 30]
    assert data["killer"] != data["parent"]


def test_unpicklable_result_retries_serially_in_parent() -> None:
    data = _run_py(
        "import json, os\n"
        "from odi2dbt.core.parallel import map_ordered\n"
        "def work(i): return ((lambda x: x + 1) if i == 1 else i), os.getpid()\n"
        "out = map_ordered(work, [0, 1, 2], jobs=2)\n"
        "assert callable(out[1][0]) and out[1][0](4) == 5\n"
        "print(json.dumps({'parent': os.getpid(), 'pid1': out[1][1]}))\n"
    )
    assert data["pid1"] == data["parent"]


def test_jobs_one_starts_no_process() -> None:
    data = _run_py(
        "import json, os, sys\n"
        "from odi2dbt.core.parallel import map_ordered\n"
        "out = map_ordered(lambda x: (x, os.getpid()), [0, 1, 2, 3], jobs=1)\n"
        "print(json.dumps({'parent': os.getpid(), 'out': out,"
        " 'mp': 'multiprocessing' in sys.modules, 'cf': 'concurrent.futures' in sys.modules}))\n"
    )
    assert data["out"] == [[i, data["parent"]] for i in range(4)]
    assert data["mp"] is False and data["cf"] is False


@pytest.mark.parametrize("bad_jobs", [0, -1, -8, False])
def test_invalid_jobs_raises_value_error(bad_jobs: int) -> None:
    with pytest.raises(ValueError):
        resolve_jobs(bad_jobs)
    with pytest.raises(ValueError):
        map_ordered(lambda x: x, [1, 2], jobs=bad_jobs)
