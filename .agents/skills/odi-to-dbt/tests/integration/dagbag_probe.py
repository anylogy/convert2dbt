"""Load one Airflow DAG folder with DagBag in a fresh process and print parse statistics.

Usage: python dagbag_probe.py <dag folder> [--warm]

Prints one JSON object: the parse time of each DAG file (``DagBag.dagbag_stats``), the
import errors, the DAG ids, the peak RSS of the process, and the wall time of the load.
The scale test (#90) runs it in a subprocess, so that one measurement does not share
caches or memory with the test process or another measurement. With ``--warm``, the modules
and set-up that every DAG file needs are loaded first, by parsing one DAG file, so that the
first DAG file does not pay that one-time cost in its parse time. Keep the copies in step.
"""

from __future__ import annotations

import json
import os
import resource
import sys
import time
from pathlib import Path


def main(dag_folder: str, *, warm: bool = False) -> int:
    os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
    os.environ.setdefault("AIRFLOW__CORE__UNIT_TEST_MODE", "True")
    os.environ.setdefault("AIRFLOW__COSMOS__ENABLE_CACHE", "False")
    import cosmos.settings
    from airflow.models import DagBag

    cosmos.settings.enable_cache = False
    if warm:
        first = sorted(Path(dag_folder).rglob("*.py"))[0]
        DagBag(dag_folder=str(first), include_examples=False)

    started = time.monotonic()
    dagbag = DagBag(dag_folder=dag_folder, include_examples=False)
    wall = time.monotonic() - started
    stats = [
        {
            "file": stat.file,
            "seconds": stat.duration.total_seconds(),
            "dags": stat.dag_num,
            "tasks": stat.task_num,
        }
        for stat in dagbag.dagbag_stats
    ]
    print(
        json.dumps(
            {
                "files": stats,
                "import_errors": {k: str(v)[-2000:] for k, v in dagbag.import_errors.items()},
                "dag_ids": sorted(dagbag.dags),
                "peak_rss_mb": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024,
                "wall_seconds": wall,
            }
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], warm="--warm" in sys.argv[2:]))
