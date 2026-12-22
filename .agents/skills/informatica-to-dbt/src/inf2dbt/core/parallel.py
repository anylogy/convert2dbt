"""Fork-based parallel mapping for independent CPU-bound work items.

Loaded IR and engine objects stay in a module-level holder across `fork` so workers inherit
them copy-on-write without pickling; only item indices cross the process boundary. Runs
serially when `jobs == 1`, fewer than two items exist, `fork` is unavailable, or multiple
threads are active.

Keep the copies in step: identical in both skills (`.github/scripts/check_shared_files.py`).
"""

from __future__ import annotations

import os
from collections.abc import Callable, Iterable, Sequence
from typing import Any

_MISSING = object()
_WORKER_FN: Callable[[Any], Any] | None = None
_WORKER_ITEMS: Sequence[Any] | None = None


def resolve_jobs(jobs: int | None) -> int:
    """Resolve worker process count; None uses min(8, available CPUs)."""
    if jobs is None:
        cpus = os.cpu_count() or 1
        if hasattr(os, "sched_getaffinity"):
            try:
                cpus = len(os.sched_getaffinity(0))
            except OSError:
                pass
        return max(1, min(8, cpus))
    if isinstance(jobs, bool) or not isinstance(jobs, int) or jobs < 1:
        raise ValueError(f"jobs must be >= 1, got {jobs!r}")
    return jobs


def _native_thread_count() -> int:
    """Count OS threads: a fork while a library thread holds a lock can hang the child."""
    try:
        return len(os.listdir("/proc/self/task"))
    except OSError:  # no /proc (macOS): only Python threads are known
        return 1


def _run_index(index: int) -> Any:
    if _WORKER_FN is None or _WORKER_ITEMS is None:
        raise RuntimeError("parallel worker state was not initialized")
    return _WORKER_FN(_WORKER_ITEMS[index])


def map_ordered[T, R](fn: Callable[[T], R], items: Iterable[T], *, jobs: int | None) -> list[R]:
    """Apply `fn` to each item and return results in input order.

    Items whose worker fails, fails to pickle its result, or breaks the pool are retried
    serially in the parent so original exceptions propagate and crashed workers never drop
    results. `KeyboardInterrupt` stops the pool immediately.
    """
    workers = resolve_jobs(jobs)
    item_list = list(items)
    count = len(item_list)
    if workers == 1 or count < 2:
        return [fn(item) for item in item_list]

    import concurrent.futures
    import multiprocessing
    import threading
    from concurrent.futures.process import BrokenProcessPool

    if threading.active_count() > 1 or _native_thread_count() > 1:
        return [fn(item) for item in item_list]
    try:
        ctx = multiprocessing.get_context("fork")
    except ValueError:
        return [fn(item) for item in item_list]

    global _WORKER_FN, _WORKER_ITEMS
    prev_fn, prev_items = _WORKER_FN, _WORKER_ITEMS
    _WORKER_FN, _WORKER_ITEMS = fn, item_list
    results: list[Any] = [_MISSING] * count
    retry: list[int] = []
    pool: concurrent.futures.ProcessPoolExecutor | None = None
    interrupted = False
    try:
        try:
            pool = concurrent.futures.ProcessPoolExecutor(
                max_workers=min(workers, count), mp_context=ctx
            )
        except (BrokenProcessPool, OSError):
            retry = list(range(count))
        else:
            futures: list[tuple[int, concurrent.futures.Future[Any]]] = []
            for idx in range(count):
                try:
                    futures.append((idx, pool.submit(_run_index, idx)))
                except (BrokenProcessPool, OSError):
                    retry.extend(range(idx, count))
                    break
            for idx, fut in futures:
                try:
                    results[idx] = fut.result()
                except Exception:
                    retry.append(idx)
    except KeyboardInterrupt:
        interrupted = True
        if pool is not None:
            pool.shutdown(wait=False, cancel_futures=True)
            for proc in list((getattr(pool, "_processes", None) or {}).values()):
                try:
                    proc.terminate()
                except Exception:
                    pass
        raise
    finally:
        if pool is not None and not interrupted:
            pool.shutdown(wait=True)
        _WORKER_FN, _WORKER_ITEMS = prev_fn, prev_items

    for idx in sorted(set(retry)):
        results[idx] = fn(item_list[idx])
    return results
