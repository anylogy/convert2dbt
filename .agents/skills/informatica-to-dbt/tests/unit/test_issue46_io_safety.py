from __future__ import annotations

import json
import os
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

import inf2dbt.core.io_safety as io_safety
from inf2dbt.convert.dbt_emitter import attach_provenance_header, write_emitted_files
from inf2dbt.convert.dbt_packages import (
    PROJECT_PACKAGES_DIR,
    check_project_packages,
    install_vendored_packages,
)
from inf2dbt.core.io_safety import (
    RunLogger,
    WorkspaceLockError,
    atomic_install_dir,
    atomic_write_text,
    find_orphaned_files,
    workspace_lock,
)
from inf2dbt.models.diagnostics import EmittedFile
from inf2dbt.state.ledger import SQLITE_BUSY_TIMEOUT_MS, StateLedger


def test_atomic_write_text_creates_parents_fsyncs_replaces_and_leaves_no_tmp(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "nested" / "dir" / "model.sql"
    fsync_calls: list[int] = []
    replace_calls: list[tuple[Path, Path]] = []

    real_fsync = os.fsync
    real_replace = os.replace

    def _spy_fsync(fd: int) -> None:
        fsync_calls.append(fd)
        real_fsync(fd)

    def _spy_replace(src: str | os.PathLike[str], dst: str | os.PathLike[str]) -> None:
        src_p, dst_p = Path(src), Path(dst)
        assert src_p.parent == dst_p.parent
        replace_calls.append((src_p, dst_p))
        real_replace(src, dst)

    monkeypatch.setattr(io_safety.os, "fsync", _spy_fsync)
    monkeypatch.setattr(io_safety.os, "replace", _spy_replace)

    content = "-- unicode: café\nselect 1 as id\r\n"
    atomic_write_text(target, content)

    assert target.read_bytes() == content.encode("utf-8")
    assert len(fsync_calls) == 1
    assert len(replace_calls) == 1
    assert replace_calls[0][1] == target
    assert [p.name for p in target.parent.iterdir()] == ["model.sql"]


def test_atomic_write_text_preserves_existing_and_cleans_tmp_on_fsync_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "existing.sql"
    target.write_text("select 'original' as v\n", encoding="utf-8")

    def _boom_fsync(fd: int) -> None:
        raise OSError("simulated fsync failure")

    monkeypatch.setattr(io_safety.os, "fsync", _boom_fsync)

    with pytest.raises(OSError, match="simulated fsync failure"):
        atomic_write_text(target, "select 'corrupt' as v\n")

    assert target.read_text(encoding="utf-8") == "select 'original' as v\n"
    assert [p.name for p in tmp_path.iterdir()] == ["existing.sql"]


def test_atomic_write_text_preserves_existing_and_cleans_tmp_on_replace_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "existing.yml"
    target.write_text("version: 2\n", encoding="utf-8")

    def _boom_replace(src: str | os.PathLike[str], dst: str | os.PathLike[str]) -> None:
        raise OSError("simulated replace failure")

    monkeypatch.setattr(io_safety.os, "replace", _boom_replace)

    with pytest.raises(OSError, match="simulated replace failure"):
        atomic_write_text(target, "version: 3\n")

    assert target.read_text(encoding="utf-8") == "version: 2\n"
    assert [p.name for p in tmp_path.iterdir()] == ["existing.yml"]


def test_dbt_emitter_uses_atomic_write_and_preserves_old_file_on_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rel = Path("models/marts/dim_emp.sql")
    v1 = attach_provenance_header(rel, "select 1 as id\n", folder="HR", workflow="wf_emp")
    v2 = attach_provenance_header(rel, "select 2 as id\n", folder="HR", workflow="wf_emp")

    s1 = write_emitted_files(
        tmp_path, [EmittedFile(relative_path=rel, content=v1, file_kind="sql_model")]
    )
    assert len(s1.written) == 1

    def _boom_replace(src: str | os.PathLike[str], dst: str | os.PathLike[str]) -> None:
        raise OSError("emitter replace failure")

    monkeypatch.setattr(io_safety.os, "replace", _boom_replace)

    with pytest.raises(OSError, match="emitter replace failure"):
        write_emitted_files(
            tmp_path, [EmittedFile(relative_path=rel, content=v2, file_kind="sql_model")]
        )

    target = tmp_path / rel
    assert target.read_text(encoding="utf-8") == v1
    assert [p.name for p in target.parent.iterdir()] == ["dim_emp.sql"]


def test_atomic_install_dir_fresh_and_overwrite_with_ignore(tmp_path: Path) -> None:
    src_v1 = tmp_path / "src_v1"
    (src_v1 / "macros").mkdir(parents=True)
    (src_v1 / "tests").mkdir(parents=True)
    (src_v1 / "dbt_project.yml").write_text("name: pkg\nversion: '1.0'\n", encoding="utf-8")
    (src_v1 / "macros" / "m.sql").write_text("v1", encoding="utf-8")
    (src_v1 / "tests" / "ignored.sql").write_text("skip", encoding="utf-8")

    dst = tmp_path / "out" / "vendor" / "pkg"
    atomic_install_dir(src_v1, dst, ignore=shutil.ignore_patterns("tests"))

    assert (dst / "macros" / "m.sql").read_text(encoding="utf-8") == "v1"
    assert not (dst / "tests").exists()
    assert [p.name for p in dst.parent.iterdir()] == ["pkg"]

    (dst / "stale_partial.sql").write_text("leftover", encoding="utf-8")
    src_v2 = tmp_path / "src_v2"
    (src_v2 / "macros").mkdir(parents=True)
    (src_v2 / "dbt_project.yml").write_text("name: pkg\nversion: '2.0'\n", encoding="utf-8")
    (src_v2 / "macros" / "m.sql").write_text("v2", encoding="utf-8")

    atomic_install_dir(src_v2, dst)

    assert (dst / "macros" / "m.sql").read_text(encoding="utf-8") == "v2"
    assert not (dst / "stale_partial.sql").exists()
    assert [p.name for p in dst.parent.iterdir()] == ["pkg"]


def test_atomic_install_dir_copytree_failure_leaves_old_dir_intact_and_cleans_temp(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    src = tmp_path / "src"
    src.mkdir()
    (src / "a.txt").write_text("new_a", encoding="utf-8")
    (src / "b.txt").write_text("new_b", encoding="utf-8")

    dst = tmp_path / "target_root" / "pkg"
    dst.mkdir(parents=True)
    (dst / "old.txt").write_text("keep_me", encoding="utf-8")

    def _partial_fail_copytree(
        s: str | os.PathLike[str],
        d: str | os.PathLike[str],
        **kwargs: object,
    ) -> None:
        stage = Path(d)
        stage.mkdir(parents=True, exist_ok=True)
        (stage / "a.txt").write_text("partial", encoding="utf-8")
        raise OSError("simulated disk full during copytree")

    monkeypatch.setattr(io_safety.shutil, "copytree", _partial_fail_copytree)

    with pytest.raises(OSError, match="simulated disk full"):
        atomic_install_dir(src, dst)

    assert (dst / "old.txt").read_text(encoding="utf-8") == "keep_me"
    assert not (dst / "a.txt").exists()
    assert [p.name for p in dst.parent.iterdir()] == ["pkg"]

    fresh_dst = tmp_path / "fresh_root" / "pkg"
    with pytest.raises(OSError, match="simulated disk full"):
        atomic_install_dir(src, fresh_dst)
    assert not fresh_dst.exists()
    assert list(fresh_dst.parent.iterdir()) == []


def test_atomic_install_dir_swap_failure_rolls_back_old_dir(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    src = tmp_path / "src"
    src.mkdir()
    (src / "new.txt").write_text("v2", encoding="utf-8")

    dst = tmp_path / "root" / "pkg"
    dst.mkdir(parents=True)
    (dst / "old.txt").write_text("v1", encoding="utf-8")

    real_replace = os.replace
    calls = {"n": 0}

    def _fail_second_replace(s: str | os.PathLike[str], d: str | os.PathLike[str]) -> None:
        calls["n"] += 1
        if calls["n"] == 2:
            raise OSError("simulated swap failure")
        real_replace(s, d)

    monkeypatch.setattr(io_safety.os, "replace", _fail_second_replace)

    with pytest.raises(OSError, match="simulated swap failure"):
        atomic_install_dir(src, dst)

    assert calls["n"] == 3
    assert (dst / "old.txt").read_text(encoding="utf-8") == "v1"
    assert not (dst / "new.txt").exists()
    assert [p.name for p in dst.parent.iterdir()] == ["pkg"]


def test_atomic_install_dir_validates_source_and_nesting(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        atomic_install_dir(tmp_path / "missing", tmp_path / "dst")

    file_src = tmp_path / "not_a_dir.txt"
    file_src.write_text("hi", encoding="utf-8")
    with pytest.raises(NotADirectoryError):
        atomic_install_dir(file_src, tmp_path / "dst")

    src_dir = tmp_path / "src"
    src_dir.mkdir()
    with pytest.raises(ValueError, match="nested inside"):
        atomic_install_dir(src_dir, src_dir / "child")


def test_install_vendored_packages_replaces_partial_copy_atomically(tmp_path: Path) -> None:
    dbt_dir = tmp_path / "proj"
    partial_pkg = dbt_dir / Path(*PROJECT_PACKAGES_DIR.parts) / "dbt_utils"
    partial_pkg.mkdir(parents=True)
    (partial_pkg / "corrupt_partial.sql").write_text("broken", encoding="utf-8")

    diags = install_vendored_packages(dbt_dir)
    assert diags == []
    assert not (partial_pkg / "corrupt_partial.sql").exists()
    assert (partial_pkg / "dbt_project.yml").is_file()

    (dbt_dir / "packages.yml").write_text(
        "packages:\n"
        "  - local: vendor/dbt_utils\n"
        "  - local: vendor/audit_helper\n"
        "  - local: vendor/audit_helper_ext\n",
        encoding="utf-8",
    )
    assert check_project_packages(dbt_dir) == []

    diags_again = install_vendored_packages(dbt_dir)
    assert diags_again == []
    assert check_project_packages(dbt_dir) == []


def test_install_vendored_packages_preserves_existing_on_copy_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dbt_dir = tmp_path / "proj"
    assert install_vendored_packages(dbt_dir) == []
    (dbt_dir / "packages.yml").write_text(
        "packages:\n"
        "  - local: vendor/dbt_utils\n"
        "  - local: vendor/audit_helper\n"
        "  - local: vendor/audit_helper_ext\n",
        encoding="utf-8",
    )
    assert check_project_packages(dbt_dir) == []

    def _boom_copytree(
        s: str | os.PathLike[str],
        d: str | os.PathLike[str],
        **kwargs: object,
    ) -> None:
        raise OSError("simulated vendor copy failure")

    monkeypatch.setattr(io_safety.shutil, "copytree", _boom_copytree)
    with pytest.raises(OSError, match="simulated vendor copy failure"):
        install_vendored_packages(dbt_dir)

    assert check_project_packages(dbt_dir) == []
    vendor_entries = sorted(p.name for p in (dbt_dir / Path(*PROJECT_PACKAGES_DIR.parts)).iterdir())
    assert vendor_entries == ["audit_helper", "audit_helper_ext", "dbt_utils"]


def test_workspace_lock_timeout_error_and_reacquire(tmp_path: Path) -> None:
    lock_file = tmp_path / ".inf2dbt" / "workspace.lock"

    with pytest.raises(ValueError, match="timeout_s"):
        with workspace_lock(lock_file, timeout_s=-0.1):
            pass

    with workspace_lock(lock_file, timeout_s=1.0):
        with pytest.raises(WorkspaceLockError) as exc_info:
            with workspace_lock(lock_file, timeout_s=0.05):
                pass
        assert isinstance(exc_info.value, TimeoutError)
        assert str(lock_file) in str(exc_info.value)
        assert "0.05s" in str(exc_info.value)

        with pytest.raises(WorkspaceLockError):
            with workspace_lock(lock_file, timeout_s=0.0):
                pass

    with pytest.raises(RuntimeError, match="boom"):
        with workspace_lock(lock_file, timeout_s=1.0):
            raise RuntimeError("boom")

    with workspace_lock(lock_file, timeout_s=1.0):
        assert lock_file.is_file()


def test_workspace_lock_waits_for_release_across_threads(tmp_path: Path) -> None:
    lock_file = tmp_path / "ws.lock"
    entered_holder = threading.Event()
    timeline: list[str] = []

    def _holder() -> None:
        with workspace_lock(lock_file, timeout_s=2.0):
            timeline.append("holder_enter")
            entered_holder.set()
            time.sleep(0.08)
            timeline.append("holder_exit")

    thread = threading.Thread(target=_holder)
    thread.start()
    assert entered_holder.wait(timeout=2.0)

    with workspace_lock(lock_file, timeout_s=2.0):
        timeline.append("waiter_enter")

    thread.join(timeout=2.0)
    assert timeline == ["holder_enter", "holder_exit", "waiter_enter"]


def test_workspace_lock_excludes_across_subprocesses(tmp_path: Path) -> None:
    lock_file = tmp_path / "proc.lock"
    child_code = (
        "import fcntl, sys\n"
        "fh = open(sys.argv[1], 'a+')\n"
        "fcntl.flock(fh.fileno(), fcntl.LOCK_EX)\n"
        "fh.seek(0); fh.truncate(0); fh.write('pid=child\\n'); fh.flush()\n"
        "print('LOCKED', flush=True)\n"
        "sys.stdin.read()\n"
        "fcntl.flock(fh.fileno(), fcntl.LOCK_UN)\n"
        "fh.close()\n"
    )
    proc = subprocess.Popen(
        [sys.executable, "-c", child_code, str(lock_file)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc.stdout is not None
        ready = proc.stdout.readline().strip()
        assert ready == "LOCKED"

        with pytest.raises(WorkspaceLockError, match="pid=child"):
            with workspace_lock(lock_file, timeout_s=0.08):
                pass
    finally:
        if proc.stdin is not None:
            proc.stdin.close()
        proc.wait(timeout=5.0)

    with workspace_lock(lock_file, timeout_s=1.0):
        assert lock_file.is_file()


def test_run_logger_jsonl_standalone_and_context_manager(tmp_path: Path) -> None:
    log_path = tmp_path / ".inf2dbt" / "logs" / "run.jsonl"

    standalone = RunLogger(log_path, run_id="run_abc", command="convert")
    rec1 = standalone.log(
        "run.start",
        target_dir=tmp_path / "dbt",
        note="line1\nline2",
    )
    rec2 = standalone.emit("file.written", level="DEBUG", count=3)

    assert rec1["event"] == "run.start"
    assert rec1["run_id"] == "run_abc"
    assert rec1["command"] == "convert"
    assert rec2["level"] == "DEBUG"

    with RunLogger(log_path, run_id="run_abc", command="convert") as logger:
        logger.log("run.finish", status="COMPLETED")

    raw_lines = log_path.read_text(encoding="utf-8").splitlines()
    assert len(raw_lines) == 3
    parsed = [json.loads(line) for line in raw_lines]
    assert [p["event"] for p in parsed] == ["run.start", "file.written", "run.finish"]
    assert parsed[0]["note"] == "line1\nline2"
    assert parsed[0]["target_dir"] == str(tmp_path / "dbt")
    assert parsed[2]["status"] == "COMPLETED"
    assert standalone.read_events() == parsed


def test_run_logger_concurrent_threads_no_interleaved_lines(tmp_path: Path) -> None:
    log_path = tmp_path / "concurrent.jsonl"
    errors: list[Exception] = []

    def _worker(worker_id: int) -> None:
        try:
            with RunLogger(log_path, run_id=f"r_{worker_id}", fsync=False) as logger:
                for idx in range(25):
                    logger.log("tick", worker=worker_id, seq=idx, payload="x" * 64)
        except Exception as exc:
            errors.append(exc)

    threads = [threading.Thread(target=_worker, args=(i,)) for i in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5.0)

    assert errors == []
    events = RunLogger(log_path).read_events()
    assert len(events) == 100
    assert {(e["worker"], e["seq"]) for e in events} == {
        (w, s) for w in range(4) for s in range(25)
    }


def test_find_orphaned_files_detects_generated_and_preserves_human_and_excluded_dirs(
    tmp_path: Path,
) -> None:
    dbt_dir = tmp_path / "dbt_proj"

    keep_rel = Path("models/marts/dim_keep.sql")
    atomic_write_text(
        dbt_dir / keep_rel,
        attach_provenance_header(keep_rel, "select 1 as id\n", folder="FIN", workflow="wf_a"),
    )

    orphan_hash_rel = Path("models/marts/dim_old.sql")
    atomic_write_text(
        dbt_dir / orphan_hash_rel,
        attach_provenance_header(
            orphan_hash_rel, "select 2 as id\n", folder="FIN", workflow="wf_old"
        ),
    )

    orphan_yml_rel = Path("models/staging/_old__sources.yml")
    atomic_write_text(
        dbt_dir / orphan_yml_rel,
        "# Generated by inf2dbt\nversion: 2\nsources: []\n",
    )

    orphan_sql_prefix_rel = Path("models/staging/stg_old.sql")
    atomic_write_text(
        dbt_dir / orphan_sql_prefix_rel,
        "-- Generated by inf2dbt\nselect 3 as id\n",
    )

    human_edited_rel = Path("models/marts/dim_edited.sql")
    atomic_write_text(
        dbt_dir / human_edited_rel,
        attach_provenance_header(
            human_edited_rel, "select 4 as id\n", folder="FIN", workflow="wf_old"
        )
        + "-- manual tweak by engineer\n",
    )

    atomic_write_text(dbt_dir / "models/marts/hand_written.sql", "select 5 as id\n")
    atomic_write_text(dbt_dir / "README.md", "# Project Notes\n")

    for skipped_dir in ("target", "vendor", "dbt_packages", "logs", ".git"):
        atomic_write_text(
            dbt_dir / skipped_dir / "ignored.yml",
            "# Generated by inf2dbt\nkey: val\n",
        )

    (dbt_dir / "models/marts/link_old.sql").symlink_to(dbt_dir / orphan_hash_rel)

    orphans = find_orphaned_files(dbt_dir, {keep_rel})
    assert orphans == [
        orphan_hash_rel,
        orphan_yml_rel,
        orphan_sql_prefix_rel,
    ]


def test_find_orphaned_files_custom_prefix_and_nonexistent_dir(tmp_path: Path) -> None:
    assert find_orphaned_files(tmp_path / "does_not_exist", set()) == []

    dbt_dir = tmp_path / "dbt"
    atomic_write_text(dbt_dir / "models/a.sql", "-- CUSTOM_GEN v1\nselect 1\n")
    atomic_write_text(dbt_dir / "models/b.yml", "# Generated by inf2dbt\nversion: 2\n")
    atomic_write_text(dbt_dir / "models/c.sql", "select 3\n")

    orphans = find_orphaned_files(
        dbt_dir,
        set(),
        generator_prefix="-- CUSTOM_GEN",
    )
    assert orphans == [Path("models/a.sql")]


def test_ledger_sets_wal_and_busy_timeout_30000(tmp_path: Path) -> None:
    db_path = tmp_path / ".inf2dbt" / "state.db"
    with StateLedger(db_path) as ledger:
        journal_mode = str(ledger._conn.execute("PRAGMA journal_mode;").fetchone()[0]).lower()
        busy_timeout = int(ledger._conn.execute("PRAGMA busy_timeout;").fetchone()[0])
        foreign_keys = int(ledger._conn.execute("PRAGMA foreign_keys;").fetchone()[0])

    assert journal_mode == "wal"
    assert busy_timeout == SQLITE_BUSY_TIMEOUT_MS == 30000
    assert foreign_keys == 1


def test_ledger_start_run_finish_run_status_and_exception_cleanup(tmp_path: Path) -> None:
    db_path = tmp_path / "state.db"
    with StateLedger(db_path) as ledger:
        r_ok = ledger.start_run("convert", target_dialect="postgres")
        running = ledger.get_run(r_ok)
        assert running is not None
        assert running["status"] == "RUNNING"
        assert running["finished_at"] is None

        ledger.finish_run(r_ok)
        completed = ledger.get_run(r_ok)
        assert completed is not None
        assert completed["status"] == "COMPLETED"
        assert completed["finished_at"] is not None

        r_fail = ledger.start_run("validate")
        ledger.finish_run(r_fail, status="FAILED")
        failed = ledger.get_run(r_fail)
        assert failed is not None
        assert failed["status"] == "FAILED"
        assert failed["finished_at"] is not None

        r_bad = ledger.start_run("propose")
        with pytest.raises(ValueError, match="Unsupported final run status"):
            ledger.finish_run(r_bad, status="BOGUS")
        ledger.finish_run(r_bad, status="COMPLETED")

    crashed_run_id = ""
    with pytest.raises(RuntimeError, match="simulated crash"):
        with StateLedger(db_path) as ledger:
            crashed_run_id = ledger.start_run("convert")
            raise RuntimeError("simulated crash")

    with StateLedger(db_path) as ledger:
        crashed = ledger.get_run(crashed_run_id)
        assert crashed is not None
        assert crashed["status"] == "FAILED"
        assert crashed["finished_at"] is not None


def test_ledger_waits_for_concurrent_writer_under_wal_and_busy_timeout(tmp_path: Path) -> None:
    db_path = tmp_path / "concurrent.db"
    with StateLedger(db_path):
        pass

    lock_acquired = threading.Event()
    writer_err: list[Exception] = []

    def _brief_write_tx() -> None:
        con = sqlite3.connect(str(db_path), timeout=30.0)
        try:
            con.execute("BEGIN IMMEDIATE")
            lock_acquired.set()
            time.sleep(0.12)
            con.commit()
        except Exception as exc:
            writer_err.append(exc)
        finally:
            con.close()

    t = threading.Thread(target=_brief_write_tx)
    t.start()
    assert lock_acquired.wait(timeout=2.0)

    with StateLedger(db_path) as ledger:
        rid = ledger.start_run("ingest")
        ledger.finish_run(rid, status="COMPLETED")
        row = ledger.get_run(rid)
        assert row is not None
        assert row["status"] == "COMPLETED"
        assert row["finished_at"] is not None

    t.join(timeout=2.0)
    assert writer_err == []
