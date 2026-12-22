from __future__ import annotations

import importlib.metadata
import json
from pathlib import Path

import pytest

from odi2dbt.core.result_store import ResultStore, input_key, tool_fingerprint

KEY = input_key(["inputs"])
PAYLOAD = {"z": 1, "a": [2, {"y": "\u00e9"}]}


@pytest.fixture
def store(tmp_path: Path) -> ResultStore:
    store = ResultStore(tmp_path / "results")
    assert store.save("m1", KEY, PAYLOAD)
    return store


def test_returns_the_payload_only_for_the_same_slot_and_key(store: ResultStore) -> None:
    assert json.dumps(store.load("m1", KEY)) == json.dumps(PAYLOAD)  # same key order
    assert store.load("m1", input_key(["other inputs"])) is None
    assert store.load("m2", KEY) is None
    store.path("m2").write_bytes(store.path("m1").read_bytes())
    assert store.load("m2", KEY) is None


def test_ignores_a_damaged_entry(store: ResultStore, tmp_path: Path) -> None:
    path = store.path("m1")
    good = path.read_text(encoding="utf-8")
    edited = json.dumps({**json.loads(good), "payload": {"z": 2}})
    for bad in ("", good[:-5], "[]", "{}", edited):
        path.write_text(bad, encoding="utf-8")
        assert store.load("m1", KEY) is None
    path.unlink()
    (tmp_path / "elsewhere.json").write_text(good, encoding="utf-8")
    path.symlink_to(tmp_path / "elsewhere.json")
    assert store.load("m1", KEY) is None


def test_save_reports_a_folder_it_cannot_write(tmp_path: Path) -> None:
    (tmp_path / "file").write_text("", encoding="utf-8")
    assert ResultStore(tmp_path / "file" / "results").save("m1", KEY, PAYLOAD) is False


def test_fingerprint_follows_file_content_and_is_empty_in_doubt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    code = tmp_path / "code"
    code.mkdir()
    (code / "a.py").write_text("x = 1\n", encoding="utf-8")
    before = tool_fingerprint([code])
    assert before and before == tool_fingerprint([code])
    (code / "a.py").write_text("x = 2\n", encoding="utf-8")
    assert tool_fingerprint([code]) != before
    assert tool_fingerprint([code, tmp_path / "missing"]) == ""

    def _missing(name: str) -> str:
        raise importlib.metadata.PackageNotFoundError(name)

    monkeypatch.setattr(importlib.metadata, "version", _missing)
    assert tool_fingerprint([code]) == ""
