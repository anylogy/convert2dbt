from __future__ import annotations

from pathlib import Path

import pytest

try:
    from inf2dbt.core import coverage
    from inf2dbt.state.ledger import StateLedger
except ModuleNotFoundError:
    from odi2dbt.core import coverage
    from odi2dbt.state.ledger import StateLedger


@pytest.mark.parametrize(
    ("status", "route", "bucket"),
    [
        ("VERIFIED", "DETERMINISTIC", "verified"),
        ("CONVERTED", "OFFLOAD_ETL", "converted"),
        ("PARTIAL", "HYBRID_LLM", "blocked"),
        ("FAILED", None, "blocked"),
        ("SKIPPED", "SKIP_DORMANT", "dormant"),
        ("SKIPPED", "OFFLOAD_ETL", "offloaded"),
        (None, "OFFLOAD_ETL", "offloaded"),
        (None, "MANUAL_REDESIGN", "manual_redesign"),
        (None, "HYBRID_LLM", "pending"),
        (None, None, "pending"),
    ],
)
def test_coverage_bucket(status: str | None, route: str | None, bucket: str) -> None:
    assert coverage.coverage_bucket(status, route) == bucket


def test_buckets_add_up_and_folders_split() -> None:
    total, folders = coverage.summarize_coverage(
        ["HR/m1", "HR/m2", "FIN/m1", "FIN/m1", "m_root"],
        conversions={
            "HR/m1": "VERIFIED",
            "HR/m2": "PARTIAL",
            "FIN/m1": "CONVERTED",
            "X/gone": "FAILED",
        },
        routes={"m_root": "OFFLOAD_ETL"},
    )
    assert total["mappings"] == 4
    assert sum(total[b] for b in coverage.BUCKETS) == 4
    assert (total["converted_pct"], total["verified_pct"]) == (50.0, 25.0)
    assert [(f["folder"], f["mappings"]) for f in folders] == [("-", 1), ("FIN", 1), ("HR", 2)]


def test_percentages_never_round_up_to_complete() -> None:
    ids = [f"F/m{i}" for i in range(3000)]
    total, _ = coverage.summarize_coverage(
        ids, conversions={i: "VERIFIED" for i in ids[1:]}, routes={}
    )
    assert total["verified_pct"] == 99.9


def test_empty_ledger_reports_zero(tmp_path: Path) -> None:
    with StateLedger(tmp_path / "state.db") as ledger:
        total, folders = ledger.coverage()
    assert total["mappings"] == 0
    assert total["verified_pct"] == 0.0
    assert folders == []


def test_ledger_uses_the_latest_route_and_conversion(tmp_path: Path) -> None:
    with StateLedger(tmp_path / "state.db") as ledger:
        first = ledger.start_run("ingest")
        second = ledger.start_run("ingest")

        def insert(table: str, **values: object) -> None:
            # Fill the NOT NULL columns that the two skills name differently.
            for col in ledger._conn.execute(f"PRAGMA table_info({table})"):
                if col["notnull"] and col["dflt_value"] is None:
                    values.setdefault(col["name"], 1 if col["type"] == "INTEGER" else "x")
            marks = ", ".join("?" * len(values))
            ledger._conn.execute(
                f"INSERT INTO {table} ({', '.join(values)}) VALUES ({marks})",
                tuple(values.values()),
            )

        for run in (first, second):
            for name in ("m1", "m2"):
                aid = f"F/{name}"
                insert("source_artifacts", run_id=run, artifact_id=aid, object_type="MAPPING")
            insert("source_artifacts", run_id=run, artifact_id="F/other", object_type="WORKFLOW")
        insert("assessments", run_id=first, artifact_id="F/m1", route="HYBRID_LLM")
        insert("assessments", run_id=second, artifact_id="F/m1", route="OFFLOAD_ETL")
        insert("conversions", run_id=first, artifact_id="F/m2", attempt=1, status="PARTIAL")
        insert("conversions", run_id=second, artifact_id="F/m2", attempt=1, status="CONVERTED")
        total, _ = ledger.coverage()
    assert total["mappings"] == 2
    assert (total["offloaded"], total["converted"], total["blocked"]) == (1, 1, 0)
