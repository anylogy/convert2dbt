from __future__ import annotations

from pathlib import Path

from odi2dbt.models.proposal import HierarchyProposal, ProposedModel


def _proposal(blockers: list[str]) -> HierarchyProposal:
    return HierarchyProposal(
        proposal_id="p1",
        artifact_id="a1",
        mapping_name="M",
        folder_name="F",
        cosmos_dag_path="airflow/dags/dag_m.py",
        models=[
            ProposedModel(
                layer="marts",
                model_name="tgt",
                relative_path="models/marts/f/tgt.sql",
                materialization="incremental",
                unique_key=["ID"],
                merge_exclude_columns=["CREATED_AT"],
                review_blockers=blockers,
            )
        ],
    )


def test_markdown_lists_blockers_keys_and_next_step() -> None:
    md = _proposal(["no IKM in the export"]).to_markdown_tree(Path("p/f__m.yml"))
    assert "`tgt`: no IKM in the export" in md
    assert "unique key ID; not updated on merge: CREATED_AT" in md
    assert "p/f__m.yml" in md and "`PROPOSED`" in md
    assert "status: APPROVED" in md


def test_markdown_says_when_there_are_no_blockers() -> None:
    md = _proposal([]).to_markdown_tree()
    assert "## Review Blockers\n\nNone." in md
