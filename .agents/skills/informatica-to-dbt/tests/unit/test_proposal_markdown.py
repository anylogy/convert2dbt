from __future__ import annotations

from pathlib import Path

from inf2dbt.models.proposal import HierarchyProposal, SelectorSpec
from inf2dbt.propose.hierarchy_planner import render_proposal_markdown_tree


def test_markdown_shows_file_selectors_and_next_step() -> None:
    prop = HierarchyProposal(
        workflow_name="wf_x",
        selectors=[SelectorSpec(name="wf_x", description="all models of wf_x")],
    )
    md = render_proposal_markdown_tree(prop, Path("proposals/wf_x.yml"))
    assert "proposals/wf_x.yml" in md
    assert "`wf_x`: all models of wf_x" in md
    assert "approval_status: APPROVED" in md
    assert "--airflow-dags-dir" in md
