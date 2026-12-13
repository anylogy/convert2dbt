from __future__ import annotations

from pathlib import Path

import pytest
from combined_project import assert_project_contains


def _project(root: Path, files: dict[str, str]) -> Path:
    for rel, text in files.items():
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    return root


_SOURCES = """version: 2
sources:
  - name: erp
    schema: erp
    tables:
      - name: src_orders
"""
_SINGLE = {
    "models/marts/a/fct_a.sql": "select 1 as id\n",
    "models/staging/erp/_erp__sources.yml": _SOURCES,
    "selectors.yml": "selectors:\n  - name: wf_a\n    definition: {method: tag, value: wf_a}\n",
    "dbt_project.yml": "name: p\n",
}


def test_accepts_identical_files_and_extra_entries_in_merged_yaml(tmp_path: Path) -> None:
    single = _project(tmp_path / "single", _SINGLE)
    combined = _project(
        tmp_path / "combined",
        {
            **_SINGLE,
            "models/marts/b/fct_b.sql": "select 2 as id\n",
            "models/staging/erp/_erp__sources.yml": "# header\n"
            + _SOURCES
            + "      - name: src_sales\n",
            "selectors.yml": _SINGLE["selectors.yml"]
            + "  - name: wf_b\n    definition: {method: tag, value: wf_b}\n",
        },
    )
    _project(single, {"target/manifest.json": "{}", ".inf2dbt/runs/r.jsonl": "x"})
    assert_project_contains(single, combined)


@pytest.mark.parametrize(
    ("rel", "text", "message"),
    [
        ("models/marts/a/fct_a.sql", "select 2 as id\n", "differs"),
        ("dbt_project.yml", "name: q\n", "differs"),
        (
            "models/staging/erp/_erp__sources.yml",
            _SOURCES.replace("schema: erp", "schema: other"),
            "!=",
        ),
        (
            "models/staging/erp/_erp__sources.yml",
            _SOURCES.replace("src_orders", "src_sales"),
            "0 entries named",
        ),
        (
            "selectors.yml",
            "selectors:\n  - name: wf_a\n    definition: {method: tag, value: other}\n",
            "!=",
        ),
    ],
)
def test_rejects_changed_files_and_changed_yaml_entries(
    tmp_path: Path, rel: str, text: str, message: str
) -> None:
    single = _project(tmp_path / "single", _SINGLE)
    combined = _project(tmp_path / "combined", {**_SINGLE, rel: text})
    with pytest.raises(AssertionError, match=message):
        assert_project_contains(single, combined)


def test_rejects_a_missing_file(tmp_path: Path) -> None:
    single = _project(tmp_path / "single", _SINGLE)
    combined = _project(
        tmp_path / "combined", {k: v for k, v in _SINGLE.items() if k != "dbt_project.yml"}
    )
    with pytest.raises(AssertionError, match="missing from the combined project"):
        assert_project_contains(single, combined)
