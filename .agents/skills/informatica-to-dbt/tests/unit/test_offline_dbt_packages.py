from __future__ import annotations

from pathlib import Path

import yaml

from inf2dbt.convert.dbt_packages import (
    VENDORED_DBT_PACKAGES,
    find_hub_dependencies,
    install_vendored_packages,
    resolve_vendored_packages_dir,
)


def test_vendored_packages_declare_no_hub_dependencies() -> None:
    root = resolve_vendored_packages_dir()
    assert root is not None
    for name in VENDORED_DBT_PACKAGES:
        assert find_hub_dependencies(root / name) == [], name


def test_install_copies_packages_matching_emitted_packages_yml(tmp_path: Path) -> None:
    from inf2dbt.convert.dbt_emitter import render_template

    diags = install_vendored_packages(tmp_path)
    assert [d for d in diags if d.severity.value == "ERROR"] == []
    packages = yaml.safe_load(render_template("packages.yml.j2", packages_mode="local"))
    for entry in packages["packages"]:
        assert (tmp_path / entry["local"] / "dbt_project.yml").is_file(), entry
    assert not (tmp_path / "vendor" / "audit_helper_ext" / "integration_tests").exists()


def test_install_fails_closed_on_hub_dependency(tmp_path: Path) -> None:
    src = tmp_path / "src"
    for name in VENDORED_DBT_PACKAGES:
        (src / name).mkdir(parents=True)
        (src / name / "dbt_project.yml").write_text("name: x\n")
    (src / "audit_helper" / "packages.yml").write_text(
        "packages:\n  - package: dbt-labs/dbt_utils\n    version: '1.0.0'\n"
    )
    diags = install_vendored_packages(tmp_path / "dbt", vendored_dir=src)
    assert [d.code for d in diags] == ["INF-SEC-001"]
    assert not (tmp_path / "dbt" / "vendor" / "audit_helper").exists()
