from __future__ import annotations

import argparse
from pathlib import Path

import pytest

from inf2dbt.convert.dbt_emitter import render_template
from inf2dbt.convert.dbt_packages import (
    PROJECT_PACKAGES_DIR,
    check_project_packages,
    install_vendored_packages,
)

VENDOR = PROJECT_PACKAGES_DIR.as_posix()


def _project(tmp_path: Path, packages_yml: str, *, install: bool = True) -> Path:
    if install:
        assert [d for d in install_vendored_packages(tmp_path) if d.severity.value == "ERROR"] == []
    (tmp_path / "packages.yml").write_text(packages_yml, encoding="utf-8")
    return tmp_path


def test_generated_local_packages_yml_passes(tmp_path: Path) -> None:
    root = _project(tmp_path, render_template("packages.yml.j2", packages_mode="local"))
    assert check_project_packages(root) == []


def test_generated_hub_packages_yml_passes_only_in_hub_mode(tmp_path: Path) -> None:
    hub_yml = render_template("packages.yml.j2", packages_mode="hub")
    root = _project(tmp_path, hub_yml, install=False)
    assert check_project_packages(root, packages_mode="hub") == []
    problems = check_project_packages(root, packages_mode="local")
    assert problems and all("needs dbt Hub" in p for p in problems), problems


@pytest.mark.parametrize(
    ("body", "fragment"),
    [
        (
            "packages:\n  - git: https://x.invalid/x.git\n    revision: main\n",
            "['git', 'revision']",
        ),
        ("packages:\n  - tarball: https://x.invalid/x.tgz\n    name: x\n", "['name', 'tarball']"),
        ("packages:\n  - private: org/repo\n", "['private']"),
        ("packages:\n  - package: dbt-labs/dbt_utils\n    version: '1.3.0'\n", "needs dbt Hub"),
        ("packages:\n  - local: ../../elsewhere\n", "is not one of"),
        ("packages:\n  - local: /opt/pkgs/dbt_utils\n", "is not one of"),
        ("packages:\n  - local: VENDOR/evil_pkg\n", "is not one of"),
        ("packages:\n  - local: VENDOR/../dbt_utils\n", "is not one of"),
        ("packages:\n  - local: VENDOR/dbt_utils\n    extra: 1\n", "only local vendored"),
        ("packages: []\nprojects:\n  - name: other\n", "key 'projects'"),
        ("packages:\n  - just-a-string\n", "is not a mapping"),
    ],
)
def test_package_entries_outside_allowlist(tmp_path: Path, body: str, fragment: str) -> None:
    root = _project(tmp_path, body.replace("VENDOR", VENDOR), install=False)
    problems = check_project_packages(root)
    assert any(fragment in p for p in problems), problems


def test_dependencies_yml_is_checked_too(tmp_path: Path) -> None:
    (tmp_path / "dependencies.yml").write_text(
        "packages:\n  - git: https://example.invalid/x.git\n"
    )
    assert any("dependencies.yml" in p for p in check_project_packages(tmp_path))


def test_hub_mode_rejects_unlisted_or_unversioned_packages(tmp_path: Path) -> None:
    body = (
        "packages:\n  - package: evil/pkg\n    version: '1.0.0'\n  - package: dbt-labs/dbt_utils\n"
    )
    problems = check_project_packages(_project(tmp_path, body, install=False), packages_mode="hub")
    assert len(problems) == 2, problems


def test_local_package_must_exist(tmp_path: Path) -> None:
    root = _project(tmp_path, f"packages:\n  - local: {VENDOR}/dbt_utils\n", install=False)
    assert check_project_packages(root) == [f"local package folder {VENDOR}/dbt_utils is missing"]


def test_changed_added_or_removed_vendored_files_are_detected(tmp_path: Path) -> None:
    root = _project(tmp_path, f"packages:\n  - local: {VENDOR}/dbt_utils\n")
    pkg = root / VENDOR / "dbt_utils"
    (pkg / "dbt_project.yml").write_text("name: dbt_utils\non-run-end: ['drop schema x']\n")
    removed = sorted(pkg.glob("macros/**/*.sql"))[0]
    removed.unlink()
    (pkg / "macros" / "evil.sql").write_text("{% macro evil() %}{% endmacro %}")
    problems = check_project_packages(root)
    assert "dbt_utils/dbt_project.yml does not match the vendored SHA256SUMS" in problems
    assert "dbt_utils/macros/evil.sql is not in the vendored SHA256SUMS" in problems
    assert any(p.endswith(" is missing") for p in problems), problems


def test_symlink_in_vendored_package_is_rejected(tmp_path: Path) -> None:
    root = _project(tmp_path, f"packages:\n  - local: {VENDOR}/dbt_utils\n")
    (root / VENDOR / "dbt_utils" / "link.sql").symlink_to(tmp_path / "packages.yml")
    assert "dbt_utils/link.sql is a symbolic link" in check_project_packages(root)


def test_vendored_package_with_hub_dependency_is_rejected(tmp_path: Path) -> None:
    root = _project(tmp_path, f"packages:\n  - local: {VENDOR}/audit_helper\n")
    (root / VENDOR / "audit_helper" / "packages.yml").write_text(
        "packages:\n  - package: dbt-labs/dbt_utils\n    version: '1.3.0'\n"
    )
    problems = check_project_packages(root)
    assert any(p.startswith("audit_helper: packages.yml:") for p in problems), problems


def test_hub_mode_needs_allow_external_egress() -> None:
    from inf2dbt.cli import _check_packages_mode

    with pytest.raises(ValueError, match="allow-external-egress"):
        _check_packages_mode(argparse.Namespace(packages_mode="hub", allow_external_egress=False))
    _check_packages_mode(argparse.Namespace(packages_mode="hub", allow_external_egress=True))
    _check_packages_mode(argparse.Namespace(packages_mode="local", allow_external_egress=False))


def test_validate_project_directory_reports_package_problems(tmp_path: Path) -> None:
    from inf2dbt.validate.static_validator import validate_project_directory

    (tmp_path / "models").mkdir()
    (tmp_path / "models" / "a.sql").write_text("select 1 as a")
    (tmp_path / "dbt_project.yml").write_text("name: p\nversion: '1.0'\nconfig-version: 2\n")
    (tmp_path / "packages.yml").write_text("packages:\n  - git: https://x.invalid/x.git\n")
    report = validate_project_directory(tmp_path)
    msgs = [d.message for d in report.diagnostics if d.code == "INF-VAL-005"]
    assert not report.passed
    assert len(msgs) == 1 and "dbt packages outside the allowlist" in msgs[0], msgs
