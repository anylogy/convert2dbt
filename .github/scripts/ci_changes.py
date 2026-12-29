#!/usr/bin/env python3
"""Decide which CI jobs a change needs, so CI spends no minutes on unaffected skills.

Usage:
  git diff --name-only --no-renames A B | python3 .github/scripts/ci_changes.py
                                                                     changed paths on stdin
  python3 .github/scripts/ci_changes.py --all                        run every job
  python3 .github/scripts/ci_changes.py --self-test                  check the rules below

It prints three GitHub Actions outputs (JSON lists of skill folder names):
  skills=[...]   the skills whose checks and test suite must run
  dag=[...]      the skills whose Airflow DagBag jobs must run
  oracle=[...]   the skills whose Oracle parity jobs must run

The rules fail safe: a path they do not know runs every job.
  - .agents/skills/<skill>/... always runs that skill's suite. Its runtime jobs run too, unless:
    - the path only affects the skill suite (references/, evals/, *.md, LICENSE,
      tests/unit/test_*.py, DuckDB/E2E-only integration tests, or the app wheel / SHA256SUMS /
      SBOM artifacts rebuilt by make wheel/sbom), which skips dag and oracle;
    - the path is DAG/Cosmos-only (DAG templates, cosmos_emitter, dag_manifests, dag_gate,
      or DAG integration tests), which runs dag and skips oracle;
    - the path is Oracle/reconcile/SQL-dialect-only (reconcile/*, dialects, expr_translator,
      outer_join, typeflow, recon_audit_helper.sql.j2, scripts/site_acceptance.py,
      oracle_harness, test_sample_data_parity, or test_site_acceptance_oracle), which runs
      oracle and skips dag.
  - docs/... and *.md at the repository root run nothing (no test reads them).
  - Any other path (the workflow, CI scripts, the Makefile, shared fixtures) runs every job.
"""

from __future__ import annotations

import json
import re
import sys
from typing import NamedTuple

SKILLS = ("informatica-to-dbt", "odi-to-dbt")
_NO_RUNTIME = re.compile(
    r"^(?:"
    r"references/"
    r"|evals/"
    r"|[^/]+\.md$"
    r"|LICENSE$"
    r"|tests/unit/test_[^/]+\.py$"
    r"|tests/integration/test_(?:phase2_end_to_end|phase4_duckdb_parity)\.py$"
    r"|vendor/wheels/(?:inf2dbt|odi2dbt)-[^/]+\.whl$"
    r"|vendor/wheels/SHA256SUMS$"
    r"|vendor/SBOM\.cdx\.json$"
    r"|vendor/THIRD_PARTY_LICENSES\.md$"
    r")"
)
_DAG_ONLY = re.compile(
    r"^(?:"
    r"assets/templates/(?:cosmos_[^/]+\.py\.j2|dag_manifest_slices\.py\.j2"
    r"|shared_staging_dag\.py\.j2|hop_offload\.yml\.j2|offload_manifest\.yml\.j2)$"
    r"|src/(?:inf2dbt|odi2dbt)/(?:convert/cosmos_emitter\.py|core/dag_manifests\.py"
    r"|validate/dag_gate\.py)$"
    r"|tests/integration/(?:dagbag_probe\.py|dag_scale_estate\.py"
    r"|test_airflow_dag_run\.py|test_airflow_dagbag_[^/]+\.py"
    r"|test_issue90_shared_table_dags\.py|test_shared_staging_runtime\.py)$"
    r")"
)
_ORACLE_ONLY = re.compile(
    r"^(?:"
    r"assets/templates/recon_audit_helper\.sql\.j2$"
    r"|scripts/site_acceptance\.py$"
    r"|src/(?:inf2dbt|odi2dbt)/reconcile/.+$"
    r"|src/(?:inf2dbt|odi2dbt)/convert/(?:dialects|empty_strings|expr_translator"
    r"|outer_join|row_state|typeflow)\.py$"
    r"|tests/integration/(?:oracle_harness\.py|test_generated_sql_oracle\.py"
    r"|test_sample_data_parity\.py"
    r"|test_site_acceptance_oracle\.py)$"
    r")"
)
_NOTHING = re.compile(r"^(?:docs/.*|[^/]+\.md)$")


class CiTargets(NamedTuple):
    skills: list[str]
    dag: list[str]
    oracle: list[str]

    @classmethod
    def all_jobs(cls) -> CiTargets:
        return cls(list(SKILLS), list(SKILLS), list(SKILLS))


def decide(paths: list[str]) -> CiTargets:
    skills: set[str] = set()
    dag: set[str] = set()
    oracle: set[str] = set()
    for raw in paths:
        path = raw.strip()
        if not path or _NOTHING.match(path):
            continue
        match = re.match(r"^\.agents/skills/([^/]+)/(.+)$", path)
        if match and match.group(1) in SKILLS:
            skill, rest = match.groups()
            skills.add(skill)
            if _NO_RUNTIME.match(rest):
                continue
            if _DAG_ONLY.match(rest):
                dag.add(skill)
            elif _ORACLE_ONLY.match(rest):
                oracle.add(skill)
            else:
                dag.add(skill)
                oracle.add(skill)
            continue
        return CiTargets.all_jobs()
    return CiTargets(sorted(skills), sorted(dag), sorted(oracle))


_CASES: list[tuple[list[str], CiTargets]] = [
    ([], CiTargets([], [], [])),
    (
        ["docs/odi-to-dbt/architecture/01-end-to-end-architecture.md", "CLAUDE.md"],
        CiTargets([], [], []),
    ),
    (
        [".agents/skills/odi-to-dbt/src/odi2dbt/cli.py", "docs/cli.py"],
        CiTargets(["odi-to-dbt"], ["odi-to-dbt"], ["odi-to-dbt"]),
    ),
    ([".agents/skills/odi-to-dbt/references/overrides.md"], CiTargets(["odi-to-dbt"], [], [])),
    ([".agents/skills/odi-to-dbt/SKILL.md"], CiTargets(["odi-to-dbt"], [], [])),
    ([".agents/skills/odi-to-dbt/LICENSE"], CiTargets(["odi-to-dbt"], [], [])),
    (
        [".agents/skills/informatica-to-dbt/tests/unit/test_x.py"],
        CiTargets(["informatica-to-dbt"], [], []),
    ),
    (
        [".agents/skills/odi-to-dbt/tests/integration/test_phase4_duckdb_parity.py"],
        CiTargets(["odi-to-dbt"], [], []),
    ),
    (
        [".agents/skills/informatica-to-dbt/tests/unit/gateway_replay.py"],
        CiTargets(["informatica-to-dbt"], ["informatica-to-dbt"], ["informatica-to-dbt"]),
    ),
    (
        [".agents/skills/odi-to-dbt/src/odi2dbt/cli.py", ".agents/skills/odi-to-dbt/SKILL.md"],
        CiTargets(["odi-to-dbt"], ["odi-to-dbt"], ["odi-to-dbt"]),
    ),
    (
        [
            ".agents/skills/informatica-to-dbt/src/inf2dbt/convert/cosmos_emitter.py",
            ".agents/skills/informatica-to-dbt/vendor/wheels/inf2dbt-0.1.0-py3-none-any.whl",
            ".agents/skills/informatica-to-dbt/vendor/wheels/SHA256SUMS",
            ".agents/skills/informatica-to-dbt/vendor/SBOM.cdx.json",
            ".agents/skills/informatica-to-dbt/vendor/THIRD_PARTY_LICENSES.md",
        ],
        CiTargets(["informatica-to-dbt"], ["informatica-to-dbt"], []),
    ),
    (
        [
            ".agents/skills/odi-to-dbt/assets/templates/cosmos_dag.py.j2",
            ".agents/skills/odi-to-dbt/assets/templates/shared_staging_dag.py.j2",
        ],
        CiTargets(["odi-to-dbt"], ["odi-to-dbt"], []),
    ),
    (
        [".agents/skills/informatica-to-dbt/tests/integration/test_airflow_dagbag_scale.py"],
        CiTargets(["informatica-to-dbt"], ["informatica-to-dbt"], []),
    ),
    (
        [".agents/skills/odi-to-dbt/tests/integration/test_airflow_dag_run.py"],
        CiTargets(["odi-to-dbt"], ["odi-to-dbt"], []),
    ),
    (
        [
            ".agents/skills/informatica-to-dbt/src/inf2dbt/reconcile/oracle_adapter.py",
            ".agents/skills/informatica-to-dbt/vendor/wheels/inf2dbt-0.1.0-py3-none-any.whl",
            ".agents/skills/informatica-to-dbt/vendor/wheels/SHA256SUMS",
            ".agents/skills/informatica-to-dbt/vendor/SBOM.cdx.json",
            ".agents/skills/informatica-to-dbt/vendor/THIRD_PARTY_LICENSES.md",
        ],
        CiTargets(["informatica-to-dbt"], [], ["informatica-to-dbt"]),
    ),
    (
        [
            ".agents/skills/odi-to-dbt/src/odi2dbt/convert/expr_translator.py",
            ".agents/skills/odi-to-dbt/src/odi2dbt/convert/dialects.py",
            ".agents/skills/odi-to-dbt/src/odi2dbt/convert/outer_join.py",
            ".agents/skills/odi-to-dbt/src/odi2dbt/convert/typeflow.py",
            ".agents/skills/odi-to-dbt/assets/templates/recon_audit_helper.sql.j2",
        ],
        CiTargets(["odi-to-dbt"], [], ["odi-to-dbt"]),
    ),
    (
        [
            ".agents/skills/informatica-to-dbt/tests/integration/oracle_harness.py",
            ".agents/skills/informatica-to-dbt/tests/integration/test_sample_data_parity.py",
        ],
        CiTargets(["informatica-to-dbt"], [], ["informatica-to-dbt"]),
    ),
    (
        [
            ".agents/skills/informatica-to-dbt/tests/integration/test_site_acceptance_oracle.py",
        ],
        CiTargets(["informatica-to-dbt"], [], ["informatica-to-dbt"]),
    ),
    (
        [".agents/skills/odi-to-dbt/scripts/site_acceptance.py"],
        CiTargets(["odi-to-dbt"], [], ["odi-to-dbt"]),
    ),
    (
        [
            ".agents/skills/odi-to-dbt/src/odi2dbt/validate/dag_gate.py",
            ".agents/skills/odi-to-dbt/src/odi2dbt/convert/expr_translator.py",
        ],
        CiTargets(["odi-to-dbt"], ["odi-to-dbt"], ["odi-to-dbt"]),
    ),
    (
        [
            ".agents/skills/informatica-to-dbt/src/inf2dbt/core/dag_manifests.py",
            ".agents/skills/odi-to-dbt/src/odi2dbt/reconcile/runner.py",
        ],
        CiTargets(list(SKILLS), ["informatica-to-dbt"], ["odi-to-dbt"]),
    ),
    (
        [".agents/skills/informatica-to-dbt/src/inf2dbt/convert/legacy_tests.py"],
        CiTargets(["informatica-to-dbt"], ["informatica-to-dbt"], ["informatica-to-dbt"]),
    ),
    (
        [
            ".agents/skills/informatica-to-dbt/vendor/wheels/sqlglot-30.38.0-py3-none-any.whl",
            ".agents/skills/informatica-to-dbt/vendor/wheels/SHA256SUMS",
        ],
        CiTargets(["informatica-to-dbt"], ["informatica-to-dbt"], ["informatica-to-dbt"]),
    ),
    (
        [".agents/skills/odi-to-dbt/requirements-runtime.lock.txt"],
        CiTargets(["odi-to-dbt"], ["odi-to-dbt"], ["odi-to-dbt"]),
    ),
    (
        [".agents/skills/odi-to-dbt/vendor/dbt_packages/dbt_utils/dbt_project.yml"],
        CiTargets(["odi-to-dbt"], ["odi-to-dbt"], ["odi-to-dbt"]),
    ),
    (["tests/fixtures/odi/x.xml"], CiTargets.all_jobs()),
    ([".github/workflows/ci.yml"], CiTargets.all_jobs()),
    ([".github/workflows/release-package.yml"], CiTargets.all_jobs()),
    ([".github/scripts/build_release_package.py"], CiTargets.all_jobs()),
    (["Makefile", "docs/a.md"], CiTargets.all_jobs()),
    ([".agents/skills/new-skill/SKILL.md"], CiTargets.all_jobs()),
]


def _self_test() -> int:
    failed = 0
    for paths, want in _CASES:
        got = decide(paths)
        if got != want:
            failed += 1
            print(f"FAIL {paths}: got {got}, want {want}", file=sys.stderr)
    print(f"ci_changes self-test: {len(_CASES) - failed} passed, {failed} failed")
    return 1 if failed else 0


def main(argv: list[str]) -> int:
    if argv[1:] == ["--self-test"]:
        return _self_test()
    if argv[1:] == ["--all"]:
        targets = CiTargets.all_jobs()
    elif len(argv) == 1:
        paths = sys.stdin.read().splitlines()
        targets = decide(paths)
        print(f"{len(paths)} changed path(s)", file=sys.stderr)
    else:
        print(__doc__.strip().splitlines()[2], file=sys.stderr)
        return 2
    print(f"skills={json.dumps(targets.skills)}")
    print(f"dag={json.dumps(targets.dag)}")
    print(f"oracle={json.dumps(targets.oracle)}")
    print(
        f"suites: {targets.skills or 'none'}; "
        f"dag jobs: {targets.dag or 'none'}; "
        f"oracle jobs: {targets.oracle or 'none'}",
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
