#!/usr/bin/env python3
"""Fail when a file that must be identical in both skills differs.

Usage: check_shared_files.py [--fix-from informatica-to-dbt|odi-to-dbt]

Each skill is self-contained for the air gap, so shared source, test and script code is
copied, not imported. The copies are listed in SHARED below; their headers say "keep the copies
in step". `{pkg}` in a path stands for the skill's Python package (inf2dbt or odi2dbt), for
source modules that must be identical. With --fix-from, copy every differing file from that
skill to the other one.
"""

from __future__ import annotations

import shutil
import sys
from pathlib import Path

SKILLS_DIR = Path(__file__).resolve().parents[2] / ".agents" / "skills"
SKILLS = ("informatica-to-dbt", "odi-to-dbt")
PACKAGES = {"informatica-to-dbt": "inf2dbt", "odi-to-dbt": "odi2dbt"}
SHARED = (
    "LICENSE",
    "requirements-runtime.in",
    "requirements-runtime.lock.txt",
    "assets/templates/dag_manifest_slices.py.j2",
    "assets/templates/scd2_history.sql.j2",
    "assets/templates/shared_staging_dag.py.j2",
    "src/{pkg}/core/coverage.py",
    "src/{pkg}/core/dag_manifests.py",
    "src/{pkg}/core/escaping.py",
    "src/{pkg}/core/parallel.py",
    "src/{pkg}/core/redaction.py",
    "src/{pkg}/core/result_store.py",
    "src/{pkg}/core/scd2.py",
    "src/{pkg}/validate/jinja_allowlist.py",
    "scripts/gen_sbom.py",
    "scripts/lock_runtime_requirements.sh",
    "scripts/record_gateway_replies.py",
    "scripts/site_acceptance.py",
    "tests/ssh_test_signer.py",
    "tests/integration/dagbag_probe.py",
    "tests/integration/oracle_harness.py",
    "tests/integration/test_airflow_dagbag_scale.py",
    "tests/integration/test_shared_staging_runtime.py",
    "tests/integration/test_site_acceptance_oracle.py",
    "tests/unit/dag_slice_stubs.py",
    "tests/unit/gateway_record.py",
    "tests/unit/gateway_replay.py",
    "tests/unit/test_core_coverage.py",
    "tests/unit/test_core_redaction.py",
    "tests/unit/test_dag_manifests.py",
    "tests/unit/gateway_cassettes/redirect_to_other_host.yml",
    "tests/unit/test_diagnostic_codes_reference.py",
    "tests/unit/test_gateway_recordings.py",
    "tests/unit/test_sbom_manifest.py",
    "tests/unit/test_site_acceptance.py",
    "vendor/wheels/PYTHON_VERSION",
)


def main(argv: list[str]) -> int:
    args = argv[1:]
    source = None
    if len(args) == 2 and args[0] == "--fix-from" and args[1] in SKILLS:
        source = args[1]
    elif args:
        print(__doc__, file=sys.stderr)
        return 2
    problems = []
    for rel in SHARED:
        paths = {s: SKILLS_DIR / s / rel.format(pkg=PACKAGES[s]) for s in SKILLS}
        missing = [s for s, p in paths.items() if not p.is_file()]
        if missing:
            problems.append(f"{rel}: missing in {', '.join(missing)}")
            continue
        a, b = paths.values()
        if a.read_bytes() == b.read_bytes():
            continue
        if source:
            target = next(s for s in SKILLS if s != source)
            shutil.copyfile(paths[source], paths[target])
            print(f"copied {rel} from {source} to {target}")
        else:
            problems.append(f"{rel}: the two copies differ")
    for p in problems:
        print(f"error: {p}", file=sys.stderr)
    if problems:
        print(
            "Fix: edit one copy, then run check_shared_files.py --fix-from <that skill>.",
            file=sys.stderr,
        )
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
