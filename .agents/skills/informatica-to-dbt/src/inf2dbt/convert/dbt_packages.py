"""Install pre-vendored dbt packages into a generated project for air-gapped `dbt deps`."""

from __future__ import annotations

import fnmatch
import hashlib
import shutil
from pathlib import Path, PurePosixPath

import yaml

from inf2dbt.core.io_safety import atomic_install_dir
from inf2dbt.core.strict_yaml import DuplicateKeyError, load_yaml_strict
from inf2dbt.models.diagnostics import ConversionDiagnostic

VENDORED_DBT_PACKAGES: tuple[str, ...] = ("dbt_utils", "audit_helper", "audit_helper_ext")
PROJECT_PACKAGES_DIR = PurePosixPath("vendor")
HUB_PACKAGES = frozenset({"dbt-labs/dbt_utils", "dbt-labs/audit_helper"})
COPY_IGNORE_PATTERNS: tuple[str, ...] = (
    "integration_tests",
    "docs",
    ".github",
    ".git",
    "*.upstream",
    "poetry.lock",
    "tests",
)
_COPY_IGNORE = shutil.ignore_patterns(*COPY_IGNORE_PATTERNS)
_DEPENDENCY_FILES: tuple[str, ...] = ("packages.yml", "dependencies.yml")


def resolve_vendored_packages_dir() -> Path | None:
    """Find vendor/dbt_packages in a source checkout or inside an installed wheel."""
    here = Path(__file__).resolve()
    for candidate in (
        here.parents[3] / "vendor" / "dbt_packages",
        here.parents[1] / "_vendor" / "dbt_packages",
    ):
        if candidate.is_dir():
            return candidate
    return None


def find_hub_dependencies(package_dir: Path) -> list[str]:
    """Return non-local dependency entries declared by a package (each needs network)."""
    found: list[str] = []
    for name in _DEPENDENCY_FILES:
        dep_file = package_dir / name
        if not dep_file.is_file():
            continue
        data = load_yaml_strict(dep_file) or {}
        for entry in data.get("packages") or []:
            if isinstance(entry, dict) and "local" not in entry:
                found.append(f"{dep_file.name}: {entry}")
    return found


def install_vendored_packages(
    dbt_dir: Path,
    *,
    vendored_dir: Path | None = None,
) -> list[ConversionDiagnostic]:
    """Install vendored packages atomically into <dbt_dir>/vendor/ so packages.yml resolves.

    Fails closed: a package that declares a dbt Hub dependency is not installed, and an
    ERROR diagnostic is returned, because `dbt deps` would try to reach the internet.
    Each package is staged in a sibling temporary directory and swapped into place cleanly,
    replacing any partial or stale copy without leaving incomplete directories on failure.
    """
    diags: list[ConversionDiagnostic] = []
    src_root = vendored_dir or resolve_vendored_packages_dir()
    if src_root is None:
        return [
            ConversionDiagnostic.from_code(
                "INF-GEN-006",
                source_artifact="packages.yml",
                message="Vendored dbt packages not found (vendor/dbt_packages); "
                "packages.yml cannot be resolved offline.",
            )
        ]
    dest_root = dbt_dir / Path(*PROJECT_PACKAGES_DIR.parts)
    for name in VENDORED_DBT_PACKAGES:
        src = src_root / name
        if not src.is_dir():
            diags.append(
                ConversionDiagnostic.from_code(
                    "INF-GEN-006",
                    source_artifact="packages.yml",
                    message=f"Vendored dbt package '{name}' is missing from {src_root}.",
                )
            )
            continue
        hub_deps = find_hub_dependencies(src)
        if hub_deps:
            diags.append(
                ConversionDiagnostic.from_code(
                    "INF-SEC-001",
                    source_artifact=f"vendor/{name}",
                    message=(
                        f"Vendored dbt package '{name}' declares dbt Hub dependencies "
                        f"({'; '.join(hub_deps)}); `dbt deps` would need internet access."
                    ),
                )
            )
            continue
        dest = dest_root / name
        atomic_install_dir(src, dest, ignore=_COPY_IGNORE)
    return diags


def _read_vendored_sums(src_root: Path) -> dict[str, str] | None:
    sums_file = src_root / "SHA256SUMS"
    if not sums_file.is_file():
        return None
    sums: dict[str, str] = {}
    for line in sums_file.read_text(encoding="utf-8").splitlines():
        digest, _, rel = line.strip().partition("  ")
        if rel:
            sums[rel] = digest
    return sums


def _copied(rel_in_package: str) -> bool:
    """True when install_vendored_packages copies this file (no part matches an ignore pattern)."""
    return not any(
        fnmatch.fnmatch(part, pattern)
        for part in PurePosixPath(rel_in_package).parts
        for pattern in COPY_IGNORE_PATTERNS
    )


def _vendored_copy_problems(folder: Path, name: str, sums: dict[str, str]) -> list[str]:
    """Compare an installed package folder with the vendored SHA256SUMS, file by file."""
    expected = {
        rel[len(name) + 1 :]: digest
        for rel, digest in sums.items()
        if rel.startswith(f"{name}/") and _copied(rel[len(name) + 1 :])
    }
    problems: list[str] = []
    seen: set[str] = set()
    for path in sorted(folder.rglob("*")):
        rel = path.relative_to(folder).as_posix()
        if path.is_symlink():
            problems.append(f"{name}/{rel} is a symbolic link")
            continue
        if not path.is_file():
            continue
        seen.add(rel)
        digest = expected.get(rel)
        if digest is None:
            problems.append(f"{name}/{rel} is not in the vendored SHA256SUMS")
        elif hashlib.sha256(path.read_bytes()).hexdigest() != digest:
            problems.append(f"{name}/{rel} does not match the vendored SHA256SUMS")
    problems.extend(f"{name}/{rel} is missing" for rel in sorted(set(expected) - seen))
    problems.extend(f"{name}: {dep}" for dep in find_hub_dependencies(folder))
    return problems


def _entry_problems(entry: object, where: str, packages_mode: str) -> tuple[list[str], str | None]:
    """Check one packages entry; return (problems, vendored package name for a local entry)."""
    if not isinstance(entry, dict):
        return [f"{where} is not a mapping"], None
    keys = {str(k) for k in entry}
    if keys == {"local"}:
        local = entry["local"]
        path = PurePosixPath(str(local))
        name = path.name
        if (
            not isinstance(local, str)
            or path.is_absolute()
            or ".." in path.parts
            or path.parent != PROJECT_PACKAGES_DIR
            or name not in VENDORED_DBT_PACKAGES
        ):
            allowed = ", ".join(f"{PROJECT_PACKAGES_DIR}/{n}" for n in VENDORED_DBT_PACKAGES)
            return [f"{where} local: {local!r} is not one of {allowed}"], None
        return [], name
    if "package" in keys and keys <= {"package", "version"}:
        if packages_mode != "hub":
            return [f"{where} package: {entry['package']!r} needs dbt Hub (local mode)"], None
        if entry["package"] not in HUB_PACKAGES or "version" not in keys:
            listed = ", ".join(sorted(HUB_PACKAGES))
            return [f"{where} package: {entry['package']!r} is not versioned or not {listed}"], None
        return [], None
    return [f"{where} uses {sorted(keys)}; only local vendored packages are allowed"], None


def check_project_packages(dbt_dir: Path, *, packages_mode: str = "local") -> list[str]:
    """Return problems with the packages a generated project asks `dbt deps` to install.

    Allowed: `local:` entries naming a vendored package under PROJECT_PACKAGES_DIR, whose
    files match the vendored SHA256SUMS and which declare no non-local dependency; and, only
    in hub mode, versioned `package:` entries for HUB_PACKAGES. Everything else (git,
    tarball, private, other paths, dependencies.yml projects) is a problem, because it
    reaches the network or brings in unreviewed macro code.
    """
    problems: list[str] = []
    local_names: list[str] = []
    for file_name in _DEPENDENCY_FILES:
        dep_file = dbt_dir / file_name
        if not dep_file.is_file():
            continue
        try:
            data = load_yaml_strict(dep_file) or {}
        except (yaml.YAMLError, DuplicateKeyError) as exc:
            problems.append(f"{file_name} is not valid YAML ({exc.__class__.__name__})")
            continue
        if not isinstance(data, dict):
            problems.append(f"{file_name} is not a mapping")
            continue
        problems.extend(f"{file_name}: key '{k}'" for k in data if str(k) != "packages")
        entries = data.get("packages") or []
        if not isinstance(entries, list):
            problems.append(f"{file_name}: packages is not a list")
            continue
        for idx, entry in enumerate(entries):
            entry_problems, name = _entry_problems(
                entry, f"{file_name}: packages[{idx}]", packages_mode
            )
            problems.extend(entry_problems)
            if name is not None:
                local_names.append(name)
    if not local_names:
        return problems
    src_root = resolve_vendored_packages_dir()
    sums = _read_vendored_sums(src_root) if src_root is not None else None
    if sums is None:
        return [*problems, "vendored dbt_packages/SHA256SUMS not found; local packages unchecked"]
    for name in local_names:
        folder = dbt_dir / Path(*PROJECT_PACKAGES_DIR.parts) / name
        if not folder.is_dir():
            problems.append(f"local package folder {PROJECT_PACKAGES_DIR}/{name} is missing")
            continue
        problems.extend(_vendored_copy_problems(folder, name, sums))
    return problems
