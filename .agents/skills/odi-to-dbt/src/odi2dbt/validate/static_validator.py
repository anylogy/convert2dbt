"""Gate 1 (static checks + offline render/EXPLAIN) and Gate 2 (Schema-Freeze ODI-VAL-002).

Gate 1 checks every generated file:
- YAML syntax, forbidden hook keys in YAML.
- Airflow DAG gate (see dag_gate): Cosmos DAG Python AST, fail-closed DAGs, and blocked
  mappings whose DAG could run (ODI-VAL-003 / ODI-VAL-008).
- Jinja syntax of models and snapshots (dbt block tags understood).
- Unresolved TODO(odi2dbt) placeholders (ODI-VAL-004) and leftover ODI tokens (ODI-VAL-001).
- Forbidden side-effect constructs (ODI-VAL-007).
- Offline render like dbt + target-dialect parse + DuckDB EXPLAIN against stub tables
  (ODI-VAL-001 / ODI-VAL-006).

Gate 2 compares the resolved final projection (names and order) of each target model with
the target datastore columns in the IR. A target model that cannot be found or whose
projection cannot be resolved is an ERROR, never a silent skip.
"""

from __future__ import annotations

import re
from collections.abc import Collection
from dataclasses import dataclass, field
from pathlib import Path

import jinja2
import sqlglot
from sqlglot.errors import ParseError, TokenError

from odi2dbt.convert.dbt_emitter import provenance_name
from odi2dbt.convert.dbt_packages import check_project_packages
from odi2dbt.core.strict_yaml import load_yaml_strict
from odi2dbt.models.diagnostics import ConversionDiagnostic, ErrorSeverity
from odi2dbt.models.ir import MappingIR
from odi2dbt.propose.hierarchy_planner import _override, slugify
from odi2dbt.validate.dag_gate import (
    MappingUnit,
    check_dag_guards,
    check_package_dags,
    collect_dag_paths,
    inspect_dags,
    provenance_unit,
)
from odi2dbt.validate.dbt_jinja import (
    DbtRenderError,
    make_syntax_environment,
    snapshot_name,
)
from odi2dbt.validate.jinja_allowlist import (
    defined_macro_names,
    find_forbidden_constructs,
    find_forbidden_yaml_config,
)
from odi2dbt.validate.offline_sql import (
    SNAPSHOT_META_COLUMNS,
    ModelNode,
    build_renderer,
    clean_text,
    collect_nodes,
    index_sql_files,
    is_excluded,
    run_offline_explain,
    sqlglot_dialect,
)

TODO_MARKER = "TODO(odi2dbt)"
_TODO_RE = re.compile(r"TODO\(odi2dbt\)[^\n]*", re.IGNORECASE)
_STRING_LITERAL_RE = re.compile(r"'(?:[^']|'')*'")
_JINJA_RE = re.compile(r"\{\{.*?\}\}|\{%.*?%\}|\{#.*?#\}", re.DOTALL)
_ODI_SUBST_RE = re.compile(r"<%|<\?|<@.*?@>|@\{R\d*\}?|\bodiRef\s*\.", re.IGNORECASE | re.DOTALL)
_ODI_VAR_RE = re.compile(r"(?<![A-Za-z0-9_\"])#[A-Za-z_][A-Za-z0-9_$]*\.[A-Za-z_][A-Za-z0-9_$]*")
_NEXTVAL_RE = re.compile(r"\.\s*(?:NEXTVAL|CURRVAL)\b", re.IGNORECASE)


_SQL_COMMENT_OR_STRING_RE = re.compile(
    r"(--[^\n]*)|(/\*.*?(?:\*/|\Z))|'(?:''|[^'])*'?",
    re.DOTALL,
)


def _strip_sql_comments(sql: str) -> str:
    return _SQL_COMMENT_OR_STRING_RE.sub(
        lambda m: "" if m.group(1) is not None else (" " if m.group(2) is not None else m.group(0)),
        sql,
    )


def find_leftover_odi_tokens(sql_text: str) -> list[str]:
    """Return ODI tokens left in SQL code (comments ignored; #X.Y and NEXTVAL outside quotes)."""
    code = _strip_sql_comments(_JINJA_RE.sub(" ", sql_text))
    hits = [m.group(0) for m in _ODI_SUBST_RE.finditer(code)]
    unquoted = _STRING_LITERAL_RE.sub("''", code)
    hits.extend(m.group(0) for m in _ODI_VAR_RE.finditer(unquoted))
    hits.extend(m.group(0).lstrip(". ") for m in _NEXTVAL_RE.finditer(unquoted))
    return list(dict.fromkeys(hits))


def provenance_mapping(content: str) -> str | None:
    for line in content.splitlines():
        if not line.startswith("--"):
            continue
        rest = line[2:].lstrip(" \t")
        if not rest.startswith("Source:"):
            continue
        parts = [part.strip() for part in rest.split("|")]
        for idx in range(1, len(parts) - 1):
            part = parts[idx]
            if part.startswith("mapping=") and parts[idx + 1].startswith("SHA256:"):
                value = part.removeprefix("mapping=").strip()
                if value:
                    return value
    return None


@dataclass
class StaticValidationReport:
    files_checked: int = 0
    dag_files_checked: int = 0
    passed: bool = True
    models_explained: int = 0
    schema_freeze_checked: int = 0
    static_status: str = "PASS"
    schema_freeze_status: str = "PASS"
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)


def _d(code: str, path: Path, message: str) -> ConversionDiagnostic:
    return ConversionDiagnostic.from_code(
        code, source_artifact=path.name, target_path=path, message=message
    )


def _expected_target_models(
    mappings: list[MappingIR], model_name_overrides: dict[str, str]
) -> list[tuple[MappingIR, str, str, list[str]]]:
    out: list[tuple[MappingIR, str, str, list[str]]] = []
    for m in mappings:
        for tgt in m.target_components:
            override_name = _override(m, tgt, model_name_overrides)
            name = str(override_name) if override_name else slugify(tgt.table_name or tgt.name)
            out.append((m, tgt.name, name, [a.name for a in tgt.attributes]))
    return out


def _check_schema_freeze(
    report: StaticValidationReport,
    root: Path,
    mappings: list[MappingIR],
    projections: dict[str, list[str]],
    node_paths: dict[str, Path],
    node_contents: dict[str, str],
    snapshots: set[str],
    model_name_overrides: dict[str, str],
) -> None:
    by_mapping: dict[str, list[str]] = {}
    for name, rel in node_paths.items():
        if name in snapshots or (rel.parts[:2] == ("models", "marts")):
            prov = provenance_mapping(node_contents.get(name, ""))
            if prov:
                by_mapping.setdefault(prov.lower(), []).append(name)

    targets = _expected_target_models(mappings, model_name_overrides)
    targets_per_mapping: dict[str, int] = {}
    for m, _t, _n, _c in targets:
        targets_per_mapping[m.artifact_id] = targets_per_mapping.get(m.artifact_id, 0) + 1

    for m, tgt_name, expected_name, expected_cols in targets:
        if not expected_cols:
            report.diagnostics.append(
                ConversionDiagnostic.from_code(
                    "ODI-VAL-002",
                    source_artifact=m.artifact_id,
                    component_name=tgt_name,
                    message=f"Target '{tgt_name}' has no columns in the IR; schema freeze cannot be checked.",
                )
            )
            continue
        own = by_mapping.get(provenance_name(m.mapping_name).strip().lower(), [])
        candidates = [n for n in (expected_name, f"snp_{expected_name}") if n in own]
        if not candidates and len(own) == 1 and targets_per_mapping[m.artifact_id] == 1:
            candidates = own
        model: str | None = candidates[0] if candidates else None
        if model is None:
            fallback = [n for n in (expected_name, f"snp_{expected_name}") if n in node_paths]
            if fallback:
                model = fallback[0]
                report.diagnostics.append(
                    ConversionDiagnostic.from_code(
                        "ODI-VAL-002",
                        source_artifact=m.artifact_id,
                        component_name=tgt_name,
                        severity=ErrorSeverity.WARNING,
                        target_path=node_paths[model],
                        message=(
                            f"Target model '{model}' for '{tgt_name}' has provenance "
                            f"mapping={provenance_mapping(node_contents.get(model, '')) or '-'}, "
                            f"not mapping={m.mapping_name}; another mapping writes the same target."
                        ),
                    )
                )
        if model is None:
            report.diagnostics.append(
                ConversionDiagnostic.from_code(
                    "ODI-VAL-002",
                    source_artifact=m.artifact_id,
                    component_name=tgt_name,
                    fixable_by_regeneration=True,
                    message=(
                        f"Schema-freeze: no model or snapshot implements target '{tgt_name}' "
                        f"(expected '{expected_name}' with provenance mapping={m.mapping_name})."
                    ),
                )
            )
            continue
        actual = projections.get(model)
        if actual is None:
            report.diagnostics.append(
                ConversionDiagnostic.from_code(
                    "ODI-VAL-002",
                    source_artifact=m.artifact_id,
                    component_name=tgt_name,
                    target_path=node_paths[model],
                    message=(
                        f"Schema-freeze NOT_RUN for '{model}': its final projection could not be "
                        "resolved (render or EXPLAIN failed)."
                    ),
                )
            )
            continue
        report.schema_freeze_checked += 1
        actual_cmp = list(actual)
        if model in snapshots:
            actual_cmp = [c for c in actual_cmp if c.lower() not in SNAPSHOT_META_COLUMNS]
        exp_l = [c.lower() for c in expected_cols]
        act_l = [c.lower() for c in actual_cmp]
        if exp_l == act_l:
            continue
        missing = [c for c in expected_cols if c.lower() not in act_l]
        extra = [c for c in actual_cmp if c.lower() not in exp_l]
        dupes = sorted({c for c in act_l if act_l.count(c) > 1})
        detail = f"missing={missing}, extra={extra}"
        if dupes:
            detail += f", duplicated={dupes}"
        if not missing and not extra and not dupes:
            detail += f", order differs: expected {expected_cols}, got {actual_cmp}"
        report.diagnostics.append(
            ConversionDiagnostic.from_code(
                "ODI-VAL-002",
                source_artifact=m.artifact_id,
                component_name=tgt_name,
                target_path=node_paths[model],
                message=f"Schema-freeze violation on target '{tgt_name}' (model '{model}'): {detail}.",
            )
        )


def validate_dbt_project_static(
    dbt_dir: Path,
    *,
    target_dialect: str = "oracle",
    mappings: list[MappingIR] | None = None,
    schema_freeze: bool = True,
    model_name_overrides: dict[str, str] | None = None,
    explain: bool = True,
    packages_mode: str = "local",
    only_files: Collection[Path] | None = None,
    airflow_dags_dir: Path | None = None,
    jobs: int = 1,
) -> StaticValidationReport:
    """Run Gate 1 (static + offline render/EXPLAIN) and Gate 2 (Schema-Freeze).

    `packages_mode` is the project's dbt package source: "local" (air-gapped default) allows
    only the vendored packages; "hub" also allows the listed dbt Hub packages.
    The Airflow DAG gate reads the DAGs under `<dbt_dir>/airflow/dags` and, when given,
    under `airflow_dags_dir` (where convert writes them with `--airflow-dags-dir`).
    When `only_files` is provided, only those files (plus project config/macros and upstream
    refs needed for EXPLAIN) are read and validated instead of scanning the entire estate;
    the DAG gate then covers only the DAGs listed in `only_files`.
    """
    root = dbt_dir.expanduser().resolve()
    report = StaticValidationReport()
    dialect = sqlglot_dialect(target_dialect)
    syntax_env = make_syntax_environment()

    focus_rels: set[Path] | None = None
    if only_files is not None:
        focus_rels = set()
        for raw_p in only_files:
            p = Path(raw_p)
            if p.is_absolute():
                try:
                    p = p.resolve().relative_to(root)
                except ValueError:
                    continue
            if not is_excluded(p):
                focus_rels.add(p)

    if focus_rels is None:
        yml_paths = sorted([*root.rglob("*.yml"), *root.rglob("*.yaml")])
    else:
        cand_ymls: set[Path] = set()
        for top in ("dbt_project.yml", "packages.yml", "dependencies.yml"):
            p = root / top
            if p.is_file():
                cand_ymls.add(p)
        for rel in focus_rels:
            if rel.suffix.lower() in (".yml", ".yaml") and (root / rel).is_file():
                cand_ymls.add(root / rel)
        yml_paths = sorted(cand_ymls)
    for yml_path in yml_paths:
        if is_excluded(yml_path.relative_to(root)):
            continue
        report.files_checked += 1
        try:
            doc = load_yaml_strict(yml_path)
        except Exception as exc:
            report.diagnostics.append(
                _d("ODI-VAL-003", yml_path, f"Invalid YAML in '{yml_path.name}': {exc}")
            )
            continue
        bad_config = find_forbidden_yaml_config(doc, project_file=yml_path == root / "dbt_project.yml")
        if bad_config:
            report.diagnostics.append(
                _d("ODI-VAL-007", yml_path, f"dbt config outside the allowlist in '{yml_path.name}': {bad_config[:10]}")
            )
        yaml_jinja = find_forbidden_constructs(yml_path.read_text(encoding="utf-8"))
        if yaml_jinja:
            report.diagnostics.append(
                _d("ODI-VAL-007", yml_path, f"Jinja outside the allowlist in '{yml_path.name}': {yaml_jinja[:5]}")
            )

    if focus_rels is None:
        dag_paths = collect_dag_paths(
            root, airflow_dags_dir.expanduser().resolve() if airflow_dags_dir is not None else None
        )
    else:
        dag_paths = sorted(
            (root / rel, rel.as_posix())
            for rel in focus_rels
            if rel.parts[:2] == ("airflow", "dags") and rel.suffix == ".py" and (root / rel).is_file()
        )
    dags, dag_diags = inspect_dags(dag_paths)
    report.files_checked += len(dag_paths)
    report.dag_files_checked = len(dag_paths)
    report.diagnostics.extend(dag_diags)

    package_problems = check_project_packages(root, packages_mode=packages_mode)
    if package_problems:
        report.diagnostics.append(
            _d(
                "ODI-VAL-007",
                root / "packages.yml",
                "dbt packages outside the allowlist: "
                f"{'; '.join(package_problems[:10])}. In local mode `dbt deps` may install "
                "only the vendored packages, unchanged; nothing from git, a tarball or dbt Hub.",
            )
        )

    macro_dir = root / "macros"
    local_macros: frozenset[str] = frozenset()
    if macro_dir.is_dir():
        for mac in sorted(macro_dir.rglob("*.sql")):
            report.files_checked += 1
            text = mac.read_text(encoding="utf-8")
            local_macros |= defined_macro_names(text)
            bad = find_forbidden_constructs(text, allow_macro_definitions=True)
            if bad:
                report.diagnostics.append(
                    _d("ODI-VAL-007", mac, f"Jinja outside the allowlist in macro '{mac.name}': {bad}.")
                )

    renderer = build_renderer(root, dialect)
    if focus_rels is None:
        nodes_to_check = collect_nodes(root)
    else:
        nodes_to_check = []
        for rel in sorted(focus_rels):
            if rel.suffix.lower() != ".sql" or rel.parts[:1] not in (("models",), ("snapshots",)):
                continue
            full = root / rel
            if not full.is_file():
                continue
            content = full.read_text(encoding="utf-8")
            is_snap = rel.parts[:1] == ("snapshots",)
            name = (snapshot_name(content) if is_snap else None) or rel.stem
            nodes_to_check.append(ModelNode(name, rel, content, is_snap))
    from odi2dbt.core.parallel import map_ordered

    def _check_node(
        node: ModelNode,
    ) -> tuple[list[ConversionDiagnostic], tuple[MappingUnit, str] | None]:
        node_diags: list[ConversionDiagnostic] = []
        blocked: tuple[MappingUnit, str] | None = None
        path = root / node.rel
        raw = node.content
        try:
            syntax_env.parse(raw)
        except jinja2.TemplateSyntaxError as exc:
            node_diags.append(
                _d("ODI-VAL-001", path, f"Jinja syntax error in '{node.rel}' line {exc.lineno}: {exc.message}")
            )
            return node_diags, blocked
        todos = _TODO_RE.findall(raw)
        if todos:
            unit = provenance_unit(raw)
            if unit is not None:
                blocked = (unit, node.rel.as_posix())
            node_diags.append(
                _d(
                    "ODI-VAL-004",
                    path,
                    f"{len(todos)} unresolved {TODO_MARKER} placeholder(s) in '{node.rel}': "
                    f"{clean_text(todos[0], 200)}",
                )
            )
        leftover = find_leftover_odi_tokens(raw)
        if leftover:
            node_diags.append(
                _d("ODI-VAL-001", path, f"Untranslated ODI token(s) in '{node.rel}': {', '.join(leftover[:5])}")
            )
        bad = find_forbidden_constructs(raw, local_macros=local_macros)
        if bad:
            node_diags.append(
                _d(
                    "ODI-VAL-007",
                    path,
                    f"Jinja outside the allowlist in '{node.rel}': {bad[:10]}. Generated files may "
                    "use only ref, source, var, config (listed keys), is_incremental, this, target, "
                    "run_started_at, invocation_id, read-only adapter lookups, listed package "
                    "macros, the project's own macros, and pure filters and control flow; nothing "
                    "that runs SQL, changes the database or reads the environment.",
                )
            )
            return node_diags, blocked
        try:
            rendered = renderer.render(raw).sql
        except DbtRenderError as exc:
            node_diags.append(
                _d("ODI-VAL-006", path, f"dbt Jinja render failed for '{node.rel}': {exc}")
            )
            return node_diags, blocked
        try:
            statements = [s for s in sqlglot.parse(rendered, read=dialect) if s is not None]
        except (ParseError, TokenError) as exc:
            node_diags.append(
                _d("ODI-VAL-001", path, f"sqlglot ({dialect}) syntax error in '{node.rel}': {clean_text(str(exc), 300)}")
            )
            return node_diags, blocked
        if len(statements) != 1:
            node_diags.append(
                _d("ODI-VAL-001", path, f"'{node.rel}' must render to exactly one SQL statement, found {len(statements)}.")
            )
        elif not isinstance(statements[0], sqlglot.exp.Query):
            node_diags.append(
                _d("ODI-VAL-001", path, f"'{node.rel}' must render to a SELECT query, found {statements[0].key.upper()}.")
            )
        if dialect == "oracle":
            if re.search(r"\bROW_NUMBER\s*\(\s*\)\s+OVER\s*\(\s*\)", rendered, re.IGNORECASE):
                node_diags.append(
                    _d(
                        "ODI-VAL-001",
                        path,
                        f"Oracle 19c requires ORDER BY inside ROW_NUMBER() OVER (...) (ORA-30485) in '{node.rel}'; use ROWNUM or ORDER BY.",
                    )
                )
            if re.search(r"\bMD5\s*\(", rendered, re.IGNORECASE):
                node_diags.append(
                    _d(
                        "ODI-VAL-001",
                        path,
                        f"Oracle 19c does not provide an MD5() SQL function (ORA-00904) in '{node.rel}'; use STANDARD_HASH(expr, 'MD5').",
                    )
                )
            if re.search(r"\bAS\s+N?VARCHAR2\s*\)", rendered, re.IGNORECASE):
                node_diags.append(
                    _d(
                        "ODI-VAL-001",
                        path,
                        f"Oracle 19c requires an explicit length on VARCHAR2/NVARCHAR2 inside CAST() (ORA-00906) in '{node.rel}'.",
                    )
                )
        return node_diags, blocked

    blocked_units: dict[MappingUnit, list[str]] = {}
    for node_diags, blocked in map_ordered(_check_node, nodes_to_check, jobs=jobs):
        report.files_checked += 1
        report.diagnostics.extend(node_diags)
        if blocked is not None:
            unit, rel_posix = blocked
            blocked_units.setdefault(unit, []).append(rel_posix)

    report.diagnostics.extend(check_dag_guards(dags, blocked_units))
    report.diagnostics.extend(check_package_dags(dags))

    projections: dict[str, list[str]] = {}
    node_paths: dict[str, Path] = {}
    node_contents: dict[str, str] = {}
    snapshots: set[str] = set()
    if explain:
        explain_targets: set[Path] | None = None
        if focus_rels is not None:
            explain_targets = {n.rel for n in nodes_to_check}
            if schema_freeze and mappings:
                stem_index = index_sql_files(root)
                for _m, _tgt, expected_name, _cols in _expected_target_models(
                    mappings, model_name_overrides or {}
                ):
                    for cand_name in (expected_name, f"snp_{expected_name}"):
                        for rel, _is_snap in stem_index.get(cand_name, ()):
                            explain_targets.add(rel)
        ex = run_offline_explain(root, target_dialect=dialect, target_rel_paths=explain_targets)
        report.models_explained = ex.models_explained
        report.diagnostics.extend(ex.diagnostics)
        projections, node_paths = ex.projections, ex.node_paths
        node_contents, snapshots = ex.node_contents, ex.snapshots

    if schema_freeze:
        if not mappings:
            report.diagnostics.append(
                ConversionDiagnostic.from_code(
                    "ODI-VAL-005",
                    source_artifact=str(root),
                    message="NOT_RUN: schema-freeze gate needs the IR (--ir-dir) of the mappings.",
                )
            )
        elif not explain:
            report.diagnostics.append(
                ConversionDiagnostic.from_code(
                    "ODI-VAL-005",
                    source_artifact=str(root),
                    message="NOT_RUN: schema-freeze gate needs the offline EXPLAIN step.",
                )
            )
        else:
            _check_schema_freeze(
                report,
                root,
                mappings,
                projections,
                node_paths,
                node_contents,
                snapshots,
                model_name_overrides or {},
            )
    else:
        report.diagnostics.append(
            ConversionDiagnostic.from_code(
                "ODI-VAL-002",
                source_artifact=str(root),
                severity=ErrorSeverity.WARNING,
                message="Schema-freeze gate disabled by --schema-freeze false; target columns not checked.",
            )
        )

    errors = [d for d in report.diagnostics if d.severity == ErrorSeverity.ERROR]
    freeze_errors = [d for d in errors if d.code == "ODI-VAL-002" or (d.code == "ODI-VAL-005" and "schema-freeze" in d.message)]
    if not schema_freeze:
        report.schema_freeze_status = "SKIPPED"
    elif any(d.code == "ODI-VAL-005" or "NOT_RUN" in d.message for d in freeze_errors):
        report.schema_freeze_status = "NOT_RUN"
    elif freeze_errors:
        report.schema_freeze_status = "FAIL"
    report.static_status = "FAIL" if len(errors) > len(freeze_errors) else "PASS"
    report.passed = not errors
    return report
