"""Generate dbt schema and singular data tests from ODI 12c legacy constraints.

Maps ODI datastore constraints (PK, AK/UK, FK, SnpCond/CKM check conditions, NOT NULL)
to dbt-core v1 tests in models.yml, _sources.yml, and (for composite FKs) tests/*.sql:
- Primary keys: single-column ``unique`` + ``not_null``; composite ``dbt_utils.unique_combination_of_columns``.
- Unique keys (``is_uk`` / ``AK`` / ``UK``): single-column ``unique``; composite ``dbt_utils.unique_combination_of_columns``.
- Mandatory columns (``nullable=False``): ``not_null``.
- Foreign keys (``SnpJoin`` / ``FK``): single-column ``relationships`` (``ref()`` or ``source()``);
  composite FKs emit a singular ``MATCH SIMPLE`` SQL test under ``tests/``.
- Check constraints (``SnpCond`` / CKM check conditions): ``dbt_utils.expression_is_true`` with
  dialect-translated SQL (fail closed with ERROR diagnostics on untranslatable expressions).
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml
from sqlglot import exp

from odi2dbt.convert.engine import GeneratedFile
from odi2dbt.convert.expr_translator import outside_literals, translate_odi_expression
from odi2dbt.core import escaping
from odi2dbt.core.strict_yaml import DuplicateKeyError, load_yaml_strict
from odi2dbt.models.diagnostics import ConversionDiagnostic
from odi2dbt.models.ir import ComponentIR
from odi2dbt.propose.hierarchy_planner import slugify

_SIMPLE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_RESERVED = frozenset(
    {
        "ALL", "AND", "AS", "BY", "CASE", "CHECK", "COLUMN", "CONSTRAINT", "CREATE", "CROSS",
        "CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP", "DATE", "DEFAULT", "DISTINCT", "ELSE",
        "END", "EXCEPT", "FALSE", "FOR", "FROM", "FULL", "GRANT", "GROUP", "HAVING", "IN", "INNER",
        "INTERSECT", "INTERVAL", "INTO", "IS", "JOIN", "LEFT", "LEVEL", "LIKE", "LIMIT", "NATURAL",
        "NOT", "NULL", "OF", "ON", "OR", "ORDER", "OUTER", "RIGHT", "ROW", "ROWS", "SELECT", "SET",
        "TABLE", "THEN", "TIME", "TIMESTAMP", "TO", "TRUE", "UNION", "USER", "USING", "VALUES",
        "WHEN", "WHERE", "WITH", "COMMENT", "SIZE", "UID", "ROWNUM", "ROWID", "MODE", "NUMBER",
    }
)
_UK_TYPES = frozenset({"AK", "UK", "UNIQUE"})
_CHECK_TYPES = frozenset({"CHECK", "CK", "COND", "CONDITION", "CKM", "CKM_CHECK"})
_CKM_EXPR_OPTION_KEYS = frozenset(
    {"CHECK_CONDITION", "CHECK_EXPRESSION", "CKM_CHECK_CONDITION", "CHECK_SQL"}
)
_BOOL_LITERAL_VALUES = frozenset({"true", "false", "yes", "no", "y", "n", "0", "1"})


def needs_quoting(ident: str) -> bool:
    return not (_SIMPLE_IDENT_RE.match(ident) and ident.upper() not in _RESERVED)


def _sg_dialect(dialect: str) -> str:
    d = (dialect or "oracle").lower()
    return {"postgresql": "postgres", "sqlserver": "tsql"}.get(d, d)


def quote_ident(name: str, dialect: str) -> str:
    """A column name as a SQL identifier, quoted when needed (raw: for a YAML test argument)."""
    if not needs_quoting(name):
        return name
    return exp.to_identifier(name, quoted=True).sql(dialect=_sg_dialect(dialect))


def _sql_ident(name: str, dialect: str) -> str:
    """A column name from the export as SQL text in a dbt file: quoted and Jinja-escaped."""
    return escaping.jinja_text(quote_ident(name, dialect))


def ref_call(model_name: str) -> str:
    """`ref('model')` Jinja code with the name written as a Jinja string literal (jinja_str)."""
    return "ref(" + escaping.jinja_str(model_name) + ")"


def source_call(schema: str, table: str) -> str:
    """`source('schema', 'table')` Jinja code with both names written with jinja_str."""
    return "source(" + escaping.jinja_str(schema) + ", " + escaping.jinja_str(table) + ")"


def _fk_target(call: str, ref_columns: tuple[str, ...]) -> ResolvedFkTarget:
    return ResolvedFkTarget(to_yaml=call, to_jinja="{{ " + call + " }}", ref_columns=ref_columns)


def _unescape_names(value: Any) -> Any:
    """Strings read back from a generated dbt YAML file, with jinja_text undone."""
    if isinstance(value, str):
        return escaping.unescape_jinja_text(value)
    if isinstance(value, dict):
        return {k: _unescape_names(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_unescape_names(v) for v in value]
    return value


def _norm_key(name: str) -> str:
    return re.sub(r"[\s-]+", "_", name.strip().upper())


def _as_str_list(val: Any) -> list[str]:
    if isinstance(val, str):
        s = val.strip()
        return [s] if s else []
    if isinstance(val, (list, tuple)):
        return [str(v).strip() for v in val if v is not None and str(v).strip()]
    return []


def _parse_to_source(val: Any) -> tuple[str, str] | None:
    if isinstance(val, (list, tuple)) and len(val) == 2:
        a, b = str(val[0]).strip(), str(val[1]).strip()
        return (a, b) if (a and b) else None
    if isinstance(val, str) and "." in val:
        a, b = val.split(".", 1)
        a, b = a.strip(), b.strip()
        return (a, b) if (a and b) else None
    return None


def _test_dedup_key(item: str | dict[str, Any]) -> str:
    if isinstance(item, str):
        return f"str:{item}"
    return "dict:" + json.dumps(item, sort_keys=True, ensure_ascii=False)


def deduplicate_tests(tests: list[str | dict[str, Any]]) -> list[str | dict[str, Any]]:
    out: list[str | dict[str, Any]] = []
    seen: set[str] = set()
    for t in tests:
        key = _test_dedup_key(t)
        if key not in seen:
            seen.add(key)
            out.append(t)
    return out


def sort_column_tests(tests: list[str | dict[str, Any]]) -> list[str | dict[str, Any]]:
    """Order column tests deterministically: unique, not_null, other strings, then dicts."""
    deduped = deduplicate_tests(tests)
    priority = {"unique": 0, "not_null": 1}

    def _sort_key(item: str | dict[str, Any]) -> tuple[int, str]:
        if isinstance(item, str):
            return (priority.get(item, 2), item)
        return (3, json.dumps(item, sort_keys=True, ensure_ascii=False))

    return sorted(deduped, key=_sort_key)


def parse_yaml_test_entry(raw: Any) -> str | dict[str, Any] | None:
    """Normalize a single YAML data_tests/tests entry for lossless round-tripping."""
    if isinstance(raw, str):
        s = raw.strip()
        return s or None
    if isinstance(raw, dict) and len(raw) == 1:
        ((name, args),) = raw.items()
        test_name = str(name).strip()
        if not test_name:
            return None
        if args is None:
            return test_name
        if isinstance(args, dict):
            return {test_name: {str(k): v for k, v in args.items()}}
    return None


@dataclass(frozen=True)
class ModelTargetRef:
    model_name: str
    table_name: str
    comp_name: str
    model_schema: str | None = None
    columns: tuple[str, ...] = ()


@dataclass(frozen=True)
class SourceTableRef:
    source_schema: str
    table_name: str
    identifier: str
    comp_name: str
    columns: tuple[str, ...] = ()


@dataclass(frozen=True)
class ResolvedFkTarget:
    to_yaml: str
    to_jinja: str
    ref_columns: tuple[str, ...]


@dataclass
class RelationCatalog:
    """Known dbt mart models and declared source tables available for FK resolution."""

    models: list[ModelTargetRef] = field(default_factory=list)
    sources: list[SourceTableRef] = field(default_factory=list)

    def add_model(self, ref: ModelTargetRef) -> None:
        if not any(m.model_name == ref.model_name for m in self.models):
            self.models.append(ref)

    def add_source(self, ref: SourceTableRef) -> None:
        key = (ref.source_schema.lower(), ref.table_name.lower())
        if not any((s.source_schema.lower(), s.table_name.lower()) == key for s in self.sources):
            self.sources.append(ref)

    def extend_from_dbt_dir(self, dbt_dir: Path) -> None:
        """Load already-emitted models and sources from disk for incremental FK resolution."""
        root = dbt_dir.expanduser().resolve()
        marts_dir = root / "models" / "marts"
        if marts_dir.is_dir():
            for yml in sorted(marts_dir.rglob("*__models.yml")):
                try:
                    doc = _unescape_names(load_yaml_strict(yml))
                except (OSError, yaml.YAMLError, DuplicateKeyError):
                    continue
                if not isinstance(doc, dict):
                    continue
                folder_schema = yml.parent.name
                for entry in doc.get("models") or []:
                    if not isinstance(entry, dict) or not entry.get("name"):
                        continue
                    mname = str(entry["name"])
                    cols = tuple(
                        str(c["name"])
                        for c in (entry.get("columns") or [])
                        if isinstance(c, dict) and c.get("name")
                    )
                    self.add_model(
                        ModelTargetRef(
                            model_name=mname,
                            table_name=mname,
                            comp_name=mname,
                            model_schema=folder_schema,
                            columns=cols,
                        )
                    )
        staging_dir = root / "models" / "staging"
        if staging_dir.is_dir():
            for yml in sorted(staging_dir.rglob("*__sources.yml")):
                try:
                    doc = _unescape_names(load_yaml_strict(yml))
                except (OSError, yaml.YAMLError, DuplicateKeyError):
                    continue
                if not isinstance(doc, dict):
                    continue
                for src in doc.get("sources") or []:
                    if not isinstance(src, dict) or not src.get("name"):
                        continue
                    sname = str(src["name"])
                    for tbl in src.get("tables") or []:
                        if not isinstance(tbl, dict) or not tbl.get("name"):
                            continue
                        tname = str(tbl["name"])
                        ident = str(tbl.get("identifier") or tname)
                        cols = tuple(
                            str(c["name"])
                            for c in (tbl.get("columns") or [])
                            if isinstance(c, dict) and c.get("name")
                        )
                        self.add_source(
                            SourceTableRef(
                                source_schema=sname,
                                table_name=tname,
                                identifier=ident,
                                comp_name=ident,
                                columns=cols,
                            )
                        )

    @staticmethod
    def _match_columns(
        ref_cols: list[str], available_cols: tuple[str, ...]
    ) -> tuple[str, ...] | None:
        if not available_cols:
            return tuple(ref_cols)
        by_lower = {c.lower(): c for c in available_cols}
        resolved: list[str] = []
        for col in ref_cols:
            hit = by_lower.get(col.lower())
            if hit is None:
                return None
            resolved.append(hit)
        return tuple(resolved)

    def _find_model(self, ref_table: str, ref_model: str | None) -> ModelTargetRef | None:
        tbl_low = ref_table.strip().lower()
        tbl_slug = slugify(ref_table)
        candidates = [
            m
            for m in self.models
            if tbl_low in {m.table_name.lower(), m.comp_name.lower(), m.model_name.lower()}
            or tbl_slug in {slugify(m.table_name), slugify(m.comp_name), m.model_name.lower()}
        ]
        if not candidates:
            return None
        if ref_model and len(candidates) > 1:
            mod_slug = slugify(ref_model)
            narrowed = [
                m
                for m in candidates
                if m.model_schema and slugify(m.model_schema) == mod_slug
            ]
            if narrowed:
                candidates = narrowed
        unique_names = {m.model_name for m in candidates}
        return candidates[0] if len(unique_names) == 1 else None

    def _find_source(
        self,
        ref_table: str,
        ref_model: str | None,
        *,
        preferred_schema: str | None = None,
    ) -> SourceTableRef | None:
        tbl_low = ref_table.strip().lower()
        tbl_slug = slugify(ref_table)
        candidates = [
            s
            for s in self.sources
            if tbl_low in {s.table_name.lower(), s.identifier.lower(), s.comp_name.lower()}
            or tbl_slug in {s.table_name.lower(), slugify(s.identifier), slugify(s.comp_name)}
        ]
        if not candidates:
            return None
        if ref_model and len(candidates) > 1:
            mod_slug = slugify(ref_model)
            narrowed = [s for s in candidates if s.source_schema.lower() == mod_slug]
            if narrowed:
                candidates = narrowed
        if preferred_schema and len(candidates) > 1:
            pref_low = preferred_schema.lower()
            narrowed = [s for s in candidates if s.source_schema.lower() == pref_low]
            if narrowed:
                candidates = narrowed
        unique_keys = {(s.source_schema.lower(), s.table_name.lower()) for s in candidates}
        return candidates[0] if len(unique_keys) == 1 else None

    def resolve_fk(
        self,
        fk: dict[str, Any],
        *,
        is_target: bool,
        preferred_source_schema: str | None = None,
    ) -> ResolvedFkTarget | None:
        ref_cols = _as_str_list(
            fk.get("ref_columns")
            or fk.get("ref_column")
            or fk.get("parent_columns")
            or fk.get("parent_column")
            or fk.get("field")
        )
        if not ref_cols:
            return None

        explicit_model = str(fk.get("to_model") or "").strip()
        if explicit_model:
            matched_m = next((m for m in self.models if m.model_name == explicit_model), None)
            if matched_m is not None:
                cols = self._match_columns(ref_cols, matched_m.columns)
                if cols is None:
                    return None
            else:
                cols = tuple(ref_cols)
            return _fk_target(ref_call(explicit_model), cols)

        explicit_src = _parse_to_source(fk.get("to_source"))
        if explicit_src is not None:
            s_schema, s_table = explicit_src
            matched_s = next(
                (
                    s
                    for s in self.sources
                    if s.source_schema.lower() == s_schema.lower()
                    and s.table_name.lower() == s_table.lower()
                ),
                None,
            )
            if matched_s is not None:
                cols = self._match_columns(ref_cols, matched_s.columns)
                if cols is None:
                    return None
                s_schema, s_table = matched_s.source_schema, matched_s.table_name
            else:
                cols = tuple(ref_cols)
            return _fk_target(source_call(s_schema, s_table), cols)

        ref_table = str(
            fk.get("ref_table") or fk.get("parent_table") or fk.get("to_table") or ""
        ).strip()
        if not ref_table:
            return None
        ref_model = (
            str(
                fk.get("ref_model")
                or fk.get("ref_schema")
                or fk.get("parent_model")
                or fk.get("parent_schema")
                or ""
            ).strip()
            or None
        )

        if is_target:
            matched_m = self._find_model(ref_table, ref_model)
            if matched_m is not None:
                cols = self._match_columns(ref_cols, matched_m.columns)
                if cols is not None:
                    return _fk_target(ref_call(matched_m.model_name), cols)

        matched_s = self._find_source(
            ref_table, ref_model, preferred_schema=preferred_source_schema
        )
        if matched_s is not None:
            cols = self._match_columns(ref_cols, matched_s.columns)
            if cols is not None:
                return _fk_target(source_call(matched_s.source_schema, matched_s.table_name), cols)
        return None


def extract_fk_specs(comp: ComponentIR) -> list[dict[str, Any]]:
    """Extract normalized FK constraint dictionaries whose child columns exist on `comp`."""
    attr_by_lower = {a.name.lower(): a.name for a in comp.attributes}
    specs: list[dict[str, Any]] = []
    for idx, con in enumerate(comp.constraints):
        if str(con.get("type") or "").strip().upper() != "FK":
            continue
        raw_cols = _as_str_list(con.get("columns") or con.get("column"))
        if not raw_cols:
            continue
        resolved_cols: list[str] = []
        missing = False
        for c in raw_cols:
            hit = attr_by_lower.get(c.lower())
            if hit is None:
                missing = True
                break
            resolved_cols.append(hit)
        if missing:
            continue
        raw_ref_cols = _as_str_list(
            con.get("ref_columns")
            or con.get("ref_column")
            or con.get("parent_columns")
            or con.get("parent_column")
            or con.get("field")
        )
        if len(raw_ref_cols) != len(resolved_cols):
            continue
        spec: dict[str, Any] = {
            "name": str(con.get("name") or f"fk_{idx + 1}"),
            "columns": resolved_cols,
            "ref_columns": raw_ref_cols,
        }
        for key in (
            "ref_table",
            "parent_table",
            "to_table",
            "ref_model",
            "ref_schema",
            "parent_model",
            "parent_schema",
            "to_model",
            "to_source",
        ):
            if con.get(key) is not None:
                spec[key] = con[key]
        specs.append(spec)
    return specs


def _extract_raw_check_conditions(comp: ComponentIR) -> list[tuple[str, str]]:
    """Collect (constraint_name, raw_sql_expression) pairs from constraints and CKM options."""
    found: list[tuple[str, str]] = []
    seen_expr: set[str] = set()

    def _add(name: str, expr_text: str) -> None:
        cleaned = expr_text.strip()
        if not cleaned or cleaned.lower() in _BOOL_LITERAL_VALUES:
            return
        if cleaned in seen_expr:
            return
        seen_expr.add(cleaned)
        found.append((name, cleaned))

    for idx, con in enumerate(comp.constraints):
        ctype = str(con.get("type") or "").strip().upper()
        if ctype not in _CHECK_TYPES:
            continue
        raw_expr = (
            con.get("expression")
            or con.get("condition")
            or con.get("sql")
            or con.get("expr")
            or ""
        )
        if isinstance(raw_expr, str):
            _add(str(con.get("name") or f"ck_{idx + 1}"), raw_expr)

    for km in comp.knowledge_modules:
        if km.km_type != "CKM":
            continue
        for k, v in sorted(km.options.items()):
            if _norm_key(k) in _CKM_EXPR_OPTION_KEYS and isinstance(v, str):
                _add(f"{km.name}.{k}", v)

    for k, v in sorted(comp.properties.items()):
        if _norm_key(k) in _CKM_EXPR_OPTION_KEYS and isinstance(v, str):
            _add(f"{comp.name}.{k}", v)

    return found


def translate_check_expression(
    raw_expr: str,
    comp: ComponentIR,
    *,
    constraint_name: str,
    source_dialect: str,
    target_dialect: str,
    source_artifact: str,
) -> tuple[str | None, list[ConversionDiagnostic]]:
    """Translate an ODI datastore / CKM check expression to target-dialect dbt SQL.

    Strips self-table qualifiers (e.g. ``ORDERS.AMOUNT > 0`` -> ``AMOUNT > 0``), preserves
    quoting on reserved/special column identifiers across dialects, and fails closed with
    ERROR diagnostics when translation is blocked.
    """
    valid_qualifiers = {comp.name.upper()}
    if comp.table_name:
        valid_qualifiers.add(comp.table_name.upper())
    attr_by_upper = {a.name.upper(): a.name for a in comp.attributes}

    quoted_placeholders: dict[str, str] = {}
    placeholder_by_upper: dict[str, str] = {}
    for idx, attr in enumerate(comp.attributes):
        if needs_quoting(attr.name):
            ph = f"qident_{idx}_col"
            while ph.lower() in raw_expr.lower():
                ph += "_x"
            placeholder_by_upper[attr.name.upper()] = ph
            quoted_placeholders[ph] = _sql_ident(attr.name, target_dialect)

    def _resolver(qualifier: str | None, name: str) -> tuple[str | None, str] | None:
        if qualifier is not None and qualifier.upper() not in valid_qualifiers:
            return None
        key = name.upper()
        if key not in attr_by_upper:
            return None
        if key in placeholder_by_upper:
            return (None, placeholder_by_upper[key])
        return (None, attr_by_upper[key])

    tr = translate_odi_expression(
        raw_expr,
        source_dialect=source_dialect,
        target_dialect=target_dialect,
        source_artifact=source_artifact,
        component_name=f"{comp.name}.{constraint_name}",
        resolver=_resolver,
    )
    if tr.blocked:
        diags = list(tr.diagnostics)
        if not any(d.severity.value == "ERROR" for d in diags):
            diags.append(
                ConversionDiagnostic.from_code(
                    "ODI-GEN-007",
                    source_artifact=source_artifact,
                    component_name=f"{comp.name}.{constraint_name}",
                    message=(
                        f"Check constraint '{constraint_name}' on '{comp.name}' could not be "
                        f"translated to {target_dialect}: {raw_expr}"
                    ),
                )
            )
        return None, diags

    sql = tr.sql
    if quoted_placeholders:
        def _restore(seg: str) -> str:
            for ph, rendered in quoted_placeholders.items():
                seg = re.sub(rf"\b{re.escape(ph)}\b", lambda _, r=rendered: r, seg, flags=re.IGNORECASE)
            return seg

        sql = outside_literals(sql, _restore)
    return sql, list(tr.diagnostics)


def build_composite_fk_test_file(
    *,
    owner_label: str,
    owner_jinja: str,
    fk_name: str,
    child_cols: list[str],
    parent: ResolvedFkTarget,
    target_dialect: str,
    provenance_header: str,
) -> GeneratedFile:
    """Build a singular dbt SQL test under tests/ enforcing MATCH SIMPLE tuple FK integrity."""
    fk_slug = slugify(fk_name)
    rel_path = Path(f"tests/fk_{slugify(owner_label)}_{fk_slug}.sql")
    select_cols = ",\n    ".join(
        f"child.{_sql_ident(c, target_dialect)}" for c in child_cols
    )
    join_preds = "\n    and ".join(
        f"child.{_sql_ident(c, target_dialect)} = parent.{_sql_ident(p, target_dialect)}"
        for c, p in zip(child_cols, parent.ref_columns, strict=True)
    )
    not_null_preds = "\n    and ".join(
        f"child.{_sql_ident(c, target_dialect)} is not null" for c in child_cols
    )
    first_parent_col = _sql_ident(parent.ref_columns[0], target_dialect)
    comment = escaping.sql_comment(
        f"Legacy composite foreign key: {fk_name} ({', '.join(child_cols)}) -> "
        f"{parent.to_yaml} ({', '.join(parent.ref_columns)})"
    )
    sql = (
        f"{provenance_header}\n"
        f"-- {comment}\n"
        f"select\n    {select_cols}\n"
        f"from {owner_jinja} child\n"
        f"left join {parent.to_jinja} parent\n"
        f"    on {join_preds}\n"
        f"where {not_null_preds}\n"
        f"    and parent.{first_parent_col} is null\n"
    )
    return GeneratedFile(relative_path=rel_path, content=sql, file_kind="data_test")


@dataclass
class ComponentTestsResult:
    column_tests: dict[str, list[str | dict[str, Any]]] = field(default_factory=dict)
    table_tests: list[dict[str, Any]] = field(default_factory=list)
    unique_combination: list[str] = field(default_factory=list)
    singular_tests: list[GeneratedFile] = field(default_factory=list)
    fk_specs: list[dict[str, Any]] = field(default_factory=list)
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)


def build_component_tests(
    comp: ComponentIR,
    *,
    is_target: bool,
    owner_label: str,
    owner_jinja: str,
    catalog: RelationCatalog,
    source_dialect: str,
    target_dialect: str,
    source_artifact: str,
    provenance_header: str,
    preferred_source_schema: str | None = None,
) -> ComponentTestsResult:
    """Build all column-level, table-level, and singular dbt tests for one ODI datastore."""
    res = ComponentTestsResult()
    attr_by_lower = {a.name.lower(): a.name for a in comp.attributes}
    col_tests: dict[str, list[str | dict[str, Any]]] = {a.name: [] for a in comp.attributes}

    pks = [a.name for a in comp.attributes if a.is_pk]
    if not pks:
        for con in comp.constraints:
            if str(con.get("type") or "").strip().upper() == "PK":
                raw = _as_str_list(con.get("columns"))
                if raw and all(c.lower() in attr_by_lower for c in raw):
                    pks = [attr_by_lower[c.lower()] for c in raw]
                    break
    pk_lower_set = {c.lower() for c in pks}
    if len(pks) == 1:
        col_tests[pks[0]].append("unique")
    for a in comp.attributes:
        if a.is_pk or a.name.lower() in pk_lower_set or not a.nullable:
            col_tests[a.name].append("not_null")

    seen_unique_combos: set[tuple[str, ...]] = set()
    if len(pks) > 1:
        res.unique_combination = list(pks)
        combo_spec: dict[str, Any] = {"combination_of_columns": list(pks)}
        if any(needs_quoting(c) for c in pks):
            combo_spec["quote_columns"] = True
        res.table_tests.append({"dbt_utils.unique_combination_of_columns": combo_spec})
        seen_unique_combos.add(tuple(c.lower() for c in pks))

    covered_uk_lower: set[str] = set()
    composite_uks: list[list[str]] = []
    for con in comp.constraints:
        if str(con.get("type") or "").strip().upper() not in _UK_TYPES:
            continue
        raw = _as_str_list(con.get("columns"))
        if not raw or not all(c.lower() in attr_by_lower for c in raw):
            continue
        cols = [attr_by_lower[c.lower()] for c in raw]
        covered_uk_lower.update(c.lower() for c in cols)
        if len(cols) == 1:
            col_tests[cols[0]].append("unique")
        else:
            key_tuple = tuple(c.lower() for c in cols)
            if key_tuple not in seen_unique_combos:
                seen_unique_combos.add(key_tuple)
                composite_uks.append(cols)

    for cols in sorted(composite_uks, key=lambda cs: tuple(c.lower() for c in cs)):
        combo_spec = {"combination_of_columns": cols}
        if any(needs_quoting(c) for c in cols):
            combo_spec["quote_columns"] = True
        res.table_tests.append({"dbt_utils.unique_combination_of_columns": combo_spec})

    for a in comp.attributes:
        if a.is_uk and a.name.lower() not in covered_uk_lower:
            col_tests[a.name].append("unique")

    fk_specs = extract_fk_specs(comp)
    res.fk_specs = fk_specs
    for fk in fk_specs:
        target = catalog.resolve_fk(
            fk,
            is_target=is_target,
            preferred_source_schema=preferred_source_schema,
        )
        if target is None:
            continue
        child_cols = fk["columns"]
        if len(child_cols) == 1:
            col_tests[child_cols[0]].append(
                {
                    "relationships": {
                        "to": target.to_yaml,
                        "field": quote_ident(target.ref_columns[0], target_dialect),
                    }
                }
            )
        else:
            res.singular_tests.append(
                build_composite_fk_test_file(
                    owner_label=owner_label,
                    owner_jinja=owner_jinja,
                    fk_name=str(fk["name"]),
                    child_cols=child_cols,
                    parent=target,
                    target_dialect=target_dialect,
                    provenance_header=provenance_header,
                )
            )

    check_entries: list[tuple[str, str]] = []
    for cname, raw_expr in _extract_raw_check_conditions(comp):
        sql, diags = translate_check_expression(
            raw_expr,
            comp,
            constraint_name=cname,
            source_dialect=source_dialect,
            target_dialect=target_dialect,
            source_artifact=source_artifact,
        )
        res.diagnostics.extend(diags)
        if sql is not None:
            check_entries.append((cname.lower(), sql))

    seen_expr_sql: set[str] = set()
    for _cname, expr_sql in sorted(check_entries, key=lambda item: (item[0], item[1])):
        if expr_sql in seen_expr_sql:
            continue
        seen_expr_sql.add(expr_sql)
        res.table_tests.append({"dbt_utils.expression_is_true": {"expression": expr_sql}})

    res.column_tests = {name: sort_column_tests(tests) for name, tests in col_tests.items()}
    return res


def strip_relationships_tests(
    columns: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Return a copy of column dicts without `relationships` entries for canonical comparison."""
    out: list[dict[str, Any]] = []
    for col in columns:
        tests = [
            t
            for t in (col.get("tests") or [])
            if not (isinstance(t, dict) and "relationships" in t)
        ]
        out.append({**col, "tests": sort_column_tests(tests)})
    return out


def apply_fk_specs_to_columns(
    columns: list[dict[str, Any]],
    fk_specs: list[dict[str, Any]],
    *,
    catalog: RelationCatalog,
    is_target: bool,
    owner_label: str,
    owner_jinja: str,
    target_dialect: str,
    provenance_header: str,
    preferred_source_schema: str | None = None,
) -> tuple[list[dict[str, Any]], list[GeneratedFile]]:
    """Re-apply FK tests against a full merged RelationCatalog (batch / incremental convert)."""
    base_cols = strip_relationships_tests(columns)
    col_by_lower = {str(c["name"]).lower(): c for c in base_cols}
    singular_tests: list[GeneratedFile] = []
    for fk in fk_specs:
        target = catalog.resolve_fk(
            fk,
            is_target=is_target,
            preferred_source_schema=preferred_source_schema,
        )
        if target is None:
            continue
        child_cols = list(fk.get("columns") or [])
        if len(child_cols) == 1:
            col_entry = col_by_lower.get(child_cols[0].lower())
            if col_entry is not None:
                col_entry["tests"] = sort_column_tests(
                    [
                        *(col_entry.get("tests") or []),
                        {
                            "relationships": {
                                "to": target.to_yaml,
                                "field": quote_ident(target.ref_columns[0], target_dialect),
                            }
                        },
                    ]
                )
        elif len(child_cols) > 1:
            singular_tests.append(
                build_composite_fk_test_file(
                    owner_label=owner_label,
                    owner_jinja=owner_jinja,
                    fk_name=str(fk.get("name") or "fk"),
                    child_cols=child_cols,
                    parent=target,
                    target_dialect=target_dialect,
                    provenance_header=provenance_header,
                )
            )
    return base_cols, singular_tests
