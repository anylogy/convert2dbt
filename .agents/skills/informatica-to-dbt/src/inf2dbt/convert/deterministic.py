"""Deterministic Tier 1 Informatica-to-dbt-core v1 SQL, YAML, and Apache Hop generator."""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from functools import lru_cache
from pathlib import Path
from typing import Any, Literal

from inf2dbt.analyze.fixed_width import LayoutError, external_table_ddl, landed_sources
from inf2dbt.analyze.graph import MappingGraph, detect_stateful_local_variables
from inf2dbt.analyze.lookup_seeds import assess_flatfile_lookup, render_seed_csv_header
from inf2dbt.analyze.scd2 import (
    EMPTY_LOOKUP_ATTR,
    is_scd2_input,
    scd2_entry,
    scd2_key,
    table_ports,
)
from inf2dbt.convert.cosmos_emitter import hop_pipeline_name
from inf2dbt.convert.dbt_emitter import (
    attach_provenance_header,
    escaped_jinja_diagnostics,
    ref_call,
    ref_jinja,
    render_template,
    source_jinja,
    sql_comment_lines,
    strip_provenance_header,
)
from inf2dbt.convert.dialects import target_write_dialect
from inf2dbt.convert.empty_strings import MARK_EMPTY
from inf2dbt.convert.expr_translator import (
    RUN_ID_VAR_RE,
    TODO_MARKER,
    TranslationResult,
    UnknownDatatypeError,
    _mask_template_tokens,
    escape_with_placeholders,
    has_todo_marker,
    map_informatica_datatype,
    normalize_dialect,
    strip_jinja_for_sqlglot,
)
from inf2dbt.convert.expr_translator import (
    translate_expression as _translate_expression,
)
from inf2dbt.convert.expr_translator import (
    transpile_sql_override as _transpile_sql_override,
)
from inf2dbt.convert.legacy_tests import (
    extract_target_accepted_values,
    find_router_default_targets,
    router_default_group_name,
)
from inf2dbt.convert.mapplets import (
    MappletClassification,
    caller_canonical_source_binding,
    classify_mapplet,
    find_mapplet_ir,
    format_jinja_string,
    inline_ctes_to_select,
    is_pure_passthrough_expression,
    mapplet_default_model_name,
    mapplet_hash_collisions,
    mapplet_macro_arg_names,
    mapplet_name_collisions,
    resolve_mapplet_lookup,
    safe_macro_name,
)
from inf2dbt.convert.row_state import (
    CarryItem,
    CounterItem,
    LagItem,
    RowStateError,
    StartedCounterItem,
    is_string_port,
    plan_row_state,
    strip_comments,
)
from inf2dbt.convert.sequences import SEQUENCE_TYPES, SequenceError, SequencePlan, plan_sequence
from inf2dbt.convert.typeflow import (
    MappingTypeFlow,
    ValueInfo,
    ValueType,
    classify_datatype,
    combine_branch_types,
)
from inf2dbt.convert.typeflow import (
    is_string_datatype as _is_string_datatype,
)
from inf2dbt.convert.unconnected_lookups import (
    UnconnectedLookupError,
    argument_variables,
    innermost_call,
    resolve_lookup,
)
from inf2dbt.convert.unused_ports import leave_out_unused_ports
from inf2dbt.convert.update_flags import replace_dd_constants, trace_update_strategy_flags
from inf2dbt.core import escaping
from inf2dbt.core.naming import NameRegistry, stable_stem
from inf2dbt.core.scd2 import HISTORY_TAG, INPUT_TAG, history_projections, review_note
from inf2dbt.ingest.attribute_accounting import unaccounted_attributes
from inf2dbt.ingest.session_overrides import (
    PrePostSqlItem,
    collect_multi_sq_source_override_blockers,
    collect_node_pre_post_sql,
    collect_unattached_session_pre_post_sql,
    get_attr_ci,
    merged_node_attrs,
    override_only_param_names,
    own_table_truncate,
    resolve_lookup_override,
    resolve_source_override,
    resolve_target_override,
    sanitize_sql_comment,
)
from inf2dbt.ingest.splitter import load_ir_mapplets
from inf2dbt.models.config import OverridesConfig, ProjectConfig, parse_row_order, row_order_key
from inf2dbt.models.diagnostics import (
    ConversionDiagnostic,
    ConversionResult,
    EmittedFile,
    ErrorSeverity,
)
from inf2dbt.models.ir import (
    ComplexityAssessment,
    ConnectorIR,
    MappingIR,
    MappletIR,
    NodeIR,
    PortIR,
    is_joiner_master_port,
    is_truthy_infa_flag,
)
from inf2dbt.models.proposal import HierarchyProposal, ProposedModel
from inf2dbt.propose.hierarchy_planner import slugify

_NON_IDENT_RE = re.compile(r"[^a-zA-Z0-9_]+")
_AGG_FUNC_RE = re.compile(
    r"\b(?:SUM|COUNT|AVG|MIN|MAX|FIRST|LAST|MEDIAN|STDDEV|VARIANCE)\s*\(",
    re.I,
)
_IDENT_TOKEN_RE = re.compile(r"\b([A-Za-z_][A-Za-z0-9_]*)\b")
_PLAIN_IDENT_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_UNQUOTED_SQL_IDENT_RE = re.compile(r"[A-Za-z][A-Za-z0-9_]*")
_RESERVED_CTE_NAMES: frozenset[str] = frozenset(
    {
        "all",
        "alter",
        "analyse",
        "analyze",
        "and",
        "anti",
        "any",
        "array",
        "as",
        "asc",
        "asof",
        "asymmetric",
        "authorization",
        "between",
        "bigint",
        "binary",
        "blob",
        "boolean",
        "both",
        "by",
        "case",
        "cast",
        "char",
        "character",
        "check",
        "clob",
        "collate",
        "collation",
        "column",
        "commit",
        "concurrently",
        "connect",
        "constraint",
        "create",
        "cross",
        "cube",
        "current",
        "current_catalog",
        "current_date",
        "current_role",
        "current_schema",
        "current_time",
        "current_timestamp",
        "current_user",
        "cursor",
        "date",
        "decimal",
        "declare",
        "default",
        "deferrable",
        "delete",
        "desc",
        "describe",
        "distinct",
        "do",
        "double",
        "drop",
        "else",
        "end",
        "except",
        "execute",
        "exists",
        "explain",
        "false",
        "fetch",
        "filter",
        "float",
        "for",
        "foreign",
        "freeze",
        "from",
        "full",
        "grant",
        "group",
        "grouping",
        "having",
        "ilike",
        "in",
        "index",
        "initially",
        "inner",
        "insert",
        "int",
        "integer",
        "intersect",
        "interval",
        "into",
        "is",
        "isnull",
        "join",
        "lateral",
        "leading",
        "left",
        "level",
        "like",
        "limit",
        "localtime",
        "localtimestamp",
        "lock",
        "long",
        "merge",
        "minus",
        "natural",
        "nchar",
        "nclob",
        "not",
        "notnull",
        "null",
        "number",
        "numeric",
        "nvarchar",
        "of",
        "offset",
        "on",
        "only",
        "or",
        "order",
        "outer",
        "over",
        "overlaps",
        "partition",
        "pivot",
        "placing",
        "primary",
        "prior",
        "procedure",
        "public",
        "qualify",
        "range",
        "raw",
        "real",
        "recursive",
        "references",
        "rename",
        "returning",
        "revoke",
        "right",
        "rollback",
        "rollup",
        "row",
        "rowid",
        "rownum",
        "rows",
        "select",
        "semi",
        "session_user",
        "set",
        "share",
        "show",
        "similar",
        "smallint",
        "some",
        "start",
        "summarize",
        "symmetric",
        "sysdate",
        "system_user",
        "table",
        "tablesample",
        "then",
        "time",
        "timestamp",
        "to",
        "trailing",
        "trigger",
        "true",
        "truncate",
        "union",
        "unique",
        "unpivot",
        "update",
        "user",
        "using",
        "values",
        "varchar",
        "varchar2",
        "variadic",
        "verbose",
        "view",
        "when",
        "where",
        "window",
        "with",
    }
)

_STRING_VARS: ContextVar[frozenset[str]] = ContextVar("_STRING_VARS", default=frozenset())
_STRING_DATATYPES = frozenset({"string", "nstring", "char", "nchar", "varchar", "nvarchar", "text"})
_INFA_VAR_TOKEN_RE = re.compile(r"\$\$([A-Za-z_][A-Za-z0-9_]*)")
_SET_VARIABLE_RE = re.compile(
    r"\bSET(?:MAX|MIN|COUNT)?VARIABLE\s*\(\s*\$\$([A-Za-z_][A-Za-z0-9_]*)", re.I
)
_SUPPORTED_NODE_TYPES = frozenset(
    {
        "Source Definition",
        "Source Qualifier",
        "Expression",
        "Filter",
        "Router",
        "Aggregator",
        "Sorter",
        "Rank",
        "Joiner",
        "Lookup Procedure",
        "Union",
        "Union Transformation",
        "Update Strategy",
        "Target Definition",
    }
)


_PM_BUILTINS: ContextVar[dict[str, str] | None] = ContextVar("_PM_BUILTINS", default=None)
_VAR_TYPES: ContextVar[dict[str, ValueInfo] | None] = ContextVar("_VAR_TYPES", default=None)


def translate_expression(expression: str, **kwargs: Any) -> TranslationResult:
    """Translate with the current mapping's string variables, var types, and $PM built-ins.

    The Update Strategy constants DD_INSERT/UPDATE/DELETE/REJECT are built-in numbers (0-3)
    anywhere in the expression language, so they become literals before translation.
    """
    kwargs.setdefault("string_vars", _STRING_VARS.get())
    kwargs.setdefault("pm_builtins", _PM_BUILTINS.get() or {})
    if kwargs.get("var_types") is None and _VAR_TYPES.get() is not None:
        kwargs["var_types"] = _VAR_TYPES.get()
    return _translate_expression(replace_dd_constants(expression), **kwargs)


@dataclass(frozen=True)
class _RelationContext:
    built: dict[str, str]
    sources: dict[str, tuple[str, str]]
    own_targets: frozenset[str]
    # Set while lowering a Lookup that may read the target's rows from before the run.
    own_rows: OwnTable | None = None


OWN_ROWS_CTE = "own_rows_before_run"


@dataclass
class OwnTable:
    """The table one model writes, for logic that reads its rows from before the run."""

    tables: frozenset[str]
    schema: str | None
    columns: list[tuple[str, str]]
    connection: str
    # Why the earlier rows cannot be read: the table is rebuilt, or its load is blocked.
    unreadable: str | None
    sequences: dict[str, SequencePlan] = field(default_factory=dict)
    cte: str = OWN_ROWS_CTE
    used: bool = False

    def reads(self, table: str, schema: str | None) -> bool:
        same_schema = schema is None or (self.schema or "").lower() == schema.lower()
        return self.unreadable is None and table.lower() in self.tables and same_schema

    def block(self, dialect: str) -> CteBlock:
        """Return the CTE with the target's current rows, or no rows on the first run."""
        dual = "\nfrom dual" if normalize_dialect(dialect) == "oracle" else ""
        empty = ",\n    ".join(f"cast(null as {t}) as {c}" for c, t in self.columns)
        names = ",\n    ".join(c for c, _ in self.columns)
        return CteBlock(
            name=self.cte,
            sql=(
                "{% if is_incremental() %}\n"
                f"select\n    {names}\nfrom {{{{ this }}}}\n"
                "{% else %}\n"
                f"select\n    {empty}{dual}\nwhere 1 = 0\n"
                "{% endif %}"
            ),
            comment="Rows of this model's own table before the run",
        )


_RELATIONS: ContextVar[_RelationContext | None] = ContextVar("_RELATIONS", default=None)
_REL_TOKEN = "inf2dbt_rel_{}"
_REL_TOKEN_RE = re.compile(r'"?\binf2dbt_rel_(\d+)\b"?', re.I)


def _is_lookup_table_port(port: PortIR) -> bool:
    """True when a Lookup Procedure port represents a column on the lookup table itself.

    In PowerCenter, INPUT and INPUT/OUTPUT ports without LOOKUP/RETURN flags are upstream
    stream ports (either lookup condition keys or pass-through columns), never columns of
    the lookup table.
    """
    raw = (port.raw_port_type or "").upper()
    if "LOOKUP" in raw or "RETURN" in raw:
        return True
    return port.port_type in ("LOOKUP", "RETURN", "OUTPUT")


def source_relation_index(
    mappings: list[MappingIR],
    mapplets: Sequence[MappletIR] | None = None,
) -> dict[str, tuple[str, str]]:
    """Map each physical source or lookup table in the corpus to (source system, physical name)."""
    index: dict[str, tuple[str, str]] = {}
    all_units: list[MappingIR] = list(mappings)
    for mp in mapplets or ():
        all_units.append(
            MappingIR(
                source_file=mp.source_file,
                source_sha256=mp.source_sha256,
                folder_name=mp.folder_name,
                mapping_name=mp.mapplet_name,
                nodes=mp.nodes,
                connectors=mp.connectors,
            )
        )
    for m in all_units:
        for n in m.nodes:
            if n.node_type == "Source Definition":
                src_ov = resolve_source_override(m, n)
                sys_name = (
                    slugify(src_ov.effective_schema)
                    if src_ov.effective_schema
                    else slugify(n.attributes.get("dbdname") or m.folder_name)
                )
                phys = src_ov.effective_table
                index.setdefault(phys.lower(), (sys_name, phys))
    for m in all_units:
        for n in m.nodes:
            if n.node_type == "Lookup Procedure":
                if assess_flatfile_lookup(m, n).is_flat_file:
                    continue
                lkp_ov = resolve_lookup_override(m, n)
                if lkp_ov.blockers or not lkp_ov.effective_table:
                    continue
                lkp_tbl = lkp_ov.effective_table
                lkp_sys = (
                    slugify(lkp_ov.effective_schema)
                    if lkp_ov.effective_schema
                    else slugify(m.folder_name)
                )
                index.setdefault(lkp_tbl.lower(), (lkp_sys, lkp_tbl))
    return index


def _relationize_native_sql(
    sql: str, source_dialect: str, ctx: _RelationContext
) -> tuple[str, dict[str, str], list[str]]:
    """Replace physical tables in native SQL with tokens for ref()/source() Jinja.

    Returns (sql with tokens, token -> Jinja, problems). Tables that dbt builds become
    ref(); tables that the corpus defines as sources become source(); anything else, and
    the mapping's own target, is a problem that blocks the mapping.
    """
    import sqlglot
    from sqlglot import exp
    from sqlglot.errors import ParseError, TokenError

    try:
        read = normalize_dialect(source_dialect) if source_dialect else "oracle"
        trees = [t for t in sqlglot.parse(sql, read=read) if t is not None]
    except (ParseError, TokenError, ValueError):
        return sql, {}, []
    jinja: dict[str, str] = {}
    problems: list[str] = []
    for tree in trees:
        cte_names = {c.alias_or_name.lower() for c in tree.find_all(exp.CTE)}
        for table in list(tree.find_all(exp.Table)):
            name = table.name
            key = name.lower()
            if not name or key in cte_names:
                continue
            if ctx.own_rows is not None and ctx.own_rows.reads(name, table.db or None):
                rel = ctx.own_rows.cte
                ctx.own_rows.used = True
            elif key in ctx.own_targets:
                why = ctx.own_rows.unreadable if ctx.own_rows is not None else None
                problems.append(
                    f"reads its own target table '{name}'"
                    + (f"; its earlier rows cannot be read: {why}" if why else "")
                )
                if key not in ctx.sources:
                    continue
                sys_name, phys = ctx.sources[key]
                rel = source_jinja(sys_name, slugify(phys))
            elif key in ctx.built:
                rel = ref_jinja(ctx.built[key])
            elif key in ctx.sources:
                sys_name, phys = ctx.sources[key]
                rel = source_jinja(sys_name, slugify(phys))
            else:
                tbl_label = f"{table.db}.{name}" if table.db else name
                problems.append(
                    f"reads table '{tbl_label}', which no mapping "
                    "defines as a source or target"
                )
                continue
            token = _REL_TOKEN.format(len(jinja) + 1)
            jinja[token] = rel
            alias = table.alias or name
            table.replace(
                exp.Table(this=exp.to_identifier(token), alias=exp.TableAlias(
                    this=exp.to_identifier(alias)))
            )
    rendered = ";\n".join(t.sql(dialect=read) for t in trees)
    return rendered, jinja, problems


def _bind_override_columns(
    sql: str, source_dialect: str, port_names: list[str]
) -> tuple[str, str | None]:
    """Alias the SELECT columns of a Source Qualifier override to its connected ports.

    PowerCenter binds override columns to the connected Source Qualifier ports by
    position, not by name. Returns (sql, problem); a problem blocks the mapping.
    """
    import sqlglot
    from sqlglot import exp
    from sqlglot.errors import ParseError, TokenError

    read = normalize_dialect(source_dialect) if source_dialect else "oracle"
    try:
        trees = [t for t in sqlglot.parse(sql, read=read) if t is not None]
    except (ParseError, TokenError, ValueError):
        return sql, None
    if len(trees) != 1:
        return sql, "has more than one statement"

    def _branches(q: exp.Expression) -> list[exp.Select] | None:
        if isinstance(q, exp.SetOperation):
            left, right = _branches(q.left), _branches(q.right)
            return None if left is None or right is None else left + right
        if isinstance(q, exp.Subquery):
            return _branches(q.this)
        return [q] if isinstance(q, exp.Select) else None

    selects = _branches(trees[0])
    if not selects:
        return sql, "is not a SELECT query"
    for sel in selects:
        projections = sel.expressions
        if any(isinstance(p, exp.Star) or (isinstance(p, exp.Column) and p.is_star)
               for p in projections):
            return sql, "uses SELECT *, so its columns cannot be bound to the ports by position"
        if len(projections) != len(port_names):
            return sql, (f"selects {len(projections)} columns but the Source Qualifier has "
                         f"{len(port_names)} connected ports")
        for proj, port in zip(projections, port_names, strict=True):
            target = proj.this if isinstance(proj, exp.Alias) else proj
            proj.replace(exp.alias_(target.copy(), exp.to_identifier(port)))
    return trees[0].sql(dialect=read), None


def _mask_unquoted_params_for_parse(sql: str) -> tuple[str, dict[str, str]]:
    """Temporarily replace unquoted $$VAR / $PM* tokens with valid SQL identifiers.

    Prevents Postgres/DuckDB dollar-quoting TokenErrors and Spark ${} rewrites during
    AST column-binding and table relationization, while keeping strings and comments intact.
    """
    saved: dict[str, str] = {}
    out: list[str] = []
    code_buf: list[str] = []
    i = 0
    n = len(sql)
    param_re = re.compile(r"\$\$[A-Za-z_][A-Za-z0-9_]*|\$(?:PM|Param)[A-Za-z0-9_]+", re.I)

    def _flush() -> None:
        if not code_buf:
            return
        seg = "".join(code_buf)
        code_buf.clear()

        def _rep(m: re.Match[str]) -> str:
            tok = f"__infa_pre_param_{len(saved) + 1}__"
            saved[tok] = m.group(0)
            return tok

        out.append(param_re.sub(_rep, seg))

    while i < n:
        ch = sql[i]
        if ch == "'":
            _flush()
            start = i
            i += 1
            while i < n:
                if sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            out.append(sql[start:i])
            continue
        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            _flush()
            start = i
            while i < n and sql[i] != "\n":
                i += 1
            out.append(sql[start:i])
            continue
        if ch == "/" and i + 1 < n and sql[i + 1] == "*":
            _flush()
            start = i
            i += 2
            while i + 1 < n and not (sql[i] == "*" and sql[i + 1] == "/"):
                i += 1
            i = min(n, i + 2)
            out.append(sql[start:i])
            continue
        code_buf.append(ch)
        i += 1
    _flush()
    return "".join(out), saved


def transpile_sql_override(
    sql: str, *, bind_ports: list[str] | None = None, **kwargs: Any
) -> TranslationResult:
    """Transpile a SQL override; physical tables become ref()/source() for dbt lineage.

    With bind_ports (a Source Qualifier override), the SELECT columns are aliased to
    those ports by position, as PowerCenter binds them.
    """
    kwargs.setdefault("pm_builtins", _PM_BUILTINS.get() or {})
    problems: list[str] = []
    if RUN_ID_VAR_RE.search(sql):
        problems.append(
            "uses $PMWorkflowRunId, PowerCenter's integer workflow run id, which has no dbt "
            "equivalent (dbt invocation_id is a UUID string)"
        )
    ctx = _RELATIONS.get()
    if bind_ports is None and ctx is None and not problems:
        return _transpile_sql_override(sql, **kwargs)
    work_sql, saved_params = _mask_unquoted_params_for_parse(sql)
    if bind_ports is not None:
        work_sql, bind_problem = _bind_override_columns(
            work_sql, kwargs.get("source_dialect") or "oracle", bind_ports
        )
        if bind_problem:
            problems.append(bind_problem)
    jinja: dict[str, str] = {}
    tokenized = work_sql
    if ctx is not None:
        tokenized, jinja, rel_problems = _relationize_native_sql(
            work_sql, kwargs.get("source_dialect") or "oracle", ctx
        )
        problems.extend(rel_problems)
    for tok, orig in saved_params.items():
        tokenized = re.sub(re.escape(tok), lambda _, o=orig: o, tokenized, flags=re.I)
    res = _transpile_sql_override(tokenized, **kwargs)
    out = _REL_TOKEN_RE.sub(
        lambda m: jinja.get(_REL_TOKEN.format(m.group(1)), m.group(0)), res.sql
    )
    diags = list(res.diagnostics)
    for problem in problems:
        diags.append(
            ConversionDiagnostic.from_code(
                "INF-GEN-006",
                source_artifact=kwargs.get("source_artifact", ""),
                node_name=kwargs.get("node_name"),
                message=f"Blocked for review: SQL override {problem}.",
            )
        )
    if problems:
        out += (
            "\n/* TODO(inf2dbt): INF-GEN-006 SQL override "
            f"{escaping.sql_comment(problems[0][:100])} */"
        )
    return TranslationResult(sql=out, diagnostics=diags, used_macros=res.used_macros)


def pm_builtin_values(mapping: MappingIR, workflow_name: str) -> dict[str, str]:
    """Values of PowerCenter built-in variables that are fixed for one mapping."""
    values = {
        "pmmappingname": mapping.mapping_name,
        "pmfoldername": mapping.folder_name,
        "pmworkflowname": workflow_name,
    }
    if mapping.session_name:
        values["pmsessionname"] = mapping.session_name
    return values


def string_var_names(mapping: MappingIR) -> frozenset[str]:
    """Return lower-case names (without $$) of string-typed mapping parameters/variables."""
    return frozenset(
        v.name.lstrip("$").lower()
        for v in mapping.variables
        if v.datatype.strip().lower() in _STRING_DATATYPES
    )


def _blocker(mapping: MappingIR, node_name: str | None, reason: str) -> ConversionDiagnostic:
    return ConversionDiagnostic.from_code(
        "INF-GEN-006",
        source_artifact=mapping.artifact_id,
        node_name=node_name,
        message=f"Blocked for review: {reason}",
    )


_BLOCKED_INPUT_DEFAULT_NODE_TYPES = frozenset(
    {"Aggregator", "Rank", "Union", "Union Transformation", "Lookup Procedure"}
)


def _active_input_default(port: PortIR) -> str | None:
    """Return non-empty, non-NULL input-port DEFAULTVALUE (NULL replacement) or None."""
    if port.port_type not in ("INPUT", "INPUT/OUTPUT"):
        return None
    default = (port.default_value or "").strip()
    if not default or default.upper() == "NULL":
        return None
    return default


_ERROR_DEFAULT_RE = re.compile(r"\s*ERROR\s*\(\s*'(?:''|[^'])*'\s*\)\s*", re.IGNORECASE)
_ERROR_DEFAULT_NODE_TYPES = frozenset(
    {"Expression", "Filter", "Router", "Sorter", "Update Strategy"}
)


def _skip_null_input_rows(
    mapping: MappingIR,
    node: NodeIR,
    *,
    unique_cte: Callable[[str], str],
    upstream_cte: str,
    incoming_map: Mapping[str, str],
    diagnostics: list[ConversionDiagnostic],
) -> tuple[CteBlock | None, NodeIR]:
    """Filter out the rows that an ERROR() input default makes PowerCenter skip.

    The default replaces a NULL input, so ERROR() skips each row where that input is NULL, before
    the transformation sees it. Returns the filter CTE and the node without those defaults. A port
    without a converted input column keeps its default and is blocked by the normal lowering.
    """
    if node.node_type not in _ERROR_DEFAULT_NODE_TYPES:
        return None, node
    columns = {
        p.name: incoming_map[p.name]
        for p in node.ports
        if _ERROR_DEFAULT_RE.fullmatch(_active_input_default(p) or "")
        and p.name in incoming_map
        and not has_todo_marker(incoming_map[p.name])
    }
    if not columns:
        return None, node
    names = ", ".join(columns)
    block = CteBlock(
        name=unique_cte(f"{node.instance_name}_input"),
        sql=(
            f"select *\nfrom {upstream_cte}\nwhere "
            + "\n    and ".join(f"{c} is not null" for c in dict.fromkeys(columns.values()))
        ),
        comment=f"{node.instance_name}: ERROR() input default skips rows with NULL in {names}",
    )
    diagnostics.append(
        ConversionDiagnostic.from_code(
            "INF-GEN-028",
            source_artifact=mapping.artifact_id,
            node_name=node.instance_name,
            message=(
                f"'{node.instance_name}' skips rows with NULL in {names}, as the ERROR() input "
                "default does in PowerCenter. A session with 'Stop on errors' above 0 fails at "
                "that many skipped rows instead; the model does not."
            ),
        )
    )
    ports = [
        p.model_copy(update={"default_value": None}) if p.name in columns else p
        for p in node.ports
    ]
    return block, node.model_copy(update={"ports": ports})


def _is_untranslatable(node: NodeIR, port: PortIR) -> bool:
    if not port.expression:
        return False
    return has_todo_marker(translate_expression(port.expression, node_name=node.instance_name).sql)


def _model_mapping(
    mapping: MappingIR,
    branch_nodes: list[str],
    used_outputs: Iterable[tuple[str, str]],
    *,
    model_name: str,
    project_config: ProjectConfig,
    diagnostics: list[ConversionDiagnostic],
) -> tuple[MappingIR, dict[str, list[str]]]:
    """Return the mapping as one model needs it: blocked outputs it does not use become NULL."""
    row_order = project_config.overrides.row_order
    order_ports = {
        inst: [k.port for k in parse_row_order(row_order[key])]
        for inst in branch_nodes
        if (key := row_order_key(mapping.folder_name, mapping.mapping_name, inst)) in row_order
    }
    pruned, left_out = leave_out_unused_ports(
        mapping,
        branch_nodes,
        used_outputs,
        is_untranslatable=_is_untranslatable,
        row_order_ports=order_ports,
    )
    for inst, ports in left_out.items():
        diagnostics.append(
            ConversionDiagnostic.from_code(
                "INF-GEN-029",
                source_artifact=mapping.artifact_id,
                node_name=inst,
                message=(
                    f"Model '{model_name}' does not use {', '.join(ports)} of '{inst}', whose "
                    "logic cannot be converted. The model carries NULL there and no column of it "
                    "depends on the value."
                ),
            )
        )
    return pruned, left_out


def _note_left_out_ports(ctes: list[CteBlock], left_out: Mapping[str, list[str]]) -> None:
    for inst, ports in left_out.items():
        cte = next((c for c in ctes if c.name == _sql_ident(inst)), None)
        if cte is not None:
            note = f"Not used by this model, so not converted: {', '.join(ports)}"
            cte.comment = f"{cte.comment}\n{note}" if cte.comment else note


def _input_default_blockers_for_branch(
    mapping: MappingIR,
    branch_nodes: list[str],
    nodes_by_name: dict[str, NodeIR],
) -> list[tuple[str, ConversionDiagnostic]]:
    """Return (instance_name, INF-GEN-006) for input DEFAULTVALUE on nodes that do not lower it."""
    hits: list[tuple[str, ConversionDiagnostic]] = []
    for inst in branch_nodes:
        node = nodes_by_name[inst]
        if node.node_type not in _BLOCKED_INPUT_DEFAULT_NODE_TYPES:
            continue
        for port in node.ports:
            if node.node_type == "Lookup Procedure" and _is_lookup_table_port(port):
                continue
            default = _active_input_default(port)
            if default is None:
                continue
            hits.append(
                (
                    inst,
                    _blocker(
                        mapping,
                        inst,
                        f"{node.node_type} '{inst}' input port '{port.name}' defines "
                        f"DEFAULTVALUE={default!r} (incoming NULL replacement); apply explicit "
                        "COALESCE() upstream or confirm NULL handling before converting.",
                    ),
                )
            )
    return hits


def _branch_blockers(
    mapping: MappingIR,
    branch_nodes: list[str],
    nodes_by_name: dict[str, NodeIR],
    *,
    mapplet_plans: Mapping[str, _ResolvedMappletPlan] | None = None,
    row_order: Mapping[str, Sequence[str]] | None = None,
    sequence_problems: Mapping[str, str | None] | None = None,
) -> list[ConversionDiagnostic]:
    """Return INF-GEN-006 errors for PowerCenter semantics this engine cannot reproduce.

    A stateful Expression with a recorded ``row_order`` is left to its lowerer, which blocks it
    itself when the variables have a shape it cannot rewrite.
    """
    diags: list[ConversionDiagnostic] = []
    in_branch = set(branch_nodes)
    for inst in branch_nodes:
        node = nodes_by_name[inst]
        for problem in unaccounted_attributes(node.node_type, merged_node_attrs(mapping, node)):
            diags.append(_blocker(mapping, inst, f"'{inst}': {problem}"))
        if node.node_type in SEQUENCE_TYPES:
            problem = (sequence_problems or {}).get(
                inst, "numbers rows of a model that several targets share"
            )
            if problem is not None:
                reason = f"Sequence Generator '{inst}' {problem.rstrip('.')}."
                diags.append(_blocker(mapping, inst, reason))
        elif node.node_type == "Mapplet":
            plan = (mapplet_plans or {}).get(inst)
            if plan is not None and plan.kind in ("model", "macro") and not plan.blockers:
                continue
            if plan is not None and plan.blockers:
                for reason in plan.blockers:
                    diags.append(_blocker(mapping, inst, reason))
            else:
                diags.append(
                    _blocker(
                        mapping,
                        inst,
                        f"Mapplet '{inst}' has no faithful SQL lowering "
                        "(a pass-through would drop its logic).",
                    )
                )
        elif node.node_type not in _SUPPORTED_NODE_TYPES:
            diags.append(
                _blocker(
                    mapping,
                    inst,
                    f"{node.node_type} '{inst}' has no faithful SQL lowering "
                    "(a pass-through would drop its logic).",
                )
            )
    for _, diag in _input_default_blockers_for_branch(mapping, branch_nodes, nodes_by_name):
        diags.append(diag)
    for inst, port in detect_stateful_local_variables(mapping):
        if inst not in in_branch:
            continue
        is_expression = nodes_by_name[inst].node_type == "Expression"
        if is_expression and row_order_key(
            mapping.folder_name, mapping.mapping_name, inst
        ) in (row_order or {}):
            continue
        hint = (
            " Record the input row order in overrides.yml row_order to convert it."
            if is_expression
            else ""
        )
        diags.append(
            _blocker(
                mapping,
                inst,
                f"LOCAL VARIABLE '{port}' in '{inst}' keeps state across rows; "
                f"it needs an explicit window-function rewrite.{hint}",
            )
        )
    persisted = {v.name.lstrip("$").lower() for v in mapping.variables if not v.is_param}
    seen_vars: set[str] = set()
    for inst in branch_nodes:
        for p in nodes_by_name[inst].ports:
            for var in _SET_VARIABLE_RE.findall(p.expression or ""):
                if var.lower() in persisted and var.lower() not in seen_vars:
                    seen_vars.add(var.lower())
                    diags.append(
                        _blocker(
                            mapping,
                            inst,
                            f"mapping variable $${var} is changed by SET*VARIABLE and "
                            "persisted between runs; a static dbt var cannot reproduce it.",
                        )
                    )
    return diags


@dataclass
class WriteMode:
    materialization: str
    unique_key: list[str] | None = None
    merge_update_columns: list[str] | None = None
    anti_join_keys: list[str] | None = None
    blockers: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)


def _own_table(
    mapping: MappingIR,
    target: NodeIR,
    write_mode: WriteMode,
    *,
    target_dialect: str,
    config: ProjectConfig,
) -> OwnTable:
    resolved = resolve_target_override(mapping, target)
    unreadable = None
    if write_mode.blockers or resolved.blockers:
        unreadable = "the way the target is loaded is blocked"
    elif write_mode.materialization != "incremental":
        unreadable = "the model rebuilds the table on every run"
    dialect = normalize_dialect(target_dialect)
    types = config.overrides.datatype_overrides
    return OwnTable(
        tables=frozenset({resolved.effective_table.lower()}),
        schema=resolved.effective_schema,
        columns=[
            (_sql_ident(p.name), sql_type)
            for p in target.ports
            if (sql_type := _contract_type(p, dialect, types))
        ],
        connection=_session_connection(merged_node_attrs(mapping, target)),
        unreadable=unreadable,
    )


def _plan_sequences(
    mapping: MappingIR,
    branch_nodes: Collection[str],
    target: NodeIR,
    own: OwnTable,
    overrides: OverridesConfig,
) -> dict[str, str | None]:
    """Record the plan of each Sequence Generator in ``own``; return why others have none."""
    problems: dict[str, str | None] = {}
    for node in mapping.nodes:
        if node.instance_name not in branch_nodes or node.node_type not in SEQUENCE_TYPES:
            continue
        try:
            own.sequences[node.instance_name] = plan_sequence(
                mapping, node, target, overrides, rebuilt_because=own.unreadable
            )
            problems[node.instance_name] = None
        except SequenceError as exc:
            problems[node.instance_name] = str(exc)
    return problems


def _resolve_write_mode(
    mapping: MappingIR,
    target_node: NodeIR,
    branch_nodes: list[str],
    nodes_by_name: dict[str, NodeIR],
    connected_columns: list[str],
    proposed_materialization: str,
    *,
    explicit_materialization_override: bool = False,
) -> WriteMode:
    """Derive the dbt materialization from PowerCenter session and Update Strategy settings."""
    sess = mapping.session_overrides.get("__session__", {})
    tgt_attrs = merged_node_attrs(mapping, target_node)
    treat = get_attr_ci(sess, "Treat source rows as").lower()
    test_load = get_attr_ci(sess, "Enable Test Load").upper()
    truncate_raw = get_attr_ci(tgt_attrs, "Truncate target table option").upper()
    if own_table_truncate(mapping, target_node) is not None:
        truncate_raw = "YES"
    insert_flag = get_attr_ci(tgt_attrs, "Insert").upper()
    upd_as_upd = get_attr_ci(tgt_attrs, "Update as Update").upper()
    upd_as_ins = get_attr_ci(tgt_attrs, "Update as Insert").upper()
    upd_else_ins = get_attr_ci(tgt_attrs, "Update else Insert").upper()
    delete_flag = get_attr_ci(tgt_attrs, "Delete").upper()
    update_override = get_attr_ci(tgt_attrs, "Update Override")
    pk_cols = [
        _sql_ident(p.name)
        for p in target_node.ports
        if (p.key_type or "").upper() == "PRIMARY KEY"
    ]

    if test_load == "YES":
        return WriteMode(
            proposed_materialization,
            blockers=[
                "session has Enable Test Load=YES (PowerCenter test-only mode does not load "
                "production targets); disable test load or confirm migration intent."
            ],
        )

    if update_override and not is_scd2_input(target_node):
        return WriteMode(
            proposed_materialization,
            blockers=[
                f"target '{target_node.instance_name}' defines Update Override SQL "
                f"('{sanitize_sql_comment(update_override, limit=120)}'), which a dbt "
                "primary-key merge cannot reproduce."
            ],
        )

    active_update_modes = [
        label
        for label, flag in (
            ("Update as Update", upd_as_upd),
            ("Update as Insert", upd_as_ins),
            ("Update else Insert", upd_else_ins),
        )
        if flag == "YES"
    ]
    if len(active_update_modes) > 1:
        return WriteMode(
            proposed_materialization,
            blockers=[
                f"target '{target_node.instance_name}' enables conflicting update flags "
                f"{active_update_modes}; PowerCenter allows at most one update load mode."
            ],
        )

    flags: set[str] = set()
    traces: list[str] = []
    if treat == "data driven":
        for inst in branch_nodes:
            node = nodes_by_name[inst]
            if node.node_type != "Update Strategy":
                continue
            expr = get_attr_ci(merged_node_attrs(mapping, node), "Update Strategy Expression")
            trace = trace_update_strategy_flags(mapping, node, nodes_by_name, expr)
            if trace.problem is not None:
                return WriteMode(
                    proposed_materialization,
                    blockers=[
                        f"data-driven Update Strategy '{inst}' flag expression "
                        f"'{sanitize_sql_comment(expr, limit=120)}' cannot be traced to "
                        f"DD_* constants or 0-3: {trace.problem} (traced: {trace.describe()}). "
                        "Rows could load with the wrong insert/update/delete/reject operation."
                    ],
                )
            flags |= trace.flags
            if len(trace.steps) > 1:
                traces.append(f"{trace.describe()} -> {sorted(trace.flags)}")

    if treat == "delete":
        if delete_flag == "NO":
            return WriteMode(
                proposed_materialization,
                blockers=[
                    f"session treats source rows as 'delete' while target "
                    f"'{target_node.instance_name}' has Delete=NO (PowerCenter rejects/drops "
                    "all rows); confirm intent before converting."
                ],
            )
        return WriteMode(
            proposed_materialization,
            blockers=[
                "session treats source rows as 'delete', which changes rows of an "
                "existing table that dbt does not own."
            ],
        )
    if treat == "update":
        flags = {"UPDATE"}
    elif treat != "data driven" or not flags:
        # Update Strategy transformations only take effect in a data-driven session.
        flags = {"INSERT"}
    traced = f" (traced: {'; '.join(traces)})" if traces else ""

    if "DELETE" in flags and delete_flag == "NO":
        return WriteMode(
            proposed_materialization,
            blockers=[
                f"Update Strategy flags {sorted(flags)} include DD_DELETE while target "
                f"'{target_node.instance_name}' has Delete=NO (PowerCenter drops delete rows); "
                f"confirm handling before converting{traced}."
            ],
        )
    if flags & {"DELETE", "REJECT"}:
        return WriteMode(
            proposed_materialization,
            blockers=[
                f"Update Strategy flags {sorted(flags)} include DD_DELETE/DD_REJECT, "
                f"which a select-only dbt model cannot reproduce{traced}."
            ],
        )

    if insert_flag == "NO" and ("INSERT" in flags or upd_as_ins == "YES"):
        if flags == {"INSERT"}:
            msg = (
                f"target '{target_node.instance_name}' has Insert=NO while session routes "
                "source rows as INSERT; PowerCenter rejects/drops all rows instead of loading "
                "the target."
            )
        elif upd_as_ins == "YES":
            msg = (
                f"target '{target_node.instance_name}' sets Update as Insert=YES with "
                "Insert=NO; PowerCenter cannot insert rows when Insert is disabled."
            )
        else:
            msg = (
                f"target '{target_node.instance_name}' has Insert=NO while Update Strategy "
                f"emits {sorted(flags)}; PowerCenter drops DD_INSERT rows and only updates "
                "existing rows, which a dbt merge cannot reproduce."
            )
        return WriteMode(proposed_materialization, blockers=[msg])

    if upd_as_ins == "YES":
        if explicit_materialization_override:
            return WriteMode(
                proposed_materialization,
                unique_key=None,
                notes=[
                    f"explicit reviewer/override materialization with Update as Insert=YES -> "
                    f"{proposed_materialization} (no primary-key merge)"
                ],
            )
        if truncate_raw == "YES":
            return WriteMode(
                "table",
                notes=["Update as Insert=YES with Truncate target table option=YES -> table"],
            )
        return WriteMode(
            "incremental",
            unique_key=None,
            merge_update_columns=None,
            warnings=[
                "Update as Insert=YES -> append-only incremental model (no unique_key merge "
                "on primary key) and no is_incremental() watermark filter; re-runs will append "
                "rows unless a watermark predicate or table materialization is configured."
            ],
            notes=[
                "Update as Insert=YES -> append-only incremental model (inserts updated rows "
                "as new rows; no merge on primary key)"
            ],
        )

    if "UPDATE" in flags and upd_as_upd == "NO" and upd_else_ins != "YES":
        return WriteMode(
            proposed_materialization,
            blockers=[
                f"target '{target_node.instance_name}' disables all update modes "
                "(Update as Update=NO, Update as Insert=NO, Update else Insert=NO) while rows "
                f"are marked for update ({sorted(flags)}); PowerCenter drops/rejects update "
                "rows instead of merging them."
            ],
        )

    if flags == {"UPDATE"}:
        if upd_else_ins == "YES":
            if explicit_materialization_override:
                uk = pk_cols if (proposed_materialization == "incremental" and pk_cols) else None
                return WriteMode(
                    proposed_materialization,
                    unique_key=uk,
                    notes=[
                        f"explicit reviewer/override materialization with Update else Insert=YES "
                        f"-> {proposed_materialization}"
                    ],
                )
            if truncate_raw == "YES":
                return WriteMode(
                    "table",
                    notes=[
                        "Update else Insert=YES with Truncate target table option=YES -> table"
                    ],
                )
            if not pk_cols:
                return WriteMode(
                    proposed_materialization,
                    blockers=[
                        f"target '{target_node.instance_name}' sets Update else Insert=YES "
                        "but has no PRIMARY KEY to merge on."
                    ],
                )
            return WriteMode(
                "incremental",
                unique_key=pk_cols,
                merge_update_columns=[c for c in connected_columns if c not in pk_cols],
                notes=[
                    "Update else Insert=YES -> incremental merge on the primary key; only "
                    "connected columns are updated. The first run needs a backfill of the "
                    "existing table."
                ],
            )
        if treat == "update":
            return WriteMode(
                proposed_materialization,
                blockers=[
                    "session treats source rows as 'update', which changes rows of an "
                    "existing table that dbt does not own."
                ],
            )
        return WriteMode(
            proposed_materialization,
            blockers=[
                "update-only Update Strategy (DD_UPDATE) changes rows of an existing table; "
                "dbt would create and own the table instead."
            ],
        )

    if is_scd2_input(target_node):
        if flags == {"INSERT"} and truncate_raw != "YES":
            return WriteMode("table", notes=["SCD Type 2 input for a dbt snapshot -> table"])
        reason = (
            "is truncated before each load, so it keeps no history"
            if truncate_raw == "YES"
            else f"does not only insert rows (flags {sorted(flags)}); record the instance that "
            "inserts new versions"
        )
        return WriteMode(
            proposed_materialization,
            blockers=[
                f"target '{target_node.instance_name}' is recorded in scd2_targets but {reason}."
            ],
        )

    if flags == {"INSERT"}:
        if explicit_materialization_override:
            uk = pk_cols if (proposed_materialization == "incremental" and pk_cols) else None
            return WriteMode(
                proposed_materialization,
                unique_key=uk,
                notes=[
                    f"explicit reviewer/override materialization -> {proposed_materialization}"
                ],
            )
        if not truncate_raw:
            return WriteMode(
                "table" if proposed_materialization == "incremental" else proposed_materialization
            )
        if truncate_raw == "YES":
            return WriteMode("table", notes=["truncate-and-load target -> table"])
        if pk_cols:
            return WriteMode(
                "incremental",
                anti_join_keys=pk_cols,
                notes=[
                    "insert-only load with Truncate target table option=NO and PRIMARY KEY "
                    f"{pk_cols} -> incremental append of rows whose key is not in the target "
                    "(PowerCenter rejects duplicate-key inserts and keeps the existing row). "
                    "The first run needs a backfill of the existing table."
                ],
            )
        return WriteMode(
            "incremental",
            warnings=[
                "Append-only incremental model (Truncate target table option=NO) has no "
                "PRIMARY KEY unique_key and no is_incremental() watermark filter; re-runs "
                "will append duplicate rows unless a watermark predicate, unique_key, or "
                "overrides.yml materialization='table' is configured."
            ],
            notes=["Truncate target table option=NO -> append-only incremental model"],
        )

    if not pk_cols:
        return WriteMode(
            proposed_materialization,
            blockers=["data-driven upsert target has no PRIMARY KEY to merge on."],
        )
    return WriteMode(
        "incremental",
        unique_key=pk_cols,
        merge_update_columns=[c for c in connected_columns if c not in pk_cols],
        notes=[
            "data-driven upsert -> incremental merge on the primary key; only connected "
            "columns are updated. The first run needs a backfill of the existing table."
        ],
    )


_ISO_DATE_LIT_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_ISO_TIMESTAMP_LIT_RE = re.compile(r"^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}$")


def _native_sql_condition(
    condition: str,
    *,
    source_dialect: str,
    target_dialect: str,
    strip_qualifiers: Collection[str] = (),
    col_types: Mapping[tuple[str | None, str], ValueInfo] | None = None,
    col_renames: Mapping[tuple[str | None, str], str] | None = None,
    pm_builtins: Mapping[str, str] | None = None,
) -> tuple[str | None, str | None]:
    """Transpile a native-SQL condition (User Defined Join, Source Filter).

    Returns (sql, problem). On failure, sql is None and problem describes the blocker.
    Expands $$VAR and $PM*/$Param* both outside and inside single-quoted string literals
    (matching PowerCenter textual substitution before database execution), leaves SQL
    comments untouched, strips single-source table qualifiers on AST Column nodes, guards
    Oracle '' empty-string comparisons on non-Oracle targets, and promotes ISO date/timestamp
    literals compared against known temporal columns so Oracle does not raise ORA-01861.
    """
    import sqlglot
    from sqlglot import exp
    from sqlglot.errors import ErrorLevel, ParseError, TokenError, UnsupportedError

    raw = condition.replace("\r\n", "\n").strip()
    if not raw:
        return None, "is empty"
    read = normalize_dialect(source_dialect) if source_dialect else "oracle"
    dst = normalize_dialect(target_dialect)
    builtins = pm_builtins if pm_builtins is not None else (_PM_BUILTINS.get() or {})
    masked, sentinels = _mask_template_tokens(
        raw, pm_builtins=builtins, dialect=dst, native_sql=True
    )
    if any(k in sentinels for k in ("__infa_pm_pmworkflowrunid__", "__infa_qpm_pmworkflowrunid__")):
        return (
            None,
            "uses $PMWorkflowRunId, PowerCenter's integer workflow run id, which has no dbt "
            "equivalent (dbt invocation_id is a UUID string)",
        )
    try:
        stmts = [
            s
            for s in sqlglot.parse(f"SELECT 1 FROM __infa_sq_t WHERE {masked}", read=read)
            if s is not None
        ]
    except (ParseError, TokenError, UnsupportedError, ValueError) as exc:
        return None, f"cannot be parsed as native {read} SQL ({exc})"
    if (
        len(stmts) != 1
        or not isinstance(stmts[0], exp.Select)
        or stmts[0].args.get("where") is None
    ):
        return None, "is not a single valid SQL WHERE predicate"

    where_expr = stmts[0].args["where"].this

    if strip_qualifiers:
        strip_set = {q.lower() for q in strip_qualifiers if q}
        for col in where_expr.find_all(exp.Column):
            if col.table and col.table.lower() in strip_set:
                col.set("table", None)

    if col_renames:
        for col in where_expr.find_all(exp.Column):
            tbl = col.table.lower() if col.table else None
            cname = col.name.lower()
            mapped = col_renames.get((tbl, cname))
            if mapped is None and tbl is None:
                mapped = col_renames.get((None, cname))
            if mapped is not None:
                col.set("this", exp.Identifier(this=mapped, quoted=False))

    # Guard Oracle empty-string comparisons when targeting non-Oracle SQL engines: in Oracle,
    # '' is NULL so col = '' and col <> '' evaluate to UNKNOWN for every row.
    if read == "oracle" and dst != "oracle":
        def _is_empty_str(node: exp.Expression | None) -> bool:
            while isinstance(node, exp.Paren):
                node = node.this
            return isinstance(node, exp.Literal) and node.is_string and node.this == ""

        for cmp_node in where_expr.walk():
            if isinstance(cmp_node, (exp.EQ, exp.NEQ, exp.LT, exp.LTE, exp.GT, exp.GTE)):
                if _is_empty_str(cmp_node.left) or _is_empty_str(cmp_node.right):
                    return (
                        None,
                        "compares against empty string '' in an Oracle native filter (Oracle "
                        "treats '' as NULL, so = '' / <> '' is always UNKNOWN); rewrite "
                        "explicitly as IS NULL / IS NOT NULL or confirm intent",
                    )
            elif isinstance(cmp_node, exp.Between):
                if (
                    _is_empty_str(cmp_node.this)
                    or _is_empty_str(cmp_node.args.get("low"))
                    or _is_empty_str(cmp_node.args.get("high"))
                ):
                    return (
                        None,
                        "uses empty string '' in an Oracle BETWEEN predicate (Oracle treats '' "
                        "as NULL); rewrite explicitly or confirm intent",
                    )
            elif isinstance(cmp_node, exp.In):
                if _is_empty_str(cmp_node.this) or any(
                    _is_empty_str(e) for e in cmp_node.expressions
                ):
                    return (
                        None,
                        "uses empty string '' in an Oracle IN list (Oracle treats '' as NULL); "
                        "rewrite explicitly or confirm intent",
                    )

    # Promote bare ISO date/timestamp literals compared against known temporal columns so
    # Oracle targets do not fail with ORA-01861 (NLS_DATE_FORMAT mismatch).
    if col_types:
        def _is_temporal_col(node: exp.Expression | None) -> bool:
            while isinstance(node, exp.Paren):
                node = node.this
            if not isinstance(node, exp.Column):
                return False
            tbl = node.table.lower() if node.table else None
            cname = node.name.lower()
            info = col_types.get((tbl, cname)) if tbl is not None else col_types.get((None, cname))
            if info is None and tbl is not None:
                info = col_types.get((None, cname))
            return info is not None and info.kind == ValueType.TEMPORAL

        def _promote_iso(node: exp.Expression | None) -> exp.Expression | None:
            if not (isinstance(node, exp.Literal) and node.is_string):
                return None
            val = node.this
            if _ISO_DATE_LIT_RE.match(val):
                if dst == "oracle":
                    return exp.StrToDate(
                        this=node.copy(), format=exp.Literal.string("%Y-%m-%d")
                    )
                if dst == "tsql":
                    return exp.Cast(
                        this=node.copy(), to=exp.DataType.build("DATE", dialect="tsql")
                    )
                return exp.Cast(this=node.copy(), to=exp.DataType.build("DATE"))
            if _ISO_TIMESTAMP_LIT_RE.match(val):
                norm_val = val.replace("T", " ")
                lit = exp.Literal.string(norm_val)
                if dst == "oracle":
                    return exp.StrToTime(
                        this=lit, format=exp.Literal.string("%Y-%m-%d %H:%M:%S")
                    )
                if dst == "tsql":
                    return exp.Cast(
                        this=lit, to=exp.DataType.build("DATETIME2", dialect="tsql")
                    )
                return exp.Cast(this=lit, to=exp.DataType.build("TIMESTAMP"))
            return None

        for cmp_node in list(where_expr.walk()):
            if isinstance(cmp_node, (exp.EQ, exp.NEQ, exp.LT, exp.LTE, exp.GT, exp.GTE)):
                if _is_temporal_col(cmp_node.left):
                    promoted = _promote_iso(cmp_node.right)
                    if promoted is not None:
                        cmp_node.set("expression", promoted)
                elif _is_temporal_col(cmp_node.right):
                    promoted = _promote_iso(cmp_node.left)
                    if promoted is not None:
                        cmp_node.set("this", promoted)
            elif isinstance(cmp_node, exp.Between) and _is_temporal_col(cmp_node.this):
                p_low = _promote_iso(cmp_node.args.get("low"))
                if p_low is not None:
                    cmp_node.set("low", p_low)
                p_high = _promote_iso(cmp_node.args.get("high"))
                if p_high is not None:
                    cmp_node.set("high", p_high)

    try:
        rendered = where_expr.sql(
            dialect=target_write_dialect(dst),
            comments=False,
            unsupported_level=ErrorLevel.RAISE,
        )
    except (ParseError, TokenError, UnsupportedError, ValueError) as exc:
        return None, f"cannot be transpiled exactly ({read} -> {dst}: {exc})"

    return escape_with_placeholders(rendered, sentinels), None


def _mapped_type_or_block(
    port: PortIR,
    target_dialect: str,
    datatype_overrides: dict[str, str] | None,
    *,
    source_artifact: str,
    node_name: str,
    diagnostics: list[ConversionDiagnostic],
) -> str | None:
    """Target SQL type of a port, or None after an INF-GEN-006 when no exact mapping exists."""
    try:
        return map_informatica_datatype(
            port.datatype,
            target_dialect,
            precision=port.precision,
            scale=port.scale,
            datatype_overrides=datatype_overrides,
        )
    except UnknownDatatypeError as exc:
        diagnostics.append(
            ConversionDiagnostic.from_code(
                "INF-GEN-006",
                source_artifact=source_artifact,
                node_name=node_name,
                message=f"Blocked for review: port '{port.name}': {exc}.",
            )
        )
        return None


def _contract_type(port: PortIR, dialect: str, overrides: dict[str, str]) -> str | None:
    """Contract data_type for YAML; None (no type) when unmapped, already blocked in the SQL."""
    try:
        return map_informatica_datatype(
            port.datatype,
            dialect,
            precision=port.precision,
            scale=port.scale,
            datatype_overrides=overrides,
        )
    except UnknownDatatypeError:
        return None


def _referenced_idents_lower(expr: str) -> set[str]:
    """Return lowercased identifier tokens occurring outside single-quoted string literals."""
    no_strings = re.sub(r"'(?:''|[^'])*'", "''", expr)
    return {m.group(1).lower() for m in _IDENT_TOKEN_RE.finditer(no_strings)}


@dataclass
class CteBlock:
    name: str
    sql: str
    comment: str = ""
    output_cols: list[str] = field(default_factory=list)


def _sql_ident(name: str) -> str:
    cleaned = _NON_IDENT_RE.sub("_", name.strip()).strip("_").lower()
    if not cleaned:
        cleaned = "cte"
    if cleaned[0].isdigit():
        cleaned = f"t_{cleaned}"
    if cleaned in _RESERVED_CTE_NAMES:
        cleaned = f"cte_{cleaned}"
    return cleaned


def _needs_physical_quoting(name: str) -> bool:
    """True when `name` cannot be queried unquoted as `_sql_ident(name)` against a source."""
    if not name:
        return False
    if not _UNQUOTED_SQL_IDENT_RE.fullmatch(name):
        return True
    if name.endswith("_"):
        return True
    return name.lower() in _RESERVED_CTE_NAMES


def _quote_physical_ident(name: str, dialect: str) -> str:
    """Quote a physical SQL identifier safely for `dialect` and dbt Jinja."""
    d = normalize_dialect(dialect)
    if d == "spark":
        return f"`{escaping.jinja_text(name.replace('`', '``'))}`"
    if d == "tsql":
        return f"[{escaping.jinja_text(name.replace(']', ']]'))}]"
    return f'"{escaping.jinja_text(name.replace(chr(34), chr(34) * 2))}"'


def _source_col_ref(name: str, dialect: str) -> str:
    """SQL column expression referencing a physical source table column."""
    if _needs_physical_quoting(name):
        return _quote_physical_ident(name, dialect)
    return _sql_ident(name)


def _source_col_projection(name: str, dialect: str) -> str:
    """SELECT projection against a raw physical source table, aliasing quoted names safely."""
    alias = _sql_ident(name)
    if _needs_physical_quoting(name):
        return f"{_quote_physical_ident(name, dialect)} as {alias}"
    return alias


def _source_yaml_column(
    port: PortIR,
    dialect: str,
    datatype_overrides: dict[str, str] | None,
) -> dict[str, Any]:
    needs_quote = _needs_physical_quoting(port.name)
    entry: dict[str, Any] = {
        "name": port.name if needs_quote else _sql_ident(port.name),
        "data_type": _contract_type(port, dialect, datatype_overrides),
    }
    if needs_quote:
        entry["quote"] = True
    return entry


def _replace_identifiers_outside_strings(
    expr: str,
    replacements: dict[str, str],
) -> str:
    """Replace whole-word identifiers outside single-quoted string literals.

    Comments are dropped: the result is often put inside parentheses on one line, where a
    trailing ``--`` comment would swallow the closing parenthesis.
    """
    expr = strip_comments(expr)
    if not replacements:
        return expr
    lower_map = {k.lower(): v for k, v in replacements.items()}
    str_re = re.compile(r"'(?:''|[^'])*'")
    parts: list[str] = []
    last = 0

    def _sub_ident(m: re.Match[str]) -> str:
        tok = m.group(1)
        return lower_map.get(tok.lower(), tok)

    for m in str_re.finditer(expr):
        seg = expr[last : m.start()]
        parts.append(_IDENT_TOKEN_RE.sub(_sub_ident, seg))
        parts.append(m.group(0))
        last = m.end()
    parts.append(_IDENT_TOKEN_RE.sub(_sub_ident, expr[last:]))
    return "".join(parts)


def _collect_ancestors(graph: MappingGraph, target_instance: str) -> set[str]:
    """Walk backwards from target_instance to collect all contributing upstream instances."""
    visited: set[str] = set()
    stack = list(graph.incoming.get(target_instance, set()))
    while stack:
        cur = stack.pop()
        if cur in visited:
            continue
        visited.add(cur)
        for up in graph.incoming.get(cur, set()):
            if up not in visited:
                stack.append(up)
    return visited


def _sql_todo(text: str, limit: int = 140) -> str:
    """Text for a TODO comment written straight into dbt SQL: one line, shortened, escaped.

    escaping.sql_comment comes last, so shortening cannot cut an escape in half. Comments in
    CteBlock.comment are escaped by the templates instead (sql_comment_lines).
    """
    return escaping.sql_comment(sanitize_sql_comment(text, limit=limit))


def _append_cte_todo(cte: CteBlock, message: str) -> None:
    """Attach a sanitized TODO(inf2dbt) INF-GEN-006 comment onto a CTE block."""
    marker = f"{TODO_MARKER}: INF-GEN-006 {sanitize_sql_comment(message, limit=140)}"
    cte.comment = f"{cte.comment}\n-- {marker}" if cte.comment else marker


def _mark_blocked_ctes(
    ctes: list[CteBlock], blockers: list[ConversionDiagnostic], mapping_name: str
) -> None:
    """Leave a TODO(inf2dbt) in the model for every blocker, so validate rejects the model.

    The marker names the transformation only: a message can quote source literals.
    """
    for blocker in blockers:
        name = _sql_ident(blocker.node_name or "")
        cte = next((c for c in ctes if c.name == name), ctes[0] if ctes else None)
        if cte is not None and TODO_MARKER not in f"{cte.comment}\n{cte.sql}":
            where = blocker.node_name or mapping_name
            _append_cte_todo(cte, f"{where} is blocked, see the conversion diagnostics")


def _inject_staging_todos(body: str, messages: list[str]) -> str:
    """Inject sanitized TODO(inf2dbt) comment lines into a staging model SQL body."""
    if not messages:
        return body
    lines = [
        f"-- {TODO_MARKER}: INF-GEN-006 {_sql_todo(msg)}"
        for msg in messages
    ]
    block = "\n".join(lines) + "\n"
    anchor = "\nwith source_data as ("
    if anchor in body:
        return body.replace(anchor, f"\n{block}\nwith source_data as (", 1)
    return block + body


def _block_pre_post_sql_items(
    mapping: MappingIR,
    items: list[PrePostSqlItem],
    diagnostics: list[ConversionDiagnostic],
    ctes: list[CteBlock],
    *,
    reported_keys: set[tuple[str, str]] | None = None,
) -> None:
    """Emit INF-GEN-006 and attach TODO(inf2dbt) comments for every Pre SQL / Post SQL item."""
    for item in items:
        snippet = sanitize_sql_comment(item.sql_text, limit=120)
        key = (item.node_name.lower(), item.hook_kind)
        if reported_keys is None or key not in reported_keys:
            reason = (
                f"{item.hook_kind} on '{item.node_name}' ('{snippet}') cannot be auto-emitted as "
                "a dbt pre_hook/post_hook (generated models must be read-only SELECTs under "
                "INF-VAL-005); review and port to an approved dbt hook or Airflow task."
            )
            diagnostics.append(_blocker(mapping, item.node_name, reason))
            if reported_keys is not None:
                reported_keys.add(key)
        if ctes:
            target_cte = next(
                (c for c in ctes if c.name == _sql_ident(item.node_name)),
                ctes[0],
            )
            _append_cte_todo(target_cte, f"{item.hook_kind} on {item.node_name}: {snippet}")


def _source_model_ref(
    src_node: NodeIR,
    proposal: HierarchyProposal,
    folder_name: str,
    mapping: MappingIR | None = None,
    schema_mappings: dict[str, str] | None = None,
) -> tuple[str, str]:
    """Return (dbt_source_or_ref_expr, source_system_slug) for a Source Definition."""
    src_ov = resolve_source_override(mapping, src_node) if mapping is not None else None
    eff_table = src_ov.effective_table if src_ov is not None else src_node.transformation_name
    eff_sys: str | None = None
    if src_ov is not None and src_ov.effective_schema:
        mapped_schema = (schema_mappings or {}).get(
            src_ov.effective_schema, src_ov.effective_schema
        )
        eff_sys = slugify(mapped_schema)
    for pm in proposal.models:
        if pm.layer != "staging":
            continue
        if pm.source_table == eff_table and (eff_sys is None or pm.source_system == eff_sys):
            return ref_jinja(pm.model_name), pm.source_system or slugify(folder_name)
    for pm in proposal.models:
        if pm.layer == "staging" and pm.source_table in (eff_table, src_node.transformation_name):
            return ref_jinja(pm.model_name), pm.source_system or slugify(folder_name)
    src_sys = eff_sys or slugify(src_node.attributes.get("dbdname") or folder_name)
    src_tbl = slugify(eff_table)
    return source_jinja(src_sys, src_tbl), src_sys


def _build_column_sql_map(
    node: NodeIR,
    incoming_by_to: dict[str, tuple[str, str]],
    col_ref_for_source: dict[tuple[str, str], str],
) -> dict[str, str]:
    """Build mapping of node port name -> upstream column identifier on current stream."""
    in_map: dict[str, str] = {}
    for port in node.ports:
        src = incoming_by_to.get(port.name)
        if src is not None:
            in_map[port.name] = col_ref_for_source.get(src, src[1])
    for to_field, src in incoming_by_to.items():
        in_map.setdefault(to_field, col_ref_for_source.get(src, src[1]))
    return in_map


def _resolve_input_port_default(
    port: PortIR,
    *,
    checked_sql: str,
    raw_src_expr: str,
    eff_info: ValueInfo,
    typeflow: MappingTypeFlow,
    target_dialect: str,
    source_artifact: str,
    node_name: str,
    diagnostics: list[ConversionDiagnostic],
) -> tuple[str, str, ValueInfo, bool]:
    """Honour PowerCenter input-port DEFAULTVALUE (incoming NULL replacement).

    Returns (sql_expr, infa_expr, combined_info, is_blocked).
    When no active input default is set, returns the incoming expressions unchanged.
    """
    default = _active_input_default(port)
    if default is None:
        return checked_sql, raw_src_expr, eff_info, "TODO(inf2dbt)" in checked_sql
    if "TODO(inf2dbt)" in checked_sql:
        return checked_sql, "NULL", eff_info, True
    if eff_info.may_be_empty:
        # Only NULL takes the default, and Oracle cannot tell NULL from an empty string.
        diagnostics.append(
            ConversionDiagnostic.from_code(
                "INF-GEN-006",
                source_artifact=source_artifact,
                node_name=node_name,
                message=(
                    f"Blocked for review: input port '{port.name}' has the default {default} for "
                    "NULL, but its value was computed by an earlier transformation and can also "
                    "be an empty string. Oracle stores both as NULL."
                ),
            )
        )
        todo = f"null /* TODO(inf2dbt): INF-GEN-006 default of {escaping.sql_comment(port.name)} */"
        return todo, "NULL", ValueInfo(classify_datatype(port.datatype)), True

    dres = translate_expression(
        default,
        target_dialect=target_dialect,
        source_artifact=source_artifact,
        node_name=node_name,
    )
    diagnostics.extend(dres.diagnostics)
    if "TODO(inf2dbt)" in dres.sql:
        return dres.sql, "NULL", ValueInfo(classify_datatype(port.datatype)), True

    default_sql, default_info = typeflow.check_port_expr(
        port,
        dres.sql,
        col_types={},
        node_name=node_name,
        diagnostics=diagnostics,
        shown=f"input default {default}",
    )
    if "TODO(inf2dbt)" in default_sql:
        return default_sql, "NULL", ValueInfo(classify_datatype(port.datatype)), True

    combined_info = combine_branch_types([eff_info, default_info])
    sql_expr = f"coalesce({checked_sql}, {default_sql})"
    infa_expr = f"(IIF(ISNULL({raw_src_expr}), {default}, {raw_src_expr}))"
    return sql_expr, infa_expr, combined_info, False


def _lower_expression_node(
    node: NodeIR,
    *,
    cte_name: str,
    upstream_cte: str,
    incoming_map: dict[str, str],
    in_types: dict[str, ValueInfo],
    typeflow: MappingTypeFlow,
    passthrough_cols: list[tuple[str, str]],
    target_dialect: str,
    source_artifact: str,
    diagnostics: list[ConversionDiagnostic],
) -> tuple[CteBlock, dict[str, str]]:
    """Lower an Informatica Expression node with sequential LOCAL VARIABLE evaluation."""
    port_env: dict[str, str] = dict(incoming_map)
    input_sql_map: dict[str, str] = dict(incoming_map)
    input_handled: set[str] = set()
    col_types: dict[tuple[str | None, str], ValueInfo] = {
        (None, col_sql.lower()): in_types.get(pname, ValueInfo(ValueType.UNKNOWN))
        for pname, col_sql in incoming_map.items()
    }
    referenced_idents: set[str] = set()
    for p in node.ports:
        if p.expression and (p.port_type == "LOCAL VARIABLE" or p.expression.strip() != p.name):
            referenced_idents |= _referenced_idents_lower(p.expression)

    blocked_refs: dict[str, str] = {}
    unreferenced_blocked: list[str] = []
    for port in node.ports:
        has_input_default = _active_input_default(port) is not None
        if port.port_type == "INPUT":
            if not has_input_default and (
                port.name not in in_types or port.name.lower() not in referenced_idents
            ):
                continue
        elif port.port_type == "INPUT/OUTPUT":
            if not has_input_default:
                continue
        else:
            continue

        raw_src = incoming_map.get(port.name, _sql_ident(port.name))
        up_info = in_types.get(port.name, ValueInfo(classify_datatype(port.datatype)))
        checked_sql, eff_info = typeflow.check_port_handoff(
            port,
            up_info,
            raw_src,
            node_name=node.instance_name,
            diagnostics=diagnostics,
        )
        eff_sql, eff_infa, eff_info, is_blocked = _resolve_input_port_default(
            port,
            checked_sql=checked_sql,
            raw_src_expr=raw_src,
            eff_info=eff_info,
            typeflow=typeflow,
            target_dialect=target_dialect,
            source_artifact=source_artifact,
            node_name=node.instance_name,
            diagnostics=diagnostics,
        )
        typeflow.set_port(node.instance_name, port.name, eff_info)
        input_handled.add(port.name)
        input_sql_map[port.name] = eff_sql
        if is_blocked:
            blocked_refs[port.name.lower()] = eff_sql
            if port.port_type == "INPUT" and port.name.lower() not in referenced_idents:
                unreferenced_blocked.append(eff_sql)
        else:
            port_env[port.name] = eff_infa
            if port.name in incoming_map:
                col_types[(None, raw_src.lower())] = eff_info

    local_var_infa: dict[str, str] = {}

    for port in node.ports:
        if port.port_type != "LOCAL VARIABLE":
            continue
        raw_expr = (port.expression or "NULL").strip()
        refs = _referenced_idents_lower(raw_expr) - {port.name.lower()}
        hit_blocked = next((blocked_refs[r] for r in refs if r in blocked_refs), None)
        if hit_blocked is not None:
            blocked_refs[port.name.lower()] = hit_blocked
            local_var_infa[port.name] = "NULL"
            decl_info = ValueInfo(classify_datatype(port.datatype))
            typeflow.set_port(node.instance_name, port.name, decl_info)
            col_types[(None, port.name.lower())] = decl_info
            continue
        col_types.setdefault((None, port.name.lower()), ValueInfo(classify_datatype(port.datatype)))
        subs = {**port_env, **local_var_infa}
        subs_no_self = {k: v for k, v in subs.items() if k.lower() != port.name.lower()}
        expanded = _replace_identifiers_outside_strings(raw_expr, subs_no_self)
        v_res = translate_expression(
            expanded,
            target_dialect=target_dialect,
            source_artifact=source_artifact,
            node_name=node.instance_name,
            col_types=col_types,
        )
        if "TODO(inf2dbt)" not in v_res.sql:
            v_sql, v_info = typeflow.check_port_expr(
                port,
                v_res.sql,
                col_types=col_types,
                node_name=node.instance_name,
                diagnostics=diagnostics,
            )
            typeflow.set_port(node.instance_name, port.name, v_info)
            col_types[(None, port.name.lower())] = v_info
            if "TODO(inf2dbt)" in v_sql:
                blocked_refs[port.name.lower()] = v_sql
                local_var_infa[port.name] = "NULL"
                if port.name.lower() not in referenced_idents:
                    unreferenced_blocked.append(v_sql)
                continue
        local_var_infa[port.name] = f"({expanded})"

    projections: list[str] = []
    emitted_lower: set[str] = set()
    output_col_map: dict[str, str] = {}

    for port in node.ports:
        if port.port_type in ("LOCAL VARIABLE", "INPUT"):
            continue
        raw_expr = port.expression
        if raw_expr and raw_expr.strip() != port.name:
            refs = _referenced_idents_lower(raw_expr)
            hit_blocked = next((blocked_refs[r] for r in refs if r in blocked_refs), None)
            if hit_blocked is not None:
                expr_sql = hit_blocked
                out_info = ValueInfo(classify_datatype(port.datatype))
            else:
                subs = {**port_env, **local_var_infa}
                expanded = _replace_identifiers_outside_strings(raw_expr, subs)
                res = translate_expression(
                    expanded,
                    target_dialect=target_dialect,
                    source_artifact=source_artifact,
                    node_name=node.instance_name,
                    col_types=col_types,
                )
                diagnostics.extend(res.diagnostics)
                expr_sql, out_info = typeflow.check_port_expr(
                    port,
                    res.sql,
                    col_types=col_types,
                    node_name=node.instance_name,
                    diagnostics=diagnostics,
                )
        elif port.name in input_handled:
            expr_sql = input_sql_map[port.name]
            out_info = typeflow.get_port(node.instance_name, port.name, port.datatype)
        elif port.name in port_env:
            up_info = in_types.get(port.name, ValueInfo(classify_datatype(port.datatype)))
            expr_sql, out_info = typeflow.check_port_handoff(
                port,
                up_info,
                port_env[port.name],
                node_name=node.instance_name,
                diagnostics=diagnostics,
            )
        else:
            expr_sql = "NULL"
            out_info = ValueInfo(classify_datatype(port.datatype))

        typeflow.set_port(node.instance_name, port.name, out_info)
        col_alias = _sql_ident(port.name)
        if col_alias.lower() not in emitted_lower:
            projections.append(f"{expr_sql} as {col_alias}")
            emitted_lower.add(col_alias.lower())
        output_col_map[port.name] = col_alias

    for src_col, alias in passthrough_cols:
        if alias.lower() not in emitted_lower:
            projections.append(f"{src_col} as {alias}")
            emitted_lower.add(alias.lower())

    if not projections:
        projections = ["*"]

    sql = "select\n    " + ",\n    ".join(projections) + f"\nfrom {upstream_cte}"
    comment = (
        f"Expression {node.instance_name}: {unreferenced_blocked[0]}"
        if unreferenced_blocked
        else ""
    )
    return (
        CteBlock(name=cte_name, sql=sql, comment=comment, output_cols=list(emitted_lower)),
        output_col_map,
    )


def _recorded_order_by(
    mapping: MappingIR,
    node: NodeIR,
    incoming_map: dict[str, str],
    *,
    project_config: ProjectConfig,
    diagnostics: list[ConversionDiagnostic],
) -> str | None:
    """Return the ORDER BY list a reviewer recorded for this node's input rows, if any."""
    key = row_order_key(mapping.folder_name, mapping.mapping_name, node.instance_name)
    entries = project_config.overrides.row_order.get(key)
    if entries is None:
        return None
    columns = {name.lower(): sql for name, sql in incoming_map.items()}
    terms: list[str] = []
    for order_key in parse_row_order(entries):
        column = columns.get(order_key.port.lower())
        if column is None or "TODO(inf2dbt)" in column:
            diagnostics.append(
                _blocker(
                    mapping,
                    node.instance_name,
                    f"overrides.yml row_order[{key!r}] uses port '{order_key.port}', which has "
                    "no converted input column.",
                )
            )
            return None
        terms.append(order_key.sql(column))
    diagnostics.append(
        ConversionDiagnostic.from_code(
            "INF-GEN-024",
            source_artifact=mapping.artifact_id,
            node_name=node.instance_name,
            message=(
                f"'{node.instance_name}' uses the row order recorded in overrides.yml: "
                f"{', '.join(entries)}. The result is only repeatable when these ports are "
                "unique per input row."
            ),
        )
    )
    return ", ".join(terms)


def _initial_value_sql(port: PortIR, *, target_dialect: str, compared_only: bool) -> str:
    """Return the value PowerCenter gives a variable port before the first row."""
    info = classify_datatype(port.datatype)
    if info == ValueType.NUMERIC:
        return "0"
    if is_string_port(port):
        if normalize_dialect(target_dialect) != "oracle":
            return "''"
        # Oracle has no empty string. A compared value needs one that no column holds.
        return "chr(0)" if compared_only else "null"
    if info == ValueType.TEMPORAL:
        return translate_expression(
            "TO_DATE('1753-01-01', 'YYYY-MM-DD')", target_dialect=target_dialect
        ).sql
    raise RowStateError(f"LOCAL VARIABLE '{port.name}' has type '{port.datatype}'")


def _lower_row_state(
    mapping: MappingIR,
    node: NodeIR,
    *,
    order_by: str,
    unique_cte: Callable[[str], str],
    upstream_cte: str,
    incoming_map: dict[str, str],
    in_types: dict[str, ValueInfo],
    typeflow: MappingTypeFlow,
    target_dialect: str,
    diagnostics: list[ConversionDiagnostic],
) -> tuple[list[CteBlock], NodeIR, dict[str, str], dict[str, ValueInfo]]:
    """Compute variables that keep state across rows as window-function columns.

    Returns the extra CTEs and the node with those variables turned into input ports, so the
    normal Expression lowering does the rest. A shape that cannot be rewritten adds a blocker
    and leaves the node as it is.
    """
    if not any(inst == node.instance_name for inst, _ in detect_stateful_local_variables(mapping)):
        return [], node, incoming_map, in_types
    oracle = normalize_dialect(target_dialect) == "oracle"
    ctes: list[CteBlock] = []
    in_map = dict(incoming_map)
    types = dict(in_types)
    inputs = [
        p.model_copy(update={"port_type": "INPUT", "expression": None})
        for p in node.ports
        if p.port_type in ("INPUT", "INPUT/OUTPUT")
    ]
    stored: dict[str, PortIR] = {}
    used_cols = {c.lower() for c in in_map.values()} | {_sql_ident(p.name) for p in node.ports}
    cte = upstream_cte

    def _inline_vars(only: set[str] | None) -> list[PortIR]:
        return [
            p.model_copy(update={"expression": plan.ports[p.name]})
            for p in node.ports
            if p.name in plan.ports and (only is None or p.name.lower() in only)
        ]

    try:
        plan = plan_row_state(node, oracle=oracle)
        for stage, visible in zip(plan.stages, plan.available, strict=True):
            wanted: list[tuple[str, PortIR, str]] = []
            for item in stage:
                if isinstance(item, LagItem):
                    now = item.port.name
                    if oracle and is_string_port(item.port):
                        now = f"{MARK_EMPTY}({now})"
                    wanted.append((f"{item.symbol}_now", item.port, now))
                elif isinstance(item, StartedCounterItem):
                    wanted.append((f"{item.symbol}_start", item.port, item.start))
                elif isinstance(item, CarryItem):
                    flag = item.port.model_copy(update={"datatype": "integer", "scale": 0})
                    if not item.never_set:
                        wanted.append((f"{item.symbol}_is_set", flag, item.is_set))
                    if not item.set_to_null:
                        wanted.append((f"{item.symbol}_set_to", item.port, item.set_value))
                    if item.adds:
                        wanted.append((f"{item.symbol}_added", item.port, item.added))
            cols: dict[str, str] = {}
            if wanted:
                outputs = []
                for label, like, expression in wanted:
                    cols[label] = _unique_internal_col(_sql_ident(f"inf_{label}"), used_cols)
                    outputs.append(
                        like.model_copy(
                            update={
                                "name": cols[label],
                                "port_type": "OUTPUT",
                                "expression": f"({expression})",
                            }
                        )
                    )
                parts = node.model_copy(
                    update={"ports": [*inputs, *stored.values(), *_inline_vars(visible), *outputs]}
                )
                scratch: list[ConversionDiagnostic] = []
                block, _ = _lower_expression_node(
                    parts,
                    cte_name=unique_cte(f"{node.instance_name}_state"),
                    upstream_cte=cte,
                    incoming_map=in_map,
                    in_types=types,
                    typeflow=typeflow,
                    passthrough_cols=[],
                    target_dialect=target_dialect,
                    source_artifact=mapping.artifact_id,
                    diagnostics=scratch,
                )
                problem = next((d for d in scratch if d.severity == ErrorSeverity.ERROR), None)
                if problem is not None or has_todo_marker(block.sql + block.comment):
                    raise RowStateError(
                        problem.message if problem else "an expression it reads is blocked"
                    )
                block.sql = _keep_upstream(block.sql, cte)
                ctes.append(block)
                cte = block.name

            islands: list[str] = []
            values: list[str] = []
            running = f"order by {order_by} rows unbounded preceding"
            for item in stage:
                name = item.symbol
                column = _unique_internal_col(_sql_ident(f"inf_{name}_value"), used_cols)
                if isinstance(item, CounterItem):
                    offset = item.start - item.step
                    row = f"row_number() over (order by {order_by})"
                    sql = row if item.step == 1 else f"{item.step} * {row}"
                    sql = sql if offset == 0 else f"{sql} + {offset}"
                elif isinstance(item, StartedCounterItem):
                    start = cols[f"{name}_start"]
                    seen = _unique_internal_col(_sql_ident(f"inf_{name}_seen"), used_cols)
                    islands.append(
                        f"max(case when {start} <> 0 then 1 else 0 end) over ({running}) as {seen}"
                    )
                    first = f"first_value({start}) over (partition by {seen} {running})"
                    count = f"(row_number() over (partition by {seen} order by {order_by}) - 1)"
                    steps = count if item.step == 1 else f"{item.step} * {count}"
                    # Counting up from a negative start could reach 0, where PowerCenter starts
                    # again. The cast makes the run fail instead.
                    number = "number" if oracle else "double"
                    sql = (
                        f"case when {seen} = 0 then {start} "
                        f"when {first} < 0 then cast('negative start ' || {first} as {number}) "
                        f"else {first} + {steps} end"
                    )
                elif isinstance(item, LagItem):
                    first = _initial_value_sql(
                        item.port, target_dialect=target_dialect, compared_only=True
                    )
                    sql = f"lag({cols[f'{name}_now']}, 1, {first}) over (order by {order_by})"
                else:
                    first = _initial_value_sql(
                        item.port, target_dialect=target_dialect, compared_only=False
                    )
                    if item.never_set:
                        window = f"over ({running})"
                        base = first
                    else:
                        island = _unique_internal_col(_sql_ident(f"inf_{name}_island"), used_cols)
                        islands.append(
                            f"sum({cols[f'{name}_is_set']}) over ({running}) as {island}"
                        )
                        window = f"over (partition by {island} {running})"
                        base = f"case when {island} = 0 then {first} end"
                        if not item.set_to_null:
                            set_to = f"first_value({cols[f'{name}_set_to']}) {window}"
                            base = f"case when {island} = 0 then {first} else {set_to} end"
                    sql = base
                    if item.adds:
                        added = cols[f"{name}_added"]
                        # Adding NULL gives NULL until the variable is set again.
                        sql = (
                            f"case when sum(case when {added} is null then 1 else 0 end) "
                            f"{window} = 0 then {base} + sum({added}) {window} end"
                        )
                values.append(f"{sql} as {column}")
                stored[name] = item.port.model_copy(
                    update={"name": name, "port_type": "INPUT", "expression": None}
                )
                in_map[name] = column
                types[name] = ValueInfo(classify_datatype(item.port.datatype))
                if isinstance(item, CarryItem):
                    # A string variable starts as ''.
                    types[name] = typeflow.untracked_info(item.port.datatype)
            for projections in (islands, values):
                if projections:
                    block = CteBlock(
                        name=unique_cte(f"{node.instance_name}_state"),
                        sql=(
                            f"select\n    {cte}.*,\n    "
                            + ",\n    ".join(projections)
                            + f"\nfrom {cte}"
                        ),
                        comment=(
                            f"{node.instance_name}: row order from overrides.yml row_order"
                            if projections is values
                            else ""
                        ),
                    )
                    ctes.append(block)
                    cte = block.name
    except RowStateError as exc:
        reason = (
            f"'{node.instance_name}' keeps state across rows in a shape that the recorded "
            f"row_order does not cover: {exc}."
        )
        diagnostics.append(_blocker(mapping, node.instance_name, reason))
        return [], node, incoming_map, in_types

    kept = [p for p in node.ports if p.port_type not in ("LOCAL VARIABLE",)]
    # Variables come before outputs: PowerCenter evaluates output ports last.
    ports = [*stored.values(), *_inline_vars(None), *kept]
    return ctes, node.model_copy(update={"ports": ports}), in_map, types


def _own_rows_for_lookup(
    mapping: MappingIR, lookup: NodeIR, own: OwnTable | None
) -> OwnTable | None:
    """Return the target's own rows as this Lookup may read them."""
    if own is None or own.unreadable is not None:
        return own
    attrs = merged_node_attrs(mapping, lookup)
    session = _session_connection(attrs)
    design = get_attr_ci(attrs, "Connection Information").strip()
    reason = None
    if (get_attr_ci(attrs, "Lookup caching enabled") or "YES").upper() == "NO":
        # Without a cache each call can see rows that this run has already loaded.
        reason = "the Lookup has no cache, so it also sees rows of the running load"
    else:
        used = session or design
        if used.lower() == "$target":
            # The session can point $Target at a connection other than this target's.
            value = get_attr_ci(
                mapping.session_overrides.get("__session__", {}), "$Target connection value"
            )
            used = value.rsplit(":", 1)[-1].strip() or used
        if used.lower() not in ("$target", own.connection.lower() or "$target"):
            reason = (
                f"the Lookup uses connection '{used}', which is not known to be the target's "
                f"('{own.connection or 'not set'}')"
            )
        elif used.lower() == "$target" and sum(
            n.node_type == "Target Definition" for n in mapping.nodes
        ) > 1:
            reason = "the Lookup uses connection '$Target', and the mapping has several targets"
    return own if reason is None else replace(own, unreadable=reason)


def _session_connection(attrs: Mapping[str, str]) -> str:
    return next(
        (v.strip() for k, v in attrs.items() if k.lower() == "connection:db connection"), ""
    )


def _hoist_unconnected_lookups(
    mapping: MappingIR,
    node: NodeIR,
    *,
    own: OwnTable | None,
    unique_cte: Callable[[str], str],
    upstream_cte: str,
    incoming_map: dict[str, str],
    in_types: dict[str, ValueInfo],
    typeflow: MappingTypeFlow,
    source_dialect: str,
    target_dialect: str,
    project_config: ProjectConfig,
    diagnostics: list[ConversionDiagnostic],
) -> tuple[list[CteBlock], NodeIR, dict[str, str], dict[str, ValueInfo]]:
    """Turn each ``:LKP.name(args)`` call into a join and an input port with its result.

    A call that cannot move adds a blocker and leaves the node as it is, so the expression keeps
    its TODO placeholder.
    """
    if not any(p.expression and ":lkp" in p.expression.lower() for p in node.ports):
        return [], node, incoming_map, in_types
    stateful = {
        var.lower()
        for inst, var in detect_stateful_local_variables(mapping)
        if inst == node.instance_name
    }
    ctes: list[CteBlock] = []
    found: list[ConversionDiagnostic] = []
    in_map, types = dict(incoming_map), dict(in_types)
    ports = [
        p.model_copy(update={"expression": strip_comments(p.expression)})
        if p.expression and ":lkp" in p.expression.lower()
        else p
        for p in node.ports
    ]
    results: list[PortIR] = []
    done: dict[tuple[str, tuple[str, ...]], str] = {}
    cte = upstream_cte
    try:
        for index, port in enumerate(ports):
            if port.port_type == "INPUT":
                continue
            while (call := innermost_call(ports[index].expression or "")) is not None:
                lookup = resolve_lookup(mapping.nodes, call.name)
                key = (lookup.instance_name, call.args)
                if key not in done:
                    symbol = f"inf_lkp_{len(done) + 1}"
                    if symbol in {p.name.lower() for p in ports}:
                        raise UnconnectedLookupError(f"port name {symbol} is reserved")
                    done[key] = symbol
                    current = node.model_copy(update={"ports": [*results, *ports]})
                    blocks, result = _join_unconnected_lookup(
                        mapping,
                        current,
                        lookup,
                        call.args,
                        symbol=symbol,
                        variables=argument_variables(current, call.args, stateful),
                        own=_own_rows_for_lookup(mapping, lookup, own),
                        unique_cte=unique_cte,
                        upstream_cte=cte,
                        in_map=in_map,
                        types=types,
                        typeflow=typeflow,
                        source_dialect=source_dialect,
                        target_dialect=target_dialect,
                        project_config=project_config,
                        diagnostics=found,
                    )
                    ctes += blocks
                    cte = blocks[-1].name
                    results.append(result)
                text = ports[index].expression or ""
                ports[index] = port.model_copy(
                    update={"expression": f"{text[: call.start]}{done[key]}{text[call.end :]}"}
                )
    except UnconnectedLookupError as exc:
        reason = f"unconnected Lookup call in '{node.instance_name}' is not converted: {exc}."
        diagnostics.append(_blocker(mapping, node.instance_name, reason))
        return [], node, incoming_map, in_types
    diagnostics.extend(found)
    if own is not None and any(own.cte in block.sql for block in ctes):
        own.used = True
        diagnostics.append(
            ConversionDiagnostic.from_code(
                "INF-GEN-030",
                source_artifact=mapping.artifact_id,
                node_name=node.instance_name,
                message=(
                    f"An unconnected Lookup of '{node.instance_name}' reads the rows its target "
                    "held before the run. Load the existing rows into the dbt table before the "
                    "first run; without them the Lookup finds nothing."
                ),
            )
        )
    return ctes, node.model_copy(update={"ports": [*results, *ports]}), in_map, types


def _join_unconnected_lookup(
    mapping: MappingIR,
    node: NodeIR,
    lookup: NodeIR,
    args: Sequence[str],
    *,
    symbol: str,
    variables: list[PortIR],
    own: OwnTable | None,
    unique_cte: Callable[[str], str],
    upstream_cte: str,
    in_map: dict[str, str],
    types: dict[str, ValueInfo],
    typeflow: MappingTypeFlow,
    source_dialect: str,
    target_dialect: str,
    project_config: ProjectConfig,
    diagnostics: list[ConversionDiagnostic],
) -> tuple[list[CteBlock], PortIR]:
    """Return the CTEs of one call and the input port that holds its result."""
    label = f"Lookup '{lookup.instance_name}'"
    attrs = merged_node_attrs(mapping, lookup)
    problems = unaccounted_attributes(lookup.node_type, attrs)
    if problems:
        raise UnconnectedLookupError(f"{label}: {problems[0].rstrip('.')}")
    if get_attr_ci(attrs, "Lookup policy on multiple match").lower() == "use all values":
        raise UnconnectedLookupError(f"{label} returns more than one row")
    returns = [p for p in lookup.ports if "RETURN" in (p.raw_port_type or p.port_type).upper()]
    if len(returns) != 1:
        raise UnconnectedLookupError(f"{label} has {len(returns)} return ports")
    inputs = [
        p
        for p in lookup.ports
        if "INPUT" in {t.strip() for t in (p.raw_port_type or p.port_type).upper().split("/")}
    ]
    if not args or len(inputs) != len(args):
        raise UnconnectedLookupError(
            f"{label} has {len(inputs)} input ports and the call passes {len(args)} arguments"
        )
    if any(_active_input_default(p) is not None for p in inputs):
        raise UnconnectedLookupError(f"{label} has a default value on an input port")

    outputs = [
        port.model_copy(
            update={
                "name": f"{symbol}_arg_{i}",
                "port_type": "OUTPUT",
                "raw_port_type": None,
                "expression": f"({arg})",
            }
        )
        for i, (port, arg) in enumerate(zip(inputs, args, strict=True), 1)
    ]
    reads = [
        p.model_copy(update={"port_type": "INPUT", "expression": None})
        for p in node.ports
        if p.port_type in ("INPUT", "INPUT/OUTPUT")
    ]
    scratch: list[ConversionDiagnostic] = []
    arg_block, _ = _lower_expression_node(
        node.model_copy(update={"ports": [*reads, *variables, *outputs]}),
        cte_name=unique_cte(f"{node.instance_name}_{symbol}_args"),
        upstream_cte=upstream_cte,
        incoming_map=in_map,
        in_types=types,
        typeflow=typeflow,
        passthrough_cols=[],
        target_dialect=target_dialect,
        source_artifact=mapping.artifact_id,
        diagnostics=scratch,
    )
    bad = next((d for d in scratch if d.severity == ErrorSeverity.ERROR), None)
    if bad is not None or has_todo_marker(arg_block.sql + arg_block.comment):
        raise UnconnectedLookupError(
            f"an argument is blocked: {bad.message.rstrip('.') if bad else 'see its TODO'}"
        )
    diagnostics.extend(scratch)
    arg_block.sql = _keep_upstream(arg_block.sql, upstream_cte)

    # An unconnected Lookup returns NULL when no row matches; it ignores port defaults.
    bare = [p.model_copy(update={"default_value": None}) for p in lookup.ports]
    relations = _RELATIONS.get()
    token = None
    if relations is not None and own is not None:
        token = _RELATIONS.set(replace(relations, own_rows=own))
    try:
        blocks, out_map = _lower_lookup_node(
            lookup.model_copy(update={"ports": bare}),
            cte_name=unique_cte(f"{node.instance_name}_{lookup.instance_name}"),
            upstream_cte=arg_block.name,
            incoming_map={
                p.name: _sql_ident(o.name) for p, o in zip(inputs, outputs, strict=True)
            },
            in_types={p.name: typeflow.untracked_info(p.datatype) for p in inputs},
            typeflow=typeflow,
            source_dialect=source_dialect,
            target_dialect=target_dialect,
            folder_name=mapping.folder_name,
            source_artifact=mapping.artifact_id,
            diagnostics=diagnostics,
            built_relations=project_config.built_relations,
            own_targets=set(relations.own_targets) if relations is not None else set(),
            mapping=mapping,
            own_rows=own,
            only_output=returns[0].name,
        )
    finally:
        if token is not None:
            _RELATIONS.reset(token)
    in_map[symbol] = out_map[returns[0].name]
    types[symbol] = typeflow.untracked_info(returns[0].datatype)
    result = returns[0].model_copy(
        update={
            "name": symbol,
            "port_type": "INPUT",
            "raw_port_type": None,
            "expression": None,
            "default_value": None,
        }
    )
    return [arg_block, *blocks], result


def _keep_upstream(sql: str, upstream_cte: str) -> str:
    """Add every upstream column to a lowered Expression that only computes new columns."""
    return sql.replace("select\n    ", f"select\n    {upstream_cte}.*,\n    ", 1)


def _number_rows(
    mapping: MappingIR,
    plan: SequencePlan,
    own: OwnTable,
    *,
    order_by: str,
    upstream_cte: str,
    column: str,
    cte_name: str,
    diagnostics: list[ConversionDiagnostic],
) -> CteBlock:
    """Return the upstream rows with the sequence's NEXTVAL as ``column``."""
    step = "" if plan.increment == 1 else f"{plan.increment} * "
    offset = f"{step}(row_number() over (order by {order_by}) - 1)"
    if plan.column is None:
        origin = f"every run starts at the recorded next_value {plan.next_value}"
        sql = (
            f"select\n    u.*,\n    {plan.next_value} + {offset} as {column}\n"
            f"from {upstream_cte} u"
        )
    else:
        own.used = True
        stored = _sql_ident(plan.column)
        origin = (
            f"each run continues after the highest {stored} in the target, and never below the "
            f"recorded next_value {plan.next_value}. Load the existing rows into the dbt table "
            "before the first run"
        )
        sql = (
            f"select\n    u.*,\n    inf_first.inf_first_value + {offset} as {column}\n"
            f"from {upstream_cte} u\n"
            "cross join (\n"
            f"    select coalesce(greatest(max({stored}) + {plan.increment}, {plan.next_value}), "
            f"{plan.next_value}) as inf_first_value\n"
            f"    from {own.cte}\n"
            ") inf_first"
        )
    diagnostics.append(
        ConversionDiagnostic.from_code(
            "INF-GEN-031",
            source_artifact=mapping.artifact_id,
            node_name=plan.instance,
            message=(
                f"Sequence Generator '{plan.instance}' numbers rows in the model: {origin}. "
                "PowerCenter also skips numbers, for rows it drops later and between runs, so "
                "the numbers can differ. The model does not check the sequence's End Value."
            ),
        )
    )
    return CteBlock(
        name=cte_name,
        sql=sql,
        comment=f"Sequence Generator {plan.instance}, from overrides.yml sequences",
    )


def _emit_port_projection(
    port_name: str,
    sql_expr: str,
    projections: list[str],
    emitted_lower: set[str],
    output_col_map: dict[str, str],
) -> None:
    col_alias = _sql_ident(port_name)
    if col_alias.lower() not in emitted_lower:
        projections.append(f"{sql_expr} as {col_alias}")
        emitted_lower.add(col_alias.lower())
    output_col_map[port_name] = col_alias


def _append_passthrough_projections(
    projections: list[str],
    emitted_lower: set[str],
    passthrough_cols: list[tuple[str, str]],
) -> list[str]:
    for src_col, alias in passthrough_cols:
        if alias.lower() not in emitted_lower:
            projections.append(f"{src_col} as {alias}")
            emitted_lower.add(alias.lower())
    return projections or ["*"]


def _lower_filter_node(
    node: NodeIR,
    *,
    cte_name: str,
    upstream_cte: str,
    incoming_map: dict[str, str],
    in_types: dict[str, ValueInfo],
    typeflow: MappingTypeFlow,
    passthrough_cols: list[tuple[str, str]],
    target_dialect: str,
    source_artifact: str,
    diagnostics: list[ConversionDiagnostic],
) -> tuple[CteBlock, dict[str, str]]:
    """Lower an Informatica Filter node preserving NULL-drop and input-default semantics."""
    projections: list[str] = []
    emitted_lower: set[str] = set()
    output_col_map: dict[str, str] = {}
    infa_env: dict[str, str] = dict(incoming_map)
    blocked_refs: dict[str, str] = {}
    col_types: dict[tuple[str | None, str], ValueInfo] = {
        (None, col_sql.lower()): in_types.get(pname, ValueInfo(ValueType.UNKNOWN))
        for pname, col_sql in incoming_map.items()
    }

    for port in node.ports:
        src_col = incoming_map.get(port.name, _sql_ident(port.name))
        up_info = in_types.get(port.name, ValueInfo(classify_datatype(port.datatype)))
        checked_col, eff_info = typeflow.check_port_handoff(
            port,
            up_info,
            src_col,
            node_name=node.instance_name,
            diagnostics=diagnostics,
        )
        eff_sql, eff_infa, out_info, is_blocked = _resolve_input_port_default(
            port,
            checked_sql=checked_col,
            raw_src_expr=src_col,
            eff_info=eff_info,
            typeflow=typeflow,
            target_dialect=target_dialect,
            source_artifact=source_artifact,
            node_name=node.instance_name,
            diagnostics=diagnostics,
        )
        typeflow.set_port(node.instance_name, port.name, out_info)
        if is_blocked:
            blocked_refs[port.name.lower()] = eff_sql
        else:
            infa_env[port.name] = eff_infa
            col_types[(None, src_col.lower())] = out_info
        _emit_port_projection(port.name, eff_sql, projections, emitted_lower, output_col_map)

    projections = _append_passthrough_projections(projections, emitted_lower, passthrough_cols)

    raw_cond = node.attributes.get("Filter Condition", "TRUE").strip() or "TRUE"
    cond_refs = _referenced_idents_lower(raw_cond)
    hit_blocked = next((blocked_refs[r] for r in cond_refs if r in blocked_refs), None)
    if hit_blocked is not None:
        where_cond = f"({hit_blocked})"
    else:
        expanded_cond = _replace_identifiers_outside_strings(raw_cond, infa_env)
        cond_res = translate_expression(
            expanded_cond,
            target_dialect=target_dialect,
            source_artifact=source_artifact,
            node_name=node.instance_name,
            col_types=col_types,
            is_condition=True,
        )
        diagnostics.extend(cond_res.diagnostics)
        where_cond = typeflow.check_condition(
            cond_res.sql,
            raw_cond,
            where=f"Filter {node.instance_name}",
            col_types=col_types,
            node_name=node.instance_name,
            diagnostics=diagnostics,
        )

    sql = (
        "select\n    "
        + ",\n    ".join(projections)
        + f"\nfrom {upstream_cte}\nwhere {where_cond}"
    )
    return CteBlock(name=cte_name, sql=sql, output_cols=list(emitted_lower)), output_col_map


def _lower_router_node(
    node: NodeIR,
    *,
    cte_prefix: str,
    upstream_cte: str,
    incoming_map: dict[str, str],
    in_types: dict[str, ValueInfo],
    typeflow: MappingTypeFlow,
    passthrough_cols: list[tuple[str, str]],
    active_groups: set[str],
    target_dialect: str,
    source_artifact: str,
    diagnostics: list[ConversionDiagnostic],
) -> tuple[list[CteBlock], dict[str, tuple[str, str]]]:
    """Lower an Informatica Router into per-group CTEs including synthesized DEFAULT1."""
    group_exprs: dict[str, str] = {}
    for k, v in node.attributes.items():
        if k.startswith("group_expression:"):
            grp = k.split(":", 1)[1]
            group_exprs[grp] = v

    infa_env: dict[str, str] = dict(incoming_map)
    input_sql_map: dict[str, str] = dict(incoming_map)
    input_eff_types: dict[str, ValueInfo] = dict(in_types)
    blocked_refs: dict[str, str] = {}
    col_types: dict[tuple[str | None, str], ValueInfo] = {
        (None, col_sql.lower()): in_types.get(pname, ValueInfo(ValueType.UNKNOWN))
        for pname, col_sql in incoming_map.items()
    }
    for port in node.ports:
        if port.port_type == "INPUT":
            raw_src = incoming_map.get(port.name, _sql_ident(port.name))
            up_info = in_types.get(port.name, ValueInfo(classify_datatype(port.datatype)))
            if _active_input_default(port) is not None:
                checked_sql, eff_info = typeflow.check_port_handoff(
                    port,
                    up_info,
                    raw_src,
                    node_name=node.instance_name,
                    diagnostics=diagnostics,
                )
                eff_sql, eff_infa, eff_info, is_blocked = _resolve_input_port_default(
                    port,
                    checked_sql=checked_sql,
                    raw_src_expr=raw_src,
                    eff_info=eff_info,
                    typeflow=typeflow,
                    target_dialect=target_dialect,
                    source_artifact=source_artifact,
                    node_name=node.instance_name,
                    diagnostics=diagnostics,
                )
                input_sql_map[port.name] = eff_sql
                input_eff_types[port.name] = eff_info
                if is_blocked:
                    blocked_refs[port.name.lower()] = eff_sql
                else:
                    infa_env[port.name] = eff_infa
                    col_types[(None, raw_src.lower())] = eff_info
            else:
                col_types.setdefault((None, raw_src.lower()), up_info)

    translated_groups: dict[str, str] = {}
    for grp, raw_cond in group_exprs.items():
        cond_refs = _referenced_idents_lower(raw_cond)
        hit_blocked = next((blocked_refs[r] for r in cond_refs if r in blocked_refs), None)
        if hit_blocked is not None:
            translated_groups[grp] = f"({hit_blocked})"
            continue
        expanded = _replace_identifiers_outside_strings(raw_cond, infa_env)
        res = translate_expression(
            expanded,
            target_dialect=target_dialect,
            source_artifact=source_artifact,
            node_name=node.instance_name,
            col_types=col_types,
            is_condition=True,
        )
        diagnostics.extend(res.diagnostics)
        translated_groups[grp] = typeflow.check_condition(
            res.sql,
            raw_cond,
            where=f"Router {node.instance_name} group {grp}",
            col_types=col_types,
            node_name=node.instance_name,
            diagnostics=diagnostics,
        )

    ports_by_group: dict[str, list[PortIR]] = {}
    for port in node.ports:
        if port.group_name and port.group_name.upper() != "INPUT":
            ports_by_group.setdefault(port.group_name, []).append(port)

    groups_to_emit = sorted(active_groups or set(ports_by_group.keys()) or {"DEFAULT1"})
    ctes: list[CteBlock] = []
    port_cte_map: dict[str, tuple[str, str]] = {}

    is_oracle = normalize_dialect(target_dialect) == "oracle"
    for grp in groups_to_emit:
        grp_cte = _sql_ident(f"{cte_prefix}__{grp}")
        if grp.upper().startswith("DEFAULT"):
            if translated_groups:
                if is_oracle:
                    whens = " ".join(
                        f"when ({cond}) then 1" for cond in translated_groups.values()
                    )
                    where_sql = f"case {whens} else 0 end = 0"
                else:
                    clauses = " or ".join(
                        f"coalesce({cond}, false)" for cond in translated_groups.values()
                    )
                    where_sql = f"not ({clauses})"
            else:
                where_sql = "1 = 1" if is_oracle else "true"
        else:
            where_sql = translated_groups.get(grp, "1 = 1" if is_oracle else "true")

        grp_ports = ports_by_group.get(grp, [])
        projections: list[str] = []
        emitted_lower: set[str] = set()
        input_ports = {p.name.lower(): p.name for p in node.ports if p.port_type == "INPUT"}

        for port in grp_ports:
            src_col = input_sql_map.get(port.name)
            matched_in: str | None = port.name if src_col is not None else None
            if src_col is None:
                matched_in = input_ports.get((port.ref_field or "").lower())
                if matched_in is None and not port.ref_field:
                    # Older exports without REF_FIELD: Informatica suffixes output ports with
                    # the group number (COL1 for input COL). Accept only an exact match.
                    matched_in = input_ports.get(port.name.rstrip("0123456789").lower())
                if matched_in is None:
                    diagnostics.append(
                        ConversionDiagnostic.from_code(
                            "INF-GEN-006",
                            source_artifact=source_artifact,
                            node_name=node.instance_name,
                            message=(
                                f"Blocked for review: Router output port '{port.name}' "
                                f"(REF_FIELD={port.ref_field!r}) has no matching input port."
                            ),
                        )
                    )
                    src_col = (
                        "null /* TODO(inf2dbt): INF-GEN-006 router port "
                        f"{escaping.sql_comment(port.name)} */"
                    )
                else:
                    src_col = input_sql_map.get(matched_in, _sql_ident(matched_in))
            if matched_in is not None:
                if "TODO(inf2dbt)" in src_col:
                    out_info = ValueInfo(classify_datatype(port.datatype))
                else:
                    up_info = input_eff_types.get(
                        matched_in, ValueInfo(classify_datatype(port.datatype))
                    )
                    src_col, out_info = typeflow.check_port_handoff(
                        port,
                        up_info,
                        src_col,
                        node_name=node.instance_name,
                        diagnostics=diagnostics,
                    )
            else:
                out_info = ValueInfo(classify_datatype(port.datatype))
            typeflow.set_port(node.instance_name, port.name, out_info)
            col_alias = _sql_ident(port.name)
            if col_alias.lower() not in emitted_lower:
                projections.append(f"{src_col} as {col_alias}")
                emitted_lower.add(col_alias.lower())
            port_cte_map[port.name] = (grp_cte, col_alias)

        for src_col, alias in passthrough_cols:
            if alias.lower() not in emitted_lower:
                projections.append(f"{src_col} as {alias}")
                emitted_lower.add(alias.lower())

        if not projections:
            projections = ["*"]

        sql = (
            "select\n    "
            + ",\n    ".join(projections)
            + f"\nfrom {upstream_cte}\nwhere {where_sql}"
        )
        ctes.append(
            CteBlock(
                name=grp_cte,
                sql=sql,
                comment=f"Router {node.instance_name} group {grp}",
                output_cols=list(emitted_lower),
            )
        )

    return ctes, port_cte_map


def _resolve_joiner_side(
    inst_name: str,
    side_label: str,
    side_ctes: list[str],
    side_pairs: list[tuple[str, tuple[str, str]]],
    side_map: dict[str, str],
    cte_order: Mapping[str, int],
    cte_available: Mapping[str, Mapping[tuple[str, str], str]],
) -> tuple[str | None, str | None]:
    """Resolve one Joiner input side (Master or Detail) to a single upstream CTE or fail closed."""
    if not side_ctes:
        return (
            None,
            f"Joiner '{inst_name}' has no connected {side_label} stream "
            "(cannot distinguish Master from Detail; refusing to emit a self-join).",
        )
    if len(side_ctes) == 1:
        return side_ctes[0], None
    ordered = sorted(side_ctes, key=lambda c: cte_order.get(c, -1), reverse=True)
    covering = next(
        (
            c
            for c in ordered
            if all(sp in cte_available.get(c, {}) for _, sp in side_pairs)
        ),
        None,
    )
    if covering is not None:
        avail_c = cte_available[covering]
        for pname, sp in side_pairs:
            side_map[pname] = avail_c[sp]
        return covering, None
    ctes_desc = ", ".join(sorted(side_ctes))
    return (
        None,
        f"Joiner '{inst_name}' {side_label} side combines multiple upstream streams "
        f"({ctes_desc}); cannot distinguish Master from Detail safely.",
    )


def _lower_joiner_node(
    node: NodeIR,
    *,
    cte_name: str,
    master_cte: str,
    detail_cte: str,
    master_ports: dict[str, str],
    detail_ports: dict[str, str],
    master_types: dict[str, ValueInfo],
    detail_types: dict[str, ValueInfo],
    typeflow: MappingTypeFlow,
    target_dialect: str,
    source_artifact: str,
    diagnostics: list[ConversionDiagnostic],
) -> tuple[CteBlock, dict[str, str]]:
    """Lower Joiner honoring Master Outer (keeps Detail) vs Detail Outer (keeps Master)."""
    join_type_raw = node.attributes.get("Join Type", "Normal Join").strip().lower()
    if "master outer" in join_type_raw:
        # Master Outer keeps all Detail rows: Detail LEFT JOIN Master
        left_cte, left_alias, left_map, left_types = (
            detail_cte, "d", detail_ports, detail_types
        )
        right_cte, right_alias, right_map, right_types = (
            master_cte, "m", master_ports, master_types
        )
        join_kw = "left join"
        left_outer_nullable, right_outer_nullable = False, True
    elif "detail outer" in join_type_raw:
        # Detail Outer keeps all Master rows: Master LEFT JOIN Detail
        left_cte, left_alias, left_map, left_types = (
            master_cte, "m", master_ports, master_types
        )
        right_cte, right_alias, right_map, right_types = (
            detail_cte, "d", detail_ports, detail_types
        )
        join_kw = "left join"
        left_outer_nullable, right_outer_nullable = False, True
    elif "full outer" in join_type_raw:
        left_cte, left_alias, left_map, left_types = (
            master_cte, "m", master_ports, master_types
        )
        right_cte, right_alias, right_map, right_types = (
            detail_cte, "d", detail_ports, detail_types
        )
        join_kw = "full outer join"
        left_outer_nullable, right_outer_nullable = True, True
    else:
        left_cte, left_alias, left_map, left_types = (
            detail_cte, "d", detail_ports, detail_types
        )
        right_cte, right_alias, right_map, right_types = (
            master_cte, "m", master_ports, master_types
        )
        join_kw = "inner join"
        left_outer_nullable, right_outer_nullable = False, False

    ports_by_name = {p.name: p for p in node.ports}

    def _prepare_side(
        side_cte: str,
        side_alias: str,
        side_map: dict[str, str],
        side_types: dict[str, ValueInfo],
        outer_nullable: bool,
    ) -> tuple[str, dict[str, str], dict[str, str], dict[str, ValueInfo], dict[str, str]]:
        """Apply input-port defaults on one Joiner side; wrap outer-nullable sides pre-join."""
        infa_side: dict[str, str] = {}
        sql_side: dict[str, str] = {}
        eff_side_types: dict[str, ValueInfo] = {}
        side_blocked: dict[str, str] = {}
        pre_projs: list[str] = []
        seen_cols: set[str] = set()
        needs_subquery = False

        for pname, col in side_map.items():
            port = ports_by_name.get(pname)
            up_info = side_types.get(
                pname, ValueInfo(classify_datatype(port.datatype if port else None))
            )
            if port is not None and _active_input_default(port) is not None:
                checked_col, eff_info = typeflow.check_port_handoff(
                    port,
                    up_info,
                    col if outer_nullable else f"{side_alias}.{col}",
                    node_name=node.instance_name,
                    diagnostics=diagnostics,
                )
                eff_sql, eff_infa, eff_info, is_blocked = _resolve_input_port_default(
                    port,
                    checked_sql=checked_col,
                    raw_src_expr=f"{side_alias}.{col}",
                    eff_info=eff_info,
                    typeflow=typeflow,
                    target_dialect=target_dialect,
                    source_artifact=source_artifact,
                    node_name=node.instance_name,
                    diagnostics=diagnostics,
                )
                eff_side_types[pname] = eff_info
                if is_blocked:
                    side_blocked[pname.lower()] = eff_sql
                    sql_side[pname] = eff_sql
                    infa_side[pname] = f"{side_alias}.{col}"
                elif outer_nullable:
                    needs_subquery = True
                    sql_side[pname] = f"{side_alias}.{col}"
                    infa_side[pname] = f"{side_alias}.{col}"
                    if col.lower() not in seen_cols:
                        pre_projs.append(f"{eff_sql} as {col}")
                        seen_cols.add(col.lower())
                else:
                    sql_side[pname] = eff_sql
                    infa_side[pname] = eff_infa
            else:
                eff_side_types[pname] = up_info
                sql_side[pname] = f"{side_alias}.{col}"
                infa_side[pname] = f"{side_alias}.{col}"
                if col.lower() not in seen_cols:
                    pre_projs.append(col)
                    seen_cols.add(col.lower())

        if needs_subquery:
            side_from = (
                "(\n    select\n        "
                + ",\n        ".join(pre_projs)
                + f"\n    from {side_cte}\n)"
            )
        else:
            side_from = side_cte
        return side_from, infa_side, sql_side, eff_side_types, side_blocked

    left_from, left_infa, left_sql, left_eff_types, left_blocked = _prepare_side(
        left_cte, left_alias, left_map, left_types, left_outer_nullable
    )
    right_from, right_infa, right_sql, right_eff_types, right_blocked = _prepare_side(
        right_cte, right_alias, right_map, right_types, right_outer_nullable
    )

    qual_infa_map: dict[str, str] = {**left_infa, **right_infa}
    qual_sql_map: dict[str, str] = {**left_sql, **right_sql}
    blocked_refs: dict[str, str] = {**left_blocked, **right_blocked}
    col_types: dict[tuple[str | None, str], ValueInfo] = {}
    port_in_types: dict[str, ValueInfo] = {}
    for pname, col in left_map.items():
        info = left_eff_types.get(pname, ValueInfo(ValueType.UNKNOWN))
        col_types[(left_alias, col.lower())] = info
        port_in_types[pname] = info
    for pname, col in right_map.items():
        info = right_eff_types.get(pname, ValueInfo(ValueType.UNKNOWN))
        col_types[(right_alias, col.lower())] = info
        port_in_types[pname] = info

    raw_cond = node.attributes.get("Join Condition", "1 = 1").strip() or "1 = 1"
    cond_refs = _referenced_idents_lower(raw_cond)
    hit_blocked = next((blocked_refs[r] for r in cond_refs if r in blocked_refs), None)
    if hit_blocked is not None:
        checked_cond = f"({hit_blocked})"
    else:
        expanded = _replace_identifiers_outside_strings(raw_cond, qual_infa_map)
        cond_res = translate_expression(
            expanded,
            target_dialect=target_dialect,
            source_artifact=source_artifact,
            node_name=node.instance_name,
            col_types=col_types,
            is_condition=True,
        )
        diagnostics.extend(cond_res.diagnostics)
        checked_cond = typeflow.check_condition(
            cond_res.sql,
            raw_cond,
            where=f"Joiner {node.instance_name}",
            col_types=col_types,
            node_name=node.instance_name,
            diagnostics=diagnostics,
        )

    projections: list[str] = []
    emitted_lower: set[str] = set()
    output_col_map: dict[str, str] = {}
    for port in node.ports:
        col_alias = _sql_ident(port.name)
        src_expr = qual_sql_map.get(port.name, f"{left_alias}.{col_alias}")
        up_info = port_in_types.get(port.name, ValueInfo(classify_datatype(port.datatype)))
        if _active_input_default(port) is not None and port.name in qual_sql_map:
            checked_expr, out_info = src_expr, up_info
        else:
            checked_expr, out_info = typeflow.check_port_handoff(
                port,
                up_info,
                src_expr,
                node_name=node.instance_name,
                diagnostics=diagnostics,
            )
        typeflow.set_port(node.instance_name, port.name, out_info)
        if col_alias.lower() not in emitted_lower:
            projections.append(f"{checked_expr} as {col_alias}")
            emitted_lower.add(col_alias.lower())
        output_col_map[port.name] = col_alias

    if not projections:
        projections = [f"{left_alias}.*"]

    sql = (
        "select\n    "
        + ",\n    ".join(projections)
        + f"\nfrom {left_from} {left_alias}\n{join_kw} {right_from} {right_alias}"
        + f"\n    on {checked_cond}"
    )
    return (
        CteBlock(
            name=cte_name,
            sql=sql,
            comment=f"Joiner {node.instance_name} ({node.attributes.get('Join Type', 'Normal')})",
            output_cols=list(emitted_lower),
        ),
        output_col_map,
    )


_ROW_ID_SQL = {
    "postgres": "row_number() over ()",
    "duckdb": "row_number() over ()",
    "trino": "row_number() over ()",
    "spark": "row_number() over ()",
    "databricks": "row_number() over ()",
    "snowflake": "row_number() over (order by null)",
    "redshift": "row_number() over (order by null)",
    "oracle": "rownum",
    "tsql": "row_number() over (order by (select null))",
}
_LKP_CMP_TERM_RE = re.compile(
    r"^\s*([A-Za-z_][A-Za-z0-9_]*)\s*(=|!=|<>|<=|>=|<|>)\s*([A-Za-z_][A-Za-z0-9_]*)\s*$"
)
_TOP_LEVEL_BOOL_KW_RE = re.compile(r"\b(?:AND|OR)\b", re.I)


def _strip_outer_parens(text: str) -> str:
    """Strip balanced outer parentheses wrapping the entire expression."""
    s = text.strip()
    while len(s) >= 2 and s[0] == "(" and s[-1] == ")":
        depth = 0
        in_str = False
        wraps_all = True
        i = 0
        while i < len(s):
            ch = s[i]
            if in_str:
                if ch == "'":
                    if i + 1 < len(s) and s[i + 1] == "'":
                        i += 2
                        continue
                    in_str = False
            else:
                if ch == "'":
                    in_str = True
                elif ch == "(":
                    depth += 1
                elif ch == ")":
                    depth -= 1
                    if depth == 0 and i < len(s) - 1:
                        wraps_all = False
                        break
            i += 1
        if not wraps_all or depth != 0:
            break
        s = s[1:-1].strip()
    return s


def _split_top_level_cmp(term: str) -> tuple[str, str, str] | None:
    """Split a single top-level `<lhs> <op> <rhs>` comparison outside quotes and parens."""
    depth = 0
    in_str = False
    hit: tuple[int, int, str] | None = None
    top_chunks: list[str] = []
    chunk_start = 0
    i = 0
    n = len(term)
    while i < n:
        ch = term[i]
        if in_str:
            if ch == "'":
                if i + 1 < n and term[i + 1] == "'":
                    i += 2
                    continue
                in_str = False
                chunk_start = i + 1
            i += 1
            continue
        if ch == "'":
            if depth == 0:
                top_chunks.append(term[chunk_start:i])
            in_str = True
            i += 1
            continue
        if ch == "(":
            if depth == 0:
                top_chunks.append(term[chunk_start:i])
            depth += 1
            i += 1
            continue
        if ch == ")":
            depth = max(0, depth - 1)
            if depth == 0:
                chunk_start = i + 1
            i += 1
            continue
        if depth == 0:
            two = term[i : i + 2]
            if two in ("!=", "<>", "<=", ">="):
                if hit is not None:
                    return None
                top_chunks.append(term[chunk_start:i])
                hit = (i, i + 2, two)
                chunk_start = i + 2
                i += 2
                continue
            if ch in ("=", "<", ">"):
                if hit is not None:
                    return None
                top_chunks.append(term[chunk_start:i])
                hit = (i, i + 1, ch)
                chunk_start = i + 1
                i += 1
                continue
        i += 1
    if in_str or depth != 0 or hit is None:
        return None
    top_chunks.append(term[chunk_start:])
    if any(_TOP_LEVEL_BOOL_KW_RE.search(chunk) for chunk in top_chunks):
        return None
    start, end, op = hit
    lhs = term[:start].strip()
    rhs = term[end:].strip()
    if not lhs or not rhs:
        return None
    return lhs, op, rhs


def _null_safe_eq(left: str, right: str, dialect: str) -> str:
    """Equality that is true for NULL = NULL, in the target dialect."""
    if dialect in ("postgres", "duckdb", "trino", "snowflake", "redshift", "tsql"):
        return f"{left} is not distinct from {right}"
    if dialect in ("spark", "databricks"):
        return f"{left} <=> {right}"
    return f"({left} = {right} or ({left} is null and {right} is null))"


def _lookup_condition_terms(raw_cond: str) -> list[str]:
    return [
        t.strip() for t in re.split(r"(?<=\s)AND(?=\s)", raw_cond.strip(), flags=re.I) if t.strip()
    ]


def _select_output_columns(sql: str, dialect: str) -> set[str] | None:
    """Return lowercased output column names of a SELECT query, or None if unknown/SELECT *."""
    import sqlglot
    from sqlglot import exp
    from sqlglot.errors import ParseError, TokenError

    try:
        tree = sqlglot.parse_one(sql, read=normalize_dialect(dialect))
    except (ParseError, TokenError, ValueError):
        return None
    if isinstance(tree, exp.Subquery):
        tree = tree.this
    if isinstance(tree, exp.Union):
        tree = tree.left
    if not isinstance(tree, exp.Select):
        return None
    cols: set[str] = set()
    for proj in tree.expressions:
        if isinstance(proj, exp.Star) or (isinstance(proj, exp.Column) and proj.is_star):
            return None
        alias = proj.alias_or_name
        if alias:
            cols.add(_sql_ident(alias))
    return cols or None


def _unique_internal_col(base: str, used: set[str]) -> str:
    """Return an Oracle 19c-safe internal column identifier not colliding with `used`."""
    cand = base
    idx = 1
    while cand.lower() in used:
        cand = f"{base}{idx}"
        idx += 1
    used.add(cand.lower())
    return cand


_STRING_LITERAL_RE = re.compile(r"'(?:[^']|'')*'")


def _lookup_source_filter_where(
    node: NodeIR,
    lkp_filter: str,
    *,
    has_sql_override: bool,
    is_raw_source: bool = True,
    qualifiers: set[str],
    lkp_ports: list[PortIR],
    typeflow: MappingTypeFlow,
    source_dialect: str,
    target_dialect: str,
    diagnostics: list[ConversionDiagnostic],
    block: Callable[[str], None],
) -> str:
    """Return the WHERE clause for a Lookup Source Filter, or block and return a TODO.

    PowerCenter appends the filter (native SQL of the lookup database) to the WHERE clause of
    the lookup query, so the lookup can only match rows that pass it.
    """
    shown = sanitize_sql_comment(lkp_filter, limit=160)
    todo = "where 1 = 0 /* TODO(inf2dbt): INF-GEN-006 lookup source filter */"
    if has_sql_override:
        block(
            f"sets both a Lookup Sql Override and a Lookup Source Filter ('{shown}'); confirm "
            "how the filter combines with the override and fold it into the override."
        )
        return todo
    if "?" in _STRING_LITERAL_RE.sub("''", lkp_filter):
        block(
            f"has a Lookup Source Filter ('{shown}') that references input ports (?port?); "
            "a per-row filter on the lookup source is not lowered."
        )
        return todo
    col_types: dict[tuple[str | None, str], ValueInfo] = {}
    col_renames: dict[tuple[str | None, str], str] = {}
    for p in lkp_ports:
        p_info = ValueInfo(classify_datatype(p.datatype))
        col_types[(None, _sql_ident(p.name).lower())] = p_info
        col_types.setdefault((None, p.name.lower()), p_info)
        if not is_raw_source and _needs_physical_quoting(p.name):
            col_renames[(None, p.name.lower())] = _sql_ident(p.name)
    cond_sql, problem = _native_sql_condition(
        lkp_filter,
        source_dialect=source_dialect,
        target_dialect=target_dialect,
        strip_qualifiers={q for q in qualifiers if q},
        col_types=col_types,
        col_renames=col_renames or None,
    )
    if cond_sql is None:
        block(
            f"has a Lookup Source Filter ('{shown}') that "
            f"{problem or 'cannot be transpiled as native SQL'}."
        )
        return todo
    checked = typeflow.check_condition(
        cond_sql,
        lkp_filter,
        where=f"Lookup {node.instance_name} source filter",
        col_types=col_types,
        node_name=node.instance_name,
        diagnostics=diagnostics,
    )
    return f"where {checked}"


def _lower_lookup_node(
    node: NodeIR,
    *,
    cte_name: str,
    upstream_cte: str,
    incoming_map: dict[str, str],
    in_types: dict[str, ValueInfo],
    typeflow: MappingTypeFlow,
    source_dialect: str,
    target_dialect: str,
    folder_name: str,
    source_artifact: str,
    diagnostics: list[ConversionDiagnostic],
    built_relations: dict[str, str] | None = None,
    own_targets: set[str] | None = None,
    mapping: MappingIR | None = None,
    own_rows: OwnTable | None = None,
    only_output: str | None = None,
) -> tuple[list[CteBlock], dict[str, str]]:
    """Lower a connected, cached or uncached Lookup with PowerCenter match semantics.

    - Use All Values (active lookup): returns every matching lookup row per input row via
      LEFT JOIN, keeping unmatched input rows with default values (or NULL).
    - Single-match policies (Use First/Last/Any Value): exactly one lookup row per input
      row; Use First/Last pick by the lookup's default cache order (all lookup ports, in
      port order); Use Any Value picks the first in that order deterministically.
    - Cached lookups match NULL to NULL on equality conditions; uncached ones (a SQL query)
      do not.
    - No match returns each output port's default value (NULL when it has none).
    - A lookup on a table that dbt builds uses ref(); a lookup on the mapping's own target
      (a self or dynamic lookup) is blocked.
    - Emits Oracle 19c-safe unquoted identifiers (no leading underscores) and qualified
      `alias.*` projections.
    """
    lkp_src_cte = _sql_ident(f"{cte_name}__src")
    attrs = merged_node_attrs(mapping, node) if mapping is not None else dict(node.attributes)
    ff_lkp = assess_flatfile_lookup(mapping, node, folder_name=folder_name)
    lkp_res = (
        resolve_lookup_override(mapping, node)
        if mapping is not None and not ff_lkp.is_flat_file
        else None
    )
    lkp_table = (
        ff_lkp.source_filename or node.transformation_name
        if ff_lkp.is_flat_file
        else (
            lkp_res.effective_table
            if lkp_res is not None
            else (get_attr_ci(attrs, "Lookup table name") or node.transformation_name)
        )
    )
    lkp_schema = lkp_res.effective_schema if lkp_res is not None else None
    lkp_override = get_attr_ci(attrs, "Lookup Sql Override")
    lkp_filter = get_attr_ci(attrs, "Lookup Source Filter")
    match_policy = get_attr_ci(attrs, "Lookup policy on multiple match") or "Use Any Value"
    reads_nothing = bool(node.attributes.get(EMPTY_LOOKUP_ATTR))
    if reads_nothing:
        # A lookup on an SCD Type 2 target: the snapshot compares with the stored versions.
        lkp_override = lkp_filter = ""
        match_policy = "Use Any Value"
    policy_lower = match_policy.lower()
    cached = (get_attr_ci(attrs, "Lookup caching enabled") or "YES").upper() != "NO"
    dynamic = (get_attr_ci(attrs, "Dynamic Lookup Cache") or "NO").upper() == "YES"
    dialect = normalize_dialect(target_dialect)

    blocked: list[str] = []
    seed_blocked: list[str] = []

    def _block(reason: str) -> None:
        blocked.append(reason)
        diagnostics.append(
            ConversionDiagnostic.from_code(
                "INF-GEN-006",
                source_artifact=source_artifact,
                node_name=node.instance_name,
                message=f"Blocked for review: Lookup '{node.instance_name}' {reason}",
            )
        )

    if ff_lkp.is_flat_file and not ff_lkp.eligible_for_seed:
        for ff_reason in ff_lkp.block_reasons:
            seed_blocked.append(ff_reason)
            diagnostics.append(
                ConversionDiagnostic.from_code(
                    "INF-SED-002",
                    source_artifact=source_artifact,
                    node_name=node.instance_name,
                    message=f"Blocked for review: Lookup '{node.instance_name}': {ff_reason}.",
                )
            )

    if lkp_res is not None and lkp_res.blockers:
        for _, lkp_reason in lkp_res.blockers:
            _block(lkp_reason)

    lkp_ports = [p for p in node.ports if _is_lookup_table_port(p)]
    lkp_cols = [p.name for p in lkp_ports]
    in_port_objs = [
        p
        for p in node.ports
        if not _is_lookup_table_port(p)
        or "INPUT" in {tok.strip().upper() for tok in (p.raw_port_type or "").split("/")}
    ]
    in_ports = {p.name for p in in_port_objs}
    passthrough_io_ports = [
        p
        for p in node.ports
        if not _is_lookup_table_port(p) and p.port_type == "INPUT/OUTPUT"
    ]
    table_key = lkp_table.split(".")[-1].strip().lower()

    if dynamic:
        _block("uses a dynamic cache, which inserts and updates rows while it reads.")
    if policy_lower == "report error":
        _block("uses 'Report Error' on multiple matches; add a unique test on the lookup key "
               "and confirm the duplicate handling.")
    elif policy_lower not in (
        "use any value",
        "use first value",
        "use last value",
        "use all values",
    ):
        _block(f"uses unrecognized multiple-match policy {match_policy!r}.")
    if (
        not ff_lkp.is_flat_file
        and not lkp_override
        and not reads_nothing
        and table_key in (own_targets or set())
        and not (own_rows is not None and own_rows.reads(table_key, lkp_schema))
    ):
        why = "."
        if own_rows is not None and own_rows.unreadable is not None:
            why = f"; its earlier rows cannot be read: {own_rows.unreadable}."
        _block(f"reads '{lkp_table}', which this mapping also loads (self lookup){why}")

    ctes: list[CteBlock] = []
    override_cols: set[str] | None = None
    used_lkp_cols: set[str] = {_sql_ident(c).lower() for c in lkp_cols}
    is_raw_lkp_source = True
    if ff_lkp.is_flat_file:
        hit_col = _unique_internal_col("lkp_hit__", used_lkp_cols)
        if ff_lkp.eligible_for_seed and ff_lkp.seed_name is not None:
            assert ff_lkp.seed_rel_path is not None
            relation = ref_jinja(ff_lkp.seed_name)
            is_raw_lkp_source = False
            diagnostics.append(
                ConversionDiagnostic.from_code(
                    "INF-SED-001",
                    source_artifact=source_artifact,
                    node_name=node.instance_name,
                    target_path=ff_lkp.seed_rel_path,
                    message=(
                        f"Connected delimited flat-file Lookup '{node.instance_name}' "
                        f"({ff_lkp.source_filename}) scaffolded as dbt seed "
                        f"'{ff_lkp.seed_rel_path.as_posix()}'; populate CSV rows before "
                        "running dbt seed."
                    ),
                )
            )
        else:
            relation = source_jinja(slugify(folder_name), slugify(lkp_table))
        if lkp_cols:
            if is_raw_lkp_source:
                select_list = ", ".join(
                    _source_col_projection(c, target_dialect) for c in lkp_cols
                )
            else:
                select_list = ", ".join(_sql_ident(c) for c in lkp_cols)
            lkp_base_sql = f"select {select_list}, 1 as {hit_col}\nfrom {relation}"
        else:
            lkp_base_sql = f"select lkp_src.*, 1 as {hit_col}\nfrom {relation} lkp_src"
    elif lkp_override:
        if policy_lower in ("use first value", "use last value") and re.search(
            r"\border\s+by\b", lkp_override, re.I
        ):
            _block("has a SQL override with its own ORDER BY that decides first/last values.")
        ov_res = transpile_sql_override(
            lkp_override,
            source_dialect=source_dialect,
            target_dialect=target_dialect,
            source_artifact=source_artifact,
            node_name=node.instance_name,
        )
        diagnostics.extend(ov_res.diagnostics)
        override_cols = _select_output_columns(lkp_override, source_dialect)
        if override_cols:
            used_lkp_cols |= {c.lower() for c in override_cols}
        hit_col = _unique_internal_col("lkp_hit__", used_lkp_cols)
        lkp_base_sql = f"select lkp_ov.*, 1 as {hit_col}\nfrom (\n{ov_res.sql}\n) lkp_ov"
    elif reads_nothing:
        hit_col = _unique_internal_col("lkp_hit__", used_lkp_cols)
        null_cols = [
            f"cast(null as {sql_type}) as {_sql_ident(p.name)}"
            if (sql_type := _contract_type(p, dialect, {}))
            else f"null as {_sql_ident(p.name)}"
            for p in lkp_ports
        ]
        from_dual = "\nfrom dual" if dialect == "oracle" else ""
        lkp_base_sql = (
            f"select {', '.join([*null_cols, f'1 as {hit_col}'])}{from_dual}\nwhere 1 = 0"
        )
    else:
        hit_col = _unique_internal_col("lkp_hit__", used_lkp_cols)
        built_model = (built_relations or {}).get(table_key)
        ctx_rel = _RELATIONS.get()
        known_src = ctx_rel.sources.get(table_key) if ctx_rel is not None else None
        if own_rows is not None and own_rows.reads(table_key, lkp_schema):
            relation = own_rows.cte
            own_rows.used = True
            is_raw_lkp_source = False
        elif lkp_schema:
            relation = source_jinja(slugify(lkp_schema), slugify(lkp_table))
        elif built_model:
            relation = ref_jinja(built_model)
            is_raw_lkp_source = False
        elif known_src is not None:
            relation = source_jinja(known_src[0], slugify(known_src[1]))
        else:
            relation = source_jinja(slugify(folder_name), slugify(lkp_table))
        if lkp_cols:
            if is_raw_lkp_source:
                select_list = ", ".join(
                    _source_col_projection(c, target_dialect) for c in lkp_cols
                )
            else:
                select_list = ", ".join(_sql_ident(c) for c in lkp_cols)
            lkp_base_sql = f"select {select_list}, 1 as {hit_col}\nfrom {relation}"
        else:
            lkp_base_sql = f"select lkp_src.*, 1 as {hit_col}\nfrom {relation} lkp_src"
    if lkp_filter:
        lkp_base_sql += "\n" + _lookup_source_filter_where(
            node,
            lkp_filter,
            has_sql_override=bool(lkp_override),
            is_raw_source=is_raw_lkp_source,
            qualifiers={lkp_table, table_key, node.transformation_name, node.instance_name},
            lkp_ports=lkp_ports,
            typeflow=typeflow,
            source_dialect=source_dialect,
            target_dialect=target_dialect,
            diagnostics=diagnostics,
            block=_block,
        )
    ctes.append(CteBlock(name=lkp_src_cte, sql=lkp_base_sql))

    in_qual_map: dict[str, str] = {}
    lkp_qual_map: dict[str, str] = {}
    col_types: dict[tuple[str | None, str], ValueInfo] = {}
    in_ports_by_name = {p.name: p for p in in_port_objs}
    incoming_lower = {k.lower(): v for k, v in incoming_map.items()}
    in_types_lower = {k.lower(): v for k, v in in_types.items()}
    for pname in in_ports:
        col_ident = incoming_map.get(pname, incoming_lower.get(pname.lower(), _sql_ident(pname)))
        in_qual_map[pname.lower()] = f"u.{col_ident}"
        port_obj = in_ports_by_name.get(pname)
        up_info = in_types.get(
            pname,
            in_types_lower.get(
                pname.lower(),
                ValueInfo(classify_datatype(port_obj.datatype if port_obj else None)),
            ),
        )
        col_types[("u", col_ident.lower())] = up_info
    for port in lkp_ports:
        lkp_info = ValueInfo(classify_datatype(port.datatype))
        col_types[("lkp", _sql_ident(port.name).lower())] = lkp_info
        lkp_qual_map[port.name.lower()] = f"lkp.{_sql_ident(port.name)}"
    lhs_qual_map = {**in_qual_map, **lkp_qual_map}
    rhs_qual_map = {**lkp_qual_map, **in_qual_map}
    qual_map = rhs_qual_map

    raw_cond = get_attr_ci(attrs, "Lookup condition")
    if not raw_cond:
        _block("has no lookup condition.")
        raw_cond = "1 = 0"
    terms = _lookup_condition_terms(raw_cond)
    lkp_lower = {c.lower() for c in lkp_cols}
    eq_keys: list[str] = []
    cond_sql: list[str] = []
    for term in terms:
        stripped_term = _strip_outer_parens(term)
        m = _LKP_CMP_TERM_RE.match(stripped_term)
        if m:
            lhs_tok, op, rhs_tok = m.group(1), m.group(2), m.group(3)
            left = _replace_identifiers_outside_strings(lhs_tok, lhs_qual_map)
            right = _replace_identifiers_outside_strings(rhs_tok, rhs_qual_map)
            if op == "=" and cached and {lhs_tok.lower(), rhs_tok.lower()} & lkp_lower:
                # Cached lookups match NULL to NULL (the cache treats NULL as a key value).
                eq_sql = _null_safe_eq(left, right, dialect)
                checked_eq = typeflow.check_condition(
                    eq_sql,
                    term,
                    where=f"Lookup {node.instance_name}",
                    col_types=col_types,
                    node_name=node.instance_name,
                    diagnostics=diagnostics,
                )
                cond_sql.append(checked_eq)
                if lhs_tok.lower() in lkp_lower:
                    eq_keys.append(_sql_ident(lhs_tok))
                else:
                    eq_keys.append(_sql_ident(rhs_tok))
                continue
            qualified_term = f"{left} {op} {right}"
        else:
            cmp_parts = _split_top_level_cmp(stripped_term)
            if cmp_parts is not None:
                lhs_raw, op, rhs_raw = cmp_parts
                left = _replace_identifiers_outside_strings(lhs_raw, lhs_qual_map)
                right = _replace_identifiers_outside_strings(rhs_raw, rhs_qual_map)
                qualified_term = f"{left} {op} {right}"
            else:
                qualified_term = _replace_identifiers_outside_strings(term, qual_map)
        res = translate_expression(
            qualified_term,
            target_dialect=target_dialect,
            source_artifact=source_artifact,
            node_name=node.instance_name,
            is_condition=True,
        )
        diagnostics.extend(res.diagnostics)
        term_sql = typeflow.check_condition(
            res.sql,
            term,
            where=f"Lookup {node.instance_name}",
            col_types=col_types,
            node_name=node.instance_name,
            diagnostics=diagnostics,
        )
        cond_sql.append(f"({term_sql})")
    on_sql = "\n    and ".join(cond_sql)
    equality_only = len(eq_keys) == len(terms)

    orderable_cols = [
        c for c in lkp_cols if override_cols is None or _sql_ident(c) in override_cols
    ]
    order_terms = ", ".join(
        f"{_sql_ident(c)} {'desc' if 'last' in policy_lower else 'asc'}" for c in orderable_cols
    ) or "1"
    if policy_lower == "use any value":
        diagnostics.append(
            ConversionDiagnostic.from_code(
                "INF-GEN-004",
                source_artifact=source_artifact,
                node_name=node.instance_name,
                message=(
                    f"Lookup '{node.instance_name}' uses 'Use Any Value': the model returns the "
                    "matching row that sorts first on the lookup ports "
                    f"({', '.join(_sql_ident(c) for c in orderable_cols) or 'none'}); "
                    "PowerCenter may return another matching row when the lookup key is not "
                    f"unique in '{lkp_table}'. Confirm the key is unique or set Use First Value."
                ),
            )
        )

    projections = ["u.*"]
    output_col_map: dict[str, str] = {}
    for pt_port in passthrough_io_ports:
        src_col = incoming_map.get(pt_port.name, _sql_ident(pt_port.name))
        up_info = in_types.get(pt_port.name, ValueInfo(classify_datatype(pt_port.datatype)))
        checked_pt, pt_info = typeflow.check_port_handoff(
            pt_port,
            up_info,
            src_col,
            node_name=node.instance_name,
            diagnostics=diagnostics,
        )
        typeflow.set_port(node.instance_name, pt_port.name, pt_info)
        if "TODO(inf2dbt)" in checked_pt:
            pt_alias = _sql_ident(f"{cte_name}__{pt_port.name}")
            projections.append(f"{checked_pt} as {pt_alias}")
            output_col_map[pt_port.name] = pt_alias
        else:
            output_col_map[pt_port.name] = src_col
    for port in lkp_ports:
        if only_output is not None and port.name != only_output:
            continue
        safe_alias = _sql_ident(f"{cte_name}__{port.name}")
        col_ident = _sql_ident(port.name)
        port_info = ValueInfo(classify_datatype(port.datatype))
        if override_cols is not None and col_ident not in override_cols:
            value = "null"
        else:
            value = f"lkp.{col_ident}"
        default = (port.default_value or "").strip()
        if default and default.upper() != "NULL":
            if re.match(r"^\s*(ERROR|ABORT)\s*\(", default, re.I):
                _block(f"port '{port.name}' raises {default!r} when no row matches.")
            else:
                dres = translate_expression(
                    default,
                    target_dialect=target_dialect,
                    source_artifact=source_artifact,
                    node_name=node.instance_name,
                )
                diagnostics.extend(dres.diagnostics)
                default_sql, default_info = typeflow.check_port_expr(
                    port,
                    dres.sql,
                    col_types={},
                    node_name=node.instance_name,
                    diagnostics=diagnostics,
                    shown=f"default {default}",
                )
                port_info = combine_branch_types([port_info, default_info])
                value = f"case when lkp.{hit_col} is null then {default_sql} else {value} end"
        typeflow.set_port(node.instance_name, port.name, port_info)
        projections.append(f"{value} as {safe_alias}")
        output_col_map[port.name] = safe_alias

    comment = f"Lookup {node.instance_name} (policy: {match_policy}, cached: {cached})"
    if seed_blocked:
        comment += f" TODO(inf2dbt): INF-SED-002 {seed_blocked[0][:120]}"
    elif blocked:
        comment += f" TODO(inf2dbt): INF-GEN-006 {blocked[0][:120]}"

    if policy_lower == "use all values":
        join_sql = (
            "select\n    " + ",\n    ".join(projections)
            + f"\nfrom {upstream_cte} u\nleft join {lkp_src_cte} lkp\n    on {on_sql}"
        )
        ctes.append(CteBlock(name=cte_name, sql=join_sql, comment=comment))
        return ctes, output_col_map

    if equality_only:
        dedup_cte = _sql_ident(f"{cte_name}__one")
        part_by = ", ".join(dict.fromkeys(eq_keys))
        rn_col = _unique_internal_col("lkp_rn__", used_lkp_cols)
        ctes.append(
            CteBlock(
                name=dedup_cte,
                sql=(
                    "select *\nfrom (\n"
                    f"    select lkp_src.*,\n        row_number() over (partition by {part_by} "
                    f"order by {order_terms}) as {rn_col}\n"
                    f"    from {lkp_src_cte} lkp_src\n) lkp_ranked\nwhere {rn_col} = 1"
                ),
            )
        )
        join_sql = (
            "select\n    " + ",\n    ".join(projections)
            + f"\nfrom {upstream_cte} u\nleft join {dedup_cte} lkp\n    on {on_sql}"
        )
        ctes.append(CteBlock(name=cte_name, sql=join_sql, comment=comment))
        return ctes, output_col_map

    row_id = _ROW_ID_SQL.get(dialect)
    if row_id is None:
        _block(f"has a non-equality condition, and no row-id form is known for '{dialect}'.")
        row_id = "row_number() over ()"
    rid, rn = _sql_ident(f"rid__{cte_name}"), _sql_ident(f"rn__{cte_name}")
    numbered = _sql_ident(f"{cte_name}__u")
    ctes.append(
        CteBlock(name=numbered, sql=f"select u.*, {row_id} as {rid}\nfrom {upstream_cte} u")
    )
    lkp_order = ", ".join(
        f"lkp.{_sql_ident(c)} {'desc' if 'last' in policy_lower else 'asc'}"
        for c in orderable_cols
    ) or "1"
    joined = _sql_ident(f"{cte_name}__all")
    ctes.append(
        CteBlock(
            name=joined,
            sql=(
                "select\n    " + ",\n    ".join(projections)
                + f",\n    row_number() over (partition by u.{rid} order by {lkp_order}) as {rn}"
                + f"\nfrom {numbered} u\nleft join {lkp_src_cte} lkp\n    on {on_sql}"
            ),
        )
    )
    ctes.append(
        CteBlock(name=cte_name, sql=f"select *\nfrom {joined}\nwhere {rn} = 1", comment=comment)
    )
    return ctes, output_col_map


_EXTRA_AGG_FUNC_NAMES = frozenset(
    {
        "ANY_VALUE",
        "ARRAY_AGG",
        "AVG",
        "COUNT",
        "FIRST",
        "GROUP_CONCAT",
        "LAST",
        "LISTAGG",
        "MAX",
        "MEDIAN",
        "MIN",
        "PERCENTILE",
        "PERCENTILE_CONT",
        "PERCENTILE_DISC",
        "STDDEV",
        "STDDEV_POP",
        "STDDEV_SAMP",
        "STRING_AGG",
        "SUM",
        "VARIANCE",
        "VAR_POP",
        "VAR_SAMP",
    }
)


def _strip_jinja_for_expr_ast(sql: str) -> str:
    cleaned = strip_jinja_for_sqlglot(sql)
    return re.sub(r"\{\{.*?\}\}", "'__jinja__'", cleaned, flags=re.DOTALL)


def _canonicalize_expr_ast(node: Any, dialect: str) -> str:
    from sqlglot import exp

    cur = node
    while isinstance(cur, exp.Paren):
        cur = cur.this
    copied = cur.copy()

    def _lower_unquoted(n: Any) -> Any:
        if isinstance(n, exp.Identifier) and not n.quoted and isinstance(n.this, str):
            n.set("this", n.this.lower())
        return n

    copied = copied.transform(_lower_unquoted, copy=False)
    return copied.sql(dialect=dialect, copy=False)


@lru_cache(maxsize=1024)
def _canonicalize_group_by_expr(gb: str, dialect: str) -> str | None:
    import sqlglot
    from sqlglot.errors import ParseError, TokenError

    try:
        gb_tree = sqlglot.parse_one(_strip_jinja_for_expr_ast(gb), read=dialect)
    except (ParseError, TokenError, ValueError):
        return None
    return _canonicalize_expr_ast(gb_tree, dialect)


def _has_ungrouped_columns(
    expr_sql: str,
    group_by_exprs: list[str],
    dialect: str,
) -> bool | None:
    """Return True if expr_sql references any column outside aggregates and GROUP BY keys.

    Returns False when every column reference is inside an aggregate function or covered by
    a GROUP BY expression (including pure constants). Returns None if parsing fails.
    """
    import sqlglot
    from sqlglot import exp
    from sqlglot.errors import ParseError, TokenError

    gb_canonical: set[str] = set()
    for gb in group_by_exprs:
        canon = _canonicalize_group_by_expr(gb, dialect)
        if canon is not None:
            gb_canonical.add(canon)

    try:
        tree = sqlglot.parse_one(_strip_jinja_for_expr_ast(expr_sql), read=dialect)
    except (ParseError, TokenError, ValueError):
        return None

    def _walk(node: Any) -> bool:
        while isinstance(node, exp.Paren):
            node = node.this
        if gb_canonical and _canonicalize_expr_ast(node, dialect) in gb_canonical:
            return False
        if isinstance(node, (exp.AggFunc, exp.WithinGroup)):
            return False
        if isinstance(node, exp.Anonymous) and node.name.upper() in _EXTRA_AGG_FUNC_NAMES:
            return False
        if isinstance(node, exp.Filter) and isinstance(node.this, exp.AggFunc):
            return False
        if isinstance(node, exp.Window) and node.args.get("over") == "KEEP":
            return False
        if isinstance(node, exp.Window):
            inner = node.this
            inner_children = (
                list(inner.iter_expressions())
                if isinstance(inner, exp.AggFunc)
                else ([inner] if inner is not None else [])
            )
            other_children = [c for c in node.iter_expressions() if c is not inner]
            return any(_walk(child) for child in [*inner_children, *other_children])
        if isinstance(node, exp.Column):
            return True
        return any(_walk(child) for child in node.iter_expressions())

    return _walk(tree)


def _last_row_sql(value_sql: str, order_by: str | None, dialect: str) -> str | None:
    """Return the value of each group's last input row, or None when it cannot be built."""
    if order_by is None or "TODO(inf2dbt)" in value_sql:
        return None
    if _AGG_FUNC_RE.search(value_sql):
        return None
    if dialect == "oracle":
        return f"max({value_sql}) keep (dense_rank last order by {order_by})"
    if dialect == "duckdb":
        return f"last({value_sql} order by {order_by})"
    return None


def _lower_aggregator_node(
    node: NodeIR,
    *,
    cte_name: str,
    upstream_cte: str,
    incoming_map: dict[str, str],
    in_types: dict[str, ValueInfo],
    typeflow: MappingTypeFlow,
    target_dialect: str,
    source_artifact: str,
    diagnostics: list[ConversionDiagnostic],
    needed_outputs: set[str] | None = None,
    order_by: str | None = None,
) -> tuple[CteBlock, dict[str, str]]:
    """Lower Aggregator honoring GROUPBY on all port kinds and fail-closed non-grouped checks.

    order_by is the reviewed input row order. With it, FIRST/LAST and non-grouped ports (the
    last row of each group) become ordered aggregates instead of blocks.
    """
    group_by_cols: list[str] = []
    projections: list[str] = []
    emitted_lower: set[str] = set()
    output_col_map: dict[str, str] = {}
    dialect = normalize_dialect(target_dialect)
    col_types: dict[tuple[str | None, str], ValueInfo] = {
        (None, col_sql.lower()): in_types.get(pname, ValueInfo(ValueType.UNKNOWN))
        for pname, col_sql in incoming_map.items()
    }
    referenced_idents: set[str] = set()
    for p in node.ports:
        if p.expression and (p.port_type == "LOCAL VARIABLE" or p.expression.strip() != p.name):
            referenced_idents |= _referenced_idents_lower(p.expression)

    def _block_non_grouped(port_name: str, warning_msg: str, value_sql: str) -> str:
        last_row = _last_row_sql(value_sql, order_by, dialect)
        if last_row is not None:
            return last_row
        diagnostics.append(
            ConversionDiagnostic.from_code(
                "INF-GEN-002",
                source_artifact=source_artifact,
                node_name=node.instance_name,
                message=warning_msg,
            )
        )
        diagnostics.append(
            ConversionDiagnostic.from_code(
                "INF-GEN-006",
                source_artifact=source_artifact,
                node_name=node.instance_name,
                message=(
                    f"Blocked for review: Non-grouped Aggregator port '{port_name}' in "
                    f"'{node.instance_name}' returns PowerCenter's last-row value per group, "
                    "which cannot be reproduced safely without an explicit aggregate function "
                    "or deterministic ordering. Record the input row order in overrides.yml "
                    "row_order to convert it."
                ),
            )
        )
        return (
            "null /* TODO(inf2dbt): INF-GEN-006 non-grouped aggregator port "
            f"{escaping.sql_comment(port_name)} */"
        )

    blocked_refs: dict[str, str] = {}
    unreferenced_blocked: list[str] = []

    for port in node.ports:
        is_gb = (port.expression_type or "").strip().upper() == "GROUPBY"
        raw_p_expr = (port.expression or "").strip()
        is_unconnected_io = (
            port.port_type == "INPUT/OUTPUT"
            and not is_gb
            and (not raw_p_expr or raw_p_expr == port.name)
            and needed_outputs is not None
            and port.name not in needed_outputs
        )
        if port.port_type != "INPUT" and not is_unconnected_io:
            continue
        src_expr = incoming_map.get(port.name, _sql_ident(port.name))
        if port.name in in_types and (is_gb or port.name.lower() in referenced_idents):
            checked_sql, eff_info = typeflow.check_port_handoff(
                port,
                in_types[port.name],
                src_expr,
                node_name=node.instance_name,
                diagnostics=diagnostics,
            )
            typeflow.set_port(node.instance_name, port.name, eff_info)
            if "TODO(inf2dbt)" in checked_sql:
                blocked_refs[port.name.lower()] = checked_sql
                if is_gb:
                    group_by_cols.append(src_expr)
                    if port.name.lower() not in referenced_idents:
                        unreferenced_blocked.append(checked_sql)
            else:
                if port.name in incoming_map:
                    col_types[(None, incoming_map[port.name].lower())] = eff_info
                if is_gb:
                    group_by_cols.append(checked_sql)
        elif is_gb:
            typeflow.set_port(
                node.instance_name, port.name, ValueInfo(classify_datatype(port.datatype))
            )
            group_by_cols.append(src_expr)

    local_vars: dict[str, str] = {}
    for port in node.ports:
        if port.port_type != "LOCAL VARIABLE":
            continue
        is_gb = (port.expression_type or "").strip().upper() == "GROUPBY"
        if not port.expression:
            if is_gb:
                diagnostics.append(
                    ConversionDiagnostic.from_code(
                        "INF-GEN-006",
                        source_artifact=source_artifact,
                        node_name=node.instance_name,
                        message=(
                            f"Blocked for review: Aggregator '{node.instance_name}' GROUPBY "
                            f"LOCAL VARIABLE '{port.name}' has no expression."
                        ),
                    )
                )
                todo = (
                    "null /* TODO(inf2dbt): INF-GEN-006 empty GROUPBY variable "
                    f"{escaping.sql_comment(port.name)} */"
                )
                blocked_refs[port.name.lower()] = todo
                local_vars[port.name] = "NULL"
                if port.name.lower() not in referenced_idents:
                    unreferenced_blocked.append(todo)
            continue
        raw_v = port.expression.strip()
        refs = _referenced_idents_lower(raw_v) - {port.name.lower()}
        hit_blocked = next((blocked_refs[r] for r in refs if r in blocked_refs), None)
        if hit_blocked is not None:
            blocked_refs[port.name.lower()] = hit_blocked
            local_vars[port.name] = "NULL"
            typeflow.set_port(
                node.instance_name, port.name, ValueInfo(classify_datatype(port.datatype))
            )
            if is_gb and port.name.lower() not in referenced_idents:
                unreferenced_blocked.append(hit_blocked)
            continue
        expanded = _replace_identifiers_outside_strings(raw_v, {**incoming_map, **local_vars})
        v_res = translate_expression(
            expanded,
            target_dialect=target_dialect,
            source_artifact=source_artifact,
            node_name=node.instance_name,
            col_types=col_types,
        )
        v_sql = v_res.sql
        if "TODO(inf2dbt)" in v_sql:
            if is_gb:
                diagnostics.extend(v_res.diagnostics)
                blocked_refs[port.name.lower()] = v_sql
                local_vars[port.name] = "NULL"
                if port.name.lower() not in referenced_idents:
                    unreferenced_blocked.append(v_sql)
                continue
        else:
            v_sql, v_info = typeflow.check_port_expr(
                port,
                v_res.sql,
                col_types=col_types,
                node_name=node.instance_name,
                diagnostics=diagnostics,
            )
            typeflow.set_port(node.instance_name, port.name, v_info)
            if "TODO(inf2dbt)" in v_sql:
                blocked_refs[port.name.lower()] = v_sql
                local_vars[port.name] = "NULL"
                if is_gb or port.name.lower() not in referenced_idents:
                    unreferenced_blocked.append(v_sql)
                continue
            if is_gb:
                if _AGG_FUNC_RE.search(raw_v):
                    diagnostics.append(
                        ConversionDiagnostic.from_code(
                            "INF-GEN-006",
                            source_artifact=source_artifact,
                            node_name=node.instance_name,
                            message=(
                                f"Blocked for review: Aggregator '{node.instance_name}' GROUPBY "
                                f"LOCAL VARIABLE '{port.name}' contains an aggregate function."
                            ),
                        )
                    )
                    todo = (
                        "null /* TODO(inf2dbt): INF-GEN-006 aggregate in GROUPBY "
                        f"{escaping.sql_comment(port.name)} */"
                    )
                    blocked_refs[port.name.lower()] = todo
                    local_vars[port.name] = "NULL"
                    if port.name.lower() not in referenced_idents:
                        unreferenced_blocked.append(todo)
                    continue
                if port.name.lower() not in referenced_idents:
                    diagnostics.extend(v_res.diagnostics)
                group_by_cols.append(v_sql)
        local_vars[port.name] = f"({expanded})"

    groupby_output_resolved: dict[str, tuple[str, ValueInfo]] = {}
    for port in node.ports:
        if port.port_type in ("LOCAL VARIABLE", "INPUT"):
            continue
        if (port.expression_type or "").strip().upper() != "GROUPBY":
            continue
        col_alias = _sql_ident(port.name)
        raw_expr = (port.expression or "").strip()
        if raw_expr and raw_expr != port.name:
            expr_sql, out_info, hit_blocked = _eval_aggregator_port_expr(
                port,
                raw_expr,
                blocked_refs=blocked_refs,
                env_map={**incoming_map, **local_vars},
                col_types=col_types,
                typeflow=typeflow,
                target_dialect=target_dialect,
                source_artifact=source_artifact,
                node_name=node.instance_name,
                diagnostics=diagnostics,
                order_by=order_by,
            )
            if not hit_blocked and "TODO(inf2dbt)" not in expr_sql:
                group_by_cols.append(expr_sql)
        else:
            src_expr = incoming_map.get(port.name, col_alias)
            up_info = in_types.get(port.name, ValueInfo(classify_datatype(port.datatype)))
            checked_src, out_info = typeflow.check_port_handoff(
                port,
                up_info,
                src_expr,
                node_name=node.instance_name,
                diagnostics=diagnostics,
            )
            expr_sql = checked_src
            group_by_cols.append(src_expr if "TODO(inf2dbt)" in checked_src else checked_src)
        groupby_output_resolved[port.name] = (expr_sql, out_info)

    for port in node.ports:
        if port.port_type in ("LOCAL VARIABLE", "INPUT"):
            continue
        col_alias = _sql_ident(port.name)
        if port.name in groupby_output_resolved:
            expr_sql, out_info = groupby_output_resolved[port.name]
            typeflow.set_port(node.instance_name, port.name, out_info)
            if col_alias.lower() not in emitted_lower:
                projections.append(f"{expr_sql} as {col_alias}")
                emitted_lower.add(col_alias.lower())
            output_col_map[port.name] = col_alias
            continue

        raw_expr = (port.expression or "").strip()
        if not raw_expr or raw_expr == port.name:
            # Unconnected non-grouped INPUT/OUTPUT ports act purely as inputs in PowerCenter
            # Designer (dragging an input into Aggregator defaults PORTTYPE to INPUT/OUTPUT).
            if (
                port.port_type == "INPUT/OUTPUT"
                and needed_outputs is not None
                and port.name not in needed_outputs
            ):
                continue
            src_expr = incoming_map.get(port.name, col_alias)
            up_info = in_types.get(port.name, ValueInfo(classify_datatype(port.datatype)))
            checked_src, out_info = typeflow.check_port_handoff(
                port,
                up_info,
                src_expr,
                node_name=node.instance_name,
                diagnostics=diagnostics,
            )
            if "TODO(inf2dbt)" in checked_src:
                expr_sql = checked_src
            elif _has_ungrouped_columns(checked_src, group_by_cols, dialect) is False:
                expr_sql = checked_src
            else:
                expr_sql = _block_non_grouped(
                    port.name,
                    (
                        f"Non-grouped Aggregator pass-through port '{port.name}' in "
                        f"'{node.instance_name}'; PowerCenter returns the last row per group."
                    ),
                    checked_src,
                )
        else:
            expr_sql, out_info, hit_blocked = _eval_aggregator_port_expr(
                port,
                raw_expr,
                blocked_refs=blocked_refs,
                env_map={**incoming_map, **local_vars},
                col_types=col_types,
                typeflow=typeflow,
                target_dialect=target_dialect,
                source_artifact=source_artifact,
                node_name=node.instance_name,
                diagnostics=diagnostics,
                order_by=order_by,
            )
            if not hit_blocked and "TODO(inf2dbt)" not in expr_sql:
                ungrouped = _has_ungrouped_columns(expr_sql, group_by_cols, dialect)
                if ungrouped is True or (
                    ungrouped is None and not _AGG_FUNC_RE.search(expr_sql)
                ):
                    expr_sql = _block_non_grouped(
                        port.name,
                        (
                            f"Non-grouped Aggregator output port '{port.name}' in "
                            f"'{node.instance_name}' references ungrouped columns without "
                            "an aggregate function."
                        ),
                        expr_sql,
                    )

        typeflow.set_port(node.instance_name, port.name, out_info)
        if col_alias.lower() not in emitted_lower:
            projections.append(f"{expr_sql} as {col_alias}")
            emitted_lower.add(col_alias.lower())
        output_col_map[port.name] = col_alias

    if not projections:
        projections = ["count(*) as row_count"]

    sql = "select\n    " + ",\n    ".join(projections) + f"\nfrom {upstream_cte}"
    if group_by_cols:
        sql += "\ngroup by " + ", ".join(dict.fromkeys(group_by_cols))
    else:
        # PowerCenter emits no row for an empty input; SQL emits one row of NULLs/zeros.
        sql += "\nhaving count(*) > 0"

    comment = (
        f"Aggregator {node.instance_name}: {unreferenced_blocked[0]}"
        if unreferenced_blocked
        else ""
    )
    return (
        CteBlock(name=cte_name, sql=sql, comment=comment, output_cols=list(emitted_lower)),
        output_col_map,
    )


def _eval_aggregator_port_expr(
    port: PortIR,
    raw_expr: str,
    *,
    blocked_refs: Mapping[str, str],
    env_map: Mapping[str, str],
    col_types: dict[tuple[str | None, str], ValueInfo],
    typeflow: MappingTypeFlow,
    target_dialect: str,
    source_artifact: str,
    node_name: str,
    diagnostics: list[ConversionDiagnostic],
    order_by: str | None = None,
) -> tuple[str, ValueInfo, bool]:
    refs = _referenced_idents_lower(raw_expr)
    hit_blocked = next((blocked_refs[r] for r in refs if r in blocked_refs), None)
    if hit_blocked is not None:
        return hit_blocked, ValueInfo(classify_datatype(port.datatype)), True
    expanded = _replace_identifiers_outside_strings(raw_expr, env_map)
    res = translate_expression(
        expanded,
        target_dialect=target_dialect,
        source_artifact=source_artifact,
        node_name=node_name,
        col_types=col_types,
        order_by=order_by,
    )
    diagnostics.extend(res.diagnostics)
    expr_sql, out_info = typeflow.check_port_expr(
        port,
        res.sql,
        col_types=col_types,
        node_name=node_name,
        diagnostics=diagnostics,
    )
    return expr_sql, out_info, False


def _lower_sorter_node(
    node: NodeIR,
    *,
    cte_name: str,
    upstream_cte: str,
    incoming_map: dict[str, str],
    in_types: dict[str, ValueInfo],
    typeflow: MappingTypeFlow,
    passthrough_cols: list[tuple[str, str]],
    target_dialect: str,
    source_artifact: str,
    diagnostics: list[ConversionDiagnostic],
) -> tuple[CteBlock, dict[str, str]]:
    """Lower Sorter: SELECT DISTINCT if Distinct=YES, otherwise pass-through dropping ORDER BY."""
    is_distinct = node.attributes.get("Distinct", "NO").strip().upper() == "YES"
    projections: list[str] = []
    emitted_lower: set[str] = set()
    output_col_map: dict[str, str] = {}

    for port in node.ports:
        src_col = incoming_map.get(port.name, _sql_ident(port.name))
        up_info = in_types.get(port.name, ValueInfo(classify_datatype(port.datatype)))
        checked_col, eff_info = typeflow.check_port_handoff(
            port,
            up_info,
            src_col,
            node_name=node.instance_name,
            diagnostics=diagnostics,
        )
        eff_sql, _, out_info, _ = _resolve_input_port_default(
            port,
            checked_sql=checked_col,
            raw_src_expr=src_col,
            eff_info=eff_info,
            typeflow=typeflow,
            target_dialect=target_dialect,
            source_artifact=source_artifact,
            node_name=node.instance_name,
            diagnostics=diagnostics,
        )
        typeflow.set_port(node.instance_name, port.name, out_info)
        _emit_port_projection(port.name, eff_sql, projections, emitted_lower, output_col_map)

    projections = _append_passthrough_projections(projections, emitted_lower, passthrough_cols)

    kw = "select distinct" if is_distinct else "select"
    sql = f"{kw}\n    " + ",\n    ".join(projections) + f"\nfrom {upstream_cte}"
    return (
        CteBlock(
            name=cte_name,
            sql=sql,
            comment=f"Sorter {node.instance_name} (mid-pipeline ORDER BY dropped)",
            output_cols=list(emitted_lower),
        ),
        output_col_map,
    )


def _is_rankindex_port(port: PortIR) -> bool:
    return (
        (port.expression_type or "").strip().upper() == "RANKINDEX"
        or port.name.strip().upper() == "RANKINDEX"
    )


def _has_rank_field_attr(port: PortIR) -> bool:
    for key, val in port.field_attributes.items():
        if key.strip().lower() in ("rank port", "rankport", "is rank port", "is_rank_port"):
            if is_truthy_infa_flag(val):
                return True
    return False


def _is_rank_port(port: PortIR) -> bool:
    if _is_rankindex_port(port):
        return False
    if port.rank_port:
        return True
    raw_tokens = {
        tok.strip().upper() for tok in (port.raw_port_type or "").split("/") if tok.strip()
    }
    if "RANK" in raw_tokens:
        return True
    if (port.expression_type or "").strip().upper() in ("RANKPORT", "RANK"):
        return True
    return _has_rank_field_attr(port)


def _lower_rank_node(
    node: NodeIR,
    *,
    cte_name: str,
    upstream_cte: str,
    incoming_map: dict[str, str],
    in_types: dict[str, ValueInfo],
    typeflow: MappingTypeFlow,
    target_dialect: str,
    source_artifact: str,
    diagnostics: list[ConversionDiagnostic],
) -> tuple[list[CteBlock], dict[str, str]]:
    """Lower Rank transformation to ANSI-portable window ranking CTE + filter CTE."""
    dialect = normalize_dialect(target_dialect)
    blocked: list[str] = []

    def _block(reason: str) -> None:
        blocked.append(reason)
        diagnostics.append(
            ConversionDiagnostic.from_code(
                "INF-GEN-006",
                source_artifact=source_artifact,
                node_name=node.instance_name,
                message=f"Blocked for review: Rank '{node.instance_name}' {reason}",
            )
        )

    raw_num_ranks = (node.attributes.get("Number of Ranks") or "1").strip() or "1"
    if raw_num_ranks.isdigit() and int(raw_num_ranks) > 0:
        num_ranks_sql = str(int(raw_num_ranks))
    else:
        _block(
            f"has non-positive or non-integer Number of Ranks ({raw_num_ranks!r}); "
            "cannot lower deterministically."
        )
        num_ranks_sql = "1"

    top_bottom = (node.attributes.get("Top/Bottom") or "Top").strip().lower()
    if top_bottom == "top":
        direction = "desc"
    elif top_bottom == "bottom":
        direction = "asc"
    else:
        _block(f"has unrecognized Top/Bottom setting {node.attributes.get('Top/Bottom')!r}.")
        direction = "desc"

    case_sensitive = (
        get_attr_ci(
            node.attributes, "Case-Sensitive String Comparison", "Case Sensitive String Comparison"
        ).upper()
        != "NO"
    )

    port_env: dict[str, str] = dict(incoming_map)
    col_types: dict[tuple[str | None, str], ValueInfo] = {
        (None, col_sql.lower()): in_types.get(pname, ValueInfo(ValueType.UNKNOWN))
        for pname, col_sql in incoming_map.items()
    }
    referenced_idents: set[str] = set()
    for p in node.ports:
        if p.expression and (p.port_type == "LOCAL VARIABLE" or p.expression.strip() != p.name):
            referenced_idents |= _referenced_idents_lower(p.expression)

    group_cols: list[str] = []
    rank_candidates: list[tuple[str, str, PortIR]] = []
    all_port_exprs: dict[str, tuple[str, str, PortIR]] = {}
    blocked_refs: dict[str, str] = {}
    local_vars: dict[str, str] = {}
    projections: list[str] = []
    emitted_lower: set[str] = set()
    output_col_map: dict[str, str] = {}
    rankindex_col = "rankindex"

    for port in node.ports:
        if port.port_type != "INPUT":
            continue
        is_gb = (port.expression_type or "").strip().upper() == "GROUPBY"
        is_rk = _is_rank_port(port)
        src_col = incoming_map.get(port.name, _sql_ident(port.name))
        if port.name in in_types and (is_gb or is_rk or port.name.lower() in referenced_idents):
            checked_col, eff_info = typeflow.check_port_handoff(
                port,
                in_types[port.name],
                src_col,
                node_name=node.instance_name,
                diagnostics=diagnostics,
            )
            typeflow.set_port(node.instance_name, port.name, eff_info)
            if "TODO(inf2dbt)" in checked_col:
                blocked_refs[port.name.lower()] = checked_col
                if is_gb or is_rk:
                    blocked.append(f"port '{port.name}' failed typeflow handoff")
                eff_sql = src_col
            else:
                if port.name in incoming_map:
                    col_types[(None, incoming_map[port.name].lower())] = eff_info
                eff_sql = checked_col
        else:
            eff_sql = src_col
            typeflow.set_port(
                node.instance_name, port.name, ValueInfo(classify_datatype(port.datatype))
            )
        all_port_exprs[port.name.lower()] = (port.name, eff_sql, port)
        if is_gb and is_rk:
            _block(f"port '{port.name}' is marked as both GROUPBY and Rank port.")
        if is_gb:
            group_cols.append(eff_sql)
        if is_rk:
            rank_candidates.append((port.name, eff_sql, port))

    for port in node.ports:
        if port.port_type != "LOCAL VARIABLE":
            continue
        is_gb = (port.expression_type or "").strip().upper() == "GROUPBY"
        is_rk = _is_rank_port(port)
        raw_v = (port.expression or "NULL").strip()
        refs = _referenced_idents_lower(raw_v) - {port.name.lower()}
        hit_blocked = next((blocked_refs[r] for r in refs if r in blocked_refs), None)
        if hit_blocked is not None:
            blocked_refs[port.name.lower()] = hit_blocked
            local_vars[port.name] = "NULL"
            typeflow.set_port(
                node.instance_name, port.name, ValueInfo(classify_datatype(port.datatype))
            )
            if is_gb or is_rk:
                blocked.append(f"local variable '{port.name}' depends on blocked port")
            continue
        expanded = _replace_identifiers_outside_strings(raw_v, {**port_env, **local_vars})
        v_res = translate_expression(
            expanded,
            target_dialect=target_dialect,
            source_artifact=source_artifact,
            node_name=node.instance_name,
            col_types=col_types,
        )
        v_sql = v_res.sql
        if "TODO(inf2dbt)" in v_sql:
            if is_gb or is_rk:
                diagnostics.extend(v_res.diagnostics)
                blocked_refs[port.name.lower()] = v_sql
                blocked.append(f"local variable '{port.name}' could not be translated")
                local_vars[port.name] = "NULL"
                continue
        else:
            v_sql, v_info = typeflow.check_port_expr(
                port,
                v_res.sql,
                col_types=col_types,
                node_name=node.instance_name,
                diagnostics=diagnostics,
            )
            typeflow.set_port(node.instance_name, port.name, v_info)
            if "TODO(inf2dbt)" in v_sql:
                blocked_refs[port.name.lower()] = v_sql
                local_vars[port.name] = "NULL"
                if is_gb or is_rk or port.name.lower() not in referenced_idents:
                    blocked.append(f"local variable '{port.name}' failed typeflow check")
                continue
        local_vars[port.name] = f"({expanded})"
        all_port_exprs[port.name.lower()] = (port.name, v_sql, port)
        if is_gb and is_rk:
            _block(f"port '{port.name}' is marked as both GROUPBY and Rank port.")
        if is_gb:
            group_cols.append(v_sql)
        if is_rk:
            rank_candidates.append((port.name, v_sql, port))

    for port in node.ports:
        if port.port_type in ("INPUT", "LOCAL VARIABLE"):
            continue
        col_alias = _sql_ident(port.name)
        if _is_rankindex_port(port):
            raw_tokens = {
                tok.strip().upper()
                for tok in (port.raw_port_type or "").split("/")
                if tok.strip()
            }
            if port.rank_port or "RANK" in raw_tokens or _has_rank_field_attr(port):
                _block(f"cannot use generated RANKINDEX port '{port.name}' as the Rank port.")
            rankindex_col = col_alias
            output_col_map[port.name] = rankindex_col
            typeflow.set_port(node.instance_name, port.name, ValueInfo(ValueType.NUMERIC))
            continue

        is_gb = (port.expression_type or "").strip().upper() == "GROUPBY"
        is_rk = _is_rank_port(port)
        raw_expr = (port.expression or "").strip()
        if raw_expr and raw_expr != port.name:
            refs = _referenced_idents_lower(raw_expr)
            hit_blocked = next((blocked_refs[r] for r in refs if r in blocked_refs), None)
            if hit_blocked is not None:
                expr_sql = hit_blocked
                out_info = ValueInfo(classify_datatype(port.datatype))
            else:
                expanded = _replace_identifiers_outside_strings(
                    raw_expr, {**port_env, **local_vars}
                )
                res = translate_expression(
                    expanded,
                    target_dialect=target_dialect,
                    source_artifact=source_artifact,
                    node_name=node.instance_name,
                    col_types=col_types,
                )
                diagnostics.extend(res.diagnostics)
                expr_sql, out_info = typeflow.check_port_expr(
                    port,
                    res.sql,
                    col_types=col_types,
                    node_name=node.instance_name,
                    diagnostics=diagnostics,
                )
            eff_sql = expr_sql
        else:
            src_col = incoming_map.get(port.name, col_alias)
            up_info = in_types.get(port.name, ValueInfo(classify_datatype(port.datatype)))
            expr_sql, out_info = typeflow.check_port_handoff(
                port,
                up_info,
                src_col,
                node_name=node.instance_name,
                diagnostics=diagnostics,
            )
            eff_sql = src_col if "TODO(inf2dbt)" in expr_sql else expr_sql

        typeflow.set_port(node.instance_name, port.name, out_info)
        if col_alias.lower() not in emitted_lower:
            projections.append(f"{expr_sql} as {col_alias}")
            emitted_lower.add(col_alias.lower())
        output_col_map[port.name] = col_alias
        all_port_exprs[port.name.lower()] = (port.name, eff_sql, port)

        if is_gb and is_rk:
            _block(f"port '{port.name}' is marked as both GROUPBY and Rank port.")
        if is_gb:
            group_cols.append(eff_sql)
        if is_rk:
            rank_candidates.append((port.name, eff_sql, port))

    attr_rank_port = (node.attributes.get("Rank Port") or "").strip()
    if not rank_candidates and attr_rank_port:
        matched = all_port_exprs.get(attr_rank_port.lower())
        if matched is None:
            _block(f"attribute 'Rank Port' references unknown port '{attr_rank_port}'.")
        else:
            if (matched[2].expression_type or "").strip().upper() == "GROUPBY":
                _block(f"port '{matched[0]}' is marked as both GROUPBY and Rank port.")
            rank_candidates.append(matched)

    if len(rank_candidates) == 0:
        _block(
            "has no configured Rank port (expected RANKPORT, PORTTYPE containing RANK, "
            "or EXPRESSIONTYPE='RANKPORT')."
        )
        order_expr = "1"
    elif len(rank_candidates) > 1:
        names = ", ".join(name for name, _, _ in rank_candidates)
        _block(f"has multiple configured Rank ports ({names}); PowerCenter allows exactly one.")
        order_expr = "1"
    else:
        _, order_expr, rk_port = rank_candidates[0]
        if "TODO(inf2dbt)" in order_expr:
            order_expr = "1"
        elif not case_sensitive and _is_string_datatype(rk_port.datatype):
            order_expr = f"lower({order_expr})"

    nulls_clause = " nulls last" if dialect not in ("tsql", "teradata") else ""
    part_clause = f"partition by {', '.join(dict.fromkeys(group_cols))} " if group_cols else ""
    win_cte = _sql_ident(f"{cte_name}__window")
    rank_expr = (
        f"rank() over ({part_clause}order by {order_expr} {direction}{nulls_clause}) "
        f"as {rankindex_col}"
    )
    win_sql = (
        "select\n    "
        + ",\n    ".join([*projections, rank_expr])
        + f"\nfrom {upstream_cte}"
    )
    filt_sql = f"select *\nfrom {win_cte}\nwhere {rankindex_col} <= {num_ranks_sql}"
    comment = f"Rank {node.instance_name}"
    if blocked:
        comment += f" TODO(inf2dbt): INF-GEN-006 {blocked[0][:120]}"
    return (
        [
            CteBlock(name=win_cte, sql=win_sql),
            CteBlock(name=cte_name, sql=filt_sql, comment=comment),
        ],
        output_col_map,
    )


@dataclass
class _UnionStream:
    """One resolved UNION ALL input branch keyed by Union output port name."""

    group_name: str
    upstream_cte: str
    col_map: dict[str, str]
    type_map: dict[str, ValueInfo]
    in_port_map: dict[str, PortIR] = field(default_factory=dict)
    unmapped_out_ports: dict[str, str] = field(default_factory=dict)
    upstream_invalid: bool = False
    blocker_reason: str | None = None


def _build_union_streams(
    node: NodeIR,
    *,
    raw_conns: list[ConnectorIR],
    ctes: list[CteBlock],
    port_locations: dict[tuple[str, str], tuple[str, str]],
    instance_cte: dict[str, str],
    cte_available: dict[str, dict[tuple[str, str], str]],
    typeflow: MappingTypeFlow,
    source_artifact: str,
    diagnostics: list[ConversionDiagnostic],
) -> tuple[list[_UnionStream], list[str]]:
    """Resolve Union incoming connectors into per-group streams keyed by output port name.

    Grouped PowerCenter Union Transformations keep one branch per connected INPUT group
    (never collapsing two groups fed by the same upstream CTE), resolving input ports to
    output ports via FIELDDEPENDENCY (`PortIR.ref_field`) and failing closed on ambiguity.
    Simplified ungrouped Union IRs (INPUT/OUTPUT ports only) group by upstream CTE and
    fail closed if two connectors from one CTE collide on the same port.
    """
    node_blockers: list[str] = []

    def _block(detail: str, short: str) -> None:
        diagnostics.append(
            ConversionDiagnostic.from_code(
                "INF-GEN-006",
                source_artifact=source_artifact,
                node_name=node.instance_name,
                message=f"Blocked for review: {detail}",
            )
        )
        node_blockers.append(short)

    in_ports = [p for p in node.ports if p.port_type == "INPUT"]
    out_ports = [p for p in node.ports if p.port_type in ("OUTPUT", "INPUT/OUTPUT")]
    out_by_lower = {p.name.lower(): p for p in out_ports}
    in_ports_by_name: dict[str, list[PortIR]] = {}
    for p in in_ports:
        in_ports_by_name.setdefault(p.name, []).append(p)
    non_in_ports_by_name = {p.name: p for p in node.ports if p.port_type != "INPUT"}

    if not out_ports:
        _block(
            f"Union '{node.instance_name}' declares no output ports.",
            f"union {node.instance_name} has no output ports",
        )
        return [], node_blockers

    for attr_key, attr_val in sorted(node.attributes.items()):
        if attr_key.startswith("field_dependency_conflict:"):
            in_field = attr_key.split(":", 1)[1]
            _block(
                f"Union '{node.instance_name}' has conflicting FIELDDEPENDENCY mappings "
                f"for input port '{in_field}' -> [{attr_val}].",
                f"conflicting FIELDDEPENDENCY for {in_field}",
            )

    declared_input_groups: list[str] = []
    declared_output_groups: set[str] = set()
    for attr_key, attr_val in node.attributes.items():
        if not attr_key.startswith("group_type:"):
            continue
        grp = attr_key.split(":", 1)[1]
        gtype = attr_val.strip().upper()
        if gtype == "OUTPUT":
            declared_output_groups.add(grp)
        elif gtype == "INPUT" and grp not in declared_input_groups:
            declared_input_groups.append(grp)

    cte_order = {c.name: idx for idx, c in enumerate(ctes)}
    is_grouped = bool(in_ports or declared_input_groups)

    if not is_grouped:
        streams_by_cte: dict[str, dict[str, str]] = {}
        types_by_cte: dict[str, dict[str, ValueInfo]] = {}
        for conn in raw_conns:
            port = non_in_ports_by_name.get(conn.to_field)
            if port is None:
                _block(
                    f"Union '{node.instance_name}' receives connector to unknown port "
                    f"'{conn.to_field}'.",
                    f"unknown port {conn.to_field}",
                )
                continue
            src_pair = (conn.from_instance, conn.from_field)
            loc = port_locations.get(src_pair)
            up_c = loc[0] if loc and loc[0] else instance_cte.get(conn.from_instance, "")
            if not up_c:
                _block(
                    f"Union '{node.instance_name}' port '{port.name}' has no resolved "
                    f"upstream CTE from '{conn.from_instance}.{conn.from_field}'.",
                    f"unresolved upstream for {port.name}",
                )
                continue
            avail_on_up = cte_available.get(up_c, {})
            if src_pair in avail_on_up:
                col = avail_on_up[src_pair]
            elif loc is not None:
                col = loc[1]
            else:
                col = _sql_ident(conn.from_field)
            cte_cols = streams_by_cte.setdefault(up_c, {})
            if port.name in cte_cols:
                _block(
                    f"Union '{node.instance_name}' receives multiple connectors from "
                    f"upstream CTE '{up_c}' to port '{port.name}' without distinct input "
                    "groups; cannot split into separate UNION ALL branches safely.",
                    f"multiple streams from {up_c} without input groups",
                )
                continue
            cte_cols[port.name] = col
            types_by_cte.setdefault(up_c, {})[port.name] = typeflow.incoming_info(
                src_pair, port.datatype
            )
        return (
            [
                _UnionStream(
                    group_name=up_c,
                    upstream_cte=up_c,
                    col_map=cmap,
                    type_map=types_by_cte.get(up_c, {}),
                )
                for up_c, cmap in streams_by_cte.items()
            ],
            node_blockers,
        )

    conn_by_in_port: dict[str, tuple[str, str]] = {}
    conns_by_group: dict[str, dict[str, tuple[str, str]]] = {}
    for conn in raw_conns:
        matched_in = in_ports_by_name.get(conn.to_field)
        if matched_in:
            if len(matched_in) > 1:
                _block(
                    f"Union '{node.instance_name}' defines multiple INPUT ports named "
                    f"'{conn.to_field}'; cannot resolve incoming connector unambiguously.",
                    f"ambiguous input port {conn.to_field}",
                )
                continue
            port = matched_in[0]
        else:
            non_in_port = non_in_ports_by_name.get(conn.to_field)
            if non_in_port is not None:
                _block(
                    f"Union '{node.instance_name}' receives connector into non-INPUT port "
                    f"'{conn.to_field}' ({non_in_port.port_type}).",
                    f"non-input target port {conn.to_field}",
                )
                continue
            _block(
                f"Union '{node.instance_name}' receives connector to unknown port "
                f"'{conn.to_field}'.",
                f"unknown port {conn.to_field}",
            )
            continue
        if port.name in conn_by_in_port:
            _block(
                f"Union '{node.instance_name}' input port '{port.name}' receives multiple "
                "incoming connectors.",
                f"duplicate connector on {port.name}",
            )
            continue
        conn_by_in_port[port.name] = (conn.from_instance, conn.from_field)
        if not port.group_name:
            _block(
                f"Union '{node.instance_name}' input port '{port.name}' has no GROUP "
                "assignment.",
                f"missing group on {port.name}",
            )
            continue
        if port.group_name in declared_output_groups:
            _block(
                f"Union '{node.instance_name}' input port '{port.name}' belongs to OUTPUT "
                f"group '{port.group_name}'.",
                f"input port {port.name} in output group",
            )
            continue
        conns_by_group.setdefault(port.group_name, {})[port.name] = (
            conn.from_instance,
            conn.from_field,
        )

    all_input_groups: list[str] = list(declared_input_groups)
    for p in in_ports:
        if (
            p.group_name
            and p.group_name not in declared_output_groups
            and p.group_name not in all_input_groups
        ):
            all_input_groups.append(p.group_name)

    def _group_sort_key(item: tuple[int, str]) -> tuple[int, int, int]:
        idx, grp_name = item
        raw_ord = node.attributes.get(f"group_order:{grp_name}", "").strip()
        try:
            return (0, int(raw_ord), idx)
        except ValueError:
            return (1, 0, idx)

    ordered_groups = [g for _, g in sorted(enumerate(all_input_groups), key=_group_sort_key)]

    has_any_ref_field = any(p.ref_field for p in in_ports)
    out_names_lower = set(out_by_lower)
    suffix_safe = (not has_any_ref_field) and not any(
        (base := name.rstrip("0123456789")) != name and base in out_names_lower
        for name in out_names_lower
    )

    streams: list[_UnionStream] = []
    for grp_name in ordered_groups:
        grp_conns = conns_by_group.get(grp_name)
        if not grp_conns:
            continue

        grp_in_ports = [p for p in in_ports if p.group_name == grp_name]
        out_to_in: dict[str, PortIR] = {}
        unmapped_out: dict[str, str] = {}
        grp_blockers: list[str] = []

        def _block_group(
            detail: str, short: str, *, _bucket: list[str] = grp_blockers
        ) -> None:
            diagnostics.append(
                ConversionDiagnostic.from_code(
                    "INF-GEN-006",
                    source_artifact=source_artifact,
                    node_name=node.instance_name,
                    message=f"Blocked for review: {detail}",
                )
            )
            _bucket.append(short)

        for inp in grp_in_ports:
            matched_out: PortIR | None = None
            if inp.ref_field:
                matched_out = out_by_lower.get(inp.ref_field.lower())
                if matched_out is None:
                    _block_group(
                        f"Union '{node.instance_name}' group '{grp_name}' input port "
                        f"'{inp.name}' references unknown output port '{inp.ref_field}' "
                        "via FIELDDEPENDENCY.",
                        f"unknown output port {inp.ref_field} for {inp.name}",
                    )
                    continue
            elif has_any_ref_field:
                _block_group(
                    f"Union '{node.instance_name}' group '{grp_name}' input port "
                    f"'{inp.name}' is missing a FIELDDEPENDENCY mapping.",
                    f"missing FIELDDEPENDENCY for {inp.name}",
                )
                continue
            else:
                matched_out = out_by_lower.get(inp.name.lower())
                if matched_out is None and suffix_safe:
                    stripped = inp.name.rstrip("0123456789").lower()
                    if stripped and stripped != inp.name.lower():
                        matched_out = out_by_lower.get(stripped)
                if matched_out is None:
                    _block_group(
                        f"Union '{node.instance_name}' group '{grp_name}' input port "
                        f"'{inp.name}' has no FIELDDEPENDENCY mapping to an output port.",
                        f"unmapped input port {inp.name}",
                    )
                    continue

            if matched_out.name in out_to_in:
                prev = out_to_in[matched_out.name]
                _block_group(
                    f"Union '{node.instance_name}' group '{grp_name}' maps multiple input "
                    f"ports ('{prev.name}', '{inp.name}') to output port '{matched_out.name}'.",
                    f"ambiguous mapping to {matched_out.name}",
                )
                unmapped_out[matched_out.name] = (
                    f"ambiguous input ports {prev.name}, {inp.name} in {grp_name}"
                )
                continue
            out_to_in[matched_out.name] = inp

        for out_p in out_ports:
            if out_p.name not in out_to_in and out_p.name not in unmapped_out:
                _block_group(
                    f"Union '{node.instance_name}' group '{grp_name}' has no input port "
                    f"mapped to output port '{out_p.name}'.",
                    f"missing mapping for {out_p.name} in {grp_name}",
                )
                unmapped_out[out_p.name] = f"no input port mapped in {grp_name}"

        src_pairs = list(grp_conns.values())
        cand_ctes: list[str] = []
        for src_pair in src_pairs:
            loc = port_locations.get(src_pair)
            c = loc[0] if loc and loc[0] else instance_cte.get(src_pair[0], "")
            if c and c not in cand_ctes:
                cand_ctes.append(c)

        up_cte = ""
        upstream_invalid = False
        if not cand_ctes:
            _block_group(
                f"Union '{node.instance_name}' group '{grp_name}' has no resolved upstream CTE.",
                f"unresolved upstream CTE for {grp_name}",
            )
            upstream_invalid = True
        elif len(cand_ctes) == 1:
            up_cte = cand_ctes[0]
        else:
            ordered_cands = sorted(cand_ctes, key=lambda c: cte_order.get(c, -1), reverse=True)
            covering = next(
                (
                    c
                    for c in ordered_cands
                    if all(sp in cte_available.get(c, {}) for sp in src_pairs)
                ),
                None,
            )
            if covering is not None:
                up_cte = covering
            else:
                ctes_desc = ", ".join(sorted(cand_ctes))
                _block_group(
                    f"Union '{node.instance_name}' group '{grp_name}' combines ports from "
                    f"multiple upstream streams ({ctes_desc}) that cannot be projected "
                    "in one SELECT.",
                    f"mixed upstream streams ({ctes_desc}) in {grp_name}",
                )
                upstream_invalid = True

        avail_on_up = cte_available.get(up_cte, {}) if up_cte else {}
        col_map: dict[str, str] = {}
        type_map: dict[str, ValueInfo] = {}
        in_port_map: dict[str, PortIR] = {}
        for out_p in out_ports:
            inp = out_to_in.get(out_p.name)
            if inp is None:
                continue
            in_port_map[out_p.name] = inp
            src_pair = grp_conns.get(inp.name)
            if src_pair is None:
                continue
            if src_pair in avail_on_up:
                col = avail_on_up[src_pair]
            elif src_pair in port_locations:
                col = port_locations[src_pair][1]
            else:
                col = _sql_ident(src_pair[1])
            col_map[out_p.name] = col
            type_map[out_p.name] = typeflow.incoming_info(src_pair, inp.datatype)

        streams.append(
            _UnionStream(
                group_name=grp_name,
                upstream_cte=up_cte,
                col_map=col_map,
                type_map=type_map,
                in_port_map=in_port_map,
                unmapped_out_ports=unmapped_out,
                upstream_invalid=upstream_invalid,
                blocker_reason="; ".join(grp_blockers) if grp_blockers else None,
            )
        )

    return streams, node_blockers


def _lower_union_node(
    node: NodeIR,
    *,
    cte_name: str,
    group_streams: list[_UnionStream],
    node_blockers: list[str],
    typeflow: MappingTypeFlow,
    target_dialect: str,
    datatype_overrides: dict[str, str] | None,
    source_artifact: str,
    diagnostics: list[ConversionDiagnostic],
) -> tuple[CteBlock, dict[str, str]]:
    """Lower Union transformation to UNION ALL with aligned columns and explicit CASTs."""
    out_ports = [p for p in node.ports if p.port_type in ("OUTPUT", "INPUT/OUTPUT")]
    output_col_map = {p.name: _sql_ident(p.name) for p in out_ports}
    branch_infos: dict[str, list[ValueInfo]] = {p.name: [] for p in out_ports}
    empty_from = (
        "\nfrom dual\nwhere 1 = 0"
        if normalize_dialect(target_dialect) == "oracle"
        else "\nwhere 1 = 0"
    )

    all_blockers = list(node_blockers)
    branches: list[str] = []
    for stream in group_streams:
        if stream.blocker_reason:
            all_blockers.append(stream.blocker_reason)
        projs: list[str] = []
        for p in out_ports:
            target_type = _mapped_type_or_block(
                p,
                target_dialect,
                datatype_overrides,
                source_artifact=source_artifact,
                node_name=node.instance_name,
                diagnostics=diagnostics,
            )
            if target_type is None:
                projs.append(
                    "null /* TODO(inf2dbt): INF-GEN-006 unmapped datatype "
                    f"{escaping.sql_comment(p.name)} */"
                    f" as {_sql_ident(p.name)}"
                )
                continue
            if stream.upstream_invalid:
                reason = stream.blocker_reason or f"unresolved stream {stream.group_name}"
                projs.append(
                    f"cast(null as {target_type}) /* TODO(inf2dbt): INF-GEN-006 "
                    f"{escaping.sql_comment(reason[:120])} */ as {_sql_ident(p.name)}"
                )
                branch_infos[p.name].append(ValueInfo(classify_datatype(p.datatype)))
                continue
            if p.name in stream.unmapped_out_ports:
                reason = stream.unmapped_out_ports[p.name]
                projs.append(
                    f"cast(null as {target_type}) /* TODO(inf2dbt): INF-GEN-006 "
                    f"{escaping.sql_comment(reason[:120])} */ as {_sql_ident(p.name)}"
                )
                branch_infos[p.name].append(ValueInfo(classify_datatype(p.datatype)))
                continue

            src_col = stream.col_map.get(p.name, "NULL")
            up_info = stream.type_map.get(p.name, ValueInfo(ValueType.NULL))
            checked_col = src_col
            cur_info = up_info
            inp = stream.in_port_map.get(p.name)
            if (
                inp is not None
                and src_col != "NULL"
                and classify_datatype(inp.datatype) != classify_datatype(p.datatype)
            ):
                checked_col, cur_info = typeflow.check_port_handoff(
                    inp,
                    up_info,
                    src_col,
                    node_name=node.instance_name,
                    diagnostics=diagnostics,
                )
            if "TODO(inf2dbt)" not in checked_col:
                checked_col, out_info = typeflow.check_port_handoff(
                    p,
                    cur_info,
                    checked_col,
                    node_name=node.instance_name,
                    diagnostics=diagnostics,
                )
            else:
                out_info = ValueInfo(classify_datatype(p.datatype))
            branch_infos[p.name].append(out_info)
            if "TODO(inf2dbt)" in checked_col:
                projs.append(f"{checked_col} as {_sql_ident(p.name)}")
            else:
                projs.append(f"cast({checked_col} as {target_type}) as {_sql_ident(p.name)}")
        from_clause = (
            empty_from
            if (stream.upstream_invalid or not stream.upstream_cte)
            else f"\nfrom {stream.upstream_cte}"
        )
        branches.append("select\n    " + ",\n    ".join(projs) + from_clause)

    for p in out_ports:
        decl = ValueInfo(classify_datatype(p.datatype))
        combined = combine_branch_types(branch_infos[p.name]) if branch_infos[p.name] else decl
        eff_kind = decl.kind if decl.kind != ValueType.UNKNOWN else combined.kind
        typeflow.set_port(
            node.instance_name, p.name, ValueInfo(eff_kind, is_run_id=combined.is_run_id)
        )

    if branches:
        sql = "\nunion all\n".join(branches)
    else:
        if not all_blockers:
            diagnostics.append(
                ConversionDiagnostic.from_code(
                    "INF-GEN-006",
                    source_artifact=source_artifact,
                    node_name=node.instance_name,
                    message=(
                        f"Blocked for review: Union '{node.instance_name}' has no connected "
                        "input groups."
                    ),
                )
            )
            all_blockers.append(f"union {node.instance_name} has no connected streams")
        empty_projs: list[str] = []
        for p in out_ports:
            target_type = _mapped_type_or_block(
                p,
                target_dialect,
                datatype_overrides,
                source_artifact=source_artifact,
                node_name=node.instance_name,
                diagnostics=diagnostics,
            )
            if target_type is None:
                empty_projs.append(
                    "null /* TODO(inf2dbt): INF-GEN-006 unmapped datatype "
                    f"{escaping.sql_comment(p.name)} */"
                    f" as {_sql_ident(p.name)}"
                )
            else:
                empty_projs.append(
                    f"cast(null as {target_type}) /* TODO(inf2dbt): INF-GEN-006 "
                    f"{escaping.sql_comment(all_blockers[0][:120])} */ as {_sql_ident(p.name)}"
                )
        if not empty_projs:
            empty_projs = [
                f"1 /* TODO(inf2dbt): INF-GEN-006 "
                f"{escaping.sql_comment(all_blockers[0][:120])} */ as empty_union"
            ]
        sql = "select\n    " + ",\n    ".join(empty_projs) + empty_from

    comment = f"Union {node.instance_name}"
    if all_blockers:
        comment += f" TODO(inf2dbt): INF-GEN-006 {all_blockers[0][:120]}"
    return CteBlock(name=cte_name, sql=sql, comment=comment), output_col_map


def _multi_source_qualifier_sql(
    mapping: MappingIR,
    node: NodeIR,
    *,
    assoc_sources: list[str],
    conns_in: dict[str, tuple[str, str]],
    nodes_by_name: dict[str, NodeIR],
    typeflow: MappingTypeFlow,
    src_ref: Any,
    source_dialect: str,
    target_dialect: str,
    diagnostics: list[ConversionDiagnostic],
) -> str:
    """Lower a Source Qualifier over several sources with its User Defined Join and filter.

    Sources are aliased by table name, because the join and filter are native SQL written
    against table names. A condition that cannot be transpiled exactly blocks the mapping.
    """
    inst = node.instance_name
    aliases: dict[str, str] = {}
    is_raw_src: dict[str, bool] = {}
    from_items: list[str] = []
    col_types: dict[tuple[str | None, str], ValueInfo] = {}
    col_renames: dict[tuple[str | None, str], str] = {}
    unqualified_rename_counts: Counter[str] = Counter()
    unqualified_renames: dict[str, str] = {}
    join_and_filter = (
        f"{node.attributes.get('User Defined Join', '')} {node.attributes.get('Source Filter', '')}"
    )
    for src_inst in assoc_sources:
        src_node = nodes_by_name.get(src_inst)
        if src_node is None:
            diagnostics.append(
                _blocker(mapping, inst, f"associated source '{src_inst}' not found.")
            )
            continue
        src_ov = resolve_source_override(mapping, src_node)
        if src_ov.has_table_override and re.search(
            rf"\b{re.escape(src_ov.effective_table)}\s*\.", join_and_filter, re.I
        ):
            alias = _sql_ident(src_ov.effective_table)
        else:
            alias = _sql_ident(src_node.transformation_name)
        aliases[src_inst] = alias
        ref_expr = src_ref(src_node)
        raw_source = "{{ source(" in ref_expr
        is_raw_src[src_inst] = raw_source
        from_items.append(f"{ref_expr} {alias}")
        for sp in src_node.ports:
            sp_info = typeflow.get_port(src_inst, sp.name, sp.datatype)
            col_types[(alias.lower(), _sql_ident(sp.name).lower())] = sp_info
            col_types.setdefault((alias.lower(), sp.name.lower()), sp_info)
            if not raw_source and _needs_physical_quoting(sp.name):
                staged = _sql_ident(sp.name)
                col_renames[(alias.lower(), sp.name.lower())] = staged
                unqualified_rename_counts[sp.name.lower()] += 1
                unqualified_renames[sp.name.lower()] = staged
    for cname, cnt in unqualified_rename_counts.items():
        if cnt == 1:
            col_renames[(None, cname)] = unqualified_renames[cname]

    cols: list[str] = []
    for p in node.ports:
        src_pair = conns_in.get(p.name)
        alias = _sql_ident(p.name)
        if src_pair is None or src_pair[0] not in aliases:
            str_type = map_informatica_datatype("string", target_dialect)
            cols.append(
                f"cast(null as {str_type}) /* TODO(inf2dbt): INF-GEN-006 "
                f"{escaping.sql_comment(alias)} */ as {alias}"
            )
            diagnostics.append(
                _blocker(mapping, inst, f"Source Qualifier port '{p.name}' has no source column.")
            )
            typeflow.set_port(inst, p.name, ValueInfo(classify_datatype(p.datatype)))
            continue
        up_info = typeflow.incoming_info(src_pair, p.datatype)
        src_col_expr = (
            _source_col_ref(src_pair[1], target_dialect)
            if is_raw_src.get(src_pair[0], False)
            else _sql_ident(src_pair[1])
        )
        src_col = f"{aliases[src_pair[0]]}.{src_col_expr}"
        checked_col, out_info = typeflow.check_port_handoff(
            p,
            up_info,
            src_col,
            node_name=inst,
            diagnostics=diagnostics,
        )
        typeflow.set_port(inst, p.name, out_info)
        cols.append(f"{checked_col} as {alias}")

    conditions: list[str] = []
    user_join = node.attributes.get("User Defined Join", "").strip()
    src_filter = node.attributes.get("Source Filter", "").strip()
    for label, raw in (("User Defined Join", user_join), ("Source Filter", src_filter)):
        if not raw:
            continue
        cond, problem = _native_sql_condition(
            raw,
            source_dialect=source_dialect,
            target_dialect=target_dialect,
            col_types=col_types,
            col_renames=col_renames or None,
        )
        if cond is None:
            diagnostics.append(
                _blocker(
                    mapping,
                    inst,
                    f"{label} '{raw[:160]}' {problem or 'cannot be transpiled exactly'} "
                    "(for example Oracle (+) outer joins); rewrite it as ANSI SQL.",
                )
            )
            conditions.append("1 = 0 /* TODO(inf2dbt): INF-GEN-006 untranslated join */")
        else:
            checked = typeflow.check_condition(
                cond,
                raw,
                where=f"Source Qualifier {inst} {label}",
                col_types=col_types,
                node_name=inst,
                diagnostics=diagnostics,
            )
            conditions.append(f"({checked})")

    if len(from_items) > 1 and not user_join:
        diagnostics.append(
            _blocker(
                mapping,
                inst,
                f"Source Qualifier joins {len(from_items)} sources without a User Defined "
                "Join; the key-based default join must be confirmed.",
            )
        )
        conditions.append("1 = 0 /* TODO(inf2dbt): INF-GEN-006 default join */")

    distinct = node.attributes.get("Select Distinct", "NO").strip().upper() == "YES"
    sql = ("select distinct" if distinct else "select") + "\n    " + ",\n    ".join(cols or ["*"])
    sql += "\nfrom " + ",\n    ".join(from_items)
    if conditions:
        sql += "\nwhere " + "\n  and ".join(conditions)
    return sql


@dataclass(frozen=True)
class _SharedIntermediatePlan:
    """Shared upstream transformation subgraph extracted once for multi-target fan-out."""

    model_name: str
    shared_nodes: list[str]
    shared_node_set: frozenset[str]
    export_map: dict[tuple[str, str], str]


def _plan_shared_intermediate(
    mapping: MappingIR,
    mart_models: list[ProposedModel],
    int_pm: ProposedModel | None,
) -> _SharedIntermediatePlan | None:
    """Compute a single-sink shared upstream subgraph for multi-target fan-out mappings."""
    if int_pm is None or len(mart_models) < 2:
        return None
    nodes_by_name = {n.instance_name: n for n in mapping.nodes}
    target_nodes = [
        nodes_by_name[pm.target_instance]
        for pm in mart_models
        if pm.target_instance and pm.target_instance in nodes_by_name
    ]
    if len(target_nodes) < 2:
        return None

    graph = MappingGraph.from_mapping(mapping)
    topo_order, _ = graph.topological_order()
    anc_per_tgt = {
        t.instance_name: _collect_ancestors(graph, t.instance_name) for t in target_nodes
    }
    common_all = set.intersection(*anc_per_tgt.values())

    routers_in_common = {
        n for n in common_all if n in nodes_by_name and nodes_by_name[n].node_type == "Router"
    }
    excluded_after_router: set[str] = set(routers_in_common)
    if routers_in_common:
        for n in common_all:
            if _collect_ancestors(graph, n) & routers_in_common:
                excluded_after_router.add(n)

    shared_nodes = [
        n
        for n in topo_order
        if n in common_all
        and n not in excluded_after_router
        and n in nodes_by_name
        and nodes_by_name[n].node_type != "Source Definition"
    ]
    if not shared_nodes:
        return None

    shared_set = frozenset(shared_nodes)
    sinks = [
        n for n in shared_nodes if not any(dst in shared_set for dst in graph.outgoing.get(n, ()))
    ]
    if len(sinks) != 1:
        return None

    boundary_pairs: list[tuple[str, str]] = []
    seen_pairs: set[tuple[str, str]] = set()
    for conn in mapping.connectors:
        if conn.from_instance in shared_set and conn.to_instance not in shared_set:
            pair = (conn.from_instance, conn.from_field)
            if pair not in seen_pairs:
                seen_pairs.add(pair)
                boundary_pairs.append(pair)
    if not boundary_pairs:
        return None

    base_counts: dict[str, int] = {}
    for _, field_name in boundary_pairs:
        base = _sql_ident(field_name)
        base_counts[base] = base_counts.get(base, 0) + 1

    export_map: dict[tuple[str, str], str] = {}
    used_exports: set[str] = set()
    for inst_name, field_name in boundary_pairs:
        base = _sql_ident(field_name)
        cand = base if base_counts[base] == 1 else _sql_ident(f"{inst_name}__{field_name}")
        if cand in used_exports:
            idx = 2
            while f"{cand}_{idx}" in used_exports:
                idx += 1
            cand = f"{cand}_{idx}"
        used_exports.add(cand)
        export_map[(inst_name, field_name)] = cand

    return _SharedIntermediatePlan(
        model_name=int_pm.model_name,
        shared_nodes=shared_nodes,
        shared_node_set=shared_set,
        export_map=export_map,
    )


@dataclass
class _ResolvedMappletPlan:
    """Resolved lowering plan for one Mapplet node instance (shared model or macro)."""

    mapplet_name: str
    folder_name: str
    proposed: ProposedModel | None
    classification: MappletClassification
    kind: Literal["model", "macro", "unsupported"]
    target_name: str
    arg_names: dict[str, str] = field(default_factory=dict)
    input_ports: list[PortIR] = field(default_factory=list)
    output_ports: list[PortIR] = field(default_factory=list)
    blockers: list[str] = field(default_factory=list)


_MPLT_INPUT_CTE_SENTINEL = "infa_mplt_input_cte_s"
_MPLT_PT_PAIR = ("__mplt_pt__", "__mplt_pt__")
_MPLT_PT_INIT_SENTINEL = "infa_mplt_pt_init_s"
_MPLT_PT_COL_SENTINEL = "infa_mplt_pt_col_s"
_MPLT_PT_FINAL_SENTINEL = "infa_mplt_pt_final_s"


def _load_project_mapplets(project_config: ProjectConfig) -> list[MappletIR]:
    if project_config.mapplets:
        return list(project_config.mapplets)
    if project_config.ir_dir and (project_config.ir_dir / "mapplets").is_dir():
        return load_ir_mapplets(project_config.ir_dir)
    return []


def _find_proposed_for_mapplet(
    mp_name: str,
    mp_folder: str,
    proposal: HierarchyProposal,
    project_config: ProjectConfig,
    collisions: set[str],
    hash_collisions: set[tuple[str, str]] = frozenset(),
) -> ProposedModel | None:
    ov = project_config.overrides
    folder_prefix = mp_folder if mp_name.lower() in collisions else None
    disambig_hash = (mp_folder.lower(), mp_name.lower()) in hash_collisions
    candidates: list[str] = []
    for k in ("model", "macro"):
        default_n = mapplet_default_model_name(
            mp_name, kind=k, folder_prefix=folder_prefix, disambiguate_hash=disambig_hash
        )
        candidates.append(ov.model_name_overrides.get(default_n, default_n))
        if default_n not in candidates:
            candidates.append(default_n)
    legacy = f"int_mplt_{slugify(mp_name)}"
    candidates.append(ov.model_name_overrides.get(legacy, legacy))
    if legacy not in candidates:
        candidates.append(legacy)

    by_name = {pm.model_name.lower(): pm for pm in proposal.models}
    for cand in candidates:
        pm = by_name.get(cand.lower())
        if pm is not None:
            return pm
    for pm in proposal.models:
        if "shared_mapplet" in pm.tags and mp_name.lower() in pm.rationale.lower():
            return pm
    return None


def _resolve_mapplet_plans(
    mapping_ir: MappingIR,
    proposal: HierarchyProposal,
    mapplets: Sequence[MappletIR],
    project_config: ProjectConfig,
) -> tuple[dict[str, _ResolvedMappletPlan], dict[str, _ResolvedMappletPlan]]:
    """Build per-instance and per-proposed-model mapplet lowering plans for `mapping_ir`."""
    lookup = resolve_mapplet_lookup(mapplets)
    collisions = mapplet_name_collisions(mapplets)
    hash_collisions = mapplet_hash_collisions(mapplets)
    by_instance: dict[str, _ResolvedMappletPlan] = {}
    by_model_name: dict[str, _ResolvedMappletPlan] = {}

    for node in mapping_ir.nodes:
        if node.node_type != "Mapplet":
            continue
        mp_name = node.transformation_name
        mp_folder = node.attributes.get("mapplet_folder", mapping_ir.folder_name)
        mp_ir = find_mapplet_ir(mp_name, mp_folder, lookup)
        proposed = _find_proposed_for_mapplet(
            mp_name, mp_folder, proposal, project_config, collisions, hash_collisions
        )
        cls = classify_mapplet(
            mp_ir,
            [mapping_ir],
            mapplet_name=mp_name,
            folder_name=mp_folder,
            overrides=project_config.overrides,
        )
        folder_prefix = mp_folder if mp_name.lower() in collisions else None
        disambig_hash = (mp_folder.lower(), mp_name.lower()) in hash_collisions
        input_ports = list(cls.input_node.ports) if cls.input_node is not None else []
        output_ports = list(cls.output_node.ports) if cls.output_node is not None else []
        arg_names = mapplet_macro_arg_names(cls.input_node)

        kind: Literal["model", "macro", "unsupported"] = cls.kind
        target_name = ""
        blockers = list(cls.blockers)

        if cls.kind != "unsupported":
            if proposed is None:
                kind = "unsupported"
                blockers.append(
                    f"Shared mapplet '{mp_name}' is not listed in the approved proposal; "
                    "re-run propose with mapplet IRs so a shared model or macro is planned."
                )
            elif proposed.layer == "macros":
                if cls.mode == "source_model":
                    kind = "unsupported"
                    blockers.append(
                        f"Source-bearing mapplet '{mp_name}' has no Input Transformation and "
                        "cannot be lowered as a macro; use layer 'intermediate'."
                    )
                else:
                    kind = "macro"
                    target_name = safe_macro_name(proposed.model_name)
            else:
                if cls.mode == "source_model":
                    kind = "model"
                    target_name = proposed.model_name
                else:
                    binding, reason = caller_canonical_source_binding(
                        mapping_ir, node, overrides=project_config.overrides
                    )
                    if binding is None:
                        kind = "unsupported"
                        blockers.append(
                            f"Input-driven mapplet '{mp_name}' cannot be lowered as shared "
                            f"dbt model '{proposed.model_name}' ({reason}); use layer 'macros'."
                        )
                    elif (
                        proposed.upstream_refs
                        and binding.staging_model_name not in proposed.upstream_refs
                    ):
                        kind = "unsupported"
                        blockers.append(
                            f"Mapplet '{mp_name}' in '{mapping_ir.mapping_name}' reads "
                            f"'{binding.staging_model_name}', which does not match shared model "
                            f"'{proposed.model_name}' upstream_refs {proposed.upstream_refs}; "
                            "use layer 'macros' for mapplets shared across differing sources."
                        )
                    else:
                        cls.mode = "shared_source_model"
                        cls.kind = "model"
                        cls.canonical_source = binding
                        kind = "model"
                        target_name = proposed.model_name
        else:
            target_name = (
                proposed.model_name
                if proposed is not None
                else mapplet_default_model_name(
                    mp_name,
                    kind="model",
                    folder_prefix=folder_prefix,
                    disambiguate_hash=disambig_hash,
                )
            )

        plan = _ResolvedMappletPlan(
            mapplet_name=mp_name,
            folder_name=mp_folder,
            proposed=proposed,
            classification=cls,
            kind=kind,
            target_name=target_name,
            arg_names=arg_names,
            input_ports=input_ports,
            output_ports=output_ports,
            blockers=blockers,
        )
        by_instance[node.instance_name] = plan
        if proposed is not None and proposed.model_name not in by_model_name:
            by_model_name[proposed.model_name] = plan

    return by_instance, by_model_name


def _prune_shared_source_mapplet_ancestors(
    mapping: MappingIR,
    branch_nodes: list[str],
    terminal_instances: set[str],
    mapplet_plans: Mapping[str, _ResolvedMappletPlan],
) -> list[str]:
    """Drop upstream-only Source/SQ nodes whose sole consumer is a shared_source_model mapplet."""
    shared_src_mplt_insts = {
        inst
        for inst in branch_nodes
        if inst in mapplet_plans
        and mapplet_plans[inst].kind == "model"
        and mapplet_plans[inst].classification.mode == "shared_source_model"
    }
    if not shared_src_mplt_insts:
        return branch_nodes
    branch_set = set(branch_nodes) | terminal_instances
    outgoing_in_branch: dict[str, set[str]] = {}
    for c in mapping.connectors:
        if c.from_instance in branch_set and c.to_instance in branch_set:
            outgoing_in_branch.setdefault(c.from_instance, set()).add(c.to_instance)

    pruned: set[str] = set()
    changed = True
    while changed:
        changed = False
        for inst in branch_nodes:
            if inst in pruned or inst in shared_src_mplt_insts:
                continue
            outs = outgoing_in_branch.get(inst, set())
            if outs and outs.issubset(shared_src_mplt_insts | pruned):
                pruned.add(inst)
                changed = True
    return [n for n in branch_nodes if n not in pruned]


def _typed_null_sql(
    port: PortIR,
    target_dialect: str,
    datatype_overrides: dict[str, str],
) -> str:
    if not port.datatype:
        return "null"
    try:
        mapped = map_informatica_datatype(
            port.datatype,
            target_dialect,
            precision=port.precision,
            scale=port.scale,
            datatype_overrides=datatype_overrides,
        )
    except UnknownDatatypeError:
        return "null"
    return f"cast(null as {mapped})"


_PASSTHROUGH_NODE_LOWERERS = {
    "Expression": _lower_expression_node,
    "Filter": _lower_filter_node,
    "Sorter": _lower_sorter_node,
}


@dataclass(frozen=True)
class _InitialChainState:
    ctes: list[CteBlock]
    port_locations: dict[tuple[str, str], tuple[str, str]]
    cte_available: dict[str, dict[tuple[str, str], str]]
    stream_cte: str
    cte_prefix: str = ""


def _lower_scoped_node_chain(
    synth: MappingIR,
    chain_nodes: list[str],
    nodes_by_name: dict[str, NodeIR],
    incoming_conns: dict[str, dict[str, tuple[str, str]]],
    router_active_groups: dict[str, set[str]],
    needed_after: list[set[tuple[str, str]]],
    *,
    src_ref: Callable[[NodeIR], str],
    target_dialect: str,
    project_config: ProjectConfig,
    diagnostics: list[ConversionDiagnostic],
    typeflow: MappingTypeFlow,
    initial: _InitialChainState,
) -> tuple[
    list[CteBlock],
    dict[tuple[str, str], tuple[str, str]],
    dict[str, dict[tuple[str, str], str]],
    str,
]:
    mp_str_vars = _STRING_VARS.get() | string_var_names(synth)
    mp_var_types = {
        **(_VAR_TYPES.get() or {}),
        **{
            v.name.lstrip("$").lower(): ValueInfo(classify_datatype(v.datatype))
            for v in synth.variables
        },
    }
    sv_tok = _STRING_VARS.set(mp_str_vars)
    vt_tok = _VAR_TYPES.set(mp_var_types)
    try:
        return _lower_node_chain(
            synth,
            chain_nodes,
            nodes_by_name,
            incoming_conns,
            router_active_groups,
            needed_after,
            src_ref=src_ref,
            target_dialect=target_dialect,
            project_config=project_config,
            diagnostics=diagnostics,
            typeflow=typeflow,
            initial_ctes=initial.ctes,
            initial_port_locations=initial.port_locations,
            initial_cte_available=initial.cte_available,
            initial_stream_cte=initial.stream_cte,
            cte_prefix=initial.cte_prefix,
            # A macro caller may rely on one output row per input row.
            skip_null_input_rows=False,
        )
    finally:
        _VAR_TYPES.reset(vt_tok)
        _STRING_VARS.reset(sv_tok)


def _collect_intermediate_stg_via(
    upstream_refs: Iterable[str],
    models_by_name: Mapping[str, ProposedModel],
    stg_via: dict[str, str],
) -> None:
    for up in upstream_refs:
        int_pm = models_by_name.get(up)
        if (
            int_pm is not None
            and int_pm.layer == "intermediate"
            and len(int_pm.upstream_refs) == 1
            and "shared_mapplet" not in int_pm.tags
            and not int_pm.model_name.startswith("int_mplt_")
        ):
            stg_via[int_pm.upstream_refs[0]] = int_pm.model_name


def _make_src_ref_resolver(
    proposal: HierarchyProposal,
    mapping: MappingIR,
    project_config: ProjectConfig,
    stg_via: Mapping[str, str],
) -> Callable[[NodeIR], str]:
    def _src_ref(src_node: NodeIR) -> str:
        expr, _ = _source_model_ref(
            src_node,
            proposal,
            mapping.folder_name,
            mapping=mapping,
            schema_mappings=project_config.overrides.schema_mappings,
        )
        for stg_name, int_name in stg_via.items():
            expr = expr.replace(ref_call(stg_name), ref_call(int_name))
        return expr

    return _src_ref


def _index_incoming_connectors(
    connectors: Iterable[ConnectorIR],
    target_instances: Collection[str],
) -> tuple[dict[str, dict[str, tuple[str, str]]], dict[str, list[tuple[str, str]]]]:
    incoming_conns: dict[str, dict[str, tuple[str, str]]] = {}
    incoming_pairs: dict[str, list[tuple[str, str]]] = {}
    for conn in connectors:
        if conn.to_instance in target_instances:
            pair = (conn.from_instance, conn.from_field)
            incoming_conns.setdefault(conn.to_instance, {})[conn.to_field] = pair
            incoming_pairs.setdefault(conn.to_instance, []).append(pair)
    return incoming_conns, incoming_pairs


def _lower_node_chain(
    mapping: MappingIR,
    branch_nodes: list[str],
    nodes_by_name: dict[str, NodeIR],
    incoming_conns: dict[str, dict[str, tuple[str, str]]],
    router_active_groups: dict[str, set[str]],
    needed_after: list[set[tuple[str, str]]],
    *,
    src_ref: Any,
    target_dialect: str,
    project_config: ProjectConfig,
    diagnostics: list[ConversionDiagnostic],
    typeflow: MappingTypeFlow,
    initial_ctes: list[CteBlock] | None = None,
    initial_port_locations: dict[tuple[str, str], tuple[str, str]] | None = None,
    initial_cte_available: dict[str, dict[tuple[str, str], str]] | None = None,
    initial_stream_cte: str | None = None,
    reported_source_blockers: set[str] | None = None,
    mapplet_plans: Mapping[str, _ResolvedMappletPlan] | None = None,
    cte_prefix: str = "",
    skip_null_input_rows: bool = True,
    own_table: OwnTable | None = None,
) -> tuple[
    list[CteBlock],
    dict[tuple[str, str], tuple[str, str]],
    dict[str, dict[tuple[str, str], str]],
    str | None,
]:
    """Lower a topologically ordered sequence of mapping nodes into chained CTE blocks."""
    ctes: list[CteBlock] = list(initial_ctes or [])
    port_locations: dict[tuple[str, str], tuple[str, str]] = dict(initial_port_locations or {})
    instance_cte: dict[str, str] = {}
    current_stream_cte: str | None = initial_stream_cte
    cte_available: dict[str, dict[tuple[str, str], str]] = {
        k: dict(v) for k, v in (initial_cte_available or {}).items()
    }
    source_dialect = mapping.source_db_types[0] if mapping.source_db_types else "oracle"
    used_cte_names: set[str] = {c.name for c in ctes}

    def _unique_cte(base: str) -> str:
        raw = f"{cte_prefix}{base}" if cte_prefix else base
        cand = _sql_ident(raw)
        if cand not in used_cte_names:
            used_cte_names.add(cand)
            return cand
        idx = 2
        while f"{cand}_{idx}" in used_cte_names:
            idx += 1
        final = f"{cand}_{idx}"
        used_cte_names.add(final)
        return final

    _src_ref = src_ref
    for node_idx, inst_name in enumerate(branch_nodes):
        node = nodes_by_name[inst_name]
        ntype = node.node_type
        conns_in = incoming_conns.get(inst_name, {})
        needed_later = needed_after[node_idx + 1]

        if ntype == "Source Definition":
            continue

        if ntype in SEQUENCE_TYPES and own_table is not None and inst_name in own_table.sequences:
            # The transformation that reads NEXTVAL numbers its input rows.
            continue

        if ntype in SEQUENCE_TYPES:
            for p in node.ports:
                port_locations[(inst_name, p.name)] = (
                    current_stream_cte or "",
                    f"cast(null as bigint) /* TODO(inf2dbt): INF-GEN-006 sequence "
                    f"{escaping.sql_comment(inst_name)} */",
                )
                typeflow.set_port(inst_name, p.name, ValueInfo(ValueType.NUMERIC))
            continue

        if ntype == "Source Qualifier":
            cte_name = _unique_cte(inst_name)
            sql_override = node.attributes.get("Sql Query", "").strip()
            src_filter = node.attributes.get("Source Filter", "").strip()
            is_distinct = node.attributes.get("Select Distinct", "NO").strip().upper() == "YES"
            sq_block_comments: list[str] = []

            if sql_override:
                out_ports = {c.from_field for c in mapping.connectors
                             if c.from_instance == inst_name}
                ov_res = transpile_sql_override(
                    sql_override,
                    bind_ports=[_sql_ident(p.name) for p in node.ports
                                if p.name in out_ports],
                    source_dialect=source_dialect,
                    target_dialect=target_dialect,
                    source_artifact=mapping.artifact_id,
                    node_name=inst_name,
                )
                diagnostics.extend(ov_res.diagnostics)
                cte_sql = ov_res.sql
                for p in node.ports:
                    typeflow.set_port(inst_name, p.name, ValueInfo(classify_datatype(p.datatype)))
            else:
                assoc_sources = list(node.associated_sources)
                if not assoc_sources:
                    assoc_sources = sorted({src_i for src_i, _ in conns_in.values()})
                user_join = node.attributes.get("User Defined Join", "").strip()
                if len(assoc_sources) > 1 or user_join:
                    for b_inst, b_reason in collect_multi_sq_source_override_blockers(
                        mapping, node
                    ):
                        diagnostics.append(_blocker(mapping, b_inst, b_reason))
                        sq_block_comments.append(b_reason)
                    for src_inst in assoc_sources:
                        s_node = nodes_by_name.get(src_inst)
                        if s_node is None:
                            continue
                        s_ov = resolve_source_override(mapping, s_node)
                        if s_ov.blockers:
                            for b_inst, b_reason in s_ov.blockers:
                                sq_block_comments.append(b_reason)
                                if (
                                    reported_source_blockers is None
                                    or s_node.instance_name not in reported_source_blockers
                                ):
                                    diagnostics.append(_blocker(mapping, b_inst, b_reason))
                            if reported_source_blockers is not None:
                                reported_source_blockers.add(s_node.instance_name)
                    cte_sql = _multi_source_qualifier_sql(
                        mapping,
                        node,
                        assoc_sources=assoc_sources,
                        conns_in=conns_in,
                        nodes_by_name=nodes_by_name,
                        typeflow=typeflow,
                        src_ref=_src_ref,
                        source_dialect=source_dialect,
                        target_dialect=target_dialect,
                        diagnostics=diagnostics,
                    )
                    sq_block = CteBlock(name=cte_name, sql=cte_sql)
                    for msg in sq_block_comments:
                        _append_cte_todo(sq_block, msg)
                    ctes.append(sq_block)
                    instance_cte[inst_name] = cte_name
                    current_stream_cte = cte_name
                    avail = cte_available.setdefault(cte_name, {})
                    for p in node.ports:
                        alias = _sql_ident(p.name)
                        port_locations[(inst_name, p.name)] = (cte_name, alias)
                        avail[(inst_name, p.name)] = alias
                    continue
                if assoc_sources and assoc_sources[0] in nodes_by_name:
                    src_node = nodes_by_name[assoc_sources[0]]
                    src_ov = resolve_source_override(mapping, src_node)
                    if src_ov.blockers:
                        for b_inst, b_reason in src_ov.blockers:
                            sq_block_comments.append(b_reason)
                            if (
                                reported_source_blockers is None
                                or src_node.instance_name not in reported_source_blockers
                            ):
                                diagnostics.append(_blocker(mapping, b_inst, b_reason))
                        if reported_source_blockers is not None:
                            reported_source_blockers.add(src_node.instance_name)
                    from_expr = _src_ref(src_node)
                else:
                    src_node = None
                    src_ov = None
                    src_s = slugify(mapping.folder_name)
                    from_expr = source_jinja(src_s, _sql_ident(inst_name))

                is_raw_sq_source = "{{ source(" in from_expr
                sq_col_types: dict[tuple[str | None, str], ValueInfo] = {}
                sq_col_renames: dict[tuple[str | None, str], str] = {}
                if src_node is not None:
                    for sp in src_node.ports:
                        sp_info = typeflow.get_port(
                            src_node.instance_name, sp.name, sp.datatype
                        )
                        sq_col_types[(None, _sql_ident(sp.name).lower())] = sp_info
                        sq_col_types.setdefault((None, sp.name.lower()), sp_info)
                        if not is_raw_sq_source and _needs_physical_quoting(sp.name):
                            sq_col_renames[(None, sp.name.lower())] = _sql_ident(sp.name)
                cols: list[str] = []
                for p in node.ports:
                    src_pair = conns_in.get(p.name)
                    raw_src_name = src_pair[1] if src_pair else p.name
                    src_col = (
                        _source_col_ref(raw_src_name, target_dialect)
                        if is_raw_sq_source
                        else _sql_ident(raw_src_name)
                    )
                    up_info = typeflow.incoming_info(src_pair, p.datatype)
                    checked_col, out_info = typeflow.check_port_handoff(
                        p,
                        up_info,
                        src_col,
                        node_name=inst_name,
                        diagnostics=diagnostics,
                    )
                    typeflow.set_port(inst_name, p.name, out_info)
                    sq_col_types.setdefault((None, _sql_ident(raw_src_name).lower()), up_info)
                    sq_col_types.setdefault((None, _sql_ident(p.name).lower()), out_info)
                    alias = _sql_ident(p.name)
                    cols.append(f"{checked_col} as {alias}" if checked_col != alias else alias)
                if not cols:
                    cols = ["*"]

                kw = "select distinct" if is_distinct else "select"
                cte_sql = f"{kw}\n    " + ",\n    ".join(cols) + f"\nfrom {from_expr}"
                if src_filter:
                    qualifiers = set(assoc_sources) | {
                        nodes_by_name[a].transformation_name
                        for a in assoc_sources
                        if a in nodes_by_name
                    }
                    if src_ov is not None and src_ov.effective_table:
                        qualifiers.add(src_ov.effective_table)
                    sq_src_dialect = (
                        src_node.attributes.get("database_type")
                        if src_node is not None and src_node.attributes.get("database_type")
                        else source_dialect
                    )
                    cond_sql, problem = _native_sql_condition(
                        src_filter,
                        source_dialect=sq_src_dialect,
                        target_dialect=target_dialect,
                        strip_qualifiers=qualifiers,
                        col_types=sq_col_types,
                        col_renames=sq_col_renames or None,
                    )
                    if cond_sql is None:
                        diagnostics.append(
                            _blocker(
                                mapping,
                                inst_name,
                                f"Source Filter '{src_filter[:160]}' "
                                f"{problem or 'cannot be transpiled as native SQL'}.",
                            )
                        )
                        cte_sql += "\nwhere 1 = 0 /* TODO(inf2dbt): INF-GEN-006 source filter */"
                    else:
                        checked_filter = typeflow.check_condition(
                            cond_sql,
                            src_filter,
                            where=f"Source Qualifier {inst_name}",
                            col_types=sq_col_types,
                            node_name=inst_name,
                            diagnostics=diagnostics,
                        )
                        cte_sql += f"\nwhere {checked_filter}"

            sq_block = CteBlock(name=cte_name, sql=cte_sql)
            for msg in sq_block_comments:
                _append_cte_todo(sq_block, msg)
            ctes.append(sq_block)
            instance_cte[inst_name] = cte_name
            current_stream_cte = cte_name
            avail = cte_available.setdefault(cte_name, {})
            for p in node.ports:
                alias = _sql_ident(p.name)
                port_locations[(inst_name, p.name)] = (cte_name, alias)
                avail[(inst_name, p.name)] = alias
            continue

        upstream_ctes_for_node: list[str] = []
        for src_i, src_f in conns_in.values():
            loc = port_locations.get((src_i, src_f))
            up_c = loc[0] if loc and loc[0] else instance_cte.get(src_i, "")
            if up_c and up_c not in upstream_ctes_for_node:
                upstream_ctes_for_node.append(up_c)

        node_ports_by_name = {p.name: p for p in node.ports}

        if ntype == "Lookup Procedure":
            base_up = current_stream_cte or (
                upstream_ctes_for_node[-1] if upstream_ctes_for_node else ""
            )
            if not base_up:
                continue
            avail_on_up = cte_available.get(base_up, {})
            in_map = {
                to_f: avail_on_up.get((src_i, src_f), _sql_ident(src_f))
                for to_f, (src_i, src_f) in conns_in.items()
            }
            in_ports_lookup = {
                p.name: p for p in node.ports if not _is_lookup_table_port(p)
            }
            in_types = {
                to_f: typeflow.incoming_info(
                    src_pair,
                    in_ports_lookup[to_f].datatype
                    if to_f in in_ports_lookup
                    else (
                        node_ports_by_name[to_f].datatype if to_f in node_ports_by_name else None
                    ),
                )
                for to_f, src_pair in conns_in.items()
            }
            cte_name = _unique_cte(inst_name)
            lkp_ctes, out_map = _lower_lookup_node(
                node,
                cte_name=cte_name,
                upstream_cte=base_up,
                incoming_map=in_map,
                in_types=in_types,
                typeflow=typeflow,
                source_dialect=source_dialect,
                target_dialect=target_dialect,
                folder_name=mapping.folder_name,
                source_artifact=mapping.artifact_id,
                diagnostics=diagnostics,
                built_relations=project_config.built_relations,
                own_targets={
                    t_name
                    for n in mapping.nodes
                    if n.node_type == "Target Definition"
                    for t_name in (
                        n.transformation_name.lower(),
                        resolve_target_override(mapping, n).effective_table.lower(),
                    )
                },
                mapping=mapping,
            )
            ctes.extend(lkp_ctes)
            instance_cte[inst_name] = cte_name
            current_stream_cte = cte_name
            avail = dict(avail_on_up)
            for pname, alias in out_map.items():
                port_locations[(inst_name, pname)] = (cte_name, alias)
                avail[(inst_name, pname)] = alias
            cte_available[cte_name] = avail
            continue

        if ntype == "Joiner":
            master_ctes: list[str] = []
            detail_ctes: list[str] = []
            master_pairs: list[tuple[str, tuple[str, str]]] = []
            detail_pairs: list[tuple[str, tuple[str, str]]] = []
            master_map: dict[str, str] = {}
            detail_map: dict[str, str] = {}
            master_types: dict[str, ValueInfo] = {}
            detail_types: dict[str, ValueInfo] = {}
            for p in node.ports:
                src_pair = conns_in.get(p.name)
                if not src_pair:
                    continue
                loc = port_locations.get(src_pair)
                up_c = loc[0] if loc else instance_cte.get(src_pair[0], "")
                col = loc[1] if loc else _sql_ident(src_pair[1])
                up_info = typeflow.incoming_info(src_pair, p.datatype)
                if is_joiner_master_port(p):
                    if up_c and up_c not in master_ctes:
                        master_ctes.append(up_c)
                    master_pairs.append((p.name, src_pair))
                    master_map[p.name] = col
                    master_types[p.name] = up_info
                else:
                    if up_c and up_c not in detail_ctes:
                        detail_ctes.append(up_c)
                    detail_pairs.append((p.name, src_pair))
                    detail_map[p.name] = col
                    detail_types[p.name] = up_info

            cte_order = {c.name: idx for idx, c in enumerate(ctes)}
            m_cte, m_err = _resolve_joiner_side(
                inst_name, "Master", master_ctes, master_pairs, master_map, cte_order, cte_available
            )
            d_cte, d_err = _resolve_joiner_side(
                inst_name, "Detail", detail_ctes, detail_pairs, detail_map, cte_order, cte_available
            )
            if not master_ctes:
                joiner_err = m_err
            elif not detail_ctes:
                joiner_err = d_err
            else:
                joiner_err = m_err or d_err
            if joiner_err is not None or not m_cte or not d_cte:
                reason = joiner_err or (
                    f"Joiner '{inst_name}' cannot distinguish Master and Detail streams."
                )
                diagnostics.append(_blocker(mapping, inst_name, reason))
                cte_name = _unique_cte(inst_name)
                empty_from = (
                    "\nfrom dual\nwhere 1 = 0"
                    if normalize_dialect(target_dialect) == "oracle"
                    else "\nwhere 1 = 0"
                )
                projs_j: list[str] = []
                emitted_j: set[str] = set()
                out_map = {}
                for p in node.ports:
                    alias = _sql_ident(p.name)
                    typeflow.set_port(
                        inst_name, p.name, ValueInfo(classify_datatype(p.datatype))
                    )
                    if alias.lower() not in emitted_j:
                        projs_j.append(f"null as {alias}")
                        emitted_j.add(alias.lower())
                    out_map[p.name] = alias
                if not projs_j:
                    projs_j = ["1 as placeholder"]
                j_cte = CteBlock(
                    name=cte_name,
                    sql="select\n    " + ",\n    ".join(projs_j) + empty_from,
                    comment=(
                        f"{TODO_MARKER}: INF-GEN-006 "
                        f"{sanitize_sql_comment(reason, limit=140)}"
                    ),
                    output_cols=list(emitted_j),
                )
            else:
                cte_name = _unique_cte(inst_name)
                j_cte, out_map = _lower_joiner_node(
                    node,
                    cte_name=cte_name,
                    master_cte=m_cte,
                    detail_cte=d_cte,
                    master_ports=master_map,
                    detail_ports=detail_map,
                    master_types=master_types,
                    detail_types=detail_types,
                    typeflow=typeflow,
                    target_dialect=target_dialect,
                    source_artifact=mapping.artifact_id,
                    diagnostics=diagnostics,
                )
            ctes.append(j_cte)
            instance_cte[inst_name] = cte_name
            current_stream_cte = cte_name
            avail = {}
            for pname, alias in out_map.items():
                port_locations[(inst_name, pname)] = (cte_name, alias)
                avail[(inst_name, pname)] = alias
            cte_available[cte_name] = avail
            continue

        if ntype in ("Union", "Union Transformation"):
            raw_union_conns = [c for c in mapping.connectors if c.to_instance == inst_name]
            group_streams, union_blockers = _build_union_streams(
                node,
                raw_conns=raw_union_conns,
                ctes=ctes,
                port_locations=port_locations,
                instance_cte=instance_cte,
                cte_available=cte_available,
                typeflow=typeflow,
                source_artifact=mapping.artifact_id,
                diagnostics=diagnostics,
            )
            cte_name = _unique_cte(inst_name)
            u_cte, out_map = _lower_union_node(
                node,
                cte_name=cte_name,
                group_streams=group_streams,
                node_blockers=union_blockers,
                typeflow=typeflow,
                target_dialect=target_dialect,
                datatype_overrides=project_config.overrides.datatype_overrides,
                source_artifact=mapping.artifact_id,
                diagnostics=diagnostics,
            )
            ctes.append(u_cte)
            instance_cte[inst_name] = cte_name
            current_stream_cte = cte_name
            avail = {}
            for pname, alias in out_map.items():
                port_locations[(inst_name, pname)] = (cte_name, alias)
                avail[(inst_name, pname)] = alias
            cte_available[cte_name] = avail
            continue

        if ntype == "Mapplet":
            plan = (mapplet_plans or {}).get(inst_name)
            if plan is not None and plan.kind == "model":
                cte_name = _unique_cte(inst_name)
                out_cols = [_sql_ident(p.name) for p in plan.output_ports]
                sql = (
                    "select\n    "
                    + ",\n    ".join(out_cols)
                    + f"\nfrom {ref_jinja(plan.target_name)}"
                )
                ctes.append(
                    CteBlock(
                        name=cte_name,
                        sql=sql,
                        comment=f"Shared mapplet model {plan.mapplet_name}",
                        output_cols=[c.lower() for c in out_cols],
                    )
                )
                instance_cte[inst_name] = cte_name
                current_stream_cte = cte_name
                avail = {}
                for out_p in plan.output_ports:
                    alias = _sql_ident(out_p.name)
                    port_locations[(inst_name, out_p.name)] = (cte_name, alias)
                    avail[(inst_name, out_p.name)] = alias
                    typeflow.set_port(
                        inst_name,
                        out_p.name,
                        typeflow.untracked_info(out_p.datatype),
                    )
                cte_available[cte_name] = avail
                continue

            if plan is not None and plan.kind == "macro":
                if current_stream_cte and any(
                    pair in cte_available.get(current_stream_cte, {})
                    for pair in conns_in.values()
                ):
                    router_ctes = [
                        port_locations[pair][0]
                        for pair in conns_in.values()
                        if pair in port_locations
                        and nodes_by_name.get(pair[0]) is not None
                        and nodes_by_name[pair[0]].node_type == "Router"
                    ]
                    base_up = router_ctes[0] if router_ctes else current_stream_cte
                else:
                    base_up = (
                        upstream_ctes_for_node[-1]
                        if upstream_ctes_for_node
                        else (current_stream_cte or "")
                    )
                if not base_up:
                    direct_srcs = [
                        nodes_by_name[src_i]
                        for src_i, _ in conns_in.values()
                        if src_i in nodes_by_name
                        and nodes_by_name[src_i].node_type == "Source Definition"
                    ]
                    if direct_srcs:
                        src_n = direct_srcs[0]
                        src_cte = _unique_cte(src_n.instance_name)
                        src_from_expr = _src_ref(src_n)
                        is_raw_direct = "{{ source(" in src_from_expr
                        src_cols = (
                            [
                                _source_col_projection(p.name, target_dialect)
                                if is_raw_direct
                                else _sql_ident(p.name)
                                for p in src_n.ports
                            ]
                            if src_n.ports
                            else ["*"]
                        )
                        ctes.append(
                            CteBlock(
                                name=src_cte,
                                sql=(
                                    "select\n    "
                                    + ",\n    ".join(src_cols)
                                    + f"\nfrom {src_from_expr}"
                                ),
                            )
                        )
                        s_avail = {}
                        for sp in src_n.ports:
                            sa = _sql_ident(sp.name)
                            port_locations[(src_n.instance_name, sp.name)] = (src_cte, sa)
                            s_avail[(src_n.instance_name, sp.name)] = sa
                        cte_available[src_cte] = s_avail
                        instance_cte[src_n.instance_name] = src_cte
                        current_stream_cte = src_cte
                        base_up = src_cte
                if not base_up:
                    continue

                avail_on_up = cte_available.get(base_up, {})
                in_ports_by_name = {p.name: p for p in plan.input_ports}
                in_map_m: dict[str, str] = {}
                in_types_m: dict[str, ValueInfo] = {}
                for to_f, src_pair in conns_in.items():
                    if src_pair in avail_on_up:
                        in_map_m[to_f] = avail_on_up[src_pair]
                    elif src_pair in port_locations:
                        in_map_m[to_f] = port_locations[src_pair][1]
                    else:
                        in_map_m[to_f] = _sql_ident(src_pair[1])
                    in_types_m[to_f] = typeflow.incoming_info(
                        src_pair,
                        in_ports_by_name[to_f].datatype if to_f in in_ports_by_name else None,
                    )

                out_names_lower = {_sql_ident(p.name).lower() for p in plan.output_ports}
                used_pt_aliases = set(out_names_lower)
                mp_passthrough: list[tuple[str, str]] = []
                mp_pt_lineage: dict[tuple[str, str], str] = {}
                for orig_pair, existing_col in avail_on_up.items():
                    if orig_pair in needed_later and orig_pair[0] != inst_name:
                        cf_alias = (
                            existing_col
                            if existing_col.lower() not in used_pt_aliases
                            else _sql_ident(f"cf_{orig_pair[0]}_{orig_pair[1]}")
                        )
                        if cf_alias.lower() in used_pt_aliases:
                            idx_a = 2
                            while f"{cf_alias}_{idx_a}".lower() in used_pt_aliases:
                                idx_a += 1
                            cf_alias = f"{cf_alias}_{idx_a}"
                        used_pt_aliases.add(cf_alias.lower())
                        mp_passthrough.append((existing_col, cf_alias))
                        mp_pt_lineage[orig_pair] = cf_alias

                cte_name = _unique_cte(inst_name)
                todo_notes: list[str] = []
                if mp_passthrough and not plan.classification.row_preserving:
                    bypass_msg = (
                        f"Mapplet '{plan.mapplet_name}' contains grain-changing transformations "
                        "and cannot carry bypassed upstream columns."
                    )
                    diagnostics.append(_blocker(mapping, inst_name, bypass_msg))
                    todo_notes.append(f"{TODO_MARKER}: INF-GEN-006 {bypass_msg}")

                call_args: list[str] = [f"input_cte={format_jinja_string(base_up)}"]
                for in_p in plan.input_ports:
                    if in_p.name not in in_map_m:
                        continue
                    checked_in, _ = typeflow.check_port_handoff(
                        in_p,
                        in_types_m[in_p.name],
                        in_map_m[in_p.name],
                        node_name=inst_name,
                        diagnostics=diagnostics,
                    )
                    arg_name = plan.arg_names[in_p.name]
                    call_args.append(f"{arg_name}={format_jinja_string(checked_in)}")
                if mp_passthrough and plan.classification.row_preserving:
                    pt_items = ", ".join(
                        f"[{format_jinja_string(src)}, {format_jinja_string(dst)}]"
                        for src, dst in mp_passthrough
                    )
                    call_args.append(f"passthrough_cols=[{pt_items}]")

                call_sql = (
                    "{{ " + plan.target_name + "(\n    " + ",\n    ".join(call_args) + "\n) }}"
                )
                comment = f"Shared mapplet macro {plan.mapplet_name}"
                if todo_notes:
                    comment = f"{comment} | {' | '.join(todo_notes)}"
                ctes.append(
                    CteBlock(
                        name=cte_name,
                        sql=call_sql,
                        comment=comment,
                        output_cols=list(used_pt_aliases),
                    )
                )
                instance_cte[inst_name] = cte_name
                current_stream_cte = cte_name
                avail = dict(mp_pt_lineage) if plan.classification.row_preserving else {}
                for out_p in plan.output_ports:
                    alias = _sql_ident(out_p.name)
                    port_locations[(inst_name, out_p.name)] = (cte_name, alias)
                    avail[(inst_name, out_p.name)] = alias
                    typeflow.set_port(
                        inst_name,
                        out_p.name,
                        typeflow.untracked_info(out_p.datatype),
                    )
                cte_available[cte_name] = avail
                continue

            if not upstream_ctes_for_node and not current_stream_cte:
                cte_name = _unique_cte(inst_name)
                reason = (
                    plan.blockers[0][:140]
                    if plan is not None and plan.blockers
                    else f"Mapplet '{inst_name}' has no faithful SQL lowering"
                )
                empty_sql = (
                    "select 1 as placeholder from dual where 1 = 0"
                    if normalize_dialect(target_dialect) == "oracle"
                    else "select 1 as placeholder where 1 = 0"
                )
                ctes.append(
                    CteBlock(
                        name=cte_name,
                        sql=empty_sql,
                        comment=(
                            f"{TODO_MARKER}: INF-GEN-006 "
                            f"{sanitize_sql_comment(reason, limit=140)}"
                        ),
                    )
                )
                instance_cte[inst_name] = cte_name
                current_stream_cte = cte_name
                cte_available[cte_name] = {}
                continue

        if current_stream_cte and any(
            pair in cte_available.get(current_stream_cte, {}) for pair in conns_in.values()
        ):
            router_ctes = [
                port_locations[pair][0]
                for pair in conns_in.values()
                if pair in port_locations
                and nodes_by_name.get(pair[0]) is not None
                and nodes_by_name[pair[0]].node_type == "Router"
            ]
            base_up = router_ctes[0] if router_ctes else current_stream_cte
        else:
            base_up = (
                upstream_ctes_for_node[-1]
                if upstream_ctes_for_node
                else (current_stream_cte or "")
            )

        if not base_up:
            continue

        avail_on_up = cte_available.get(base_up, {})
        in_map: dict[str, str] = {}
        in_types = {}
        for to_f, src_pair in conns_in.items():
            if src_pair in avail_on_up:
                in_map[to_f] = avail_on_up[src_pair]
            elif src_pair in port_locations:
                in_map[to_f] = port_locations[src_pair][1]
            else:
                in_map[to_f] = _sql_ident(src_pair[1])
            in_types[to_f] = typeflow.incoming_info(
                src_pair,
                node_ports_by_name[to_f].datatype if to_f in node_ports_by_name else None,
            )

        node_out_names = {_sql_ident(p.name).lower() for p in node.ports}
        used_cf_aliases = set(node_out_names)
        passthrough_cols: list[tuple[str, str]] = []
        passthrough_lineage: dict[tuple[str, str], str] = {}
        for orig_pair, existing_col in avail_on_up.items():
            if orig_pair in needed_later and orig_pair[0] != inst_name:
                cf_alias = (
                    existing_col
                    if existing_col.lower() not in used_cf_aliases
                    else _sql_ident(f"cf_{orig_pair[0]}_{orig_pair[1]}")
                )
                if cf_alias.lower() in used_cf_aliases:
                    idx_cf = 2
                    while f"{cf_alias}_{idx_cf}".lower() in used_cf_aliases:
                        idx_cf += 1
                    cf_alias = f"{cf_alias}_{idx_cf}"
                used_cf_aliases.add(cf_alias.lower())
                passthrough_cols.append((existing_col, cf_alias))
                passthrough_lineage[orig_pair] = cf_alias

        cte_name = _unique_cte(inst_name)

        if skip_null_input_rows:
            skip_cte, node = _skip_null_input_rows(
                mapping,
                node,
                unique_cte=_unique_cte,
                upstream_cte=base_up,
                incoming_map=in_map,
                diagnostics=diagnostics,
            )
            if skip_cte is not None:
                ctes.append(skip_cte)
                base_up = skip_cte.name

        numbered = {
            to_f: src_i
            for to_f, (src_i, _) in conns_in.items()
            if own_table is not None and src_i in own_table.sequences
        }
        order_by = _recorded_order_by(
            mapping,
            node,
            {f: col for f, col in in_map.items() if f not in numbered},
            project_config=project_config,
            diagnostics=diagnostics,
        )
        if own_table is not None and order_by is not None:
            for seq_name in sorted(set(numbered.values())):
                seq_col = _unique_internal_col(
                    _sql_ident(f"inf_{seq_name}_nextval"), {c.lower() for c in in_map.values()}
                )
                ctes.append(
                    _number_rows(
                        mapping,
                        own_table.sequences[seq_name],
                        own_table,
                        order_by=order_by,
                        upstream_cte=base_up,
                        column=seq_col,
                        cte_name=_unique_cte(f"{inst_name}_{seq_name}"),
                        diagnostics=diagnostics,
                    )
                )
                base_up = ctes[-1].name
                for to_f in (f for f, name in numbered.items() if name == seq_name):
                    in_map[to_f] = seq_col
                    in_types[to_f] = ValueInfo(ValueType.NUMERIC)

        # A mapplet's macro cannot join, so it keeps the TODO placeholder.
        if ntype == "Expression" and skip_null_input_rows:
            lkp_ctes, node, in_map, in_types = _hoist_unconnected_lookups(
                mapping,
                node,
                own=own_table,
                unique_cte=_unique_cte,
                upstream_cte=base_up,
                incoming_map=in_map,
                in_types=in_types,
                typeflow=typeflow,
                source_dialect=source_dialect,
                target_dialect=target_dialect,
                project_config=project_config,
                diagnostics=diagnostics,
            )
            ctes.extend(lkp_ctes)
            if lkp_ctes:
                base_up = lkp_ctes[-1].name
        if ntype == "Expression" and order_by is not None:
            state_ctes, node, in_map, in_types = _lower_row_state(
                mapping,
                node,
                order_by=order_by,
                unique_cte=_unique_cte,
                upstream_cte=base_up,
                incoming_map=in_map,
                in_types=in_types,
                typeflow=typeflow,
                target_dialect=target_dialect,
                diagnostics=diagnostics,
            )
            ctes.extend(state_ctes)
            if state_ctes:
                base_up = state_ctes[-1].name

        if ntype in _PASSTHROUGH_NODE_LOWERERS:
            block, out_map = _PASSTHROUGH_NODE_LOWERERS[ntype](
                node,
                cte_name=cte_name,
                upstream_cte=base_up,
                incoming_map=in_map,
                in_types=in_types,
                typeflow=typeflow,
                passthrough_cols=passthrough_cols,
                target_dialect=target_dialect,
                source_artifact=mapping.artifact_id,
                diagnostics=diagnostics,
            )
            ctes.append(block)
            instance_cte[inst_name] = cte_name
            current_stream_cte = cte_name
            avail = dict(passthrough_lineage)
            for pname, alias in out_map.items():
                port_locations[(inst_name, pname)] = (cte_name, alias)
                avail[(inst_name, pname)] = alias
            cte_available[cte_name] = avail

        elif ntype == "Router":
            r_ctes, port_cte_map = _lower_router_node(
                node,
                cte_prefix=cte_name,
                upstream_cte=base_up,
                incoming_map=in_map,
                in_types=in_types,
                typeflow=typeflow,
                passthrough_cols=passthrough_cols,
                active_groups=router_active_groups.get(inst_name, set()),
                target_dialect=target_dialect,
                source_artifact=mapping.artifact_id,
                diagnostics=diagnostics,
            )
            ctes.extend(r_ctes)
            if r_ctes:
                instance_cte[inst_name] = r_ctes[0].name
                current_stream_cte = r_ctes[0].name
            for r_cte in r_ctes:
                cte_available[r_cte.name] = dict(passthrough_lineage)
            for pname, (g_cte, alias) in port_cte_map.items():
                port_locations[(inst_name, pname)] = (g_cte, alias)
                cte_available.setdefault(g_cte, {})[(inst_name, pname)] = alias

        elif ntype == "Aggregator":
            needed_outputs = {field for inst, field in needed_later if inst == inst_name}
            block, out_map = _lower_aggregator_node(
                node,
                cte_name=cte_name,
                upstream_cte=base_up,
                incoming_map=in_map,
                in_types=in_types,
                typeflow=typeflow,
                target_dialect=target_dialect,
                source_artifact=mapping.artifact_id,
                diagnostics=diagnostics,
                needed_outputs=needed_outputs,
                order_by=order_by,
            )
            ctes.append(block)
            instance_cte[inst_name] = cte_name
            current_stream_cte = cte_name
            avail = {}
            for pname, alias in out_map.items():
                port_locations[(inst_name, pname)] = (cte_name, alias)
                avail[(inst_name, pname)] = alias
            cte_available[cte_name] = avail

        elif ntype == "Rank":
            rk_ctes, out_map = _lower_rank_node(
                node,
                cte_name=cte_name,
                upstream_cte=base_up,
                incoming_map=in_map,
                in_types=in_types,
                typeflow=typeflow,
                target_dialect=target_dialect,
                source_artifact=mapping.artifact_id,
                diagnostics=diagnostics,
            )
            ctes.extend(rk_ctes)
            instance_cte[inst_name] = cte_name
            current_stream_cte = cte_name
            avail = {}
            for pname, alias in out_map.items():
                port_locations[(inst_name, pname)] = (cte_name, alias)
                avail[(inst_name, pname)] = alias
            cte_available[cte_name] = avail

        else:
            projs: list[str] = []
            emitted_l: set[str] = set()
            out_map = {}
            for p in node.ports:
                src_col = in_map.get(p.name, _sql_ident(p.name))
                up_info = in_types.get(p.name, ValueInfo(classify_datatype(p.datatype)))
                checked_col, eff_info = typeflow.check_port_handoff(
                    p,
                    up_info,
                    src_col,
                    node_name=inst_name,
                    diagnostics=diagnostics,
                )
                eff_sql, _, out_info, _ = _resolve_input_port_default(
                    p,
                    checked_sql=checked_col,
                    raw_src_expr=src_col,
                    eff_info=eff_info,
                    typeflow=typeflow,
                    target_dialect=target_dialect,
                    source_artifact=mapping.artifact_id,
                    node_name=inst_name,
                    diagnostics=diagnostics,
                )
                typeflow.set_port(inst_name, p.name, out_info)
                alias = _sql_ident(p.name)
                if alias.lower() not in emitted_l:
                    projs.append(f"{eff_sql} as {alias}")
                    emitted_l.add(alias.lower())
                out_map[p.name] = alias
            for src_col, alias in passthrough_cols:
                if alias.lower() not in emitted_l:
                    projs.append(f"{src_col} as {alias}")
                    emitted_l.add(alias.lower())
            if not projs:
                projs = ["*"]
            sql = "select\n    " + ",\n    ".join(projs) + f"\nfrom {base_up}"
            comment = (
                f"Update Strategy '{inst_name}': row flags applied via the materialization"
                if ntype == "Update Strategy"
                else f"TODO(inf2dbt): INF-GEN-006 {ntype} '{inst_name}' has no SQL lowering"
            )
            ctes.append(CteBlock(name=cte_name, sql=sql, comment=comment))
            instance_cte[inst_name] = cte_name
            current_stream_cte = cte_name
            avail = dict(passthrough_lineage)
            for pname, alias in out_map.items():
                port_locations[(inst_name, pname)] = (cte_name, alias)
                avail[(inst_name, pname)] = alias
            cte_available[cte_name] = avail

    return ctes, port_locations, cte_available, current_stream_cte


def _prepare_mapplet_synth_mapping(
    mp_ir: MappletIR,
    *,
    fold_passthrough_exprs: bool = False,
) -> tuple[
    MappingIR,
    list[str],
    dict[str, NodeIR],
    dict[str, dict[str, tuple[str, str]]],
    dict[str, set[str]],
    list[set[tuple[str, str]]],
    NodeIR | None,
    NodeIR,
]:
    """Build synthetic MappingIR and graph tables for lowering a validated MappletIR."""
    input_node = next((n for n in mp_ir.nodes if n.node_type == "Input Transformation"), None)
    output_node = next(n for n in mp_ir.nodes if n.node_type == "Output Transformation")
    nodes = list(mp_ir.nodes)
    connectors = list(mp_ir.connectors)

    if fold_passthrough_exprs:
        changed = True
        while changed:
            changed = False
            by_inst = {n.instance_name: n for n in nodes}
            for node in list(nodes):
                if not is_pure_passthrough_expression(node):
                    continue
                in_c = [c for c in connectors if c.to_instance == node.instance_name]
                out_c = [c for c in connectors if c.from_instance == node.instance_name]
                if not in_c or not out_c:
                    continue
                in_by_to = {c.to_field: (c.from_instance, c.from_field) for c in in_c}
                ports_by_name = {p.name: p for p in node.ports}
                safe = True
                for oc in out_c:
                    if oc.from_field not in in_by_to:
                        safe = False
                        break
                    src_i, src_f = in_by_to[oc.from_field]
                    src_n = by_inst.get(src_i)
                    src_p = (
                        next((p for p in src_n.ports if p.name == src_f), None)
                        if src_n is not None
                        else None
                    )
                    cur_p = ports_by_name.get(oc.from_field)
                    if (
                        src_p is not None
                        and cur_p is not None
                        and classify_datatype(src_p.datatype) != classify_datatype(cur_p.datatype)
                    ):
                        safe = False
                        break
                if not safe:
                    continue
                new_conns: list[ConnectorIR] = []
                for c in connectors:
                    if c.to_instance == node.instance_name:
                        continue
                    if c.from_instance == node.instance_name:
                        src_i, src_f = in_by_to[c.from_field]
                        new_conns.append(
                            ConnectorIR(
                                from_instance=src_i,
                                from_field=src_f,
                                to_instance=c.to_instance,
                                to_field=c.to_field,
                            )
                        )
                    else:
                        new_conns.append(c)
                nodes = [n for n in nodes if n.instance_name != node.instance_name]
                connectors = new_conns
                changed = True
                break

    src_db_types: list[str] = []
    for n in nodes:
        if n.node_type == "Source Definition":
            db_t = n.attributes.get("database_type", "").strip()
            if db_t and db_t not in src_db_types:
                src_db_types.append(db_t)

    synth = MappingIR(
        source_file=mp_ir.source_file,
        source_sha256=mp_ir.source_sha256,
        folder_name=mp_ir.folder_name,
        mapping_name=mp_ir.mapplet_name,
        source_db_types=src_db_types,
        nodes=nodes,
        connectors=connectors,
        variables=list(mp_ir.variables),
    )
    graph = MappingGraph.from_mapping(synth)
    topo_order, _ = graph.topological_order()
    nodes_by_name = {n.instance_name: n for n in synth.nodes}
    ancestors = _collect_ancestors(graph, output_node.instance_name)
    excluded = {output_node.instance_name}
    if input_node is not None:
        excluded.add(input_node.instance_name)
    chain_nodes = [n for n in topo_order if n in ancestors and n not in excluded]

    incoming_conns: dict[str, dict[str, tuple[str, str]]] = {}
    incoming_pairs: dict[str, list[tuple[str, str]]] = {}
    for conn in synth.connectors:
        if conn.to_instance in ancestors or conn.to_instance == output_node.instance_name:
            pair = (conn.from_instance, conn.from_field)
            incoming_conns.setdefault(conn.to_instance, {})[conn.to_field] = pair
            incoming_pairs.setdefault(conn.to_instance, []).append(pair)

    router_active_groups: dict[str, set[str]] = {}
    for conn in synth.connectors:
        if conn.to_instance in ancestors or conn.to_instance == output_node.instance_name:
            src_n = nodes_by_name.get(conn.from_instance)
            if src_n is not None and src_n.node_type == "Router":
                for p in src_n.ports:
                    if p.name == conn.from_field and p.group_name:
                        router_active_groups.setdefault(src_n.instance_name, set()).add(
                            p.group_name
                        )

    needed_after: list[set[tuple[str, str]]] = [set() for _ in range(len(chain_nodes) + 1)]
    for src_pair in incoming_pairs.get(output_node.instance_name, []):
        needed_after[len(chain_nodes)].add(src_pair)
    for idx in range(len(chain_nodes) - 1, -1, -1):
        needed_after[idx] = set(needed_after[idx + 1])
        for src_pair in incoming_pairs.get(chain_nodes[idx], []):
            needed_after[idx].add(src_pair)

    return (
        synth,
        chain_nodes,
        nodes_by_name,
        incoming_conns,
        router_active_groups,
        needed_after,
        input_node,
        output_node,
    )


def _generate_mapplet_model_sql(
    plan: _ResolvedMappletPlan,
    proposed: ProposedModel,
    proposal: HierarchyProposal,
    *,
    target_dialect: str,
    project_config: ProjectConfig,
    diagnostics: list[ConversionDiagnostic],
    source_mapping: MappingIR,
) -> str:
    """Lower a source_model or shared_source_model mapplet into ONE int_mplt_* dbt model."""
    mp_ir = plan.classification.mapplet
    if mp_ir is None or plan.kind != "model" or plan.classification.output_node is None:
        reason = (
            plan.blockers[0]
            if plan.blockers
            else f"Mapplet '{plan.mapplet_name}' cannot be lowered as a shared dbt model."
        )
        diagnostics.append(_blocker(source_mapping, plan.mapplet_name, reason))
        empty_sql = (
            "select 1 as placeholder from dual where 1 = 0"
            if normalize_dialect(target_dialect) == "oracle"
            else "select 1 as placeholder where 1 = 0"
        )
        return render_template(
            "cte_model.sql.j2",
            materialization=proposed.materialization,
            unique_key=None,
            tags=proposed.tags,
            ctes=[
                CteBlock(
                    name="blocked_mapplet",
                    sql=empty_sql,
                    comment=f"{TODO_MARKER}: INF-GEN-006 {sanitize_sql_comment(reason, limit=140)}",
                )
            ],
            final_projections=["placeholder"],
            final_from="blocked_mapplet",
        )

    (
        synth,
        chain_nodes,
        nodes_by_name,
        incoming_conns,
        router_active_groups,
        needed_after,
        input_node,
        output_node,
    ) = _prepare_mapplet_synth_mapping(mp_ir)

    tf = MappingTypeFlow.for_mapping(synth, target_dialect)
    diagnostics.extend(_branch_blockers(synth, chain_nodes, nodes_by_name))

    def _src_ref(src_node: NodeIR) -> str:
        expr, _ = _source_model_ref(
            src_node,
            proposal,
            mp_ir.folder_name,
            mapping=synth,
            schema_mappings=project_config.overrides.schema_mappings,
        )
        return expr

    initial_ctes: list[CteBlock] = []
    initial_port_locations: dict[tuple[str, str], tuple[str, str]] = {}
    initial_cte_available: dict[str, dict[tuple[str, str], str]] = {}
    initial_stream_cte: str | None = None

    if (
        plan.classification.mode == "shared_source_model"
        and input_node is not None
        and plan.classification.canonical_source is not None
    ):
        binding = plan.classification.canonical_source
        src_ports_by_name = {p.name.lower(): p for p in binding.source_node.ports}
        in_projs: list[str] = []
        avail_in: dict[tuple[str, str], str] = {}
        for in_p in input_node.ports:
            in_alias = _sql_ident(in_p.name)
            src_field = binding.input_port_to_source_field.get(in_p.name)
            if src_field is not None:
                src_col = _sql_ident(src_field)
                src_port_obj = src_ports_by_name.get(src_field.lower())
                src_dt = src_port_obj.datatype if src_port_obj is not None else in_p.datatype
                up_info = ValueInfo(classify_datatype(src_dt))
                checked_sql, eff_info = tf.check_port_handoff(
                    in_p,
                    up_info,
                    src_col,
                    node_name=input_node.instance_name,
                    diagnostics=diagnostics,
                )
                tf.set_port(input_node.instance_name, in_p.name, eff_info)
                in_projs.append(
                    f"{checked_sql} as {in_alias}" if checked_sql != in_alias else in_alias
                )
            else:
                null_sql = _typed_null_sql(
                    in_p, target_dialect, project_config.overrides.datatype_overrides
                )
                tf.set_port(
                    input_node.instance_name,
                    in_p.name,
                    ValueInfo(classify_datatype(in_p.datatype)),
                )
                in_projs.append(f"{null_sql} as {in_alias}")
            initial_port_locations[(input_node.instance_name, in_p.name)] = (
                "mplt_source_input",
                in_alias,
            )
            avail_in[(input_node.instance_name, in_p.name)] = in_alias

        initial_ctes.append(
            CteBlock(
                name="mplt_source_input",
                sql=(
                    "select\n    "
                    + ",\n    ".join(in_projs)
                    + f"\nfrom {ref_jinja(binding.staging_model_name)}"
                ),
                comment=f"Canonical shared source for mapplet {mp_ir.mapplet_name}",
            )
        )
        initial_cte_available["mplt_source_input"] = avail_in
        initial_stream_cte = "mplt_source_input"

    ctes, port_locations, cte_available, final_from = _lower_scoped_node_chain(
        synth,
        chain_nodes,
        nodes_by_name,
        incoming_conns,
        router_active_groups,
        needed_after,
        src_ref=_src_ref,
        target_dialect=target_dialect,
        project_config=project_config,
        diagnostics=diagnostics,
        typeflow=tf,
        initial=_InitialChainState(
            ctes=initial_ctes,
            port_locations=initial_port_locations,
            cte_available=initial_cte_available,
            stream_cte=initial_stream_cte,
        ),
    )

    if not final_from:
        empty_sql = (
            "select 1 as placeholder from dual where 1 = 0"
            if normalize_dialect(target_dialect) == "oracle"
            else "select 1 as placeholder where 1 = 0"
        )
        ctes.append(CteBlock(name="empty_base", sql=empty_sql))
        final_from = "empty_base"

    for inst, diag in _input_default_blockers_for_branch(synth, chain_nodes, nodes_by_name):
        target_cte = next((c for c in ctes if c.name == _sql_ident(inst)), ctes[0])
        marker = f"{TODO_MARKER}: INF-GEN-006 {diag.message[:140]}"
        target_cte.comment = f"{target_cte.comment} | {marker}" if target_cte.comment else marker

    avail_final = cte_available.get(final_from, {})
    out_conns = incoming_conns.get(output_node.instance_name, {})
    final_projections: list[str] = []
    for out_p in output_node.ports:
        col_out = _sql_ident(out_p.name)
        src_pair = out_conns.get(out_p.name)
        if src_pair is not None:
            if src_pair in avail_final:
                src_expr = avail_final[src_pair]
            elif src_pair in port_locations:
                src_expr = port_locations[src_pair][1]
            else:
                src_expr = _sql_ident(src_pair[1])
            up_info = tf.incoming_info(src_pair, out_p.datatype)
            checked_expr, _ = tf.check_port_handoff(
                out_p,
                up_info,
                src_expr,
                node_name=output_node.instance_name,
                diagnostics=diagnostics,
            )
            final_projections.append(
                f"{checked_expr} as {col_out}" if checked_expr != col_out else col_out
            )
        else:
            null_sql = _typed_null_sql(
                out_p, target_dialect, project_config.overrides.datatype_overrides
            )
            final_projections.append(f"{null_sql} as {col_out}")

    return render_template(
        "cte_model.sql.j2",
        materialization=proposed.materialization,
        unique_key=None,
        tags=proposed.tags,
        ctes=ctes,
        final_projections=final_projections,
        final_from=final_from,
    )


def _generate_mapplet_macro_sql(
    plan: _ResolvedMappletPlan,
    proposal: HierarchyProposal,
    *,
    target_dialect: str,
    project_config: ProjectConfig,
    diagnostics: list[ConversionDiagnostic],
    source_mapping: MappingIR,
) -> str:
    """Lower an expression_macro or tabular_macro mapplet into ONE macros/mapplets/*.sql macro."""
    mp_ir = plan.classification.mapplet
    input_node = plan.classification.input_node
    output_node = plan.classification.output_node
    if mp_ir is None or plan.kind != "macro" or input_node is None or output_node is None:
        reason = (
            plan.blockers[0]
            if plan.blockers
            else f"Mapplet '{plan.mapplet_name}' cannot be lowered as a dbt macro."
        )
        diagnostics.append(_blocker(source_mapping, plan.mapplet_name, reason))
        return render_template(
            "mapplet_macro.sql.j2",
            mapplet_name=plan.mapplet_name,
            mode="unsupported",
            macro_name=safe_macro_name(plan.target_name or plan.mapplet_name),
            params_signature="input_cte",
            macro_sql=(
                f"-- {TODO_MARKER}: INF-GEN-006 {_sql_todo(reason)}\n"
                "select 1 as placeholder from {{ input_cte }} where 1 = 0"
            ),
        )

    row_preserving = plan.classification.row_preserving
    arg_names = plan.arg_names
    params_parts: list[str] = ["input_cte"]
    arg_sentinels: dict[str, str] = {}
    in_col_aliases: dict[str, str] = {}
    for idx, in_p in enumerate(input_node.ports):
        arg_name = arg_names[in_p.name]
        default_sql = _typed_null_sql(
            in_p, target_dialect, project_config.overrides.datatype_overrides
        )
        params_parts.append(f"{arg_name}={format_jinja_string(default_sql)}")
        arg_sentinels[in_p.name] = f"infa_mplt_arg_{idx}_s"
        in_col_aliases[in_p.name] = _sql_ident(f"mplt_in_{idx}_{in_p.name}")
    if row_preserving:
        params_parts.append("passthrough_cols=[]")
    params_signature = ", ".join(params_parts)

    (
        synth,
        chain_nodes,
        nodes_by_name,
        incoming_conns,
        router_active_groups,
        needed_after,
        synth_in,
        synth_out,
    ) = _prepare_mapplet_synth_mapping(
        mp_ir, fold_passthrough_exprs=(plan.classification.mode == "expression_macro")
    )
    assert synth_in is not None

    tf = MappingTypeFlow.for_mapping(synth, target_dialect)
    diagnostics.extend(_branch_blockers(synth, chain_nodes, nodes_by_name))

    def _src_ref(src_node: NodeIR) -> str:
        expr, _ = _source_model_ref(
            src_node,
            proposal,
            mp_ir.folder_name,
            mapping=synth,
            schema_mappings=project_config.overrides.schema_mappings,
        )
        return expr

    if not chain_nodes:
        out_conns = incoming_conns.get(synth_out.instance_name, {})
        projs: list[str] = []
        for out_p in synth_out.ports:
            col_out = _sql_ident(out_p.name)
            src_pair = out_conns.get(out_p.name)
            if src_pair is not None and src_pair[0] == synth_in.instance_name:
                arg_n = arg_names.get(src_pair[1])
                if arg_n is not None:
                    projs.append(f"({{{{ {arg_n} }}}}) as {col_out}")
                    continue
            null_sql = _typed_null_sql(
                out_p, target_dialect, project_config.overrides.datatype_overrides
            )
            projs.append(f"{null_sql} as {col_out}")
        pt_loop = (
            "\n    {%- for p in passthrough_cols %},\n"
            "    {{ p[0] }} as {{ p[1] }}\n    {%- endfor %}"
            if row_preserving
            else ""
        )
        macro_sql = "select\n    " + ",\n    ".join(projs) + pt_loop + "\nfrom {{ input_cte }}"
        return render_template(
            "mapplet_macro.sql.j2",
            mapplet_name=mp_ir.mapplet_name,
            mode=plan.classification.mode,
            macro_name=plan.target_name,
            params_signature=params_signature,
            macro_sql=macro_sql,
        )

    input_wrap_name = "mplt_s_input"
    wrap_projs: list[str] = []
    initial_port_locations: dict[tuple[str, str], tuple[str, str]] = {}
    avail_wrap: dict[tuple[str, str], str] = {}
    for in_p in synth_in.ports:
        col_alias = in_col_aliases[in_p.name]
        wrap_projs.append(f"{arg_sentinels[in_p.name]} as {col_alias}")
        initial_port_locations[(synth_in.instance_name, in_p.name)] = (input_wrap_name, col_alias)
        avail_wrap[(synth_in.instance_name, in_p.name)] = col_alias
        tf.set_port(synth_in.instance_name, in_p.name, tf.untracked_info(in_p.datatype))
    if not wrap_projs:
        wrap_projs.append("1 as mplt_in_dummy")
    if row_preserving:
        wrap_projs.append(f"{_MPLT_PT_INIT_SENTINEL} as {_MPLT_PT_COL_SENTINEL}")
        avail_wrap[_MPLT_PT_PAIR] = _MPLT_PT_COL_SENTINEL
        initial_port_locations[_MPLT_PT_PAIR] = (input_wrap_name, _MPLT_PT_COL_SENTINEL)
        for need_set in needed_after:
            need_set.add(_MPLT_PT_PAIR)

    initial_ctes = [
        CteBlock(
            name=input_wrap_name,
            sql="select\n    " + ",\n    ".join(wrap_projs) + f"\nfrom {_MPLT_INPUT_CTE_SENTINEL}",
        )
    ]

    ctes, port_locations, cte_available, final_from = _lower_scoped_node_chain(
        synth,
        chain_nodes,
        nodes_by_name,
        incoming_conns,
        router_active_groups,
        needed_after,
        src_ref=_src_ref,
        target_dialect=target_dialect,
        project_config=project_config,
        diagnostics=diagnostics,
        typeflow=tf,
        initial=_InitialChainState(
            ctes=initial_ctes,
            port_locations=initial_port_locations,
            cte_available={input_wrap_name: avail_wrap},
            stream_cte=input_wrap_name,
            cte_prefix="mplt_s_",
        ),
    )

    for inst, diag in _input_default_blockers_for_branch(synth, chain_nodes, nodes_by_name):
        diagnostics.append(diag)
        target_cte = next((c for c in ctes if c.name == _sql_ident(f"mplt_s_{inst}")), ctes[0])
        marker = f"{TODO_MARKER}: INF-GEN-006 {diag.message[:140]}"
        target_cte.comment = f"{target_cte.comment} | {marker}" if target_cte.comment else marker

    final_from_cte = final_from or input_wrap_name
    avail_final = cte_available.get(final_from_cte, {})
    out_conns = incoming_conns.get(synth_out.instance_name, {})
    final_projs: list[str] = []
    for out_p in synth_out.ports:
        col_out = _sql_ident(out_p.name)
        src_pair = out_conns.get(out_p.name)
        if src_pair is not None:
            if src_pair in avail_final:
                src_expr = avail_final[src_pair]
            elif src_pair in port_locations:
                src_expr = port_locations[src_pair][1]
            else:
                src_expr = _sql_ident(src_pair[1])
            up_info = tf.incoming_info(src_pair, out_p.datatype)
            checked_expr, _ = tf.check_port_handoff(
                out_p,
                up_info,
                src_expr,
                node_name=synth_out.instance_name,
                diagnostics=diagnostics,
            )
            final_projs.append(
                f"{checked_expr} as {col_out}" if checked_expr != col_out else col_out
            )
        else:
            null_sql = _typed_null_sql(
                out_p, target_dialect, project_config.overrides.datatype_overrides
            )
            final_projs.append(f"{null_sql} as {col_out}")
    if row_preserving:
        final_projs.append(_MPLT_PT_FINAL_SENTINEL)

    final_sql = "select\n    " + ",\n    ".join(final_projs) + f"\nfrom {final_from_cte}"
    inlined = inline_ctes_to_select([(c.name, c.sql) for c in ctes], final_sql)
    if inlined is None:
        msg = (
            f"Mapplet '{mp_ir.mapplet_name}' expanded subquery exceeded size limit; "
            "refactor into an intermediate model."
        )
        diagnostics.append(_blocker(source_mapping, mp_ir.mapplet_name, msg))
        macro_sql = (
            f"-- {TODO_MARKER}: INF-GEN-006 {_sql_todo(msg)}\n"
            "select 1 as placeholder from {{ input_cte }} where 1 = 0"
        )
    else:
        macro_sql = inlined.replace(_MPLT_INPUT_CTE_SENTINEL, "{{ input_cte }}")
        for p_name, sentinel in arg_sentinels.items():
            arg_n = arg_names[p_name]
            macro_sql = macro_sql.replace(sentinel, f"({{{{ {arg_n} }}}})")
        if row_preserving:
            pt_init_repl = (
                r"{%- for p in passthrough_cols %},\n"
                r"\1{{ p[0] }} as __mplt_pt_{{ loop.index0 }}{%- endfor %}"
            )
            pt_mid_repl = (
                r"{%- for p in passthrough_cols %},\n"
                r"\1__mplt_pt_{{ loop.index0 }}{%- endfor %}"
            )
            pt_final_repl = (
                r"{%- for p in passthrough_cols %},\n"
                r"\1__mplt_pt_{{ loop.index0 }} as {{ p[1] }}{%- endfor %}"
            )
            macro_sql = re.sub(
                rf",\n([ \t]*){_MPLT_PT_INIT_SENTINEL} as {_MPLT_PT_COL_SENTINEL}",
                pt_init_repl,
                macro_sql,
            )
            macro_sql = re.sub(
                rf",\n([ \t]*){_MPLT_PT_COL_SENTINEL} as {_MPLT_PT_COL_SENTINEL}",
                pt_mid_repl,
                macro_sql,
            )
            macro_sql = re.sub(
                rf",\n([ \t]*){_MPLT_PT_FINAL_SENTINEL}",
                pt_final_repl,
                macro_sql,
            )
            if (
                _MPLT_PT_INIT_SENTINEL in macro_sql
                or _MPLT_PT_COL_SENTINEL in macro_sql
                or _MPLT_PT_FINAL_SENTINEL in macro_sql
            ):
                msg = (
                    f"Mapplet '{mp_ir.mapplet_name}' passthrough placeholder could not be expanded."
                )
                diagnostics.append(_blocker(source_mapping, mp_ir.mapplet_name, msg))
                macro_sql = f"-- {TODO_MARKER}: INF-GEN-006 {_sql_todo(msg)}\n{macro_sql}"

        todo_comments = [
            sql_comment_lines(c.comment) for c in ctes if c.comment and TODO_MARKER in c.comment
        ]
        if todo_comments:
            macro_sql = "\n".join(todo_comments) + "\n" + macro_sql

    return render_template(
        "mapplet_macro.sql.j2",
        mapplet_name=mp_ir.mapplet_name,
        mode=plan.classification.mode,
        macro_name=plan.target_name,
        params_signature=params_signature,
        macro_sql=macro_sql,
    )


def _generate_shared_intermediate_sql(
    mapping: MappingIR,
    plan: _SharedIntermediatePlan,
    proposed: ProposedModel,
    proposal: HierarchyProposal,
    *,
    target_dialect: str,
    project_config: ProjectConfig,
    diagnostics: list[ConversionDiagnostic],
    typeflow: MappingTypeFlow | None = None,
    reported_source_blockers: set[str] | None = None,
    covered_pre_post: set[str] | None = None,
    reported_pre_post_keys: set[tuple[str, str]] | None = None,
    mapplet_plans: Mapping[str, _ResolvedMappletPlan] | None = None,
) -> str:
    """Lower the shared upstream subgraph of a multi-target mapping into one intermediate model."""
    tf = typeflow if typeflow is not None else MappingTypeFlow.for_mapping(mapping, target_dialect)
    nodes_by_name = {n.instance_name: n for n in mapping.nodes}
    eff_shared_nodes = (
        _prune_shared_source_mapplet_ancestors(mapping, plan.shared_nodes, set(), mapplet_plans)
        if mapplet_plans
        else plan.shared_nodes
    )
    mapping, left_out = _model_mapping(
        mapping,
        eff_shared_nodes,
        plan.export_map,
        model_name=plan.model_name,
        project_config=project_config,
        diagnostics=diagnostics,
    )
    nodes_by_name = {n.instance_name: n for n in mapping.nodes}
    model_blockers = _branch_blockers(
        mapping,
        eff_shared_nodes,
        nodes_by_name,
        mapplet_plans=mapplet_plans,
        row_order=project_config.overrides.row_order,
    )
    diagnostics.extend(model_blockers)

    def _src_ref(src_node: NodeIR) -> str:
        expr, _ = _source_model_ref(
            src_node,
            proposal,
            mapping.folder_name,
            mapping=mapping,
            schema_mappings=project_config.overrides.schema_mappings,
        )
        return expr

    incoming_conns: dict[str, dict[str, tuple[str, str]]] = {}
    incoming_pairs: dict[str, list[tuple[str, str]]] = {}
    for conn in mapping.connectors:
        if conn.to_instance in plan.shared_node_set:
            pair = (conn.from_instance, conn.from_field)
            incoming_conns.setdefault(conn.to_instance, {})[conn.to_field] = pair
            incoming_pairs.setdefault(conn.to_instance, []).append(pair)

    needed_after: list[set[tuple[str, str]]] = [set() for _ in range(len(eff_shared_nodes) + 1)]
    needed_after[len(eff_shared_nodes)] = set(plan.export_map.keys())
    for idx in range(len(eff_shared_nodes) - 1, -1, -1):
        needed_after[idx] = set(needed_after[idx + 1])
        inst_at_idx = eff_shared_nodes[idx]
        for src_pair in incoming_pairs.get(inst_at_idx, []):
            needed_after[idx].add(src_pair)

    ctes, port_locations, cte_available, final_from = _lower_node_chain(
        mapping,
        eff_shared_nodes,
        nodes_by_name,
        incoming_conns,
        {},
        needed_after,
        src_ref=_src_ref,
        target_dialect=target_dialect,
        project_config=project_config,
        diagnostics=diagnostics,
        typeflow=tf,
        reported_source_blockers=reported_source_blockers,
        mapplet_plans=mapplet_plans,
    )
    _note_left_out_ports(ctes, left_out)
    _mark_blocked_ctes(ctes, model_blockers, mapping.mapping_name)
    if not final_from:
        empty_sql = (
            "select 1 as placeholder from dual where 1 = 0"
            if normalize_dialect(target_dialect) == "oracle"
            else "select 1 as placeholder where 1 = 0"
        )
        ctes.append(CteBlock(name="empty_base", sql=empty_sql))
        final_from = "empty_base"

    for inst, diag in _input_default_blockers_for_branch(mapping, plan.shared_nodes, nodes_by_name):
        target_cte = next((c for c in ctes if c.name == _sql_ident(inst)), ctes[0])
        marker = f"{TODO_MARKER}: INF-GEN-006 {diag.message[:140]}"
        target_cte.comment = f"{target_cte.comment} | {marker}" if target_cte.comment else marker

    pre_post_nodes: list[NodeIR] = [
        nodes_by_name[n] for n in plan.shared_nodes if n in nodes_by_name
    ]
    for n_inst in plan.shared_nodes:
        sq_n = nodes_by_name.get(n_inst)
        if sq_n is not None and sq_n.node_type == "Source Qualifier":
            for assoc_src in sq_n.associated_sources:
                src_n = nodes_by_name.get(assoc_src)
                if src_n is not None and src_n not in pre_post_nodes:
                    pre_post_nodes.append(src_n)
    pre_post_items = collect_node_pre_post_sql(mapping, pre_post_nodes)
    _block_pre_post_sql_items(
        mapping, pre_post_items, diagnostics, ctes, reported_keys=reported_pre_post_keys
    )
    if covered_pre_post is not None:
        covered_pre_post.update(n.instance_name for n in pre_post_nodes)

    avail_final = cte_available.get(final_from, {})
    final_projections: list[str] = []
    for pair, export_col in plan.export_map.items():
        if pair in avail_final:
            src_expr = avail_final[pair]
        elif pair in port_locations:
            src_expr = port_locations[pair][1]
        else:
            src_expr = _sql_ident(pair[1])
        final_projections.append(
            f"{src_expr} as {export_col}" if src_expr != export_col else export_col
        )

    return render_template(
        "cte_model.sql.j2",
        materialization=proposed.materialization,
        unique_key=None,
        tags=proposed.tags,
        ctes=ctes,
        final_projections=final_projections or ["*"],
        final_from=final_from,
    )


def _generate_target_branch_sql(
    mapping: MappingIR,
    target_node: NodeIR,
    proposed: ProposedModel,
    proposal: HierarchyProposal,
    *,
    target_dialect: str,
    project_config: ProjectConfig,
    diagnostics: list[ConversionDiagnostic],
    shared_plan: _SharedIntermediatePlan | None = None,
    typeflow: MappingTypeFlow | None = None,
    reported_source_blockers: set[str] | None = None,
    covered_pre_post: set[str] | None = None,
    reported_pre_post_keys: set[tuple[str, str]] | None = None,
    mapplet_plans: Mapping[str, _ResolvedMappletPlan] | None = None,
) -> tuple[str, str]:
    """Generate a dbt-core v1 CTE SQL model and its resolved materialization for one target."""
    tf = typeflow if typeflow is not None else MappingTypeFlow.for_mapping(mapping, target_dialect)
    graph = MappingGraph.from_mapping(mapping)
    topo_order, _ = graph.topological_order()
    nodes_by_name = {n.instance_name: n for n in mapping.nodes}
    ancestors = _collect_ancestors(graph, target_node.instance_name)
    all_branch_nodes = [name for name in topo_order if name in ancestors]

    if shared_plan is not None:
        branch_nodes = [
            name
            for name in all_branch_nodes
            if name not in shared_plan.shared_node_set
            and nodes_by_name[name].node_type != "Source Definition"
        ]
    else:
        branch_nodes = all_branch_nodes
    if mapplet_plans:
        branch_nodes = _prune_shared_source_mapplet_ancestors(
            mapping, branch_nodes, {target_node.instance_name}, mapplet_plans
        )
    mapping, left_out = _model_mapping(
        mapping,
        branch_nodes,
        [
            (c.from_instance, c.from_field)
            for c in mapping.connectors
            if c.to_instance == target_node.instance_name
        ],
        model_name=proposed.model_name,
        project_config=project_config,
        diagnostics=diagnostics,
    )
    nodes_by_name = {n.instance_name: n for n in mapping.nodes}
    mat_overrides = project_config.overrides.materialization_overrides
    explicit_mat_override = (
        proposed.model_name in mat_overrides
        or _sql_ident(target_node.transformation_name) in mat_overrides
        or proposal.approval_status == "MODIFIED"
    )
    write_mode = _resolve_write_mode(
        mapping,
        target_node,
        all_branch_nodes,
        nodes_by_name,
        list(
            dict.fromkeys(
                _sql_ident(c.to_field)
                for c in mapping.connectors
                if c.to_instance == target_node.instance_name
            )
        ),
        proposed.materialization,
        explicit_materialization_override=explicit_mat_override,
    )
    own_table = _own_table(
        mapping, target_node, write_mode, target_dialect=target_dialect, config=project_config
    )
    sequence_problems = _plan_sequences(
        mapping, branch_nodes, target_node, own_table, project_config.overrides
    )
    model_blockers = _branch_blockers(
        mapping,
        branch_nodes,
        nodes_by_name,
        mapplet_plans=mapplet_plans,
        row_order=project_config.overrides.row_order,
        sequence_problems=sequence_problems,
    )
    diagnostics.extend(model_blockers)

    models_by_name = {m.model_name: m for m in proposal.models}
    stg_via: dict[str, str] = {}
    if shared_plan is None:
        _collect_intermediate_stg_via(proposed.upstream_refs, models_by_name, stg_via)

    _src_ref = _make_src_ref_resolver(proposal, mapping, project_config, stg_via)

    incoming_conns, incoming_pairs = _index_incoming_connectors(
        mapping.connectors, ancestors | {target_node.instance_name}
    )

    router_active_groups: dict[str, set[str]] = {}
    for conn in mapping.connectors:
        if conn.to_instance in ancestors or conn.to_instance == target_node.instance_name:
            src_n = nodes_by_name.get(conn.from_instance)
            if src_n and src_n.node_type == "Router":
                for p in src_n.ports:
                    if p.name == conn.from_field and p.group_name:
                        router_active_groups.setdefault(src_n.instance_name, set()).add(
                            p.group_name
                        )

    needed_after: list[set[tuple[str, str]]] = [set() for _ in range(len(branch_nodes) + 1)]
    for src_pair in incoming_pairs.get(target_node.instance_name, []):
        needed_after[len(branch_nodes)].add(src_pair)
    for idx in range(len(branch_nodes) - 1, -1, -1):
        needed_after[idx] = set(needed_after[idx + 1])
        inst_at_idx = branch_nodes[idx]
        for src_pair in incoming_pairs.get(inst_at_idx, []):
            needed_after[idx].add(src_pair)

    initial_ctes: list[CteBlock] = []
    initial_port_locations: dict[tuple[str, str], tuple[str, str]] = {}
    initial_cte_available: dict[str, dict[tuple[str, str], str]] = {}
    initial_stream_cte: str | None = None
    if shared_plan is not None:
        base_cte = "shared_base"
        initial_ctes.append(
            CteBlock(
                name=base_cte,
                sql=f"select *\nfrom {ref_jinja(shared_plan.model_name)}",
                comment=f"Shared upstream pipeline from {shared_plan.model_name}",
            )
        )
        initial_stream_cte = base_cte
        initial_cte_available[base_cte] = dict(shared_plan.export_map)
        for pair, col_alias in shared_plan.export_map.items():
            initial_port_locations[pair] = (base_cte, col_alias)

    ctes, port_locations, cte_available, current_stream_cte = _lower_node_chain(
        mapping,
        branch_nodes,
        nodes_by_name,
        incoming_conns,
        router_active_groups,
        needed_after,
        src_ref=_src_ref,
        target_dialect=target_dialect,
        project_config=project_config,
        diagnostics=diagnostics,
        typeflow=tf,
        initial_ctes=initial_ctes,
        initial_port_locations=initial_port_locations,
        initial_cte_available=initial_cte_available,
        own_table=own_table,
        initial_stream_cte=initial_stream_cte,
        reported_source_blockers=reported_source_blockers,
        mapplet_plans=mapplet_plans,
    )

    _note_left_out_ports(ctes, left_out)
    _mark_blocked_ctes(ctes, model_blockers, mapping.mapping_name)

    final_from = current_stream_cte
    if not final_from:
        src_nodes = [n for n in mapping.nodes if n.node_type == "Source Definition"]
        if src_nodes:
            ref_expr, _ = _source_model_ref(
                src_nodes[0],
                proposal,
                mapping.folder_name,
                mapping=mapping,
                schema_mappings=project_config.overrides.schema_mappings,
            )
            ctes.append(CteBlock(name="source_base", sql=f"select *\nfrom {ref_expr}"))
            final_from = "source_base"
        else:
            empty_sql = (
                "select 1 as placeholder from dual where 1 = 0"
                if normalize_dialect(target_dialect) == "oracle"
                else "select 1 as placeholder where 1 = 0"
            )
            ctes.append(CteBlock(name="empty_base", sql=empty_sql))
            final_from = "empty_base"

    for inst, diag in _input_default_blockers_for_branch(mapping, branch_nodes, nodes_by_name):
        target_cte = next((c for c in ctes if c.name == _sql_ident(inst)), ctes[0])
        marker = f"{TODO_MARKER}: INF-GEN-006 {diag.message[:140]}"
        target_cte.comment = f"{target_cte.comment} | {marker}" if target_cte.comment else marker

    branch_pre_post_nodes: list[NodeIR] = [
        nodes_by_name[n_inst] for n_inst in branch_nodes if n_inst in nodes_by_name
    ]
    branch_pre_post_nodes.append(target_node)
    pre_post_items = collect_node_pre_post_sql(mapping, branch_pre_post_nodes)
    own_truncate = own_table_truncate(mapping, target_node)
    if own_truncate is not None:
        pre_post_items = [
            i
            for i in pre_post_items
            if (i.node_name, i.hook_kind) != (target_node.instance_name, "Pre SQL")
        ]
        diagnostics.append(
            ConversionDiagnostic.from_code(
                "INF-GEN-027",
                source_artifact=mapping.artifact_id,
                node_name=target_node.instance_name,
                message=(
                    f"Pre SQL '{sanitize_sql_comment(own_truncate.sql_text, limit=120)}' empties "
                    f"target '{target_node.instance_name}' before each load, so the model is "
                    "rebuilt on every run."
                    + (
                        f" The export does not say which schema the session writes to: confirm "
                        f"that it is {own_truncate.schema}."
                        if own_truncate.schema and not own_truncate.schema_confirmed
                        else ""
                    )
                ),
            )
        )
    _block_pre_post_sql_items(
        mapping, pre_post_items, diagnostics, ctes, reported_keys=reported_pre_post_keys
    )
    if covered_pre_post is not None:
        covered_pre_post.update(n.instance_name for n in branch_pre_post_nodes)

    tgt_ov = resolve_target_override(mapping, target_node)
    for b_inst, b_reason in tgt_ov.blockers:
        diagnostics.append(_blocker(mapping, b_inst, b_reason))
        if ctes:
            _append_cte_todo(ctes[0], b_reason)
    if tgt_ov.has_table_override and not tgt_ov.blockers:
        expected_slug = slugify(tgt_ov.effective_table)
        m_slug = slugify(mapping.mapping_name)
        if m_slug.startswith("m_"):
            m_slug = m_slug[2:]
        explicit_name_override = (
            proposed.model_name in project_config.overrides.model_name_overrides.values()
            or expected_slug in project_config.overrides.model_name_overrides
            or slugify(target_node.transformation_name)
            in project_config.overrides.model_name_overrides
            or proposal.approval_status == "MODIFIED"
        )
        if not explicit_name_override and proposed.model_name not in (
            expected_slug,
            f"{expected_slug}__{m_slug}",
        ):
            mismatch_reason = (
                f"target '{target_node.instance_name}' overrides Target Table Name to "
                f"'{tgt_ov.effective_table}' (model '{expected_slug}'), but proposal names "
                f"the model '{proposed.model_name}'; re-run propose or update the proposal "
                "model name (config(alias=...) is forbidden under INF-VAL-005)."
            )
            diagnostics.append(_blocker(mapping, target_node.instance_name, mismatch_reason))
            if ctes:
                _append_cte_todo(ctes[0], mismatch_reason)

    avail_final = dict(cte_available.get(final_from, {}))
    target_conns = incoming_conns.get(target_node.instance_name, {})
    for plan in own_table.sequences.values():
        if plan.receiver != target_node.instance_name:
            continue
        order_by = _recorded_order_by(
            mapping,
            target_node,
            {
                f: avail_final.get(pair) or port_locations.get(pair, ("", _sql_ident(pair[1])))[1]
                for f, pair in target_conns.items()
                if pair[0] not in own_table.sequences
            },
            project_config=project_config,
            diagnostics=diagnostics,
        )
        if order_by is None:
            continue
        number_col = _unique_internal_col(
            _sql_ident(f"inf_{plan.instance}_nextval"), {c.lower() for c in avail_final.values()}
        )
        ctes.append(
            _number_rows(
                mapping,
                plan,
                own_table,
                order_by=order_by,
                upstream_cte=final_from,
                column=number_col,
                cte_name=_unique_internal_col(
                    _sql_ident(f"{target_node.instance_name}_{plan.instance}"),
                    {c.name.lower() for c in ctes},
                ),
                diagnostics=diagnostics,
            )
        )
        final_from = ctes[-1].name
        for pair in target_conns.values():
            if pair[0] == plan.instance:
                avail_final[pair] = number_col
                tf.set_port(pair[0], pair[1], ValueInfo(ValueType.NUMERIC))
    if own_table.used:
        ctes.insert(0, own_table.block(target_dialect))
    final_projections: list[str] = []

    for tfield in target_node.ports:
        col_out = _sql_ident(tfield.name)
        src_pair = target_conns.get(tfield.name)
        mapped_type = _mapped_type_or_block(
            tfield,
            target_dialect,
            project_config.overrides.datatype_overrides,
            source_artifact=mapping.artifact_id,
            node_name=target_node.instance_name,
            diagnostics=diagnostics,
        )
        if mapped_type is None:
            final_projections.append(
                f"null /* TODO(inf2dbt): INF-GEN-006 unmapped datatype "
                f"{escaping.sql_comment(tfield.name)} */"
                f" as {col_out}"
            )
            continue
        if src_pair is not None:
            if src_pair in avail_final:
                src_expr = avail_final[src_pair]
            elif src_pair in port_locations:
                src_expr = port_locations[src_pair][1]
            else:
                src_expr = _sql_ident(src_pair[1])
            src_node_obj = nodes_by_name.get(src_pair[0])
            src_port_obj = (
                next((p for p in src_node_obj.ports if p.name == src_pair[1]), None)
                if src_node_obj is not None
                else None
            )
            up_info = tf.incoming_info(
                src_pair, src_port_obj.datatype if src_port_obj is not None else None
            )
            if _is_string_datatype(tfield.datatype):
                # No cast: a value longer than the column must fail on load, as it does in
                # the legacy target, instead of an explicit cast silently truncating it.
                text_src, _ = tf.check_port_handoff(
                    tfield,
                    up_info,
                    src_expr,
                    node_name=target_node.instance_name,
                    diagnostics=diagnostics,
                    is_target=True,
                    source_label=f"port '{src_pair[0]}.{src_pair[1]}'",
                )
                final_projections.append(
                    f"{text_src} as {col_out}" if text_src != col_out else col_out
                )
            else:
                checked_src, _ = tf.check_port_handoff(
                    tfield,
                    up_info,
                    src_expr,
                    node_name=target_node.instance_name,
                    diagnostics=diagnostics,
                    is_target=True,
                    source_label=f"string port '{src_pair[0]}.{src_pair[1]}'",
                )
                final_projections.append(f"cast({checked_src} as {mapped_type}) as {col_out}")
        else:
            diagnostics.append(
                ConversionDiagnostic.from_code(
                    "INF-GEN-001",
                    source_artifact=mapping.artifact_id,
                    node_name=target_node.instance_name,
                    severity=ErrorSeverity.WARNING,
                    message=(
                        f"Target column '{tfield.name}' is not connected: PowerCenter omits it "
                        "from the INSERT (the column default applies); the model writes NULL. "
                        "Confirm the target has no non-NULL default."
                    ),
                )
            )
            final_projections.append(f"cast(null as {mapped_type}) as {col_out}")

    if not final_projections:
        final_projections = ["*"]

    for reason in write_mode.blockers:
        diagnostics.append(_blocker(mapping, target_node.instance_name, reason))
        if ctes:
            _append_cte_todo(ctes[0], reason)
    for warn in write_mode.warnings:
        diagnostics.append(
            ConversionDiagnostic.from_code(
                "INF-GEN-001",
                source_artifact=mapping.artifact_id,
                node_name=target_node.instance_name,
                severity=ErrorSeverity.WARNING,
                message=f"Write semantics warning: {warn}",
            )
        )
    for note in write_mode.notes:
        diagnostics.append(
            ConversionDiagnostic.from_code(
                "INF-GEN-001",
                source_artifact=mapping.artifact_id,
                node_name=target_node.instance_name,
                severity=ErrorSeverity.INFO,
                message=f"Write semantics: {note}",
            )
        )

    anti_join_cte = None
    if write_mode.anti_join_keys:
        used_names = {c.name.lower() for c in ctes}
        anti_join_cte = "ins_src"
        while anti_join_cte in used_names:
            anti_join_cte += "_"
    return (
        render_template(
            "cte_model.sql.j2",
            materialization=write_mode.materialization,
            unique_key=write_mode.unique_key,
            merge_update_columns=write_mode.merge_update_columns,
            anti_join_keys=write_mode.anti_join_keys,
            anti_join_cte=anti_join_cte,
            anti_join_columns=[_sql_ident(p.name) for p in target_node.ports],
            write_mode_warnings=write_mode.warnings,
            tags=proposed.tags,
            ctes=ctes,
            final_projections=final_projections,
            final_from=final_from,
        ),
        write_mode.materialization,
    )


def _generate_unrouted_router_default_sql(
    mapping: MappingIR,
    router_node: NodeIR,
    mart_models: list[ProposedModel],
    proposal: HierarchyProposal,
    *,
    target_dialect: str,
    project_config: ProjectConfig,
    shared_plan: _SharedIntermediatePlan | None = None,
    typeflow: MappingTypeFlow | None = None,
    mapplet_plans: Mapping[str, _ResolvedMappletPlan] | None = None,
) -> str | None:
    """Generate a singular dbt test SQL asserting 0 rows hit an unrouted Router DEFAULT1 branch.

    Returns None when the Router's upstream subgraph is blocked or produces unresolved TODOs,
    so broken/partial mappings do not emit duplicate blocking diagnostics or invalid test SQL.
    """
    graph = MappingGraph.from_mapping(mapping)
    topo_order, _ = graph.topological_order()
    nodes_by_name = {n.instance_name: n for n in mapping.nodes}
    rtr_ancestors = _collect_ancestors(graph, router_node.instance_name)
    rtr_subgraph = rtr_ancestors | {router_node.instance_name}
    all_chain_nodes = [name for name in topo_order if name in rtr_subgraph]
    if not all_chain_nodes:
        return None

    uses_shared = (
        shared_plan is not None
        and bool(rtr_ancestors & shared_plan.shared_node_set)
        and router_node.instance_name not in shared_plan.shared_node_set
    )
    if uses_shared and shared_plan is not None:
        chain_nodes = [
            name
            for name in all_chain_nodes
            if name not in shared_plan.shared_node_set
            and nodes_by_name[name].node_type != "Source Definition"
        ]
    else:
        chain_nodes = all_chain_nodes

    # The test only counts rows, so it uses no output port.
    mapping, _ = _model_mapping(
        mapping,
        chain_nodes,
        [],
        model_name=router_node.instance_name,
        project_config=project_config,
        diagnostics=[],
    )
    nodes_by_name = {n.instance_name: n for n in mapping.nodes}

    if _branch_blockers(
        mapping,
        chain_nodes,
        nodes_by_name,
        mapplet_plans=mapplet_plans,
        row_order=project_config.overrides.row_order,
    ):
        return None
    if _input_default_blockers_for_branch(mapping, chain_nodes, nodes_by_name):
        return None

    models_by_name = {m.model_name: m for m in proposal.models}
    stg_via: dict[str, str] = {}
    router_tags: list[str] = []
    for pm in mart_models:
        tgt_inst = pm.target_instance
        if tgt_inst and router_node.instance_name in _collect_ancestors(graph, tgt_inst):
            for tag in pm.tags:
                if tag not in router_tags:
                    router_tags.append(tag)
            if not uses_shared and not stg_via:
                _collect_intermediate_stg_via(pm.upstream_refs, models_by_name, stg_via)

    _src_ref = _make_src_ref_resolver(proposal, mapping, project_config, stg_via)
    incoming_conns, incoming_pairs = _index_incoming_connectors(mapping.connectors, rtr_subgraph)

    default_grp = router_default_group_name(router_node)
    router_active_groups: dict[str, set[str]] = {router_node.instance_name: {default_grp}}
    for conn in mapping.connectors:
        if conn.to_instance in rtr_subgraph and conn.from_instance != router_node.instance_name:
            src_n = nodes_by_name.get(conn.from_instance)
            if src_n is not None and src_n.node_type == "Router":
                for p in src_n.ports:
                    if p.name == conn.from_field and p.group_name:
                        router_active_groups.setdefault(src_n.instance_name, set()).add(
                            p.group_name
                        )

    needed_after: list[set[tuple[str, str]]] = [set() for _ in range(len(chain_nodes) + 1)]
    for idx in range(len(chain_nodes) - 1, -1, -1):
        needed_after[idx] = set(needed_after[idx + 1])
        for src_pair in incoming_pairs.get(chain_nodes[idx], []):
            needed_after[idx].add(src_pair)

    initial_ctes: list[CteBlock] = []
    initial_port_locations: dict[tuple[str, str], tuple[str, str]] = {}
    initial_cte_available: dict[str, dict[tuple[str, str], str]] = {}
    initial_stream_cte: str | None = None
    if uses_shared and shared_plan is not None:
        base_cte = "shared_base"
        initial_ctes.append(
            CteBlock(
                name=base_cte,
                sql=f"select *\nfrom {ref_jinja(shared_plan.model_name)}",
                comment=f"Shared upstream pipeline from {shared_plan.model_name}",
            )
        )
        initial_stream_cte = base_cte
        initial_cte_available[base_cte] = dict(shared_plan.export_map)
        for pair, col_alias in shared_plan.export_map.items():
            initial_port_locations[pair] = (base_cte, col_alias)

    test_diags: list[ConversionDiagnostic] = []
    tf = typeflow if typeflow is not None else MappingTypeFlow.for_mapping(mapping, target_dialect)
    ctes, _, _, final_from = _lower_node_chain(
        mapping,
        chain_nodes,
        nodes_by_name,
        incoming_conns,
        router_active_groups,
        needed_after,
        src_ref=_src_ref,
        target_dialect=target_dialect,
        project_config=project_config,
        diagnostics=test_diags,
        typeflow=tf,
        initial_ctes=initial_ctes,
        initial_port_locations=initial_port_locations,
        initial_cte_available=initial_cte_available,
        initial_stream_cte=initial_stream_cte,
        mapplet_plans=mapplet_plans,
    )
    if not final_from or any(d.severity == ErrorSeverity.ERROR for d in test_diags):
        return None

    if not router_tags:
        router_tags = [
            f"wf_{slugify(proposal.workflow_name)}",
            f"domain_{slugify(mapping.folder_name)}",
        ]
    test_tags = list(dict.fromkeys([*router_tags, "router_default1"]))
    rendered = render_template(
        "singular_test.sql.j2",
        tags=test_tags,
        comment=(
            f"Router '{router_node.instance_name}' unrouted {default_grp} reject branch "
            "must produce zero rows."
        ),
        ctes=ctes,
        final_from=final_from,
    )
    if has_todo_marker(rendered):
        return None
    return rendered


class DeterministicConversionEngine:
    """Tier 1 deterministic Informatica-to-dbt-core v1 conversion backend."""

    @property
    def name(self) -> str:
        return "deterministic"

    def supports(
        self,
        mapping_ir: MappingIR,
        assessment: ComplexityAssessment,
    ) -> bool:
        return assessment.route in ("DETERMINISTIC", "HYBRID_LLM", "OFFLOAD_ETL")

    def convert(
        self,
        mapping_ir: MappingIR,
        proposal: HierarchyProposal,
        target_dialect: str,
        project_config: ProjectConfig,
    ) -> ConversionResult:
        """Emit dbt-core v1 SQL models and YAML contracts for one MappingIR."""
        loaded_mapplets = _load_project_mapplets(project_config)
        token = _STRING_VARS.set(string_var_names(mapping_ir))
        pm_token = _PM_BUILTINS.set(pm_builtin_values(mapping_ir, proposal.workflow_name))
        vt_token = _VAR_TYPES.set(
            {
                v.name.lstrip("$").lower(): ValueInfo(classify_datatype(v.datatype))
                for v in mapping_ir.variables
            }
        )
        rel_token = _RELATIONS.set(
            _RelationContext(
                built=project_config.built_relations,
                sources={
                    **source_relation_index([mapping_ir], mapplets=loaded_mapplets),
                    **{k: (v[0], v[1]) for k, v in project_config.source_relations.items()},
                },
                own_targets=frozenset(
                    t_name
                    for n in mapping_ir.nodes
                    if n.node_type == "Target Definition"
                    for t_name in (
                        n.transformation_name.lower(),
                        resolve_target_override(mapping_ir, n).effective_table.lower(),
                    )
                ),
            )
        )
        try:
            return self._convert(
                mapping_ir,
                proposal,
                target_dialect,
                project_config,
                loaded_mapplets=loaded_mapplets,
            )
        finally:
            _RELATIONS.reset(rel_token)
            _VAR_TYPES.reset(vt_token)
            _PM_BUILTINS.reset(pm_token)
            _STRING_VARS.reset(token)

    def _convert(
        self,
        mapping_ir: MappingIR,
        proposal: HierarchyProposal,
        target_dialect: str,
        project_config: ProjectConfig,
        *,
        loaded_mapplets: Sequence[MappletIR] = (),
    ) -> ConversionResult:
        diagnostics: list[ConversionDiagnostic] = [
            ConversionDiagnostic.from_code(
                "INF-GEN-025",
                source_artifact=mapping_ir.artifact_id,
                node_name=src.instance_name,
                message=(
                    f"Fixed-width source '{src.transformation_name}' is read as a relation with "
                    "every field as text. Create it from the file in landing/ (Oracle), or load "
                    "it yourself on another target. A number that does not match its picture "
                    "becomes NULL."
                ),
            )
            for src in landed_sources(mapping_ir)
        ]
        emitted: list[EmittedFile] = []
        dialect = normalize_dialect(target_dialect)
        nodes_by_inst = {n.instance_name: n for n in mapping_ir.nodes}
        mapplets_seq = list(loaded_mapplets) if loaded_mapplets else _load_project_mapplets(
            project_config
        )
        mapplet_plans_by_inst, mapplet_plans_by_model = _resolve_mapplet_plans(
            mapping_ir, proposal, mapplets_seq, project_config
        )

        my_models = [m for m in proposal.models if m.source_mapping == mapping_ir.mapping_name]
        reported_source_blockers: set[str] = set()
        covered_pre_post: set[str] = set()
        reported_pre_post_keys: set[tuple[str, str]] = set()
        schema_maps = project_config.overrides.schema_mappings

        for pm in my_models:
            if pm.layer != "staging":
                continue
            src_node = next(
                (
                    n
                    for n in mapping_ir.nodes
                    if n.node_type == "Source Definition"
                    and resolve_source_override(mapping_ir, n).effective_table == pm.source_table
                    and (
                        resolve_source_override(mapping_ir, n).effective_schema is None
                        or pm.source_system
                        == slugify(
                            schema_maps.get(
                                resolve_source_override(mapping_ir, n).effective_schema or "",
                                resolve_source_override(mapping_ir, n).effective_schema or "",
                            )
                        )
                    )
                ),
                None,
            )
            if src_node is None:
                src_node = next(
                    (
                        n
                        for n in mapping_ir.nodes
                        if n.node_type == "Source Definition"
                        and n.transformation_name == pm.source_table
                    ),
                    None,
                )
            from_mapplet_src = False
            if src_node is None and mapplets_seq:
                for mp in mapplets_seq:
                    src_node = next(
                        (
                            n
                            for n in mp.nodes
                            if n.node_type == "Source Definition"
                            and n.transformation_name == pm.source_table
                        ),
                        None,
                    )
                    if src_node is not None:
                        from_mapplet_src = True
                        break
            stg_todos: list[str] = []
            if src_node and src_node.ports:
                source_cols: list[str] = []
                cols: list[str] = []
                seen_aliases: dict[str, str] = {}
                for p in src_node.ports:
                    base_alias = _sql_ident(p.name)
                    alias = base_alias
                    prev = seen_aliases.get(alias)
                    if prev is not None and prev != p.name:
                        collision_reason = (
                            f"Source '{src_node.transformation_name}' columns {prev!r} and "
                            f"{p.name!r} collide on normalized SQL identifier '{alias}'; "
                            "disambiguate the staged column alias."
                        )
                        stg_todos.append(collision_reason)
                        diagnostics.append(
                            _blocker(mapping_ir, src_node.instance_name, collision_reason)
                        )
                        suffix = 2
                        while f"{base_alias}_{suffix}" in seen_aliases:
                            suffix += 1
                        alias = f"{base_alias}_{suffix}"
                    seen_aliases[alias] = p.name
                    if _needs_physical_quoting(p.name):
                        source_cols.append(f"{_quote_physical_ident(p.name, dialect)} as {alias}")
                    elif alias != base_alias:
                        source_cols.append(f"{base_alias} as {alias}")
                    else:
                        source_cols.append(alias)
                    cols.append(alias)
            else:
                source_cols = ["*"]
                cols = ["*"]
            body = render_template(
                "staging_model.sql.j2",
                materialization=pm.materialization,
                tags=pm.tags,
                columns=cols,
                source_columns=source_cols,
                source_system=pm.source_system or slugify(mapping_ir.folder_name),
                source_table=slugify(pm.source_table or pm.model_name),
            )
            if src_node is not None and not from_mapplet_src:
                src_ov = resolve_source_override(mapping_ir, src_node)
                if src_ov.blockers:
                    for b_inst, b_reason in src_ov.blockers:
                        stg_todos.append(b_reason)
                        if src_node.instance_name not in reported_source_blockers:
                            diagnostics.append(_blocker(mapping_ir, b_inst, b_reason))
                    reported_source_blockers.add(src_node.instance_name)
            if stg_todos:
                body = _inject_staging_todos(body, stg_todos)
            content = attach_provenance_header(
                pm.relative_path,
                body,
                folder=mapping_ir.folder_name,
                workflow=proposal.workflow_name,
                mapping=mapping_ir.mapping_name,
                engine=self.name,
                source_sha256=mapping_ir.source_sha256,
            )
            emitted.append(
                EmittedFile(
                    relative_path=pm.relative_path,
                    content=content,
                    file_kind="sql_model",
                )
            )

        mart_models = [
            pm for pm in my_models if pm.layer == "marts" and HISTORY_TAG not in pm.tags
        ]
        primary_int_pm = next(
            (
                pm
                for pm in my_models
                if pm.layer == "intermediate"
                and not pm.model_name.startswith("int_mplt_")
                and "shared_mapplet" not in pm.tags
            ),
            None,
        )
        shared_plan = _plan_shared_intermediate(mapping_ir, mart_models, primary_int_pm)
        typeflow = MappingTypeFlow.for_mapping(mapping_ir, dialect)

        emitted_mapplet_keys: set[tuple[str, str]] = set()
        for pm in my_models:
            if pm.layer != "intermediate":
                continue
            is_mplt_pm = (
                pm.model_name in mapplet_plans_by_model
                or "shared_mapplet" in pm.tags
                or pm.model_name.startswith("int_mplt_")
            )
            if shared_plan is not None and pm.model_name == shared_plan.model_name:
                body = _generate_shared_intermediate_sql(
                    mapping_ir,
                    shared_plan,
                    pm,
                    proposal,
                    target_dialect=dialect,
                    project_config=project_config,
                    diagnostics=diagnostics,
                    typeflow=typeflow,
                    reported_source_blockers=reported_source_blockers,
                    covered_pre_post=covered_pre_post,
                    reported_pre_post_keys=reported_pre_post_keys,
                    mapplet_plans=mapplet_plans_by_inst,
                )
            elif is_mplt_pm:
                mp_plan = mapplet_plans_by_model.get(pm.model_name)
                if mp_plan is None:
                    reason = (
                        f"Shared mapplet model '{pm.model_name}' has no matching MappletIR "
                        "definition (cannot emit a plain select * pass-through)."
                    )
                    diagnostics.append(_blocker(mapping_ir, pm.model_name, reason))
                    empty_sql = (
                        "select 1 as placeholder from dual where 1 = 0"
                        if dialect == "oracle"
                        else "select 1 as placeholder where 1 = 0"
                    )
                    body = render_template(
                        "cte_model.sql.j2",
                        materialization=pm.materialization,
                        unique_key=None,
                        tags=pm.tags,
                        ctes=[
                            CteBlock(
                                name="blocked_mapplet",
                                sql=empty_sql,
                                comment=(
                                    f"{TODO_MARKER}: INF-GEN-006 "
                                    f"{sanitize_sql_comment(reason, limit=140)}"
                                ),
                            )
                        ],
                        final_projections=["placeholder"],
                        final_from="blocked_mapplet",
                    )
                else:
                    emitted_mapplet_keys.add(
                        (mp_plan.folder_name.lower(), mp_plan.mapplet_name.lower())
                    )
                    body = _generate_mapplet_model_sql(
                        mp_plan,
                        pm,
                        proposal,
                        target_dialect=dialect,
                        project_config=project_config,
                        diagnostics=diagnostics,
                        source_mapping=mapping_ir,
                    )
            else:
                up_ref = pm.upstream_refs[0] if pm.upstream_refs else ""
                if up_ref.startswith("source:"):
                    src_s, src_t = up_ref.split(":", 1)[1].split(".", 1)
                    from_expr = source_jinja(src_s, src_t)
                elif up_ref:
                    from_expr = ref_jinja(up_ref)
                else:
                    from_expr = "dual"
                body = render_template(
                    "cte_model.sql.j2",
                    materialization=pm.materialization,
                    unique_key=None,
                    tags=pm.tags,
                    ctes=[
                        CteBlock(
                            name="upstream_base",
                            sql=f"select *\nfrom {from_expr}",
                            comment=pm.rationale,
                        )
                    ],
                    final_projections=["*"],
                    final_from="upstream_base",
                )
            content = attach_provenance_header(
                pm.relative_path,
                body,
                folder=mapping_ir.folder_name,
                workflow=proposal.workflow_name,
                mapping=mapping_ir.mapping_name,
                engine=self.name,
                source_sha256=mapping_ir.source_sha256,
            )
            emitted.append(
                EmittedFile(
                    relative_path=pm.relative_path,
                    content=content,
                    file_kind="sql_model",
                )
            )

        for pm in my_models:
            if pm.layer != "macros":
                continue
            mp_plan = mapplet_plans_by_model.get(pm.model_name)
            if mp_plan is None:
                reason = (
                    f"Shared mapplet macro '{pm.model_name}' has no matching MappletIR definition."
                )
                diagnostics.append(_blocker(mapping_ir, pm.model_name, reason))
                macro_body = render_template(
                    "mapplet_macro.sql.j2",
                    mapplet_name=pm.model_name,
                    mode="unsupported",
                    macro_name=safe_macro_name(pm.model_name),
                    params_signature="input_cte",
                    macro_sql=(
                        f"-- {TODO_MARKER}: INF-GEN-006 {_sql_todo(reason)}\n"
                        "select 1 as placeholder from {{ input_cte }} where 1 = 0"
                    ),
                )
            else:
                emitted_mapplet_keys.add(
                    (mp_plan.folder_name.lower(), mp_plan.mapplet_name.lower())
                )
                macro_body = _generate_mapplet_macro_sql(
                    mp_plan,
                    proposal,
                    target_dialect=dialect,
                    project_config=project_config,
                    diagnostics=diagnostics,
                    source_mapping=mapping_ir,
                )
            content = attach_provenance_header(
                pm.relative_path,
                macro_body,
                folder=mapping_ir.folder_name,
                workflow=proposal.workflow_name,
                mapping=mapping_ir.mapping_name,
                engine=self.name,
                source_sha256=mapping_ir.source_sha256,
            )
            emitted.append(
                EmittedFile(
                    relative_path=pm.relative_path,
                    content=content,
                    file_kind="macro",
                )
            )

        checked_external_mapplets: set[tuple[str, str]] = set()
        for inst_name, mp_plan in mapplet_plans_by_inst.items():
            mp_key = (mp_plan.folder_name.lower(), mp_plan.mapplet_name.lower())
            if (
                mp_key in emitted_mapplet_keys
                or mp_key in checked_external_mapplets
                or mp_plan.kind == "unsupported"
                or mp_plan.proposed is None
            ):
                continue
            checked_external_mapplets.add(mp_key)
            probe_diags: list[ConversionDiagnostic] = []
            if mp_plan.kind == "model":
                probe_sql = _generate_mapplet_model_sql(
                    mp_plan,
                    mp_plan.proposed,
                    proposal,
                    target_dialect=dialect,
                    project_config=project_config,
                    diagnostics=probe_diags,
                    source_mapping=mapping_ir,
                )
            else:
                probe_sql = _generate_mapplet_macro_sql(
                    mp_plan,
                    proposal,
                    target_dialect=dialect,
                    project_config=project_config,
                    diagnostics=probe_diags,
                    source_mapping=mapping_ir,
                )
            probe_errs = [d for d in probe_diags if d.severity == ErrorSeverity.ERROR]
            if probe_errs or has_todo_marker(probe_sql):
                first_msg = (
                    probe_errs[0].message
                    if probe_errs
                    else f"Shared mapplet '{mp_plan.mapplet_name}' emitted unresolved TODO."
                )
                diagnostics.append(
                    _blocker(
                        mapping_ir,
                        inst_name,
                        f"Referenced shared mapplet '{mp_plan.mapplet_name}' failed lowering: "
                        f"{first_msg}",
                    )
                )

        mart_schema_entries: dict[Path, list[dict[str, Any]]] = {}
        for pm in my_models:
            if HISTORY_TAG in pm.tags:
                continue
            if pm.layer != "marts":
                continue
            tgt_node = (
                nodes_by_inst.get(pm.target_instance)
                if pm.target_instance
                else next(
                    (n for n in mapping_ir.nodes if n.node_type == "Target Definition"),
                    None,
                )
            )
            if tgt_node is None:
                continue

            sql_body, effective_materialization = _generate_target_branch_sql(
                mapping_ir,
                tgt_node,
                pm,
                proposal,
                target_dialect=dialect,
                project_config=project_config,
                diagnostics=diagnostics,
                shared_plan=shared_plan,
                typeflow=typeflow,
                reported_source_blockers=reported_source_blockers,
                covered_pre_post=covered_pre_post,
                reported_pre_post_keys=reported_pre_post_keys,
                mapplet_plans=mapplet_plans_by_inst,
            )
            content = attach_provenance_header(
                pm.relative_path,
                sql_body,
                folder=mapping_ir.folder_name,
                workflow=proposal.workflow_name,
                mapping=mapping_ir.mapping_name,
                engine=self.name,
                source_sha256=mapping_ir.source_sha256,
            )
            emitted.append(
                EmittedFile(
                    relative_path=pm.relative_path,
                    content=content,
                    file_kind="sql_model",
                )
            )

            pk_names = [
                _sql_ident(tf.name)
                for tf in tgt_node.ports
                if (tf.key_type or "").upper() == "PRIMARY KEY"
            ]
            accepted_values_by_col = extract_target_accepted_values(
                mapping_ir,
                tgt_node,
                target_dialect=dialect,
                is_incremental=(effective_materialization == "incremental"),
            )
            cols_spec: list[dict[str, Any]] = []
            for tf in tgt_node.ports:
                tests: list[Any] = []
                if (tf.nullable or "").upper() == "NOTNULL":
                    tests.append("not_null")
                if (tf.key_type or "").upper() == "PRIMARY KEY":
                    if "not_null" not in tests:
                        tests.append("not_null")
                    if len(pk_names) == 1:
                        tests.append("unique")
                av_test = accepted_values_by_col.get(tf.name)
                if av_test is not None:
                    tests.append(av_test)
                cols_spec.append(
                    {
                        "name": _sql_ident(tf.name),
                        "data_type": _contract_type(
                            tf, dialect, project_config.overrides.datatype_overrides
                        ),
                        "tests": tests,
                    }
                )
            parent_dir = pm.relative_path.parent
            schema_yml_path = parent_dir / f"_{parent_dir.name}__models.yml"
            mart_schema_entries.setdefault(schema_yml_path, []).append(
                {
                    "name": pm.model_name,
                    "description": (
                        f"Migrated from {mapping_ir.folder_name}/{mapping_ir.mapping_name} "
                        f"target {tgt_node.transformation_name}."
                    ),
                    "enforce_contract": project_config.schema_freeze,
                    "columns": cols_spec,
                    **(
                        {
                            "tests": [
                                {
                                    "dbt_utils.unique_combination_of_columns": {
                                        "combination_of_columns": pk_names
                                    }
                                }
                            ]
                        }
                        if len(pk_names) > 1
                        else {}
                    ),
                }
            )

        for pm in my_models:
            if pm.layer != "snapshots":
                continue
            tgt_node = nodes_by_inst.get(pm.target_instance or "")
            pk_cols = (
                [
                    _sql_ident(p.name)
                    for p in tgt_node.ports
                    if (p.key_type or "").upper() == "PRIMARY KEY"
                ]
                if tgt_node
                else []
            )
            unique_key: str | list[str] = pk_cols[0] if len(pk_cols) == 1 else pk_cols
            check_cols: list[str] = []
            entry = (
                scd2_entry(project_config.overrides, mapping_ir, tgt_node) if tgt_node else None
            )
            if entry is not None and tgt_node is not None:
                check_cols = [_sql_ident(c) for c in entry.tracked]
                diagnostics.append(
                    ConversionDiagnostic.from_code(
                        "INF-GEN-026",
                        source_artifact=mapping_ir.artifact_id,
                        node_name=tgt_node.instance_name,
                        message=(
                            f"SCD Type 2 table '{tgt_node.transformation_name}' is built from the "
                            f"dbt snapshot '{pm.model_name}'. {review_note(entry)}"
                        ),
                    )
                )
            else:
                key = scd2_key(mapping_ir, tgt_node) if tgt_node else pm.model_name
                diagnostics.append(
                    _blocker(
                        mapping_ir,
                        pm.target_instance or pm.model_name,
                        "looks like an SCD Type 2 table. Record the role of its columns in "
                        f"overrides.yml scd2_targets under {key!r}, or record false there when it "
                        "keeps no history.",
                    )
                )
            snapshot_name = pm.model_name
            if not _PLAIN_IDENT_RE.fullmatch(snapshot_name):
                diagnostics.append(
                    _blocker(
                        mapping_ir,
                        pm.model_name,
                        f"snapshot name {snapshot_name!r} is not a plain identifier",
                    )
                )
                snapshot_name = _sql_ident(snapshot_name)
            body = render_template(
                "snapshot_model.sql.j2",
                snapshot_name=snapshot_name,
                target_schema=project_config.overrides.snapshot_schema or "snapshots",
                unique_key=unique_key,
                check_cols=check_cols,
                upstream_model=pm.upstream_refs[0] if pm.upstream_refs else pm.model_name,
            )
            content = attach_provenance_header(
                pm.relative_path,
                body,
                folder=mapping_ir.folder_name,
                workflow=proposal.workflow_name,
                mapping=mapping_ir.mapping_name,
                engine=self.name,
                source_sha256=mapping_ir.source_sha256,
            )
            emitted.append(
                EmittedFile(
                    relative_path=pm.relative_path,
                    content=content,
                    file_kind="snapshot",
                )
            )

        for pm in my_models:
            tgt_node = nodes_by_inst.get(pm.target_instance or "")
            if HISTORY_TAG not in pm.tags or tgt_node is None or not is_scd2_input(tgt_node):
                continue
            entry = scd2_entry(project_config.overrides, mapping_ir, tgt_node)
            if entry is None:
                continue
            columns = table_ports(tgt_node)
            types = {
                p.name.lower(): _contract_type(
                    p, dialect, project_config.overrides.datatype_overrides
                )
                for p in columns
            }
            emitted.append(
                EmittedFile(
                    relative_path=pm.relative_path,
                    content=attach_provenance_header(
                        pm.relative_path,
                        render_template(
                            "scd2_history.sql.j2",
                            tags=pm.tags,
                            snapshot_name=pm.upstream_refs[0],
                            projections=history_projections(
                                entry, [p.name for p in columns], types, _sql_ident
                            ),
                        ),
                        folder=mapping_ir.folder_name,
                        workflow=proposal.workflow_name,
                        mapping=mapping_ir.mapping_name,
                        engine=self.name,
                        source_sha256=mapping_ir.source_sha256,
                    ),
                    file_kind="sql_model",
                )
            )
            if entry.surrogate_key:
                types[entry.surrogate_key.lower()] = None
            history_yml = pm.relative_path.parent / f"_{pm.relative_path.parent.name}__models.yml"
            mart_schema_entries.setdefault(history_yml, []).append(
                {
                    "name": pm.model_name,
                    "description": (
                        f"SCD Type 2 history of {tgt_node.transformation_name}, migrated from "
                        f"{mapping_ir.folder_name}/{mapping_ir.mapping_name}."
                    ),
                    "enforce_contract": False,
                    "columns": [
                        {
                            "name": _sql_ident(p.name),
                            "data_type": types[p.name.lower()],
                            "tests": [],
                        }
                        for p in columns
                    ],
                }
            )

        router_default_plan = find_router_default_targets(mapping_ir, mart_models)
        folder_slug = slugify(mapping_ir.folder_name)
        for reject_pm, router_names in router_default_plan.routed_marts:
            test_rel = (
                Path("tests")
                / folder_slug
                / f"assert_{reject_pm.model_name}__router_default1_empty.sql"
            )
            test_tags = list(dict.fromkeys([*reject_pm.tags, "router_default1"]))
            rtr_label = ", ".join(router_names)
            test_body = render_template(
                "singular_test.sql.j2",
                tags=test_tags,
                comment=(
                    f"Router '{rtr_label}' DEFAULT1 reject branch "
                    f"(model '{reject_pm.model_name}') must produce zero rows."
                ),
                ctes=[],
                final_from=ref_jinja(reject_pm.model_name),
            )
            test_content = attach_provenance_header(
                test_rel,
                test_body,
                folder=mapping_ir.folder_name,
                workflow=proposal.workflow_name,
                mapping=mapping_ir.mapping_name,
                engine=self.name,
                source_sha256=mapping_ir.source_sha256,
            )
            emitted.append(
                EmittedFile(
                    relative_path=test_rel,
                    content=test_content,
                    file_kind="singular_test",
                )
            )

        mapping_slug = slugify(mapping_ir.mapping_name)
        unrouted_rtr_slugs = Counter(
            slugify(n.instance_name) for n in router_default_plan.unrouted_routers
        )
        for rtr_node in router_default_plan.unrouted_routers:
            unrouted_body = _generate_unrouted_router_default_sql(
                mapping_ir,
                rtr_node,
                mart_models,
                proposal,
                target_dialect=dialect,
                project_config=project_config,
                shared_plan=shared_plan,
                typeflow=typeflow,
                mapplet_plans=mapplet_plans_by_inst,
            )
            if unrouted_body is None:
                continue
            base_rtr_slug = slugify(rtr_node.instance_name)
            rtr_slug = (
                stable_stem(rtr_node.instance_name)
                if unrouted_rtr_slugs[base_rtr_slug] > 1
                else base_rtr_slug
            )
            test_rel = (
                Path("tests")
                / folder_slug
                / f"assert_{folder_slug}__{mapping_slug}__{rtr_slug}__router_default1_empty.sql"
            )
            test_content = attach_provenance_header(
                test_rel,
                unrouted_body,
                folder=mapping_ir.folder_name,
                workflow=proposal.workflow_name,
                mapping=mapping_ir.mapping_name,
                engine=self.name,
                source_sha256=mapping_ir.source_sha256,
            )
            emitted.append(
                EmittedFile(
                    relative_path=test_rel,
                    content=test_content,
                    file_kind="singular_test",
                )
            )

        for yml_path, model_entries in sorted(mart_schema_entries.items()):
            sorted_entries = sorted(model_entries, key=lambda e: str(e["name"]))
            yml_body = render_template("models_schema.yml.j2", models=sorted_entries)
            content = attach_provenance_header(
                yml_path,
                yml_body,
                folder=mapping_ir.folder_name,
                workflow=proposal.workflow_name,
                mapping=mapping_ir.mapping_name,
                engine=self.name,
                source_sha256=mapping_ir.source_sha256,
            )
            emitted.append(
                EmittedFile(relative_path=yml_path, content=content, file_kind="schema_yml")
            )

        uncovered_nodes = [
            n for n in mapping_ir.nodes if n.instance_name not in covered_pre_post
        ]
        leftover_pre_post = collect_node_pre_post_sql(mapping_ir, uncovered_nodes)
        covered_pre_post.update(n.instance_name for n in uncovered_nodes)
        leftover_pre_post.extend(
            collect_unattached_session_pre_post_sql(mapping_ir, covered_pre_post)
        )
        if leftover_pre_post:
            extra_todos: list[str] = []
            for item in leftover_pre_post:
                snippet = sanitize_sql_comment(item.sql_text, limit=120)
                reason = (
                    f"{item.hook_kind} on '{item.node_name}' ('{snippet}') cannot be "
                    "auto-emitted as a dbt pre_hook/post_hook (generated models must be "
                    "read-only SELECTs under INF-VAL-005); review and port to an approved "
                    "dbt hook or Airflow task."
                )
                diagnostics.append(_blocker(mapping_ir, item.node_name, reason))
                extra_todos.append(f"{item.hook_kind} on {item.node_name}: {snippet}")
            target_idx = next(
                (
                    i
                    for i, ef in enumerate(emitted)
                    if ef.file_kind == "sql_model" and "marts" in ef.relative_path.parts
                ),
                next(
                    (i for i, ef in enumerate(emitted) if ef.file_kind == "sql_model"),
                    None,
                ),
            )
            if target_idx is not None:
                ef = emitted[target_idx]
                raw_body = strip_provenance_header(ef.content)
                todo_lines = "\n".join(
                    f"-- {TODO_MARKER}: INF-GEN-006 {_sql_todo(t)}"
                    for t in extra_todos
                )
                if "\nwith\n" in raw_body:
                    new_body = raw_body.replace("\nwith\n", f"\n{todo_lines}\n\nwith\n", 1)
                elif "\nwith source_data as (" in raw_body:
                    new_body = _inject_staging_todos(raw_body, extra_todos)
                else:
                    new_body = f"{todo_lines}\n{raw_body}"
                emitted[target_idx] = ef.model_copy(
                    update={
                        "content": attach_provenance_header(
                            ef.relative_path,
                            new_body,
                            folder=mapping_ir.folder_name,
                            workflow=proposal.workflow_name,
                            mapping=mapping_ir.mapping_name,
                            engine=self.name,
                            source_sha256=mapping_ir.source_sha256,
                        )
                    }
                )

        diagnostics.extend(
            escaped_jinja_diagnostics(emitted, source_artifact=mapping_ir.artifact_id)
        )
        todo_files = [ef for ef in emitted if has_todo_marker(ef.content)]
        has_errors = any(d.severity == ErrorSeverity.ERROR for d in diagnostics)
        if todo_files and not has_errors:
            for ef in todo_files:
                diagnostics.append(
                    ConversionDiagnostic.from_code(
                        "INF-GEN-006",
                        source_artifact=mapping_ir.artifact_id,
                        target_path=ef.relative_path,
                        message=(
                            f"Blocked for review: emitted file '{ef.relative_path}' "
                            f"contains an unresolved {TODO_MARKER} placeholder."
                        ),
                    )
                )
            has_errors = True
        status = "PARTIAL" if (has_errors or todo_files) else "CONVERTED"
        return ConversionResult(
            artifact_id=mapping_ir.artifact_id,
            engine_name=self.name,
            files=emitted,
            diagnostics=diagnostics,
            status=status,
        )


_NUMERIC_DATATYPES = frozenset(
    {"integer", "small integer", "smallint", "bigint", "decimal", "double", "real", "number"}
)


def _datatype_default(datatype: str) -> str | None:
    """PowerCenter's value for a parameter or variable with no initial value."""
    key = datatype.strip().lower()
    if key in _STRING_DATATYPES:
        return ""
    if key in _NUMERIC_DATATYPES:
        return "0"
    if key in ("date/time", "date", "timestamp"):
        return "1753-01-01 00:00:00"
    return None


def _effective_vars(mapping: MappingIR) -> dict[str, str]:
    """Return one mapping's var values.

    Parameter-file values override declared initial values, which override the
    datatype default PowerCenter uses when neither is given. Session metadata parameters
    used solely in table-name/prefix/connection overrides (e.g. $SourceTableName) are
    resolved statically and omitted so they do not become unused dbt_project.yml vars.
    """
    values: dict[str, str] = {}
    for mv in mapping.variables:
        value = mv.default_value
        if value is None:
            value = _datatype_default(mv.datatype)
        if value is not None:
            values[mv.name.lstrip("$").lower()] = value
    values.update({k.lstrip("$").lower(): v for k, v in mapping.resolved_params.items()})
    for meta_only in override_only_param_names(mapping):
        values.pop(meta_only, None)
    return values


def collect_var_values(mappings: list[MappingIR]) -> dict[str, dict[str, list[str]]]:
    """Map each dbt var name to its distinct values and the mappings that use each value."""
    by_var: dict[str, dict[str, list[str]]] = {}
    for m in mappings:
        for name, value in _effective_vars(m).items():
            users = by_var.setdefault(name, {}).setdefault(value, [])
            if m.artifact_id not in users:
                users.append(m.artifact_id)
    return by_var


def var_conflict_diagnostics(mappings: list[MappingIR]) -> list[ConversionDiagnostic]:
    """Report vars that one global dbt_project.yml default cannot serve correctly."""
    diags: list[ConversionDiagnostic] = []
    for name, values in sorted(collect_var_values(mappings).items()):
        if len(values) < 2:
            continue
        detail = "; ".join(f"{v!r} in {', '.join(users)}" for v, users in values.items())
        diags.append(
            ConversionDiagnostic.from_code(
                "INF-GEN-020",
                source_artifact=f"var:{name}",
                message=(
                    f"dbt var '{name}' has different values: {detail}. No project default "
                    "is emitted; pass it per run (--vars) or rename the parameter per mapping."
                ),
            )
        )
    return diags


def emit_project_scaffolding(
    proposals: list[HierarchyProposal],
    mappings: list[MappingIR],
    *,
    target_dialect: str,
    project_config: ProjectConfig,
    project_name: str = "enterprise_dwh",
    referenced_sources: Iterable[tuple[str, str]] = (),
    mapplets: Sequence[MappletIR] | None = None,
) -> list[EmittedFile]:
    """Emit dbt_project, packages, selectors, _sources, and Apache Hop manifests.

    referenced_sources: (source system, table) pairs that emitted SQL reads through
    source() (lookups, SQL overrides); each one is declared even without a staging model.
    """
    emitted: list[EmittedFile] = []
    dialect = normalize_dialect(target_dialect)
    ordered_proposals = sorted(
        proposals, key=lambda p: (p.folder_name, p.workflow_name, p.proposal_id)
    )
    ordered_mappings = sorted(mappings, key=lambda m: m.artifact_id)
    mappings_by_folder_name: dict[tuple[str, str], MappingIR] = {}
    mappings_by_bare_name: dict[str, list[MappingIR]] = {}
    for m in ordered_mappings:
        mappings_by_folder_name[(m.folder_name, m.mapping_name)] = m
        mappings_by_bare_name.setdefault(m.mapping_name, []).append(m)

    def _lookup_mapping(folder_name: str, mapping_name: str) -> MappingIR | None:
        exact = mappings_by_folder_name.get((folder_name, mapping_name))
        if exact is not None:
            return exact
        cands = mappings_by_bare_name.get(mapping_name, [])
        return cands[0] if len({c.folder_name for c in cands}) == 1 else None
    eff_mapplets = list(mapplets) if mapplets is not None else _load_project_mapplets(
        project_config
    )
    mapplet_pseudo_mappings = [
        MappingIR(
            source_file=mp.source_file,
            source_sha256=mp.source_sha256,
            folder_name=mp.folder_name,
            mapping_name=mp.mapplet_name,
            nodes=mp.nodes,
            connectors=mp.connectors,
            variables=mp.variables,
        )
        for mp in sorted(eff_mapplets, key=lambda item: (item.folder_name, item.mapplet_name))
    ]
    all_units = [*ordered_mappings, *mapplet_pseudo_mappings]

    by_var = collect_var_values(all_units)
    dbt_vars = {
        name: next(iter(values)) for name, values in sorted(by_var.items()) if len(values) == 1
    }

    primary_wf = "*"
    primary_folder = "shared"

    proj_body = render_template(
        "dbt_project.yml.j2",
        project_name=slugify(project_name),
        profile_name="corporate_dwh",
        dbt_vars=dbt_vars,
    )
    emitted.append(
        EmittedFile(
            relative_path=Path("dbt_project.yml"),
            content=attach_provenance_header(
                Path("dbt_project.yml"),
                proj_body,
                folder=primary_folder,
                workflow=primary_wf,
            ),
            file_kind="project_yml",
        )
    )

    pkg_body = render_template("packages.yml.j2", packages_mode=project_config.packages_mode)
    emitted.append(
        EmittedFile(
            relative_path=Path("packages.yml"),
            content=attach_provenance_header(
                Path("packages.yml"),
                pkg_body,
                folder=primary_folder,
                workflow=primary_wf,
            ),
            file_kind="packages_yml",
        )
    )

    selector_registry = NameRegistry(namespace="selector")
    sel_by_name: dict[str, Any] = {}
    for idx, prop in enumerate(ordered_proposals):
        prop_owner = f"{prop.folder_name}/{prop.workflow_name}#{idx}"
        for sel in prop.selectors:
            selector_registry.register(sel.name, prop_owner)
            sel_by_name[sel.name] = sel
    all_selectors = [sel_by_name[name] for name in sorted(sel_by_name)]
    if all_selectors:
        sel_body = render_template("selectors.yml.j2", selectors=all_selectors)
        emitted.append(
            EmittedFile(
                relative_path=Path("selectors.yml"),
                content=attach_provenance_header(
                    Path("selectors.yml"),
                    sel_body,
                    folder=primary_folder,
                    workflow=primary_wf,
                ),
                file_kind="selectors_yml",
            )
        )

    sources_by_sys: dict[str, dict[str, dict[str, Any]]] = {}
    schema_by_sys: dict[str, str] = {}
    schema_maps = project_config.overrides.schema_mappings
    for prop in ordered_proposals:
        for pm in prop.models:
            if pm.layer != "staging" or not pm.source_table:
                continue
            src_sys = pm.source_system or slugify(prop.folder_name)
            tbl_slug = slugify(pm.source_table)
            m = _lookup_mapping(prop.folder_name, pm.source_mapping)
            src_node: NodeIR | None = None
            src_ov = None
            if m is not None:
                for n in m.nodes:
                    if n.node_type != "Source Definition":
                        continue
                    cand_ov = resolve_source_override(m, n)
                    if cand_ov.effective_table == pm.source_table and (
                        cand_ov.effective_schema is None
                        or src_sys
                        == slugify(
                            schema_maps.get(cand_ov.effective_schema, cand_ov.effective_schema)
                        )
                    ):
                        src_node = n
                        src_ov = cand_ov
                        break
                if src_node is None:
                    src_node = next(
                        (
                            n
                            for n in m.nodes
                            if n.node_type == "Source Definition"
                            and n.transformation_name == pm.source_table
                        ),
                        None,
                    )
                    if src_node is not None:
                        src_ov = resolve_source_override(m, src_node)
            if src_node is None and mapplet_pseudo_mappings:
                for mp_m in mapplet_pseudo_mappings:
                    src_node = next(
                        (
                            n
                            for n in mp_m.nodes
                            if n.node_type == "Source Definition"
                            and n.transformation_name == pm.source_table
                        ),
                        None,
                    )
                    if src_node is not None:
                        src_ov = resolve_source_override(mp_m, src_node)
                        break
            if src_ov is not None and src_ov.effective_schema:
                mapped_schema = schema_maps.get(src_ov.effective_schema, src_ov.effective_schema)
                schema_by_sys.setdefault(src_sys, mapped_schema)
            cols = (
                [
                    _source_yaml_column(
                        p, dialect, project_config.overrides.datatype_overrides
                    )
                    for p in src_node.ports
                ]
                if src_node
                else []
            )
            sources_by_sys.setdefault(src_sys, {})[tbl_slug] = {
                "name": tbl_slug,
                "identifier": pm.source_table,
                "description": f"Ingested PowerCenter source {pm.source_table}.",
                "columns": cols,
            }

    corpus_sources = {
        (sys_name, slugify(phys)): phys
        for sys_name, phys in source_relation_index(
            ordered_mappings, mapplets=eff_mapplets
        ).values()
    }
    src_defs: dict[str, NodeIR] = {}
    for m in all_units:
        for n in m.nodes:
            if n.node_type == "Source Definition":
                s_ov = resolve_source_override(m, n)
                src_defs[s_ov.effective_table.lower()] = n
                src_defs.setdefault(n.transformation_name.lower(), n)
                if s_ov.effective_schema:
                    mapped = schema_maps.get(s_ov.effective_schema, s_ov.effective_schema)
                    schema_by_sys.setdefault(slugify(mapped), mapped)
    lkp_ports_by_table: dict[str, dict[str, PortIR]] = {}
    for m in all_units:
        for n in m.nodes:
            if n.node_type != "Lookup Procedure":
                continue
            if assess_flatfile_lookup(m, n).is_flat_file:
                continue
            lkp_ov = resolve_lookup_override(m, n)
            lkp_tbl = lkp_ov.effective_table.lower() if lkp_ov.effective_table else ""
            if not lkp_tbl:
                continue
            if lkp_ov.effective_schema:
                mapped = schema_maps.get(lkp_ov.effective_schema, lkp_ov.effective_schema)
                schema_by_sys.setdefault(slugify(mapped), mapped)
            bucket = lkp_ports_by_table.setdefault(lkp_tbl, {})
            for p in n.ports:
                if _is_lookup_table_port(p):
                    bucket.setdefault(p.name.lower(), p)
    for src_sys, tbl_slug in sorted(set(referenced_sources)):
        if tbl_slug in sources_by_sys.get(src_sys, {}):
            continue
        phys = corpus_sources.get((src_sys, tbl_slug), tbl_slug)
        node = src_defs.get(phys.lower())
        ports: list[PortIR] = (
            list(node.ports)
            if node is not None
            else list(lkp_ports_by_table.get(phys.lower(), {}).values())
        )
        sources_by_sys.setdefault(src_sys, {})[tbl_slug] = {
            "name": tbl_slug,
            "identifier": phys,
            "description": f"PowerCenter table {phys} read by a lookup or SQL override.",
            "columns": [
                _source_yaml_column(
                    p, dialect, project_config.overrides.datatype_overrides
                )
                for p in ports
            ],
        }

    for src_sys, tables_map in sorted(sources_by_sys.items()):
        src_yml_path = Path("models") / "staging" / src_sys / f"_{src_sys}__sources.yml"
        body = render_template(
            "sources.yml.j2",
            source_system=src_sys,
            schema_name=schema_by_sys.get(src_sys, src_sys),
            tables=[tables_map[k] for k in sorted(tables_map)],
        )
        emitted.append(
            EmittedFile(
                relative_path=src_yml_path,
                content=attach_provenance_header(
                    src_yml_path,
                    body,
                    folder=primary_folder,
                    workflow=primary_wf,
                ),
                file_kind="sources_yml",
            )
        )

    if dialect == "oracle":
        landing: dict[Path, str] = {}
        for m in ordered_mappings:
            for n in landed_sources(m):
                table = resolve_source_override(m, n).effective_table
                declared = [
                    (sys_name, slug)
                    for sys_name, tables_map in sources_by_sys.items()
                    for slug, entry in tables_map.items()
                    if entry["identifier"].lower() == table.lower()
                ]
                if not declared:
                    continue
                if len(declared) > 1:
                    raise ValueError(f"Fixed-width source {table} is declared in two schemas")
                src_sys, tbl_slug = declared[0]
                ddl_path = Path("landing") / f"{src_sys}__{tbl_slug}.sql"
                try:
                    ddl = external_table_ddl(
                        m,
                        n,
                        schema=schema_by_sys.get(src_sys, src_sys),
                        table=table,
                        column_ref=lambda name: _source_col_ref(name, "oracle"),
                    )
                except LayoutError as exc:
                    raise ValueError(f"Cannot write {ddl_path}: {exc}") from exc
                if landing.setdefault(ddl_path, ddl) != ddl:
                    raise ValueError(f"Two sources need a different {ddl_path}")
        emitted += [
            EmittedFile(
                relative_path=path,
                content=attach_provenance_header(
                    path, ddl, folder=primary_folder, workflow=primary_wf
                ),
                file_kind="landing_ddl",
            )
            for path, ddl in sorted(landing.items())
        ]

    offloaded_mappings = {
        (spec.folder_name or prop.folder_name, spec.mapping_name)
        for prop in ordered_proposals
        for spec in prop.offload_specs
    }
    seeds_by_folder: dict[str, dict[str, dict[str, Any]]] = {}
    seed_csv_by_path: dict[Path, tuple[str, str]] = {}
    seed_name_owners: dict[str, tuple[str, tuple[tuple[str, str], ...], str]] = {}
    seed_name_registry = NameRegistry(namespace="dbt_seed")
    for m in all_units:
        if (m.folder_name, m.mapping_name) in offloaded_mappings:
            continue
        if m.activity_status == "DORMANT":
            continue
        connected_instances = {
            inst
            for c in m.connectors
            for inst in (c.from_instance, c.to_instance)
            if inst
        }
        for n in m.nodes:
            if n.node_type != "Lookup Procedure":
                continue
            if m.connectors and n.instance_name not in connected_instances:
                continue
            ff_lkp = assess_flatfile_lookup(m, n)
            if not ff_lkp.eligible_for_seed:
                continue
            assert (
                ff_lkp.seed_name is not None
                and ff_lkp.folder_slug is not None
                and ff_lkp.seed_rel_path is not None
            )
            lkp_ports = [p for p in n.ports if _is_lookup_table_port(p)]
            fallback_type = "varchar2(4000)" if dialect == "oracle" else "varchar"
            col_specs = [
                {
                    "name": _sql_ident(p.name),
                    "data_type": (
                        _contract_type(
                            p, dialect, project_config.overrides.datatype_overrides
                        )
                        or fallback_type
                    ),
                }
                for p in lkp_ports
            ]
            sig_cols = tuple((c["name"], c["data_type"]) for c in col_specs)
            prev_owner = seed_name_owners.get(ff_lkp.seed_name)
            if prev_owner is not None:
                if prev_owner != (ff_lkp.folder_slug, sig_cols, ff_lkp.delimiter):
                    seed_name_registry.register(
                        ff_lkp.seed_name,
                        f"{m.artifact_id}:{n.instance_name} ({ff_lkp.seed_rel_path.as_posix()})",
                    )
                continue
            seed_name_registry.register(
                ff_lkp.seed_name,
                f"{m.artifact_id}:{n.instance_name} ({ff_lkp.seed_rel_path.as_posix()})",
            )
            seed_name_owners[ff_lkp.seed_name] = (
                ff_lkp.folder_slug,
                sig_cols,
                ff_lkp.delimiter,
            )
            csv_content = render_seed_csv_header(
                [c["name"] for c in col_specs],
                delimiter=ff_lkp.delimiter,
            )
            seed_csv_by_path[ff_lkp.seed_rel_path] = (csv_content, m.folder_name)
            seeds_by_folder.setdefault(ff_lkp.folder_slug, {})[ff_lkp.seed_name] = {
                "name": ff_lkp.seed_name,
                "description": (
                    f"Scaffold seed for delimited flat-file Lookup '{n.instance_name}' "
                    f"({ff_lkp.source_filename}). Populate CSV rows before running dbt seed."
                ),
                "delimiter": ff_lkp.delimiter,
                "columns": col_specs,
            }

    for seed_csv_path in sorted(seed_csv_by_path):
        csv_content, _ = seed_csv_by_path[seed_csv_path]
        emitted.append(
            EmittedFile(
                relative_path=seed_csv_path,
                content=csv_content,
                file_kind="seed_csv",
            )
        )
    for folder_slug, folder_seeds in sorted(seeds_by_folder.items()):
        seeds_yml_path = Path("seeds") / folder_slug / "_seeds.yml"
        seeds_body = render_template(
            "seeds.yml.j2",
            seeds=[folder_seeds[k] for k in sorted(folder_seeds)],
        )
        emitted.append(
            EmittedFile(
                relative_path=seeds_yml_path,
                content=attach_provenance_header(
                    seeds_yml_path,
                    seeds_body,
                    folder=folder_slug,
                    workflow=primary_wf,
                ),
                file_kind="seeds_yml",
            )
        )

    offload_registry = NameRegistry(namespace="offload_manifest")
    for idx, prop in enumerate(ordered_proposals):
        if not prop.offload_specs and not prop.command_tasks:
            continue
        prop_owner = f"{prop.folder_name}/{prop.workflow_name}#{idx}"
        items: list[dict[str, Any]] = []
        for spec in prop.offload_specs:
            m = _lookup_mapping(spec.folder_name or prop.folder_name, spec.mapping_name)
            src_entries = []
            tgt_entries = []
            if m:
                for n in m.nodes:
                    if n.node_type == "Source Definition":
                        src_entries.append(
                            {
                                "name": n.transformation_name,
                                "database_type": n.attributes.get("database_type", "unknown"),
                                "flatfile_delimited": n.attributes.get("flatfile_delimited", "N/A"),
                                "codepage": n.attributes.get("flatfile_codepage", "MS1252"),
                                "columns_count": len(n.ports),
                            }
                        )
                    elif n.node_type == "Target Definition":
                        tgt_entries.append(
                            {
                                "name": n.transformation_name,
                                "database_type": n.attributes.get("database_type", "unknown"),
                                "flatfile_delimited": n.attributes.get("flatfile_delimited", "N/A"),
                                "columns_count": len(n.ports),
                            }
                        )
            items.append(
                {
                    "pipeline_name": hop_pipeline_name(spec.mapping_name),
                    "mapping_name": spec.mapping_name,
                    "reason": spec.reason,
                    "sources": src_entries,
                    "targets": tgt_entries,
                }
            )
        manifest_rel = (
            prop.offload_specs[0].manifest_path
            if prop.offload_specs
            else prop.command_tasks[0].manifest_path
        )
        offload_registry.register(manifest_rel.as_posix(), prop_owner)
        hop_body = render_template(
            "hop_offload.yml.j2",
            workflow_name=prop.workflow_name,
            folder_name=prop.folder_name,
            items=items,
            command_tasks=prop.command_tasks,
        )
        emitted.append(
            EmittedFile(
                relative_path=manifest_rel,
                content=attach_provenance_header(
                    manifest_rel,
                    hop_body,
                    folder=prop.folder_name,
                    workflow=prop.workflow_name,
                ),
                file_kind="offload_manifest",
            )
        )

    scaffolding_registry = NameRegistry(namespace="scaffolding_file")
    for idx, ef in enumerate(emitted):
        scaffolding_registry.register(
            ef.relative_path.as_posix(),
            f"{ef.file_kind}[{idx}]:{ef.relative_path.as_posix()}",
        )

    return emitted


def merge_schema_yml_files(files: list[EmittedFile]) -> list[EmittedFile]:
    """Merge multiple schema_yml EmittedFiles targeting the same relative_path deterministically."""
    import yaml

    from inf2dbt.convert.dbt_emitter import merge_provenance_headers
    from inf2dbt.core.strict_yaml import load_yaml_strict

    by_path: dict[Path, list[EmittedFile]] = {}
    others: list[EmittedFile] = []
    for f in files:
        if f.file_kind == "schema_yml":
            by_path.setdefault(f.relative_path, []).append(f)
        else:
            others.append(f)

    merged_ymls: list[EmittedFile] = []
    for rel_path, group in sorted(by_path.items()):
        if len(group) == 1:
            merged_ymls.append(group[0])
            continue
        models_by_name: dict[str, dict[str, Any]] = {}
        for ef in sorted(group, key=lambda item: item.content):
            doc = load_yaml_strict(ef.content) or {}
            for m_entry in doc.get("models", []):
                if isinstance(m_entry, dict) and m_entry.get("name"):
                    name = str(m_entry["name"])
                    models_by_name.setdefault(name, m_entry)
        combined_models = [models_by_name[name] for name in sorted(models_by_name)]
        yml_body = yaml.safe_dump(
            {"version": 2, "models": combined_models},
            sort_keys=False,
            allow_unicode=True,
        )
        content = merge_provenance_headers(
            rel_path,
            [ef.content for ef in group],
            yml_body,
        )
        merged_ymls.append(
            EmittedFile(
                relative_path=rel_path,
                content=content,
                file_kind="schema_yml",
            )
        )

    return others + merged_ymls


def built_relation_index(
    proposals: list[HierarchyProposal], mappings: list[MappingIR]
) -> dict[str, str]:
    """Map each physical target table that a proposed model builds to that model's name."""
    by_name: dict[tuple[str, str], MappingIR] = {
        (m.folder_name, m.mapping_name): m for m in mappings
    }
    index: dict[str, str] = {}
    for prop in proposals:
        for pm in prop.models:
            if not pm.target_instance or INPUT_TAG in pm.tags or pm.layer == "snapshots":
                continue
            mapping = by_name.get((prop.folder_name, pm.source_mapping))
            node = next(
                (
                    n
                    for n in (mapping.nodes if mapping else [])
                    if n.instance_name == pm.target_instance
                    and n.node_type == "Target Definition"
                ),
                None,
            )
            if node is not None:
                tgt_ov = resolve_target_override(mapping, node) if mapping is not None else None
                eff_name = (
                    tgt_ov.effective_table if tgt_ov is not None else node.transformation_name
                )
                index.setdefault(eff_name.lower(), pm.model_name)
    return index


def find_shared_targets(mappings: list[MappingIR]) -> dict[str, list[tuple[str, str]]]:
    """Map each physical target loaded by 2+ target instances to its (artifact, instance) list.

    One dbt model owns one relation, so a table written by several instances or mappings
    (for example a param branch and a main branch, or a load and a reset mapping) cannot be
    split into separate models without losing writes.
    """
    writers: dict[str, list[tuple[str, str]]] = {}
    for m in mappings:
        for n in m.nodes:
            if n.node_type != "Target Definition":
                continue
            attrs = merged_node_attrs(m, n)
            conn = attrs.get("connection:DB Connection", "").strip().lower()
            tgt_ov = resolve_target_override(m, n)
            prefix = (tgt_ov.effective_schema or "").strip().lower()
            tbl = tgt_ov.effective_table.strip().lower()
            key = f"{conn}/{prefix}.{tbl}" if prefix else f"{conn}/{tbl}"
            writers.setdefault(key, []).append((m.artifact_id, n.instance_name))
    return {k: v for k, v in writers.items() if len(v) > 1}


def shared_target_blockers(
    mapping: MappingIR, shared: dict[str, list[tuple[str, str]]]
) -> list[ConversionDiagnostic]:
    """Return INF-GEN-006 errors for targets of this mapping that other writers also load."""
    diags: list[ConversionDiagnostic] = []
    for key, writers in sorted(shared.items()):
        mine = [inst for art, inst in writers if art == mapping.artifact_id]
        if not mine:
            continue
        others = ", ".join(f"{a}:{i}" for a, i in writers)
        diags.append(
            _blocker(
                mapping,
                mine[0],
                f"target table '{key.split('/', 1)[1]}' is loaded by {len(writers)} writers "
                f"({others}); one dbt model cannot own it. Design a single model "
                "(union or ordered incremental steps) before converting.",
            )
        )
    return diags
