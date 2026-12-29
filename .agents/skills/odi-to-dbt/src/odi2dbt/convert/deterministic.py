"""Deterministic Tier 1 ODI 12c -> dbt-core v1 SQL, snapshot, YAML, and offload generator.

Every column is resolved at attribute level: each generated CTE exposes its columns under
unique aliases (``<component>__<attribute>``), and every ODI reference ``COMP.ATTR`` is
mapped to the CTE column that carries it. Components or properties whose semantics the
engine does not reproduce exactly are never approximated: they produce an ERROR diagnostic
(ODI-GEN-007 and friends) and a ``TODO(odi2dbt)`` placeholder that ``odi2dbt validate``
rejects.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

import sqlglot
from sqlglot import exp

from odi2dbt.analyze.graph import ComponentGraph, build_component_graph
from odi2dbt.analyze.lookup_seeds import (
    FileLookupSeedSpec,
    is_fixed_width_file_component,
    mapping_lookup_seeds,
    render_seed_csv_header,
)
from odi2dbt.analyze.reusable import (
    ReusableMappingIndex,
    collect_reusable_sources,
    has_cdc_source_recursive,
    input_signatures,
    is_reusable_component,
    is_shared_model_eligible,
    output_signatures,
    parse_is_flatten,
)
from odi2dbt.analyze.scd2 import suggested_roles
from odi2dbt.convert.blocking import add_blocking_markers
from odi2dbt.convert.dbt_emitter import (
    escaped_jinja_diagnostics,
    provenance_name,
    render_template,
    shared_jinja_diagnostics,
)
from odi2dbt.convert.dialects import resolve_target_datatype, sql_datatype
from odi2dbt.convert.engine import ConversionResult, GeneratedFile
from odi2dbt.convert.expr_translator import (
    TODO_MARKER,
    TranslatedExpr,
    odi_var_name,
    outside_literals,
    todo_placeholder,
    translate_odi_expression,
)
from odi2dbt.convert.legacy_tests import (
    ModelTargetRef,
    RelationCatalog,
    SourceTableRef,
    build_component_tests,
    ref_call,
    source_call,
)
from odi2dbt.convert.outer_join import (
    analyze_outer_join_condition,
    condition_has_oracle_join_mark,
    property_expression_parts,
)
from odi2dbt.convert.typeflow import (
    SESSION_NO_SQL,
    OdiTypeFlow,
    ValueInfo,
    ValueType,
    classify_datatype,
    is_numeric_type,
    is_string_type,
)
from odi2dbt.core import escaping
from odi2dbt.core.scd2 import history_projections, review_note
from odi2dbt.ingest.property_accounting import unaccounted_properties
from odi2dbt.ingest.var_parser import (
    find_referenced_refreshed_vars,
    lookup_refreshed_var,
    resolve_refreshed_var_override,
    scan_var_refs,
    xml_refresh_index,
)
from odi2dbt.models.config import ProjectConfig
from odi2dbt.models.diagnostics import ConversionDiagnostic, ErrorSeverity
from odi2dbt.models.ir import AttributeIR, ComponentIR, MappingIR
from odi2dbt.models.proposal import UNRESOLVED_MATERIALIZATION, HierarchyProposal, ProposedModel
from odi2dbt.propose.hierarchy_planner import (
    SET_MATERIALIZATION_OVERRIDE,
    CdcWatermarkResolution,
    _lookup_schema_override,
    _override,
    analyze_unmapped_target_column,
    apply_scd2_targets,
    cdc_source_reason,
    compute_merge_exclude_columns,
    extract_update_key,
    insert_only_missing_key_blocker,
    is_scd2_history,
    mapping_source_dialect,
    resolve_cdc_watermark,
    resolve_column_override,
    resolve_ikm_load_plan,
    resolve_shared_intermediate_plan,
    resolve_target_load_order,
    scd2_entry,
    slugify,
    target_type_blocker_message,
    upstream_components,
    upstream_source_components,
)

_SIMPLE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_RESERVED = {
    "ALL", "AND", "AS", "BY", "CASE", "CHECK", "COLUMN", "CONSTRAINT", "CREATE", "CROSS",
    "CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP", "DATE", "DEFAULT", "DISTINCT", "ELSE",
    "END", "EXCEPT", "FALSE", "FOR", "FROM", "FULL", "GRANT", "GROUP", "HAVING", "IN", "INNER",
    "INTERSECT", "INTERVAL", "INTO", "IS", "JOIN", "LEFT", "LEVEL", "LIKE", "LIMIT", "NATURAL",
    "NOT", "NULL", "OF", "ON", "OR", "ORDER", "OUTER", "RIGHT", "ROW", "ROWS", "SELECT", "SET",
    "TABLE", "THEN", "TIME", "TIMESTAMP", "TO", "TRUE", "UNION", "USER", "USING", "VALUES",
    "WHEN", "WHERE", "WITH", "COMMENT", "SIZE", "UID", "ROWNUM", "ROWID", "MODE", "NUMBER",
}
_STRING_TYPES = ("CHAR", "STRING", "TEXT", "CLOB", "NCLOB", "LONG", "XML")
__all__ = ["DeterministicOdiEngine", "SESSION_NO_SQL", "is_numeric_type", "is_string_type"]
_SUPPORTED_TRANSFORMS = {
    "FILTER", "JOIN", "EXPRESSION", "AGGREGATE", "DISTINCT", "SORTER", "SORT", "DATASET",
    "LOOKUP", "SET", "REUSABLEMAPPING", "REUSABLE_MAPPING",
}
_JOIN_KEYWORDS = {
    "INNER": "inner join",
    "LEFT_OUTER": "left join",
    "LEFT OUTER": "left join",
    "LEFT": "left join",
    "RIGHT_OUTER": "right join",
    "RIGHT OUTER": "right join",
    "RIGHT": "right join",
    "FULL_OUTER": "full outer join",
    "FULL OUTER": "full outer join",
    "FULL": "full outer join",
    "CROSS": "cross join",
}


_MANUAL_GROUP_BY_RE = re.compile(r"GROUP[\s_-]*BY", re.I)
_BOOL_FLAG_PREFIXES = ("IS_", "USE_", "HAS_", "ENABLE_")
_NTH_INDEX_PROPS = (
    "NTH_ROW_NUMBER",
    "NTH_ROW",
    "NTH_ROW_INDEX",
    "NTH_INDEX",
    "NTH_VALUE",
    "NTH_POSITION",
    "MATCH_ROW_NUMBER",
    "MULTIPLE_MATCH_ROW_NUMBER",
    "MULTIPLE_MATCH_NTH",
    "MATCH_ROW_POSITION",
    "SINGLE_ROW_POSITION",
    "ROW_NUMBER",
    "ROW_INDEX",
    "NTH",
)
_SET_OPERATORS = {
    "UNION": "union",
    "UNION ALL": "union all",
    "UNION_ALL": "union all",
    "MINUS": "except",
    "EXCEPT": "except",
    "INTERSECT": "intersect",
}


def _norm_prop_key(name: str) -> str:
    return re.sub(r"[\s-]+", "_", name.strip().upper())


def _paren_set_sql(sql: str) -> str:
    return f"(\n{escaping.indent_sql(sql)}\n)"


def _combine_set_branches(branches: list[str], ops: list[str], *, source_dialect: str) -> str:
    """Combine SET branches with explicit parentheses matching source-dialect precedence.

    Oracle evaluates all set operators (UNION, UNION ALL, INTERSECT, MINUS) strictly left to
    right, whereas Postgres, DuckDB, and ANSI SQL bind INTERSECT tighter than UNION/EXCEPT.
    """
    if len(branches) == 2:
        return f"{branches[0]}\n{ops[0]}\n{branches[1]}"

    if (source_dialect or "oracle").strip().lower() == "oracle":
        sql = branches[0]
        for idx, (op, br) in enumerate(zip(ops, branches[1:], strict=True)):
            if idx > 0:
                sql = _paren_set_sql(sql)
            sql = f"{sql}\n{op}\n{br}"
        return sql

    runs: list[list[str]] = [[branches[0]]]
    outer_ops: list[str] = []
    for op, br in zip(ops, branches[1:], strict=True):
        if op == "intersect":
            runs[-1].append(br)
        else:
            outer_ops.append(op)
            runs.append([br])

    def _join_intersect(items: list[str], *, wrap_outer: bool) -> str:
        res = items[0]
        for idx, br in enumerate(items[1:]):
            if idx > 0:
                res = _paren_set_sql(res)
            res = f"{res}\nintersect\n{br}"
        return _paren_set_sql(res) if (wrap_outer and len(items) > 1) else res

    terms = [_join_intersect(run, wrap_outer=bool(outer_ops)) for run in runs]
    sql = terms[0]
    for idx, (op, term) in enumerate(zip(outer_ops, terms[1:], strict=True)):
        if idx > 0:
            sql = _paren_set_sql(sql)
        sql = f"{sql}\n{op}\n{term}"
    return sql


def _needs_quoting(ident: str) -> bool:
    return not (_SIMPLE_IDENT_RE.match(ident) and ident.upper() not in _RESERVED)


def quote_ident(name: str, dialect: str) -> str:
    """Render a physical column/table name for dbt SQL; quote only when the name needs it.

    The name comes from the export: a quoted name is also escaped for dbt (jinja_text), so a
    `{{` in it prints literally. Use the result only as SQL text in a dbt file.
    """
    if not _needs_quoting(name):
        return name
    return escaping.jinja_text(exp.to_identifier(name, quoted=True).sql(dialect=_sg_dialect(dialect)))


def _ref_jinja(model_name: str) -> str:
    """`{{ ref('model') }}` with the name written as a Jinja string literal (jinja_str)."""
    return "{{ " + ref_call(model_name) + " }}"


def _source_jinja(schema: str, table: str) -> str:
    """`{{ source('schema', 'table') }}` with both names written with jinja_str."""
    return "{{ " + source_call(schema, table) + " }}"


def _source_table_identifier(src_comp: ComponentIR, staged_table: str) -> tuple[str, bool]:
    """Resolve physical identifier and quoting flag for a dbt source table entry.

    FILE datastores (and dotted physical names like ``CUSTOMER_SRC_FILE.csv``) are staged
    by offload manifests under the sanitized ``staged_table`` name rather than queried by
    raw filename. Ordinary SQL tables keep their physical identifier and are quoted only
    when reserved or not a plain SQL identifier.
    """
    raw = (src_comp.table_name or src_comp.name).strip()
    is_file = (
        src_comp.comp_type.upper() == "FILE"
        or (src_comp.technology or "").upper() == "FILE"
    )
    ident = staged_table if (is_file or "." in raw) else raw
    return ident, _needs_quoting(ident)


def _sg_dialect(dialect: str) -> str:
    d = (dialect or "oracle").lower()
    return {"postgresql": "postgres", "sqlserver": "tsql"}.get(d, d)


@dataclass
class _Flow:
    """Output of one component: a relation and its columns keyed by (COMP, ATTR)."""

    relation: str
    cols: dict[tuple[str, str], str] = field(default_factory=dict)

    def scope(self, qualify: bool = True) -> dict[tuple[str, str], tuple[str | None, str]]:
        rel = self.relation if qualify else None
        return {k: (rel, v) for k, v in self.cols.items()}


@dataclass
class _Lowering:
    ctes: list[tuple[str, str]] = field(default_factory=list)
    flows: dict[str, _Flow] = field(default_factory=dict)
    cte_owners: dict[str, str] = field(default_factory=dict)


@dataclass
class _BlockedItem:
    """An EXPRESSION attribute that could not be converted, before its users are known."""

    name: str
    alias: str
    placeholder: str
    errors: list[ConversionDiagnostic]


def _blocked_item_token(index: int) -> str:
    """Stand-in for a blocked attribute. XML cannot hold NUL, so no export text can match it."""
    return f"\x00{index}\x00"


class DeterministicOdiEngine:
    """Deterministic Tier 1 ODI 12c -> dbt-core v1 ConversionEngine."""

    name = "deterministic"

    def __init__(
        self,
        *,
        reusable_mappings: Sequence[MappingIR] | Mapping[str, MappingIR] | None = None,
    ) -> None:
        self._default_reusable_mappings = reusable_mappings

    def convert(
        self,
        mapping_ir: MappingIR,
        proposal: HierarchyProposal,
        config: ProjectConfig,
        *,
        reusable_mappings: Sequence[MappingIR] | Mapping[str, MappingIR] | None = None,
    ) -> ConversionResult:
        legacy_targets = {c.name: c for c in mapping_ir.target_components}
        mapping_ir = apply_scd2_targets(mapping_ir, config.overrides)
        self._m = mapping_ir
        self._root_artifact_id = mapping_ir.artifact_id
        self._cfg = config
        self._tgt = config.target_dialect
        self._src = mapping_source_dialect(mapping_ir)
        self._diags: list[ConversionDiagnostic] = []
        self._alias_prefix = ""
        self._cte_prefix = ""
        self._is_reusable_ctx = False
        effective_reusables = (
            reusable_mappings if reusable_mappings is not None else self._default_reusable_mappings
        )
        self._rm_index = ReusableMappingIndex(effective_reusables)
        self._rm_stack: frozenset[str] = frozenset()
        self._rm_extra_vars: dict[str, str] = {}
        self._shared_rm_models: dict[str, ProposedModel] = {
            pm.reusable_mapping.upper(): pm
            for pm in proposal.models
            if pm.layer == "intermediate" and pm.reusable_mapping
        }
        self._shared_rm_emitted: dict[str, list[tuple[str, str, ValueInfo]]] = {}
        self._shared_rm_files: list[GeneratedFile] = []
        self._stg_by_rm_source: dict[tuple[str, str], ProposedModel] = {}
        if proposal.skip:
            reason = proposal.skip_reason or (
                "mapping is DORMANT"
                if mapping_ir.activity_status == "DORMANT"
                else "marked skip in proposal"
            )
            diag = ConversionDiagnostic.from_code(
                "ODI-ANA-008",
                source_artifact=mapping_ir.artifact_id,
                severity=ErrorSeverity.INFO,
                message=(
                    f"Mapping '{mapping_ir.mapping_name}' skipped per approved proposal "
                    f"({reason}); no dbt models emitted."
                ),
            )
            return ConversionResult(
                artifact_id=mapping_ir.artifact_id,
                status="SKIPPED",
                engine_name=self.name,
                files=[],
                diagnostics=[diag],
                shared={},
            )
        self._comps = {c.name: c for c in mapping_ir.components}
        self._comps_upper = {c.name.upper(): c for c in mapping_ir.components}
        self._seed_by_comp: dict[str, FileLookupSeedSpec] = mapping_lookup_seeds(mapping_ir)
        self._seeds_by_folder: dict[str, list[dict[str, Any]]] = {}
        self._emitted_seed_csvs: dict[Path, str] = {}
        self._aliases: dict[tuple[str, str], str] = {}
        self._used_aliases: set[str] = set()
        self._used_ctes: set[str] = set()
        self._refresh_index = xml_refresh_index(mapping_ir)
        self._known_var_short_names = {
            (v.get("name") or "").strip().lstrip("#:").split(".")[-1].lower()
            for v in mapping_ir.variables
            if (v.get("name") or "").strip()
        }
        self._blocked_refreshed_vars: set[str] = set()
        self._blocked_items: list[_BlockedItem] = []
        files: list[GeneratedFile] = []
        self._extra_files: list[GeneratedFile] = []
        prov_header = _provenance_sql_header(mapping_ir)
        self._prov_header = prov_header
        folder_slug = slugify(proposal.folder_name)

        if getattr(mapping_ir, "deploy_props", None):
            cmds = {k: v for k, v in mapping_ir.deploy_props.items() if k.endswith("_CMD") and v}
            if cmds:
                self._block(None, f"deployment spec runs {', '.join(sorted(cmds))} commands")

        for d in getattr(mapping_ir, "ingest_diagnostics", None) or []:
            if d.severity.value == "ERROR":
                self._diags.append(d)

        stg_by_comp: dict[str, ProposedModel] = {}
        stg_by_model_name: dict[str, ProposedModel] = {}
        for m in proposal.models:
            if m.layer == "staging":
                stg_by_model_name[m.model_name] = m
                if not m.reusable_mapping:
                    for comp_name in [m.source_component, *m.shared_source_components]:
                        if comp_name:
                            stg_by_comp[comp_name] = m

        reusable_sources = collect_reusable_sources(mapping_ir, self._rm_index)
        rm_source_by_key: dict[tuple[str, str], ComponentIR] = {}
        rm_source_by_stg_name: dict[str, ComponentIR] = {}
        for rm_owner, rm_src in reusable_sources:
            rm_key = (rm_owner.artifact_id.upper(), rm_src.name)
            rm_source_by_key[rm_key] = rm_src
            raw_mod = rm_src.model_name or rm_owner.project_name or mapping_ir.project_name or "odi_raw"
            rm_schema = slugify(_lookup_schema_override(raw_mod, config.overrides.schema_overrides))
            rm_tbl = slugify(rm_src.table_name or rm_src.name)
            ov_name = _override(rm_owner, rm_src, config.overrides.model_name_overrides)
            rm_stg_name = str(ov_name or f"stg_{rm_schema}__{rm_tbl}")
            rm_source_by_stg_name.setdefault(rm_stg_name, rm_src)
            if rm_stg_name in stg_by_model_name:
                self._stg_by_rm_source[rm_key] = stg_by_model_name[rm_stg_name]

        self._relation_catalog = RelationCatalog()
        self._fk_registry: dict[str, dict[Any, dict[str, Any]]] = {"sources": {}, "models": {}}
        staging_specs: list[tuple[ProposedModel, ComponentIR, str, str, str, bool]] = []
        for pm in [m for m in proposal.models if m.layer == "staging"]:
            src_comp: ComponentIR | None = None
            if pm.reusable_mapping:
                src_comp = rm_source_by_key.get((pm.reusable_mapping.upper(), pm.source_component or ""))
            if src_comp is None:
                src_comp = self._comps.get(pm.source_component or "")
            if src_comp is None:
                src_comp = rm_source_by_stg_name.get(pm.model_name)
            if src_comp is None:
                self._block(pm.source_component, f"staging model {pm.model_name} has no source component")
                continue
            ref_spec = (
                pm.upstream_refs[0].removeprefix("source:") if pm.upstream_refs else f"odi_raw.{slugify(src_comp.name)}"
            )
            src_schema, src_table = ref_spec.split(".", 1) if "." in ref_spec else ("odi_raw", ref_spec)
            src_ident, quote_source_ident = _source_table_identifier(src_comp, src_table)
            staging_specs.append((pm, src_comp, src_schema, src_table, src_ident, quote_source_ident))
            self._relation_catalog.add_source(
                SourceTableRef(
                    source_schema=src_schema,
                    table_name=src_table,
                    identifier=src_ident,
                    comp_name=src_comp.name,
                    columns=tuple(a.name for a in src_comp.attributes),
                )
            )
        for pm in [m for m in proposal.models if m.layer == "marts"]:
            tgt_comp = self._comps.get(pm.target_component or "")
            if tgt_comp is not None:
                self._relation_catalog.add_model(
                    ModelTargetRef(
                        model_name=pm.model_name,
                        table_name=tgt_comp.table_name or tgt_comp.name,
                        comp_name=tgt_comp.name,
                        model_schema=tgt_comp.model_name or folder_slug,
                        columns=tuple(a.name for a in tgt_comp.attributes),
                    )
                )

        sources_by_schema: dict[str, dict[str, Any]] = {}
        for pm, src_comp, src_schema, src_table, src_ident, quote_source_ident in staging_specs:
            cols = [quote_ident(a.name, self._tgt) for a in src_comp.attributes]
            if not cols:
                self._block(src_comp.name, "source datastore has no attributes")
                cols = [todo_placeholder("ODI-GEN-007", f"{src_comp.name} has no attributes")]
            stg_header = _staging_header(src_schema, src_comp)
            sql = render_template(
                "model_staging.sql.j2",
                provenance_header=stg_header,
                columns=cols,
                source_schema=src_schema,
                source_table=src_table,
                where_clause=None,
            )
            files.append(GeneratedFile(relative_path=Path(pm.relative_path), content=sql, file_kind="sql_model"))
            schema_entry = sources_by_schema.setdefault(
                src_schema,
                {"source_schema": src_schema, "source_model_label": src_comp.model_name or src_schema, "tables": []},
            )
            if not any(t["name"] == src_table for t in schema_entry["tables"]):
                src_tests = build_component_tests(
                    src_comp,
                    is_target=False,
                    owner_label=f"src_{src_schema}_{src_table}",
                    owner_jinja=_source_jinja(src_schema, src_table),
                    catalog=self._relation_catalog,
                    source_dialect=self._src,
                    target_dialect=self._tgt,
                    source_artifact=self._m.artifact_id,
                    provenance_header=stg_header,
                    preferred_source_schema=src_schema,
                )
                self._diags.extend(src_tests.diagnostics)
                self._extra_files.extend(src_tests.singular_tests)
                self._fk_registry["sources"][(src_schema, src_table)] = {
                    "source_schema": src_schema,
                    "table_name": src_table,
                    "identifier": src_ident,
                    "comp_name": src_comp.name,
                    "columns": [a.name for a in src_comp.attributes],
                    "fk_specs": src_tests.fk_specs,
                    "target_dialect": self._tgt,
                    "provenance_header": stg_header,
                }
                schema_entry["tables"].append(
                    {
                        "name": src_table,
                        "identifier": src_ident,
                        "quote_identifier": quote_source_ident,
                        "data_tests": src_tests.table_tests,
                        "columns": [
                            {
                                "name": a.name,
                                "quote": _needs_quoting(a.name),
                                "data_type": sql_datatype(
                                    a,
                                    self._tgt,
                                    source_dialect=self._src,
                                    allow_lossy_fallback=True,
                                )
                                or "",
                                "tests": src_tests.column_tests.get(a.name, []),
                            }
                            for a in src_comp.attributes
                        ],
                    }
                )

        self._graph = build_component_graph(self._m)
        self._typeflow = OdiTypeFlow.for_mapping(
            self._m, source_dialect=self._src, target_dialect=self._tgt
        )
        self._register_overridden_var_types()
        if self._graph.has_cycle:
            self._block(None, "the component graph has a cycle")

        cdc_sources = [s for s in mapping_ir.source_components if cdc_source_reason(s) is not None]
        for comp in mapping_ir.components:
            if comp.role != "SOURCE":
                comp_cdc = cdc_source_reason(comp)
                if comp_cdc is not None:
                    self._diag(
                        "ODI-GEN-006",
                        comp.name,
                        f"Component '{comp.name}' has {comp_cdc}, which is only supported on source "
                        "datastores with cdc_watermark_overrides.",
                    )
        marts = [
            m
            for m in proposal.models
            if m.layer == "marts" and not is_scd2_history(m, proposal.snapshots)
        ]
        targets = [self._comps.get(pm.target_component or "") for pm in marts]
        target_inputs = [self._target_input(t) if t else None for t in targets]
        int_models = [m for m in proposal.models if m.layer == "intermediate" and not m.reusable_mapping]
        stg_name_by_comp = {
            **{comp_name: pm.model_name for comp_name, pm in stg_by_comp.items()},
            **{comp_name: spec.seed_name for comp_name, spec in self._seed_by_comp.items()},
        }
        rm_refs_by_comp, shared_rm_comps, has_reusable_cdc = self._reusable_plan_hints(mapping_ir)
        shared_int = (
            resolve_shared_intermediate_plan(
                mapping_ir,
                self._graph,
                [t.name for t in targets if t is not None],
                stg_name_by_comp,
                extra_refs_by_comp=rm_refs_by_comp,
                shared_reusable_comps=shared_rm_comps,
                has_reusable_cdc=has_reusable_cdc,
            )
            if (int_models and not cdc_sources and not has_reusable_cdc and all(t is not None for t in targets))
            else None
        )

        use_int = False
        sink_flow: _Flow | None = None
        branch_low = _Lowering()
        low = _Lowering()
        if shared_int is not None:
            shared_low = self._lower_flow(stg_by_comp, only_components=shared_int.shared_components)
            sink_flow = shared_low.flows.get(shared_int.sink_component)
            remaining = frozenset(
                c.name
                for c in mapping_ir.components
                if c.role != "TARGET" and c.name not in shared_int.shared_components
            )
            if sink_flow is not None:
                use_int = True
                int_pm = int_models[0]
                int_body = _with_ctes(shared_low.ctes, f"select * from {sink_flow.relation}")
                files.append(
                    GeneratedFile(
                        relative_path=Path(int_pm.relative_path),
                        content=render_template(
                            "model_intermediate.sql.j2",
                            provenance_header=prov_header,
                            body_sql=int_body,
                        ),
                        file_kind="sql_model",
                    )
                )
                int_cte = self._cte_name("shared", "int")
                branch_low.ctes.append((int_cte, f"select * from {_ref_jinja(int_pm.model_name)}"))
                branch_low.cte_owners[int_cte] = shared_int.sink_component
                branch_low.flows[shared_int.sink_component] = _Flow(int_cte, dict(sink_flow.cols))
                if remaining:
                    self._lower_flow(
                        stg_by_comp,
                        only_components=remaining,
                        satisfied=shared_int.shared_components,
                        existing_low=branch_low,
                    )
            else:
                low = self._lower_flow(
                    stg_by_comp,
                    only_components=remaining,
                    satisfied=shared_int.shared_components,
                    existing_low=shared_low,
                )
        else:
            low = self._lower_flow(stg_by_comp)

        mart_by_target = {pm.target_component: pm for pm in marts if pm.target_component}
        snapshot_by_target = {sn.target_component: sn for sn in proposal.snapshots if sn.target_component}
        tlo_plan = resolve_target_load_order(
            mapping_ir,
            mart_by_target,
            snapshot_by_target,
            all_models=proposal.models,
        )
        if tlo_plan.blocker is not None:
            self._diag("ODI-GEN-007", None, f"Blocked for review: {tlo_plan.blocker}.")

        marts_meta: list[dict[str, Any]] = []
        handled_cdc_sources: set[str] = set()
        for pm, tgt_comp, tgt_in in zip(marts, targets, target_inputs, strict=True):
            if tgt_comp is None:
                self._block(pm.target_component, f"mart {pm.model_name} has no target component")
                continue
            if tgt_comp.comp_type.upper() not in ("DATASTORE", "TABLE"):
                self._block(
                    tgt_comp.name,
                    f"target is an ODI {tgt_comp.comp_type} object; its load logic (levels, SCD, cube "
                    "aggregation or file write) is not a plain table load",
                )
            up_sources = upstream_source_components(mapping_ir, self._graph, tgt_comp.name)
            cdc_resolutions: list[CdcWatermarkResolution] = []
            for src_comp in up_sources:
                cdc_res = resolve_cdc_watermark(
                    mapping_ir,
                    src_comp,
                    tgt_comp,
                    materialization=pm.materialization,
                    overrides=self._cfg.overrides,
                )
                if cdc_res is not None:
                    handled_cdc_sources.add(src_comp.name)
                    cdc_resolutions.append(cdc_res)
            cdc_blocker_msgs = {r.blocker for r in cdc_resolutions if r.blocker}
            for _rm_owner, rm_src in reusable_sources:
                rm_cdc_res = resolve_cdc_watermark(
                    mapping_ir,
                    rm_src,
                    tgt_comp,
                    materialization=pm.materialization,
                    overrides=self._cfg.overrides,
                )
                if rm_cdc_res is not None and rm_cdc_res.blocker:
                    cdc_blocker_msgs.add(rm_cdc_res.blocker)
            tgt_cdc = cdc_source_reason(tgt_comp)
            if tgt_cdc is not None:
                cdc_blocker_msgs.add(
                    f"component '{tgt_comp.name}' has {tgt_cdc}, which is only supported on source "
                    "datastores with cdc_watermark_overrides"
                )
            ikm_plan = resolve_ikm_load_plan(mapping_ir, tgt_comp, self._cfg.overrides)
            handled_blocker_msgs = set(cdc_blocker_msgs)
            if tlo_plan.blocker is not None:
                handled_blocker_msgs.add(tlo_plan.blocker)
            if ikm_plan.option_blocker is not None:
                handled_blocker_msgs.add(ikm_plan.option_blocker)
            if ikm_plan.insert_only_anti_join:
                handled_blocker_msgs.add(insert_only_missing_key_blocker(ikm_plan.ikm_name))
            for attr in tgt_comp.attributes:
                unmapped_chk = analyze_unmapped_target_column(
                    mapping_ir,
                    tgt_comp,
                    attr,
                    materialization=pm.materialization,
                    incremental_strategy=pm.incremental_strategy,
                    unique_key=pm.unique_key,
                    overrides=self._cfg.overrides,
                )
                if (
                    unmapped_chk is not None
                    and unmapped_chk.blocker is not None
                    and unmapped_chk.include_in_review_blockers
                ):
                    handled_blocker_msgs.add(unmapped_chk.blocker)
                type_ov = resolve_column_override(
                    mapping_ir, tgt_comp, attr.name, self._cfg.overrides.type_overrides
                )
                type_res = resolve_target_datatype(
                    attr,
                    self._tgt,
                    source_dialect=self._src,
                    override_type=type_ov,
                )
                if type_res.lossy_reason is not None:
                    handled_blocker_msgs.add(
                        target_type_blocker_message(attr.name, type_res.lossy_reason)
                    )
            review_problems = [p for p in pm.review_blockers if p not in handled_blocker_msgs]
            for problem in review_problems:
                self._diag("ODI-GEN-011", tgt_comp.name, f"Target '{tgt_comp.name}': {problem}")
            unresolved_load = pm.materialization == UNRESOLVED_MATERIALIZATION
            if unresolved_load and not review_problems and ikm_plan.option_blocker is None:
                self._diag(
                    "ODI-GEN-011",
                    tgt_comp.name,
                    f"Target '{tgt_comp.name}': the dbt materialization is unresolved; "
                    f"{SET_MATERIALIZATION_OVERRIDE}.",
                )
                review_problems.append("unresolved materialization")

            guards: list[str] = []
            anti_join_keys: list[str] = []
            if ikm_plan.option_blocker is not None:
                self._diag(
                    "ODI-GEN-006",
                    tgt_comp.name,
                    f"Target '{tgt_comp.name}': {ikm_plan.option_blocker}.",
                )
                guards.append(
                    todo_placeholder("ODI-GEN-006", f"{tgt_comp.name}: unsupported IKM load option")
                )
            elif (
                ikm_plan.insert_only_anti_join
                and pm.materialization == "incremental"
                and pm.incremental_strategy == "append"
            ):
                raw_keys = list(pm.unique_key)
                if not raw_keys:
                    raw_keys, _ = extract_update_key(mapping_ir, tgt_comp, self._cfg.overrides)
                if not raw_keys:
                    self._diag(
                        "ODI-GEN-006",
                        tgt_comp.name,
                        f"Target '{tgt_comp.name}': {insert_only_missing_key_blocker(ikm_plan.ikm_name)}.",
                    )
                    guards.append(
                        todo_placeholder("ODI-GEN-006", f"{tgt_comp.name}: UPDATE=false missing update key")
                    )
                else:
                    tgt_attr_map = {a.name.lower(): a.name for a in tgt_comp.attributes}
                    missing_keys = [k for k in raw_keys if k.lower() not in tgt_attr_map]
                    if missing_keys:
                        self._diag(
                            "ODI-GEN-006",
                            tgt_comp.name,
                            f"Target '{tgt_comp.name}': UPDATE=false update key column(s) "
                            f"{missing_keys} do not exist on target; set unique_key_overrides.",
                        )
                        guards.append(
                            todo_placeholder("ODI-GEN-006", f"{tgt_comp.name}: unknown UPDATE=false key")
                        )
                    else:
                        anti_join_keys = [tgt_attr_map[k.lower()] for k in raw_keys]
            elif pm.materialization == "incremental" and pm.incremental_strategy == "merge" and not pm.unique_key:
                self._diag(
                    "ODI-GEN-006",
                    tgt_comp.name,
                    f"Incremental merge model '{pm.model_name}' has no update key; set unique_key_overrides.",
                )
                guards.append(
                    todo_placeholder("ODI-GEN-006", f"{tgt_comp.name}: incremental merge missing unique_key")
                )
            if review_problems:
                guards.append(
                    todo_placeholder("ODI-GEN-011", f"{tgt_comp.name}: load strategy needs review")
                )
            if tlo_plan.blocker is not None:
                guards.append(
                    todo_placeholder("ODI-GEN-007", f"{tgt_comp.name}: unrepresentable TARGET_LOAD_ORDER")
                )
            mart_where_guard = _combine_guards(guards)
            materialization_todo: str | None = None
            if unresolved_load:
                todo_code = "ODI-GEN-006" if ikm_plan.option_blocker is not None else "ODI-GEN-011"
                materialization_todo = (
                    f"{TODO_MARKER}: {todo_code} {_comment_safe(tgt_comp.name)}: the dbt "
                    "materialization is unresolved; set materialization_overrides in overrides.yml"
                )
            effective_merge_exclude: list[str] = []
            if pm.materialization == "incremental" and pm.incremental_strategy == "merge":
                effective_merge_exclude = list(
                    dict.fromkeys(
                        [
                            *pm.merge_exclude_columns,
                            *compute_merge_exclude_columns(tgt_comp, pm.unique_key),
                        ]
                    )
                )
            pred_by_cte: dict[str, str] = {}
            for cdc_res in cdc_resolutions:
                src_flow = low.flows.get(cdc_res.source_component)
                if cdc_res.blocker is not None:
                    self._diag(
                        "ODI-GEN-006",
                        cdc_res.source_component,
                        f"Target '{tgt_comp.name}': {cdc_res.blocker}.",
                    )
                    if src_flow is not None:
                        placeholder = todo_placeholder(
                            "ODI-GEN-006",
                            f"{cdc_res.source_component}: CDC watermark override required",
                        )
                        pred_by_cte[src_flow.relation] = f"\nwhere {placeholder} is not null"
                else:
                    assert cdc_res.source_column is not None and cdc_res.target_column is not None
                    if src_flow is not None:
                        src_col_sql = quote_ident(cdc_res.source_column, self._tgt)
                        tgt_col_sql = quote_ident(cdc_res.target_column, self._tgt)
                        pred_by_cte[src_flow.relation] = (
                            "\n{% if is_incremental() %}\n"
                            "where (\n"
                            f"    (select max({tgt_col_sql}) from {{{{ this }}}}) is null\n"
                            f"    or {src_col_sql} > (select max({tgt_col_sql}) from {{{{ this }}}})\n"
                            ")\n"
                            "{% endif %}"
                        )
            if use_int:
                assert shared_int is not None and sink_flow is not None
                if tgt_in == shared_int.sink_component:
                    scope = sink_flow.scope(qualify=False)
                    from_sql = _ref_jinja(int_models[0].model_name)
                    body = self._target_select(
                        tgt_comp,
                        scope,
                        from_sql,
                        pm=pm,
                        ctes=[],
                        anti_join_keys=anti_join_keys,
                        mart_where_guard=mart_where_guard,
                    )
                else:
                    flow = branch_low.flows.get(tgt_in) if tgt_in else None
                    if flow is None:
                        self._block(tgt_comp.name, "target has no single resolvable upstream component")
                        flow = _Flow(relation="upstream")
                    branch_comps = upstream_components(
                        mapping_ir,
                        self._graph,
                        tgt_comp.name,
                        stop_at=shared_int.sink_component,
                    )
                    target_ctes = [
                        (name, body_sql)
                        for name, body_sql in branch_low.ctes
                        if branch_low.cte_owners.get(name) in branch_comps
                    ]
                    body = self._target_select(
                        tgt_comp,
                        flow.scope(),
                        flow.relation,
                        pm=pm,
                        ctes=target_ctes,
                        anti_join_keys=anti_join_keys,
                        mart_where_guard=mart_where_guard,
                    )
            else:
                flow = low.flows.get(tgt_in) if tgt_in else None
                if flow is None:
                    self._block(tgt_comp.name, "target has no single resolvable upstream component")
                    flow = _Flow(relation="upstream")
                up_comps = upstream_components(mapping_ir, self._graph, tgt_comp.name)
                raw_ctes = (
                    [
                        (name, body_sql)
                        for name, body_sql in low.ctes
                        if low.cte_owners.get(name) in up_comps
                    ]
                    if up_comps
                    else list(low.ctes)
                )
                target_ctes = [
                    (name, body_sql + pred_by_cte[name])
                    if (name in pred_by_cte and "\nfrom " in body_sql)
                    else (name, body_sql)
                    for name, body_sql in raw_ctes
                ]
                body = self._target_select(
                    tgt_comp,
                    flow.scope(),
                    flow.relation,
                    pm=pm,
                    ctes=target_ctes,
                    anti_join_keys=anti_join_keys,
                    mart_where_guard=mart_where_guard,
                )
            pred_model = tlo_plan.predecessor_by_target.get(tgt_comp.name)
            if pred_model:
                body = f"-- depends_on: {_ref_jinja(pred_model)}\n{body}"
            sql = render_template(
                "model_mart.sql.j2",
                provenance_header=prov_header,
                materialization_todo=materialization_todo,
                materialization=pm.materialization,
                incremental_strategy=pm.incremental_strategy,
                unique_key=pm.unique_key,
                merge_exclude_columns=effective_merge_exclude,
                body_sql=body,
            )
            files.append(GeneratedFile(relative_path=Path(pm.relative_path), content=sql, file_kind="sql_model"))
            marts_meta.append(self._model_yml_entry(pm, tgt_comp, folder_slug=folder_slug))

        for snp in proposal.snapshots:
            tgt_comp = self._comps.get(snp.target_component)
            for src_comp in upstream_source_components(mapping_ir, self._graph, snp.target_component):
                cdc_reason = cdc_source_reason(src_comp)
                if cdc_reason is not None:
                    handled_cdc_sources.add(src_comp.name)
                    self._diag(
                        "ODI-GEN-006",
                        src_comp.name,
                        f"CDC source '{src_comp.name}' ({cdc_reason}) feeds snapshot '{snp.snapshot_name}'; "
                        "dbt snapshots do not support is_incremental() watermark filtering.",
                    )
            entry = scd2_entry(mapping_ir, tgt_comp, config.overrides) if tgt_comp else None
            if entry is None:
                roles = suggested_roles(tgt_comp) if tgt_comp else ""
                self._diag(
                    "ODI-GEN-003",
                    snp.target_component,
                    f"Target '{snp.target_component}' uses an ODI Slowly Changing Dimension IKM; a "
                    "dbt snapshot has different history columns (dbt_valid_from/to) than the ODI "
                    "SCD table (surrogate key, current flag, start/end dates). Record the role of "
                    f"its columns in overrides.yml scd2_targets. ODI model: {roles}.",
                )
            else:
                self._diag(
                    "ODI-GEN-015",
                    snp.target_component,
                    f"SCD Type 2 table '{snp.target_component}' is built from the dbt snapshot "
                    f"'{snp.snapshot_name}'. {review_note(entry)}",
                )
                for column in entry.input_columns():
                    if quote_ident(column, self._tgt) != column:
                        self._block(
                            snp.target_component,
                            f"snapshot column '{column}' needs quotes, which dbt does not add",
                        )
            cols = [quote_ident(a.name, self._tgt) for a in (tgt_comp.attributes if tgt_comp else [])] or ["*"]
            snapshot_name = snp.snapshot_name
            if not _SIMPLE_IDENT_RE.match(snapshot_name):
                # `{% snapshot NAME %}` is Jinja code: only a plain identifier may go there.
                self._block(snp.target_component, "snapshot name is not a plain identifier")
                snapshot_name = "snp_" + re.sub(r"[^A-Za-z0-9_]+", "_", snapshot_name).strip("_")
            snp_sql = render_template(
                "snapshot_scd2.sql.j2",
                provenance_header=prov_header,
                snapshot_name=snapshot_name,
                target_schema=self._cfg.overrides.snapshot_schema or f"snapshots_{folder_slug}",
                unique_key=snp.unique_key,
                strategy=snp.strategy,
                check_cols=snp.check_cols,
                updated_at=snp.updated_at,
                columns=cols,
                upstream_ref=snp.upstream_ref,
                todo=(
                    f"{TODO_MARKER}: ODI-GEN-003 review SCD layout of {snp.target_component}"
                    if entry is None
                    else None
                ),
            )
            files.append(GeneratedFile(relative_path=Path(snp.relative_path), content=snp_sql, file_kind="snapshot"))
            view = next(
                (pm for pm in proposal.models if is_scd2_history(pm, [snp])), None
            )
            if entry is not None and view is not None:
                legacy = legacy_targets[snp.target_component]
                types = {a.name.lower(): self._scd2_type(legacy, a) for a in legacy.attributes}
                body = render_template(
                    "scd2_history.sql.j2",
                    tags=[],
                    snapshot_name=snapshot_name,
                    projections=history_projections(
                        entry,
                        [a.name for a in legacy.attributes],
                        types,
                        lambda name: quote_ident(name, self._tgt),
                    ),
                )
                files.append(
                    GeneratedFile(
                        relative_path=Path(view.relative_path),
                        content=f"{prov_header}\n{body}",
                        file_kind="sql_model",
                    )
                )
                if entry.surrogate_key:
                    types[entry.surrogate_key.lower()] = None
                marts_meta.append(
                    {
                        "name": view.model_name,
                        "description": (
                            f"SCD Type 2 history of {legacy.name}, migrated from ODI mapping "
                            f"{mapping_ir.mapping_name}"
                        ),
                        "contract_enforced": False,
                        "columns": [
                            {
                                "name": a.name,
                                "quote": _needs_quoting(a.name),
                                "data_type": types[a.name.lower()] or "",
                                "tests": [],
                            }
                            for a in legacy.attributes
                        ],
                        "data_tests": [],
                        "unique_combination": None,
                    }
                )

        for src_comp in cdc_sources:
            if src_comp.name not in handled_cdc_sources:
                cdc_reason = cdc_source_reason(src_comp)
                self._diag(
                    "ODI-GEN-006",
                    src_comp.name,
                    f"CDC source '{src_comp.name}' ({cdc_reason}) has no incremental target model "
                    "for is_incremental() watermark filtering.",
                )

        for off in proposal.offload_tasks:
            src_comp = self._comps.get(off.source_component)
            raw_model = (src_comp.model_name if src_comp else None) or mapping_ir.project_name or "odi_raw"
            files.append(
                GeneratedFile(
                    relative_path=Path(off.manifest_path),
                    content=render_template(
                        "offload_manifest.yml.j2",
                        folder_name=proposal.folder_name,
                        mapping_name=mapping_ir.mapping_name,
                        source_sha256=mapping_ir.source_sha256,
                        task_name=off.task_name,
                        engine=off.engine,
                        source_component=off.source_component,
                        reason=off.reason,
                        target_schema=slugify(raw_model),
                        target_table=slugify((src_comp.table_name or src_comp.name) if src_comp else off.source_component),
                        columns=[
                            {"name": a.name, "datatype": a.datatype or "UNKNOWN", "nullable": a.nullable}
                            for a in (src_comp.attributes if src_comp else [])
                        ],
                    ),
                    file_kind="offload_manifest",
                )
            )

        for aid_u, shared_pm in sorted(self._shared_rm_models.items()):
            if aid_u in self._shared_rm_emitted:
                continue
            rm = self._rm_index.by_artifact_id(aid_u)
            if rm is not None:
                self._emit_shared_reusable_model(rm, shared_pm)

        self._check_remaining_refreshed_vars()

        seen_paths = {Path(f.relative_path) for f in files}
        for sf in self._shared_rm_files:
            p = Path(sf.relative_path)
            if p not in seen_paths:
                seen_paths.add(p)
                files.append(sf)
        for ef in self._extra_files:
            p = Path(ef.relative_path)
            if p not in seen_paths:
                seen_paths.add(p)
                files.append(ef)

        files = self._resolve_blocked_items(files)

        shared = {
            "sources": sources_by_schema,
            "models": {folder_slug: marts_meta},
            "seeds": self._seeds_by_folder,
            "fk_registry": self._fk_registry,
            "extra_vars": dict(sorted(self._rm_extra_vars.items())),
        }
        self._diags.extend(escaped_jinja_diagnostics(files, source_artifact=mapping_ir.artifact_id))
        self._diags.extend(
            shared_jinja_diagnostics(
                {"shared": shared, "vars": dict(mapping_ir.resolved_vars or {})},
                source_artifact=mapping_ir.artifact_id,
                what="text for the project YAML (sources, models, vars)",
            )
        )
        files = add_blocking_markers(files, self._diags, proposal)
        has_errors = any(d.severity.value == "ERROR" for d in self._diags)
        has_todo = any(TODO_MARKER in f.content for f in files)
        status = "PARTIAL" if (has_errors or has_todo) else "CONVERTED"
        return ConversionResult(
            artifact_id=mapping_ir.artifact_id,
            status=status,
            engine_name=self.name,
            files=files,
            diagnostics=self._diags,
            shared=shared,
        )

    def fix(
        self,
        mapping_ir: MappingIR,
        previous_result: ConversionResult,
        validation_errors: list[ConversionDiagnostic],
        config: ProjectConfig,
    ) -> ConversionResult:
        return previous_result

    def _diag(
        self,
        code: str,
        component: str | None,
        message: str,
        *,
        severity: ErrorSeverity | None = None,
    ) -> None:
        self._diags.append(
            ConversionDiagnostic.from_code(
                code,
                source_artifact=getattr(self, "_root_artifact_id", self._m.artifact_id),
                component_name=component,
                message=message,
                severity=severity,
            )
        )

    def _block(self, component: str | None, reason: str) -> str:
        self._diag("ODI-GEN-007", component, f"Blocked for review: {reason}.")
        return todo_placeholder("ODI-GEN-007", f"{component or '-'}: {reason}")

    def _cte_name(self, comp_name: str, prefix: str) -> str:
        cte_pref = getattr(self, "_cte_prefix", "")
        raw_comp = f"{cte_pref}_{comp_name}" if cte_pref else comp_name
        base = f"{prefix}_{slugify(raw_comp)}"
        name, i = base, 2
        while name in self._used_ctes:
            name, i = f"{base}_{i}", i + 1
        self._used_ctes.add(name)
        return name

    def _alias(self, comp: str, attr: str) -> str:
        key = (comp.upper(), attr.upper())
        if key not in self._aliases:
            alias_pref = getattr(self, "_alias_prefix", "")
            raw_comp = f"{alias_pref}_{comp}" if alias_pref else comp
            base = f"{slugify(raw_comp)}__{slugify(attr)}"
            name, i = base, 2
            while name in self._used_aliases:
                name, i = f"{base}_{i}", i + 1
            self._used_aliases.add(name)
            self._aliases[key] = name
        return self._aliases[key]

    def _make_resolver(self, scope: dict[tuple[str, str], tuple[str | None, str]]):
        by_attr: dict[str, list[tuple[str | None, str]]] = {}
        for (_c, a), hit in scope.items():
            by_attr.setdefault(a, []).append(hit)

        def _resolve(qualifier: str | None, name: str) -> tuple[str | None, str] | None:
            if qualifier:
                comp = qualifier.split(".")[-1].upper()
                return scope.get((comp, name.upper()))
            hits = by_attr.get(name.upper(), [])
            return hits[0] if len(hits) == 1 else None

        return _resolve

    def _format_refreshed_var_reason(self, var_ref: str, refresh_query: str) -> str:
        compact_q = " ".join(refresh_query.split())
        if len(compact_q) > 120:
            compact_q = compact_q[:117] + "..."
        return (
            f"ODI variable '{var_ref}' has a refresh query ('{compact_q}') and must not freeze to "
            "a static default; declare its runtime dbt var in refreshed_var_overrides in overrides.yml"
        )

    def _register_overridden_var_types(self) -> None:
        """Register ODI datatypes under any custom dbt var names from refreshed_var_overrides."""
        overrides = self._cfg.overrides.refreshed_var_overrides
        if not self._refresh_index or not overrides:
            return
        proj_lower = (self._m.project_name or "").strip().lower()
        for v in self._m.variables:
            vname = (v.get("name") or "").strip()
            if not vname:
                continue
            vscope = (v.get("scope") or "").strip()
            candidates = [f"#{vscope}.{vname}" if vscope else f"#{vname}"]
            if vscope and vscope.lower() == proj_lower:
                candidates.append(f"#{vname}")
            info = ValueInfo(classify_datatype(v.get("datatype")))
            if info.kind == ValueType.UNKNOWN:
                continue
            for ref_token in candidates:
                if (
                    lookup_refreshed_var(
                        ref_token,
                        refresh_index=self._refresh_index,
                        project_name=self._m.project_name,
                    )
                    is None
                ):
                    continue
                override_var = resolve_refreshed_var_override(
                    ref_token,
                    overrides=overrides,
                    project_name=self._m.project_name,
                )
                if override_var:
                    self._typeflow.var_types[override_var] = info

    def _apply_refreshed_var_policy(
        self,
        text: str | None,
        parsed: str | None,
        component: str,
    ) -> tuple[str | None, str | None, dict[str, str], str | None]:
        """Block unoverridden refreshed variables or rewrite overridden ones to their dbt var."""
        if not self._refresh_index:
            return text, parsed, {}, None

        tokens: list[str] = []
        seen: set[str] = set()
        for candidate in (text, parsed):
            for tok in scan_var_refs(candidate, known_short_names=self._known_var_short_names):
                key = tok.lower()
                if key not in seen:
                    seen.add(key)
                    tokens.append(tok)
        if not tokens:
            return text, parsed, {}, None

        overrides = self._cfg.overrides.refreshed_var_overrides
        blocked_refs: list[str] = []
        overridden: list[tuple[str, str]] = []
        for var_ref in tokens:
            hit = lookup_refreshed_var(
                var_ref,
                refresh_index=self._refresh_index,
                project_name=self._m.project_name,
            )
            if hit is None:
                continue
            scoped_key, refresh_query = hit
            override_var = resolve_refreshed_var_override(
                var_ref,
                overrides=overrides,
                project_name=self._m.project_name,
            )
            if override_var is None:
                self._blocked_refreshed_vars.add(scoped_key)
                self._diag(
                    "ODI-GEN-007",
                    component,
                    f"Blocked for review: {self._format_refreshed_var_reason(var_ref, refresh_query)}.",
                )
                blocked_refs.append(var_ref)
            else:
                overridden.append((var_ref, override_var))

        if blocked_refs:
            placeholder = todo_placeholder(
                "ODI-GEN-007",
                f"{component}: refreshed variable {', '.join(blocked_refs[:3])}",
            )
            return text, parsed, {}, placeholder

        rewritten_text = text
        rewritten_parsed = parsed
        combined_lower = f"{text or ''}\n{parsed or ''}".lower()
        placeholder_map: dict[str, str] = {}
        ph_idx = 0
        for var_ref, override_var in overridden:
            if not var_ref.startswith("#") or override_var == odi_var_name(var_ref):
                continue
            while f"odirv_{ph_idx}" in combined_lower:
                ph_idx += 1
            ph_name = f"odirv_{ph_idx}"
            ph_idx += 1
            suffix_guard = r"(?![A-Za-z0-9_.])" if "." not in var_ref else r"(?![A-Za-z0-9_])"
            pattern = re.compile(
                rf"(?<![A-Za-z0-9_#:$]){re.escape(var_ref)}{suffix_guard}",
                re.IGNORECASE,
            )
            if rewritten_text:
                rewritten_text = outside_literals(
                    rewritten_text, lambda seg, p=pattern, ph=ph_name: p.sub(f"#{ph}", seg)
                )
            if rewritten_parsed:
                rewritten_parsed = outside_literals(
                    rewritten_parsed, lambda seg, p=pattern, ph=ph_name: p.sub(f"#{ph}", seg)
                )
            placeholder_map[f"{{{{ var('{odi_var_name(ph_name)}') }}}}"] = (
                "{{ var(" + escaping.jinja_str(override_var) + ") }}"
            )
        return rewritten_text, rewritten_parsed, placeholder_map, None

    def _check_remaining_refreshed_vars(self) -> None:
        """Block any unoverridden refreshed variable referenced outside lowered SQL expressions."""
        if not self._refresh_index:
            return
        overrides = self._cfg.overrides.refreshed_var_overrides
        for var_ref, refresh_query in find_referenced_refreshed_vars(self._m).items():
            hit = lookup_refreshed_var(
                var_ref,
                refresh_index=self._refresh_index,
                project_name=self._m.project_name,
            )
            if hit is None:
                continue
            scoped_key, _ = hit
            if scoped_key in self._blocked_refreshed_vars:
                continue
            if (
                resolve_refreshed_var_override(
                    var_ref,
                    overrides=overrides,
                    project_name=self._m.project_name,
                )
                is not None
            ):
                continue
            self._blocked_refreshed_vars.add(scoped_key)
            self._block(None, self._format_refreshed_var_reason(var_ref, refresh_query))

    def _translate_with_type(
        self,
        text: str | None,
        *,
        scope: dict[tuple[str, str], tuple[str | None, str]],
        component: str,
        parsed: str | None = None,
        refs: dict[str, str] | None = None,
        datatype: str | None = None,
        is_target: bool = False,
        is_prop: bool = False,
    ) -> tuple[TranslatedExpr, ValueInfo]:
        """Translate one ODI expression and return ``(result, inferred ValueInfo)``."""
        comp_part, sep, attr_part = component.partition(".")
        should_record = (
            not is_prop
            and not is_target
            and bool(sep)
            and self._typeflow.is_known_attribute(comp_part, attr_part)
        )
        comp_obj = self._comps_upper.get(comp_part.upper()) if should_record else None
        is_set = comp_obj is not None and comp_obj.comp_type.upper() == "SET"

        text_in, parsed_in, var_replacements, blocked_sql = self._apply_refreshed_var_policy(
            text, parsed, component
        )
        if blocked_sql is not None:
            declared = ValueInfo(classify_datatype(datatype))
            if should_record:
                self._typeflow.record_attribute(comp_part, attr_part, declared, merge=is_set)
            return TranslatedExpr(sql=blocked_sql), declared

        res = translate_odi_expression(
            text_in,
            parsed_expr=parsed_in,
            expr_refs=refs,
            alias_map={},
            source_dialect=self._src,
            target_dialect=self._tgt,
            source_artifact=self._m.artifact_id,
            component_name=component,
            resolver=self._make_resolver(scope),
        )
        if var_replacements and not res.blocked:
            sql_out = res.sql
            for ph, replacement in var_replacements.items():
                sql_out = sql_out.replace(ph, replacement)
            res = TranslatedExpr(sql=sql_out, diagnostics=res.diagnostics)
        self._diags.extend(res.diagnostics)
        inferred = ValueInfo()
        if not res.blocked:
            inferred, failure = self._typeflow.check_sql(
                res.sql,
                scope=scope,
                component=component,
                raw_expr=text or parsed,
                datatype=datatype,
                is_target=is_target,
            )
            if failure is not None:
                diag_comp, message, placeholder = failure
                self._diag("ODI-GEN-007", diag_comp, message)
                if should_record:
                    self._typeflow.record_attribute(
                        comp_part,
                        attr_part,
                        ValueInfo(classify_datatype(datatype)),
                        merge=is_set,
                    )
                return TranslatedExpr(sql=placeholder), inferred
            if should_record:
                eff_kind = (
                    inferred.kind
                    if inferred.kind not in (ValueType.UNKNOWN, ValueType.NULL)
                    else classify_datatype(datatype)
                )
                self._typeflow.record_attribute(
                    comp_part,
                    attr_part,
                    ValueInfo(eff_kind, is_run_id=inferred.is_run_id),
                    merge=is_set,
                )
        elif should_record:
            self._typeflow.record_attribute(
                comp_part,
                attr_part,
                ValueInfo(classify_datatype(datatype)),
                merge=is_set,
            )
        return res, inferred

    def _translate(
        self,
        text: str | None,
        *,
        scope: dict[tuple[str, str], tuple[str | None, str]],
        component: str,
        parsed: str | None = None,
        refs: dict[str, str] | None = None,
        datatype: str | None = None,
        is_target: bool = False,
        is_prop: bool = False,
    ) -> TranslatedExpr:
        """Translate one ODI expression and validate it through the typed dataflow graph."""
        return self._translate_with_type(
            text,
            scope=scope,
            component=component,
            parsed=parsed,
            refs=refs,
            datatype=datatype,
            is_target=is_target,
            is_prop=is_prop,
        )[0]

    def _translate_attr(
        self,
        attr: AttributeIR,
        scope: dict[tuple[str, str], tuple[str | None, str]],
        component: str,
        *,
        is_target: bool = False,
    ) -> TranslatedExpr:
        return self._translate(
            attr.expression,
            parsed=attr.parsed_expression,
            refs=attr.expr_refs or None,
            scope=scope,
            component=f"{component}.{attr.name}",
            datatype=attr.datatype,
            is_target=is_target,
        )

    def _translate_prop(
        self, comp: ComponentIR, prop: str, scope: dict[tuple[str, str], tuple[str | None, str]]
    ) -> TranslatedExpr:
        pexpr = (getattr(comp, "property_expressions", None) or {}).get(prop) or {}
        return self._translate(
            pexpr.get("text") or comp.properties.get(prop),
            parsed=pexpr.get("parsed"),
            refs=pexpr.get("refs") or None,
            scope=scope,
            component=f"{comp.name}.{prop}",
            is_prop=True,
        )

    @staticmethod
    def _is_aggregate(text: str | None) -> bool:
        if not text:
            return False
        try:
            tree = sqlglot.parse_one(re.sub(r"#|@\{(R\d+)\}", lambda m: m.group(1) or "", text), read="oracle")
        except Exception:
            return bool(re.search(r"\b(SUM|COUNT|MIN|MAX|AVG|LISTAGG|MEDIAN|STDDEV|VARIANCE)\s*\(", text, re.I))
        for node in tree.find_all(exp.AggFunc):
            if not node.find_ancestor(exp.Window):
                return True
        return False

    def _inputs(self, comp_name: str) -> list[tuple[str, str]]:
        """Upstream (component, input connector point) pairs, ordered by connector name."""
        pairs = {(c.from_comp, c.to_cp) for c in self._m.connections if c.to_comp == comp_name}

        def _key(p: tuple[str, str]) -> tuple[int, str]:
            digits = re.findall(r"\d+", p[1])
            return (int(digits[-1]) if digits else 0, p[1])

        return sorted(pairs, key=_key)

    def _target_input(self, tgt: ComponentIR) -> str | None:
        ups = {u for u, _ in self._inputs(tgt.name)}
        return next(iter(ups)) if len(ups) == 1 else None

    def _lower_flow(
        self,
        stg_by_comp: dict[str, ProposedModel],
        *,
        only_components: frozenset[str] | None = None,
        satisfied: frozenset[str] = frozenset(),
        existing_low: _Lowering | None = None,
    ) -> _Lowering:
        low = existing_low if existing_low is not None else _Lowering()
        upstream = self._graph.upstream
        for comp_name in self._lowering_order(
            self._graph.topo_order,
            upstream,
            only_components=only_components,
            satisfied=satisfied,
        ):
            comp = self._comps[comp_name]
            if comp.role == "TARGET":
                continue
            prev_len = len(low.ctes)
            if comp.role == "SOURCE":
                seed_spec = (
                    None
                    if getattr(self, "_is_reusable_ctx", False)
                    else self._seed_by_comp.get(comp_name)
                )
                if seed_spec is not None:
                    cte = self._cte_name(comp_name, "src")
                    cols: dict[tuple[str, str], str] = {}
                    items: list[str] = []
                    seed_cols: list[dict[str, str]] = []
                    fallback_type = (
                        "varchar2(4000)"
                        if self._tgt.strip().lower() == "oracle"
                        else ("string" if self._tgt.strip().lower() in ("spark", "hive") else "varchar")
                    )
                    for a in comp.attributes:
                        alias = self._alias(comp_name, a.name)
                        cols[(comp_name.upper(), a.name.upper())] = alias
                        items.append(f"{quote_ident(a.name, self._tgt)} as {alias}")
                        raw_type = sql_datatype(
                            a,
                            self._tgt,
                            source_dialect=self._src,
                            allow_lossy_fallback=True,
                        )
                        if not raw_type:
                            col_type = fallback_type
                        elif self._tgt.strip().lower() == "oracle" and raw_type.lower() == "varchar2":
                            col_type = "varchar2(4000)"
                        else:
                            col_type = raw_type
                        seed_cols.append({"name": a.name, "data_type": col_type})
                    csv_content = render_seed_csv_header(
                        [a.name for a in comp.attributes], delimiter=seed_spec.delimiter
                    )
                    prev_csv = self._emitted_seed_csvs.get(seed_spec.seed_rel_path)
                    if prev_csv is not None and prev_csv != csv_content:
                        self._diag(
                            "ODI-SED-002",
                            comp_name,
                            f"Seed CSV '{seed_spec.seed_rel_path.as_posix()}' has conflicting "
                            f"columns across components in mapping '{self._m.mapping_name}'.",
                        )
                        body = (
                            "select "
                            + todo_placeholder(
                                "ODI-SED-002",
                                f"{comp_name}: conflicting seed CSV schema for {seed_spec.seed_name}",
                            )
                            + " as unresolved"
                        )
                    else:
                        if prev_csv is None:
                            self._emitted_seed_csvs[seed_spec.seed_rel_path] = csv_content
                            self._extra_files.append(
                                GeneratedFile(
                                    relative_path=seed_spec.seed_rel_path,
                                    content=csv_content,
                                    file_kind="seed_csv",
                                )
                            )
                            folder_seeds = self._seeds_by_folder.setdefault(
                                seed_spec.folder_slug, []
                            )
                            if not any(s["name"] == seed_spec.seed_name for s in folder_seeds):
                                folder_seeds.append(
                                    {
                                        "name": seed_spec.seed_name,
                                        "description": (
                                            f"Scaffold seed for delimited FILE lookup datastore "
                                            f"'{comp.name}' ({seed_spec.source_filename}). "
                                            "Populate CSV rows before running dbt seed."
                                        ),
                                        "delimiter": seed_spec.delimiter,
                                        "columns": seed_cols,
                                    }
                                )
                        self._diag(
                            "ODI-SED-001",
                            comp_name,
                            f"Delimited FILE lookup datastore '{comp.name}' "
                            f"({seed_spec.source_filename}) scaffolded as dbt seed "
                            f"'{seed_spec.seed_rel_path.as_posix()}'; populate CSV rows before "
                            "running dbt seed.",
                        )
                        body = "select\n    " + ",\n    ".join(items or ["1 as no_columns"]) + (
                            f"\nfrom {_ref_jinja(seed_spec.seed_name)}"
                        )
                    low.ctes.append((cte, body))
                    low.cte_owners[cte] = comp_name
                    low.flows[comp_name] = _Flow(cte, cols)
                    continue
                if is_fixed_width_file_component(comp):
                    self._diag(
                        "ODI-SED-002",
                        comp_name,
                        f"Fixed-width or VSAM FILE datastore '{comp.name}' cannot be converted "
                        "to a dbt seed or SQL model; route to OFFLOAD_ETL.",
                    )
                    cte = self._cte_name(comp_name, "src")
                    cols_fw: dict[tuple[str, str], str] = {}
                    items_fw: list[str] = []
                    for a in comp.attributes:
                        alias = self._alias(comp_name, a.name)
                        cols_fw[(comp_name.upper(), a.name.upper())] = alias
                        items_fw.append(
                            f"{todo_placeholder('ODI-SED-002', f'{comp_name}: fixed-width FILE offload required')} as {alias}"
                        )
                    body_fw = (
                        "select\n    "
                        + ",\n    ".join(
                            items_fw
                            or [
                                f"{todo_placeholder('ODI-SED-002', f'{comp_name}: fixed-width FILE offload required')} as unresolved"
                            ]
                        )
                    )
                    low.ctes.append((cte, body_fw))
                    low.cte_owners[cte] = comp_name
                    low.flows[comp_name] = _Flow(cte, cols_fw)
                    continue
                if comp.owner_component is None and comp_name not in stg_by_comp:
                    self._block(comp_name, "source datastore has no staging model in the proposal")
                    continue
                pm = stg_by_comp.get(comp_name)
                cte = self._cte_name(comp_name, "src")
                cols: dict[tuple[str, str], str] = {}
                items: list[str] = []
                for a in comp.attributes:
                    alias = self._alias(comp_name, a.name)
                    cols[(comp_name.upper(), a.name.upper())] = alias
                    items.append(f"{quote_ident(a.name, self._tgt)} as {alias}")
                if pm is None:
                    body = "select " + self._block(comp_name, "source has no staging model") + " as unresolved"
                else:
                    body = "select\n    " + ",\n    ".join(items or ["1 as no_columns"]) + (
                        f"\nfrom {_ref_jinja(pm.model_name)}"
                    )
                    if getattr(self, "_is_reusable_ctx", False):
                        rm_cdc = cdc_source_reason(comp)
                        if rm_cdc is not None:
                            self._diag(
                                "ODI-GEN-006",
                                comp_name,
                                f"CDC source '{comp_name}' ({rm_cdc}) inside reusable mapping "
                                f"'{self._m.mapping_name}' cannot apply target {{{{ this }}}} "
                                "watermark filtering deterministically.",
                            )
                            placeholder = todo_placeholder(
                                "ODI-GEN-006",
                                f"{comp_name}: CDC source inside reusable mapping {self._m.mapping_name}",
                            )
                            body += f"\nwhere {placeholder} is not null"
                low.ctes.append((cte, body))
                low.cte_owners[cte] = comp_name
                low.flows[comp_name] = _Flow(cte, cols)
                continue
            ctype = comp.comp_type.upper()
            if comp.role == "SIGNATURE" or ctype not in _SUPPORTED_TRANSFORMS:
                self._lower_blocked(low, comp, f"component type {ctype} is not supported deterministically")
                for cte_name, _ in low.ctes[prev_len:]:
                    low.cte_owners[cte_name] = comp_name
                continue
            problems = unaccounted_properties(
                ctype,
                comp.properties,
                getattr(comp, "property_expressions", None),
                getattr(comp, "cp_properties", None),
            )
            if problems:
                self._lower_blocked(low, comp, "; ".join(problems))
                for cte_name, _ in low.ctes[prev_len:]:
                    low.cte_owners[cte_name] = comp_name
                continue
            handler = getattr(self, f"_lower_{ctype.lower()}", None)
            if ctype == "SORT":
                handler = self._lower_sorter
            elif ctype == "REUSABLE_MAPPING":
                handler = self._lower_reusablemapping
            assert handler is not None
            handler(low, comp, upstream.get(comp_name, []))
            for cte_name, _ in low.ctes[prev_len:]:
                low.cte_owners[cte_name] = comp_name
        return low

    def _lowering_order(
        self,
        topo: list[str],
        upstream: dict[str, list[str]],
        *,
        only_components: frozenset[str] | None = None,
        satisfied: frozenset[str] = frozenset(),
    ) -> list[str]:
        """Topological order in which a DATASET also waits for all of its member components."""
        target_set = set(only_components) if only_components is not None else set(self._comps)
        deps: dict[str, set[str]] = {
            n: {u for u in upstream.get(n, []) if u not in satisfied and u in target_set}
            for n in target_set
        }
        for c in self._m.components:
            if c.owner_component and c.owner_component in deps and c.name in target_set:
                deps[c.owner_component].add(c.name)
        rank = {n: i for i, n in enumerate(topo)}
        done: list[str] = []
        seen: set[str] = set()
        pending = sorted(target_set, key=lambda n: rank.get(n, len(rank)))
        while pending:
            ready = [n for n in pending if deps[n] <= seen]
            if not ready:
                self._block(None, f"components {sorted(pending)} depend on each other (cycle)")
                break
            for n in ready:
                seen.add(n)
                done.append(n)
            pending = [n for n in pending if n not in seen]
        return done

    def _single_input(self, low: _Lowering, comp: ComponentIR) -> _Flow | None:
        ins = self._inputs(comp.name)
        if comp.comp_type.upper() == "DATASET":
            ins = [(u, "") for u in build_component_graph(self._m).upstream.get(comp.name, [])]
        ups = {u for u, _ in ins}
        if len(ups) != 1:
            self._lower_blocked(low, comp, f"expected exactly one input, found {len(ups)}")
            return None
        flow = low.flows.get(next(iter(ups)))
        if flow is None:
            self._lower_blocked(low, comp, "its input could not be converted")
        return flow

    def _lower_blocked(self, low: _Lowering, comp: ComponentIR, reason: str) -> None:
        marker = self._block(comp.name, reason)
        cte = self._cte_name(comp.name, "blocked")
        cols: dict[tuple[str, str], str] = {}
        items: list[str] = []
        for a in comp.attributes:
            if a.direction == "INPUT":
                continue
            alias = self._alias(comp.name, a.name)
            cols[(comp.name.upper(), a.name.upper())] = alias
            items.append(f"{marker} as {alias}")
        low.ctes.append((cte, "select\n    " + ",\n    ".join(items or [f"{marker} as blocked"])))
        low.flows[comp.name] = _Flow(cte, cols)

    def _passthrough(self, low: _Lowering, comp: ComponentIR, flow: _Flow, prefix: str, body: str) -> _Flow:
        cte = self._cte_name(comp.name, prefix)
        low.ctes.append((cte, body))
        new = _Flow(cte, dict(flow.cols))
        low.flows[comp.name] = new
        return new

    def _lower_filter(self, low: _Lowering, comp: ComponentIR, _ups: list[str]) -> None:
        flow = self._single_input(low, comp)
        if flow is None:
            return
        raw, parsed, refs = property_expression_parts(comp, "FILTER_CONDITION")
        if not (raw or parsed or "").strip():
            self._lower_blocked(low, comp, "filter has no FILTER_CONDITION")
            return
        if condition_has_oracle_join_mark(
            raw, parsed_expr=parsed, expr_refs=refs, source_dialect=self._src
        ):
            self._diag(
                "ODI-PRS-002",
                f"{comp.name}.FILTER_CONDITION",
                f"Oracle outer-join operator (+) cannot be lowered on single-input FILTER "
                f"'{comp.name}'; rewrite the outer join in a JOIN component.",
            )
            placeholder = todo_placeholder(
                "ODI-PRS-002", f"{comp.name}.FILTER_CONDITION: Oracle outer-join operator in FILTER"
            )
            self._passthrough(low, comp, flow, "fil", f"select * from {flow.relation}\nwhere {placeholder}")
            return
        cond = self._translate_prop(comp, "FILTER_CONDITION", flow.scope())
        self._passthrough(low, comp, flow, "fil", f"select * from {flow.relation}\nwhere {cond.sql}")

    def _lower_sorter(self, low: _Lowering, comp: ComponentIR, _ups: list[str]) -> None:
        flow = self._single_input(low, comp)
        if flow is not None:
            self._passthrough(low, comp, flow, "srt", f"select * from {flow.relation}")

    def _lower_expression(self, low: _Lowering, comp: ComponentIR, _ups: list[str]) -> None:
        flow = self._single_input(low, comp)
        if flow is None:
            return
        cols = dict(flow.cols)
        items = [f"{flow.relation}.*"]
        for a in comp.attributes:
            if a.direction == "INPUT":
                continue
            alias = self._alias(comp.name, a.name)
            if a.expression is None and a.parsed_expression is None:
                sql = self._block(comp.name, f"expression attribute {a.name} has no expression")
            else:
                before = len(self._diags)
                sql = self._translate_attr(a, flow.scope(), comp.name).sql
                errors = [d for d in self._diags[before:] if d.severity == ErrorSeverity.ERROR]
                if errors and not getattr(self, "_is_reusable_ctx", False):
                    self._blocked_items.append(
                        _BlockedItem(f"{comp.name}.{a.name}", alias, sql, errors)
                    )
                    sql = _blocked_item_token(len(self._blocked_items) - 1)
            items.append(f"{sql} as {alias}")
            cols[(comp.name.upper(), a.name.upper())] = alias
        cte = self._cte_name(comp.name, "exp")
        low.ctes.append((cte, "select\n    " + ",\n    ".join(items) + f"\nfrom {flow.relation}"))
        low.flows[comp.name] = _Flow(cte, cols)

    def _resolve_blocked_items(self, files: list[GeneratedFile]) -> list[GeneratedFile]:
        """Block only the models that use a blocked EXPRESSION attribute.

        ODI leaves an attribute that no target reads out of the SQL it generates. A model that
        does not read the attribute carries NULL for it. A model with any other blocker keeps
        every placeholder, because its missing logic could read the attribute.
        """
        if not self._blocked_items:
            return files
        models = [f for f in files if f.file_kind == "sql_model"]
        open_review = {
            id(f): TODO_MARKER in f.content or "select distinct *" in f.content for f in models
        }
        used_somewhere: set[int] = set()
        left_out: dict[int, list[str]] = {}
        contents = {id(f): f.content for f in files}
        for i, item in enumerate(self._blocked_items):
            token = _blocked_item_token(i)
            name_re = re.compile(rf"(?<![\w$#]){re.escape(item.alias)}(?![\w$#])", re.IGNORECASE)
            reads = {
                id(f): open_review[id(f)]
                or bool(name_re.search(f.content.replace(f"{token} as {item.alias}", "")))
                for f in models
            }
            for f in models:
                if token not in f.content:
                    continue
                # The marts select from a shared intermediate model by the same column names.
                shared = Path(f.relative_path).name.startswith("int_")
                if reads[id(f)] or (shared and any(reads.values())):
                    used_somewhere.add(i)
                    value = item.placeholder
                else:
                    left_out.setdefault(i, []).append(Path(f.relative_path).stem)
                    value = (
                        "null /* not used by this model, so not converted: "
                        f"{_comment_safe(item.name)} */"
                    )
                contents[id(f)] = contents[id(f)].replace(token, value)
        resolved = {
            id(d)
            for i, item in enumerate(self._blocked_items)
            if i in left_out and i not in used_somewhere
            for d in item.errors
        }
        self._diags = [d for d in self._diags if id(d) not in resolved]
        for i, stems in left_out.items():
            self._diag(
                "ODI-GEN-016",
                self._blocked_items[i].name,
                f"Attribute '{self._blocked_items[i].name}' could not be converted, but no column, "
                f"filter or join of {', '.join(sorted(stems))} reads it; the model carries NULL "
                "for it.",
            )
        return [
            f if contents[id(f)] == f.content
            else replace(f, content=contents[id(f)])
            for f in files
        ]

    def _lower_distinct(self, low: _Lowering, comp: ComponentIR, _ups: list[str]) -> None:
        flow = self._single_input(low, comp)
        if flow is None:
            return
        outs = [a for a in comp.attributes if a.direction != "INPUT"]
        if not outs:
            self._passthrough(low, comp, flow, "dst", f"select distinct * from {flow.relation}")
            return
        cols: dict[tuple[str, str], str] = {}
        items: list[str] = []
        for a in outs:
            alias = self._alias(comp.name, a.name)
            items.append(f"{self._translate_attr(a, flow.scope(), comp.name).sql} as {alias}")
            cols[(comp.name.upper(), a.name.upper())] = alias
        cte = self._cte_name(comp.name, "dst")
        low.ctes.append((cte, "select distinct\n    " + ",\n    ".join(items) + f"\nfrom {flow.relation}"))
        low.flows[comp.name] = _Flow(cte, cols)

    @staticmethod
    def _cp_prop(comp: ComponentIR, cp: str, key: str) -> str:
        cp_props = (getattr(comp, "cp_properties", None) or {}).get(cp) or {}
        target = _norm_prop_key(key)
        for k, v in cp_props.items():
            if _norm_prop_key(k) == target:
                return (v or "").strip()
        return ""

    @classmethod
    def _order_join_inputs(
        cls, comp: ComponentIR, ins: list[tuple[str, str]]
    ) -> tuple[list[tuple[str, str]], str | None]:
        """Order JOIN inputs using connector-point JOIN_INPUT_ROLE when present.

        ODI 12c exports ``JOIN_INPUT_ROLE='RIGHT'`` on the right connector point and omits the
        property on the default left connector point. Explicit LEFT/RIGHT roles override
        connector-name digit ordering; conflicting or unknown roles fail closed.
        """
        roles: list[tuple[tuple[str, str], str]] = []
        for pair in ins:
            role = cls._cp_prop(comp, pair[1], "JOIN_INPUT_ROLE").upper()
            if role and role not in ("LEFT", "RIGHT"):
                return [], f"unknown JOIN_INPUT_ROLE '{role}' on {pair[1]}"
            roles.append((pair, role))

        if not any(r for _, r in roles):
            return ins, None

        if len(ins) == 2:
            (p0, r0), (p1, r1) = roles
            if r0 == r1:
                return [], f"conflicting JOIN_INPUT_ROLE: both {p0[1]} and {p1[1]} are marked {r0}"
            if r0 == "RIGHT" or r1 == "LEFT":
                return [p1, p0], None
            return [p0, p1], None

        lefts = [p for p, r in roles if r == "LEFT"]
        unmarked = [p for p, r in roles if not r]
        rights = [p for p, r in roles if r == "RIGHT"]
        if len(lefts) > 1:
            return [], f"conflicting JOIN_INPUT_ROLE: multiple inputs marked LEFT ({[p[1] for p in lefts]})"
        if not lefts and not unmarked:
            return [], "conflicting JOIN_INPUT_ROLE: all inputs are marked RIGHT"
        return [*lefts, *unmarked, *rights], None

    @classmethod
    def _order_lookup_inputs(
        cls, comp: ComponentIR, ins: list[tuple[str, str]]
    ) -> tuple[tuple[str, str] | None, tuple[str, str] | None, str | None]:
        """Resolve ``(driver_input, lookup_input)`` from connector-point roles, names, or order."""
        roles: list[tuple[tuple[str, str], str]] = []
        for pair in ins:
            role = (
                cls._cp_prop(comp, pair[1], "JOIN_INPUT_ROLE")
                or cls._cp_prop(comp, pair[1], "LOOKUP_INPUT_ROLE")
            ).upper()
            if role:
                if role in ("DRIVER", "LEFT"):
                    role = "DRIVER"
                elif role in ("LOOKUP", "RIGHT"):
                    role = "LOOKUP"
                else:
                    return None, None, f"unknown lookup input role '{role}' on {pair[1]}"
            roles.append((pair, role))

        if any(r for _, r in roles):
            (p0, r0), (p1, r1) = roles
            if r0 == r1:
                return None, None, f"conflicting lookup input role: both {p0[1]} and {p1[1]} are marked {r0}"
            if r0 == "LOOKUP" or r1 == "DRIVER":
                return p1, p0, None
            return p0, p1, None

        drv = next((p for p in ins if "DRIVER" in p[1].upper()), None)
        lkp = next((p for p in ins if "LOOKUP" in p[1].upper()), None)
        if drv is not None and lkp is not None and drv != lkp:
            return drv, lkp, None
        return ins[0], ins[1], None  # INPUT1 is the driver, as in the ODI 12c designer

    @staticmethod
    def _manual_group_by_props(comp: ComponentIR) -> dict[str, str]:
        """Return non-empty manual group-by properties (including space-separated ODI names)."""
        manual: dict[str, str] = {}
        pexprs = getattr(comp, "property_expressions", None) or {}
        for key in dict.fromkeys([*comp.properties, *pexprs]):
            if not _MANUAL_GROUP_BY_RE.search(key):
                continue
            raw, parsed, _refs = property_expression_parts(comp, key)
            val = (raw or parsed or "").strip()
            if not val:
                continue
            norm = _norm_prop_key(key)
            if norm.startswith(_BOOL_FLAG_PREFIXES) and val.lower() in ("false", "0", "no"):
                continue
            manual[key] = val
        return manual

    @staticmethod
    def _lookup_nth_index(comp: ComponentIR) -> tuple[int | None, str | None]:
        """Parse positive integer N for a LOOKUP NTH multiple-match policy."""
        found: dict[str, str] = {}
        pexprs = getattr(comp, "property_expressions", None) or {}
        for key in dict.fromkeys([*comp.properties, *pexprs]):
            norm = _norm_prop_key(key)
            if norm not in _NTH_INDEX_PROPS:
                continue
            raw, parsed, _refs = property_expression_parts(comp, key)
            val = (raw or parsed or "").strip()
            if val:
                found[key] = val
        if not found:
            return None, "lookup NTH policy has no positive integer row index (e.g. NTH_ROW_NUMBER)"
        distinct_vals = set(found.values())
        if len(distinct_vals) > 1:
            return None, f"conflicting lookup NTH row index properties {sorted(found.items())}"
        raw_val = next(iter(distinct_vals))
        if not re.fullmatch(r"\+?\d+", raw_val) or int(raw_val) < 1:
            return None, f"lookup NTH row index '{raw_val}' must be a positive integer >= 1"
        return int(raw_val), None

    def _lower_aggregate(self, low: _Lowering, comp: ComponentIR, _ups: list[str]) -> None:
        flow = self._single_input(low, comp)
        if flow is None:
            return
        manual = self._manual_group_by_props(comp)
        if manual:
            self._lower_blocked(low, comp, f"manual group-by properties {sorted(manual)}")
            return
        raw_agg_ov = _override(self._m, comp, self._cfg.overrides.aggregate_overrides)
        overrides: dict[str, str] = raw_agg_ov if isinstance(raw_agg_ov, dict) else {}
        items: list[str] = []
        group_by: list[str] = []
        cols: dict[tuple[str, str], str] = {}
        has_agg = False
        plain: list[str] = []
        for a in comp.attributes:
            if a.direction == "INPUT":
                continue
            alias = self._alias(comp.name, a.name)
            cols[(comp.name.upper(), a.name.upper())] = alias
            if a.name in overrides:
                tr = self._translate(
                    overrides[a.name], scope=flow.scope(), component=f"{comp.name}.{a.name}", datatype=a.datatype
                )
                agg = self._is_aggregate(overrides[a.name])
            else:
                tr = self._translate_attr(a, flow.scope(), comp.name)
                agg = self._is_aggregate(a.expression or a.parsed_expression)
            items.append(f"{tr.sql} as {alias}")
            mode = (a.grp_func or "AUTO").upper()
            if mode not in ("AUTO", "YES", "NO", "NONE", ""):
                self._lower_blocked(low, comp, f"attribute {a.name} has unknown group-by mode {mode}")
                return
            has_agg = has_agg or agg
            if mode == "YES" or (mode in ("AUTO", "") and not agg):
                group_by.append(tr.sql)
            elif not agg and mode in ("NO", "NONE"):
                plain.append(a.name)
        if has_agg and plain:
            self._diag(
                "ODI-GEN-002",
                comp.name,
                f"Aggregate '{comp.name}' attributes {plain} are neither aggregated nor grouped; "
                "configure aggregate_overrides in overrides.yml.",
            )
            items = [
                (todo_placeholder("ODI-GEN-002", f"{comp.name} ungrouped attribute") + f" as {cols[(comp.name.upper(), p.upper())]}")
                if p in plain
                else it
                for p, it in zip(
                    [a.name for a in comp.attributes if a.direction != "INPUT"], items, strict=True
                )
            ]
        sql = "select\n    " + ",\n    ".join(items) + f"\nfrom {flow.relation}"
        if group_by and has_agg:
            sql += "\ngroup by " + ", ".join(group_by)
        elif group_by and not has_agg:
            # No aggregate function: ODI still groups by the AUTO/YES attributes.
            sql += "\ngroup by " + ", ".join(group_by)
        if (comp.properties.get("HAVING") or "").strip():
            sql += f"\nhaving {self._translate_prop(comp, 'HAVING', flow.scope()).sql}"
        cte = self._cte_name(comp.name, "agg")
        low.ctes.append((cte, sql))
        low.flows[comp.name] = _Flow(cte, cols)

    def _lower_join(self, low: _Lowering, comp: ComponentIR, _ups: list[str]) -> None:
        ins = self._inputs(comp.name)
        if len({u for u, _ in ins}) != len(ins) or len(ins) < 2:
            self._lower_blocked(low, comp, f"join needs at least 2 distinct inputs, found {len(ins)}")
            return
        ins, role_err = self._order_join_inputs(comp, ins)
        if role_err:
            self._lower_blocked(low, comp, role_err)
            return
        flows = [low.flows.get(u) for u, _ in ins]
        if any(f is None for f in flows):
            self._lower_blocked(low, comp, "a join input could not be converted")
            return
        kw, problem = self._join_keyword(comp)
        if problem:
            self._lower_blocked(low, comp, problem)
            return
        if kw != "inner join" and len(ins) > 2:
            self._lower_blocked(low, comp, f"{kw} with more than two inputs")
            return
        merged: dict[tuple[str, str], str] = {}
        scope: dict[tuple[str, str], tuple[str | None, str]] = {}
        for f in flows:
            assert f is not None
            for k, v in f.cols.items():
                if k in merged:
                    self._lower_blocked(low, comp, f"attribute {k[0]}.{k[1]} reaches the join from two inputs")
                    return
                merged[k] = v
                scope[k] = (f.relation, v)
        raw_cond, parsed_cond, cond_refs = property_expression_parts(comp, "JOIN_CONDITION")
        cond_text = (raw_cond or parsed_cond or "").strip()
        rels = [f.relation for f in flows if f is not None]
        if kw == "cross join":
            if cond_text:
                self._lower_blocked(low, comp, "cross join with a join condition")
                return
            sql = f"select *\nfrom {rels[0]}" + "".join(f"\ncross join {r}" for r in rels[1:])
        else:
            if not cond_text:
                self._lower_blocked(low, comp, "join has no JOIN_CONDITION")
                return
            oj = analyze_outer_join_condition(
                raw_cond,
                parsed_expr=parsed_cond,
                expr_refs=cond_refs,
                source_dialect=self._src,
                rels=rels,
                resolver=self._make_resolver(scope),
                explicit_join_kw=kw,
                allow_left=kw in ("inner join", "left join"),
                allow_right=kw in ("inner join", "right join"),
                context_label="join",
            )
            if oj.error:
                self._lower_blocked(low, comp, oj.error)
                return
            if oj.has_join_mark:
                assert oj.join_keyword is not None and oj.stripped_text is not None
                kw = oj.join_keyword
                cond = self._translate(
                    oj.stripped_text, scope=scope, component=f"{comp.name}.JOIN_CONDITION", is_prop=True
                ).sql
            else:
                cond = self._translate_prop(comp, "JOIN_CONDITION", scope).sql
            if len(rels) == 2:
                sql = f"select *\nfrom {rels[0]}\n{kw} {rels[1]}\n    on {cond}"
            else:
                sql = f"select *\nfrom {rels[0]}" + "".join(f"\ncross join {r}" for r in rels[1:]) + f"\nwhere {cond}"
        cte = self._cte_name(comp.name, "jn")
        low.ctes.append((cte, sql))
        low.flows[comp.name] = _Flow(cte, merged)

    @staticmethod
    def _join_keyword(comp: ComponentIR) -> tuple[str, str | None]:
        props = {k.upper(): (v or "").strip() for k, v in comp.properties.items()}
        jtype = props.get("JOIN_TYPE", "").upper().replace("JOIN_TYPE_", "")
        flags = [k for k in ("LEFT_OUTER_JOIN", "RIGHT_OUTER_JOIN", "FULL_OUTER_JOIN", "CROSS_JOIN", "NATURAL_JOIN",
                             "IS_LEFT_OUTER", "IS_RIGHT_OUTER")
                 if props.get(k, "").lower() == "true"]
        if jtype and flags:
            return "", f"conflicting join type properties {jtype} and {flags}"
        if "NATURAL" in jtype or "NATURAL_JOIN" in flags:
            return "", "natural join"
        if flags:
            if len(flags) > 1:
                return "", f"conflicting join flags {flags}"
            jtype = {"IS_LEFT_OUTER": "LEFT_OUTER", "IS_RIGHT_OUTER": "RIGHT_OUTER"}.get(
                flags[0], flags[0].replace("_JOIN", "")
            )
        if not jtype:
            return "inner join", None
        kw = _JOIN_KEYWORDS.get(jtype)
        if kw is None:
            return "", f"unknown JOIN_TYPE '{jtype}'"
        return kw, None

    def _lower_dataset(self, low: _Lowering, comp: ComponentIR, ups: list[str]) -> None:
        members = [c for c in self._m.components if c.owner_component == comp.name]
        if not members:
            flow = self._single_input(low, comp)
            if flow is None:
                return
        else:
            member_names = {c.name for c in members}
            sinks = [
                c.name
                for c in members
                if not any(
                    cn.from_comp == c.name and cn.to_comp in member_names
                    for cn in self._m.connections
                )
            ]
            if len(sinks) != 1:
                self._lower_blocked(
                    low,
                    comp,
                    f"dataset members end in {len(sinks)} outputs ({sorted(sinks)}); ODI would cross join them",
                )
                return
            flow = low.flows.get(sinks[0])
            if flow is None:
                self._lower_blocked(low, comp, f"dataset output {sinks[0]} could not be converted")
                return
        body = f"select * from {flow.relation}"
        raw_cond, parsed_cond, _refs = property_expression_parts(comp, "FILTER_CONDITION")
        if (raw_cond or parsed_cond or "").strip():
            body += f"\nwhere {self._translate_prop(comp, 'FILTER_CONDITION', flow.scope()).sql}"
        self._passthrough(low, comp, flow, "ds", body)

    def _lower_lookup(self, low: _Lowering, comp: ComponentIR, _ups: list[str]) -> None:
        ins = self._inputs(comp.name)
        if len(ins) != 2:
            self._lower_blocked(low, comp, f"lookup needs a driver and a lookup input, found {len(ins)}")
            return
        drv, lkp, role_err = self._order_lookup_inputs(comp, ins)
        if role_err or drv is None or lkp is None:
            self._lower_blocked(low, comp, role_err or "lookup inputs could not be ordered")
            return
        dflow, lflow = low.flows.get(drv[0]), low.flows.get(lkp[0])
        if dflow is None or lflow is None:
            self._lower_blocked(low, comp, "a lookup input could not be converted")
            return
        props = {_norm_prop_key(k): (v or "").strip().upper() for k, v in comp.properties.items()}
        mm = props.get("MULTIPLE_MATCH_ROWS", "")
        nm = _norm_prop_key(props.get("NO_MATCH_ROWS", "")) if props.get("NO_MATCH_ROWS") else ""
        mm_tokens = set(re.findall(r"[A-Z0-9]+", mm))
        raw_tiebreak = _override(self._m, comp, self._cfg.overrides.lookup_tiebreakers)
        tiebreak = str(raw_tiebreak) if raw_tiebreak else None
        reverse_order = False
        target_rank = 1
        if "ALL" in mm_tokens and "SINGLE" not in mm_tokens:
            dedupe = False
        else:
            mode_hits = mm_tokens & {"FIRST", "LAST", "NTH", "ANY"}
            if len(mode_hits) > 1:
                self._lower_blocked(low, comp, f"ambiguous MULTIPLE_MATCH_ROWS value '{mm}'")
                return
            if not mm_tokens or mode_hits or ("ERROR" in mm_tokens or "FAIL" in mm_tokens) or (
                mm_tokens <= {"SINGLE", "ROW", "ROWS", "SELECT", "USE", "RETURN", "MATCH"}
            ):
                if not tiebreak:
                    self._diag(
                        "ODI-GEN-004",
                        comp.name,
                        f"Lookup '{comp.name}' multiple-match policy '{mm or 'default (error on multiple rows)'}' "
                        "needs a reviewed tie-breaker: set lookup_tiebreakers in overrides.yml.",
                    )
                    self._lower_blocked(low, comp, "lookup multiple-match policy needs review")
                    return
                dedupe = True
                if "LAST" in mode_hits:
                    reverse_order = True
                elif "NTH" in mode_hits:
                    nth_val, nth_err = self._lookup_nth_index(comp)
                    if nth_err or nth_val is None:
                        self._lower_blocked(low, comp, nth_err or "lookup NTH policy missing row index")
                        return
                    target_rank = nth_val
            else:
                self._lower_blocked(low, comp, f"unknown MULTIPLE_MATCH_ROWS value '{mm}'")
                return
        if any("DEFAULT" in k for k in props if k not in ("NO_MATCH_ROWS",)) or "DEFAULT" in nm:
            self._lower_blocked(low, comp, "lookup no-match default values are not reproduced")
            return
        if nm and not any(t in nm for t in ("NULL", "NO_ROW", "REJECT", "INNER")):
            self._lower_blocked(low, comp, f"unknown NO_MATCH_ROWS value '{nm}'")
            return
        join_kw = "inner join" if any(t in nm for t in ("NO_ROW", "REJECT", "INNER")) else "left join"
        pexprs = getattr(comp, "property_expressions", None) or {}
        cond_prop = (
            "LOOKUP_CONDITION"
            if (comp.properties.get("LOOKUP_CONDITION") or pexprs.get("LOOKUP_CONDITION"))
            else "JOIN_CONDITION"
        )
        raw_cond, parsed_cond, cond_refs = property_expression_parts(comp, cond_prop)
        if not (raw_cond or parsed_cond or "").strip():
            self._lower_blocked(low, comp, "lookup has no condition")
            return
        merged = dict(dflow.cols)
        for k, v in lflow.cols.items():
            if k in merged:
                self._lower_blocked(low, comp, f"attribute {k[0]}.{k[1]} reaches the lookup from both inputs")
                return
            merged[k] = v
        base_scope = {**dflow.scope(), **lflow.scope()}
        oj = analyze_outer_join_condition(
            raw_cond,
            parsed_expr=parsed_cond,
            expr_refs=cond_refs,
            source_dialect=self._src,
            rels=[dflow.relation, lflow.relation],
            resolver=self._make_resolver(base_scope),
            explicit_join_kw=join_kw,
            allow_left=(join_kw == "left join"),
            allow_right=False,
            context_label="lookup",
        )
        if oj.error:
            self._lower_blocked(low, comp, oj.error)
            return
        cte = self._cte_name(comp.name, "lkp")
        if not dedupe:
            cond = (
                self._translate(
                    oj.stripped_text, scope=base_scope, component=f"{comp.name}.{cond_prop}", is_prop=True
                ).sql
                if oj.has_join_mark
                else self._translate_prop(comp, cond_prop, base_scope).sql
            )
            body = f"select *\nfrom {dflow.relation}\n{join_kw} {lflow.relation}\n    on {cond}"
        else:
            rn_d, rn_l = f"{cte}__drv_rn", f"{cte}__lkp_rn"
            drv_cte = self._cte_name(comp.name, "lkpdrv")
            # Oracle 19c rejects ROW_NUMBER() OVER () without ORDER BY (ORA-30485); ROWNUM is native.
            drv_rn_expr = (
                "rownum" if self._cfg.target_dialect.strip().lower() == "oracle" else "row_number() over ()"
            )
            low.ctes.append((drv_cte, f"select {dflow.relation}.*, {drv_rn_expr} as {rn_d}\nfrom {dflow.relation}"))
            scope = {**_Flow(drv_cte, dflow.cols).scope(), **lflow.scope()}
            cond = (
                self._translate(
                    oj.stripped_text, scope=scope, component=f"{comp.name}.{cond_prop}", is_prop=True
                ).sql
                if oj.has_join_mark
                else self._translate_prop(comp, cond_prop, scope).sql
            )
            order = self._translate_order_by(
                str(tiebreak), scope, f"{comp.name}.tiebreaker", reverse=reverse_order
            )
            ranked = self._cte_name(comp.name, "lkprank")
            if target_rank > 1 and join_kw == "left join":
                drv_cols = list(dict.fromkeys(dflow.cols.values()))
                lkp_cols = list(dict.fromkeys(lflow.cols.values()))
                ranked_items = [
                    f"{drv_cte}.{rn_d}",
                    *(f"{lflow.relation}.{c}" for c in lkp_cols),
                    f"row_number() over (partition by {drv_cte}.{rn_d} order by {order}) as {rn_l}",
                ]
                low.ctes.append(
                    (
                        ranked,
                        "select\n    "
                        + ",\n    ".join(ranked_items)
                        + f"\nfrom {drv_cte}\ninner join {lflow.relation}\n    on {cond}",
                    )
                )
                proj_items = [
                    *(f"{drv_cte}.{c}" for c in drv_cols),
                    *(f"{ranked}.{c}" for c in lkp_cols),
                ]
                body = (
                    "select\n    "
                    + ",\n    ".join(proj_items or ["*"])
                    + f"\nfrom {drv_cte}\nleft join {ranked}\n    on {drv_cte}.{rn_d} = {ranked}.{rn_d}"
                    + f"\n    and {ranked}.{rn_l} = {target_rank}"
                )
            else:
                low.ctes.append(
                    (
                        ranked,
                        f"select {drv_cte}.*, {lflow.relation}.*,\n    row_number() over (partition by {drv_cte}.{rn_d} "
                        f"order by {order}) as {rn_l}\nfrom {drv_cte}\n{join_kw} {lflow.relation}\n    on {cond}",
                    )
                )
                body = f"select * from {ranked}\nwhere {rn_l} = {target_rank}"
        low.ctes.append((cte, body))
        low.flows[comp.name] = _Flow(cte, merged)

    def _translate_order_by(
        self,
        text: str,
        scope: dict[tuple[str, str], tuple[str | None, str]],
        component: str,
        *,
        reverse: bool = False,
    ) -> str:
        """Translate 'EXPR [ASC|DESC] [NULLS FIRST|LAST], ...' with Oracle's default NULL order."""
        items: list[str] = []
        for part in _split_top_level(text):
            mt = re.match(r"^(.*?)(?:\s+(ASC|DESC))?(?:\s+NULLS\s+(FIRST|LAST))?\s*$", part.strip(), re.I | re.S)
            assert mt is not None
            expr, direction, nulls = mt.group(1), (mt.group(2) or "ASC").upper(), mt.group(3)
            # Oracle sorts NULLs as the largest value: last when ascending, first when descending.
            nulls = (nulls or ("LAST" if direction == "ASC" else "FIRST")).upper()
            if reverse:
                direction = "DESC" if direction == "ASC" else "ASC"
                nulls = "FIRST" if nulls == "LAST" else "LAST"
            tr = self._translate(expr, scope=scope, component=component)
            items.append(f"{tr.sql} {direction.lower()} nulls {nulls.lower()}")
        if not items:
            return self._block(component, "empty lookup tie-breaker")
        return ", ".join(items)

    def _lower_set(self, low: _Lowering, comp: ComponentIR, _ups: list[str]) -> None:
        ins = self._inputs(comp.name)
        outs = [a for a in comp.attributes if a.direction != "INPUT"]
        if len(ins) < 2 or not outs:
            self._lower_blocked(low, comp, "set needs at least two inputs and output attributes")
            return
        comp_props = {_norm_prop_key(k): (v or "").strip() for k, v in comp.properties.items()}
        default_op = comp_props.get("SET_OPERATION_TYPE") or comp_props.get("SET_OPERATOR") or ""
        ops: list[str] = []
        for _u, cp in ins[1:]:
            raw = (
                self._cp_prop(comp, cp, "SET_OPERATOR")
                or self._cp_prop(comp, cp, "SET_OPERATION_TYPE")
                or default_op
            ).upper()
            op = _SET_OPERATORS.get(" ".join(raw.split()))
            if op is None:
                self._lower_blocked(low, comp, f"unknown set operator '{raw or 'missing'}' on {cp}")
                return
            ops.append(op)
        branches: list[str] = []
        cols: dict[tuple[str, str], str] = {}
        for u, cp in ins:
            flow = low.flows.get(u)
            if flow is None:
                self._lower_blocked(low, comp, f"set input {u} could not be converted")
                return
            items: list[str] = []
            for a in outs:
                per_input = (getattr(a, "input_expressions", None) or {}).get(cp)
                if per_input is None:
                    self._lower_blocked(low, comp, f"attribute {a.name} has no expression for input {cp}")
                    return
                tr = self._translate(
                    per_input.get("expression"),
                    parsed=per_input.get("parsed_expression"),
                    refs=per_input.get("expr_refs") or None,
                    scope=flow.scope(),
                    component=f"{comp.name}.{a.name}",
                    datatype=a.datatype,
                )
                alias = self._alias(comp.name, a.name)
                cols[(comp.name.upper(), a.name.upper())] = alias
                items.append(f"{tr.sql} as {alias}")
            branches.append("select " + ", ".join(items) + f" from {flow.relation}")
        sql = _combine_set_branches(branches, ops, source_dialect=self._src)
        cte = self._cte_name(comp.name, "set")
        low.ctes.append((cte, sql))
        low.flows[comp.name] = _Flow(cte, cols)

    def _reusable_plan_hints(
        self, mapping: MappingIR
    ) -> tuple[dict[str, tuple[str, ...]], set[str], bool]:
        """Compute per-component upstream refs and shared-model flags for REUSABLEMAPPINGs."""
        refs_by_comp: dict[str, tuple[str, ...]] = {}
        shared_comps: set[str] = set()
        has_cdc = False

        def _walk(caller: MappingIR, comp: ComponentIR, stack: frozenset[str]) -> tuple[tuple[str, ...], bool]:
            nonlocal has_cdc
            res = self._rm_index.resolve(comp, caller_mapping=caller)
            if res.mapping is None:
                return (), False
            rm = res.mapping
            aid_u = rm.artifact_id.upper()
            if aid_u in stack:
                return (), False
            if has_cdc_source_recursive(rm, self._rm_index):
                has_cdc = True
            is_flatten, fl_err = parse_is_flatten(comp)
            if (
                fl_err is None
                and is_flatten is not True
                and aid_u in self._shared_rm_models
                and is_shared_model_eligible(rm, self._rm_index)
            ):
                return (self._shared_rm_models[aid_u].model_name,), True
            nested_refs: list[str] = []
            for nc in rm.components:
                if is_reusable_component(nc):
                    n_refs, _ = _walk(rm, nc, stack | {aid_u})
                    nested_refs.extend(n_refs)
            direct_stgs = [
                self._stg_by_rm_source[(aid_u, s.name)].model_name
                for s in rm.source_components
                if (aid_u, s.name) in self._stg_by_rm_source
            ]
            return tuple(sorted(dict.fromkeys([*direct_stgs, *nested_refs]))), False

        for comp in mapping.components:
            if is_reusable_component(comp):
                refs, is_shared = _walk(mapping, comp, frozenset())
                if refs:
                    refs_by_comp[comp.name] = refs
                if is_shared:
                    shared_comps.add(comp.name)
        return refs_by_comp, shared_comps, has_cdc

    def _spawn_sub_engine(
        self,
        rm: MappingIR,
        rm_graph: ComponentGraph,
        *,
        shared_model: bool,
        inv_prefix: str = "",
    ) -> DeterministicOdiEngine:
        sub = DeterministicOdiEngine()
        sub._m = rm
        sub._root_artifact_id = self._root_artifact_id
        sub._cfg = self._cfg
        sub._tgt = self._tgt
        sub._src = mapping_source_dialect(rm) if rm.source_technologies else self._src
        sub._diags = self._diags
        sub._extra_files = self._extra_files
        sub._rm_index = self._rm_index
        sub._shared_rm_models = self._shared_rm_models
        sub._shared_rm_emitted = self._shared_rm_emitted
        sub._shared_rm_files = self._shared_rm_files
        sub._stg_by_rm_source = self._stg_by_rm_source
        sub._rm_extra_vars = self._rm_extra_vars
        sub._rm_stack = self._rm_stack | {rm.artifact_id.upper()}
        sub._is_reusable_ctx = True
        sub._comps = {c.name: c for c in rm.components}
        sub._comps_upper = {c.name.upper(): c for c in rm.components}
        sub._graph = rm_graph
        sub._aliases = {}
        sub._typeflow = OdiTypeFlow.for_mapping(rm, source_dialect=sub._src, target_dialect=self._tgt)
        sub._refresh_index = xml_refresh_index(rm)
        sub._known_var_short_names = {
            (v.get("name") or "").strip().lstrip("#:").split(".")[-1].lower()
            for v in rm.variables
            if (v.get("name") or "").strip()
        }
        if shared_model:
            sub._used_ctes = set()
            sub._used_aliases = set()
            sub._blocked_refreshed_vars = set()
            sub._alias_prefix = ""
            sub._cte_prefix = ""
        else:
            for k, v in self._typeflow.var_types.items():
                sub._typeflow.var_types.setdefault(k, v)
            for k, v in self._refresh_index.items():
                sub._refresh_index.setdefault(k, v)
            sub._known_var_short_names |= self._known_var_short_names
            sub._used_ctes = self._used_ctes
            sub._used_aliases = self._used_aliases
            sub._blocked_refreshed_vars = self._blocked_refreshed_vars
            sub._alias_prefix = inv_prefix
            sub._cte_prefix = inv_prefix
        sub._register_overridden_var_types()
        return sub

    def _record_caller_reusable_types(self, comp_name: str, out_types: dict[str, ValueInfo]) -> None:
        cu = comp_name.upper()
        for attr_name, info in out_types.items():
            self._typeflow._known_attrs.add((cu, attr_name.upper()))
            self._typeflow.record_attribute(comp_name, attr_name, info)

    def _match_reusable_input_bindings(
        self,
        comp: ComponentIR,
        rm: MappingIR,
        in_sigs: list[ComponentIR],
        low: _Lowering,
    ) -> tuple[list[tuple[ComponentIR, _Flow, str]], str | None]:
        """Match each INPUTSIGNATURE of `rm` to its caller upstream _Flow and input CP name."""
        by_cp: dict[str, set[str]] = {}
        for conn in self._m.connections:
            if conn.to_comp == comp.name:
                by_cp.setdefault(conn.to_cp, set()).add(conn.from_comp)

        if not in_sigs:
            if by_cp:
                ups = sorted({u for us in by_cp.values() for u in us})
                return [], (
                    f"source-backed reusable mapping '{rm.mapping_name}' has no INPUTSIGNATURE "
                    f"but component '{comp.name}' receives upstream input(s) {ups}"
                )
            return [], None

        if not by_cp:
            return [], (
                f"reusable mapping '{rm.mapping_name}' requires {len(in_sigs)} INPUTSIGNATURE "
                f"binding(s) but component '{comp.name}' has no incoming connections"
            )

        single_by_cp: dict[str, str] = {}
        for cp_name, from_comps in sorted(by_cp.items()):
            if len(from_comps) != 1:
                return [], (
                    f"reusable mapping component '{comp.name}' input connector point '{cp_name}' "
                    f"receives {len(from_comps)} upstream components ({sorted(from_comps)}); expected 1"
                )
            single_by_cp[cp_name] = next(iter(from_comps))

        if len(single_by_cp) != len(in_sigs):
            return [], (
                f"reusable mapping '{rm.mapping_name}' expects {len(in_sigs)} input port(s) "
                f"({[s.name for s in in_sigs]}), found {len(single_by_cp)} on '{comp.name}'"
            )

        def _cp_sort_key(cp_name: str) -> tuple[int, str]:
            digits = re.findall(r"\d+", cp_name)
            return (int(digits[-1]) if digits else 0, cp_name)

        ordered_cps = sorted(single_by_cp, key=_cp_sort_key)

        if len(in_sigs) == 1:
            cp_name = ordered_cps[0]
            up_flow = low.flows.get(single_by_cp[cp_name])
            if up_flow is None:
                return [], f"upstream input '{single_by_cp[cp_name]}' for '{comp.name}' could not be converted"
            return [(in_sigs[0], up_flow, cp_name)], None

        sigs_by_id = {s.comp_id: s for s in in_sigs}
        sigs_by_upper = {s.name.upper(): s for s in in_sigs}
        matched: dict[str, tuple[ComponentIR, str]] = {}
        used_sigs: set[str] = set()
        unmatched_cps: list[str] = []

        for cp_name in ordered_cps:
            sig: ComponentIR | None = None
            cref = (comp.cp_refs or {}).get(cp_name) or {}
            if cref.get("ref_id") and cref["ref_id"] in sigs_by_id:
                sig = sigs_by_id[cref["ref_id"]]
            if sig is None:
                for key in ("qualified_name", "name"):
                    raw_ref = (cref.get(key) or "").strip()
                    if raw_ref:
                        short = raw_ref.split(".")[-1].upper()
                        if short in sigs_by_upper:
                            sig = sigs_by_upper[short]
                            break
            if sig is None and cp_name.upper() in sigs_by_upper:
                sig = sigs_by_upper[cp_name.upper()]
            if sig is not None:
                if sig.name in used_sigs:
                    return [], (
                        f"reusable mapping component '{comp.name}' binds multiple connector points "
                        f"to INPUTSIGNATURE '{sig.name}'"
                    )
                used_sigs.add(sig.name)
                matched[cp_name] = (sig, single_by_cp[cp_name])
            else:
                unmatched_cps.append(cp_name)

        if unmatched_cps:
            rem_sigs = [s for s in in_sigs if s.name not in used_sigs]
            if len(unmatched_cps) == len(rem_sigs) and all(
                re.fullmatch(r"INPUT\d+", cp, re.I) for cp in unmatched_cps
            ):
                for cp_name, sig in zip(unmatched_cps, rem_sigs, strict=True):
                    matched[cp_name] = (sig, single_by_cp[cp_name])
                    used_sigs.add(sig.name)
            else:
                return [], (
                    f"reusable mapping component '{comp.name}' input connector point(s) "
                    f"{unmatched_cps} could not be matched to INPUTSIGNATURE(s) "
                    f"{[s.name for s in rem_sigs]}"
                )

        bindings: list[tuple[ComponentIR, _Flow, str]] = []
        for cp_name in ordered_cps:
            sig, from_comp = matched[cp_name]
            up_flow = low.flows.get(from_comp)
            if up_flow is None:
                return [], f"upstream input '{from_comp}' for '{comp.name}.{cp_name}' could not be converted"
            bindings.append((sig, up_flow, cp_name))
        return bindings, None

    @staticmethod
    def _match_reusable_output_attrs(
        comp: ComponentIR,
        rm: MappingIR,
        out_sig: ComponentIR,
    ) -> tuple[list[tuple[str, AttributeIR]], str | None]:
        """Map caller output attribute names on `comp` to `out_sig`'s attributes."""
        if not out_sig.attributes:
            return [], f"reusable mapping '{rm.mapping_name}' OUTPUTSIGNATURE '{out_sig.name}' has no attributes"
        caller_outs = [a for a in comp.attributes if a.direction != "INPUT"]
        if not caller_outs:
            return [(a.name, a) for a in out_sig.attributes], None
        by_id = {a.attr_id: a for a in out_sig.attributes}
        by_upper = {a.name.upper(): a for a in out_sig.attributes}
        pairs: list[tuple[str, AttributeIR]] = []
        for c_out in caller_outs:
            hit: AttributeIR | None = None
            ref_id = (c_out.properties or {}).get("__ref_id__")
            if ref_id and ref_id in by_id:
                hit = by_id[ref_id]
            if hit is None:
                ref_name = (c_out.properties or {}).get("__ref_name__") or ""
                if ref_name:
                    hit = by_upper.get(ref_name.split(".")[-1].upper())
            if hit is None:
                hit = by_upper.get(c_out.name.upper())
            if hit is None:
                return [], (
                    f"output attribute '{comp.name}.{c_out.name}' does not match any attribute on "
                    f"OUTPUTSIGNATURE '{out_sig.name}' of reusable mapping '{rm.mapping_name}'"
                )
            pairs.append((c_out.name, hit))
        return pairs, None

    @staticmethod
    def _lower_reusable_output_signature(
        sub: DeterministicOdiEngine,
        rm_low: _Lowering,
        out_sig: ComponentIR,
    ) -> tuple[str | None, dict[str, tuple[str, str, ValueInfo]], str | None]:
        """Translate `out_sig`'s attributes against its upstream flow inside `sub`."""
        ups = {u for u, _ in sub._inputs(out_sig.name)}
        if not ups:
            ups = set(sub._graph.upstream.get(out_sig.name, []))
        if len(ups) != 1:
            return None, {}, (
                f"OUTPUTSIGNATURE '{out_sig.name}' in reusable mapping '{sub._m.mapping_name}' "
                f"expected 1 upstream component, found {len(ups)}"
            )
        up_name = next(iter(ups))
        up_flow = rm_low.flows.get(up_name)
        if up_flow is None:
            return None, {}, (
                f"upstream component '{up_name}' of OUTPUTSIGNATURE '{out_sig.name}' in "
                f"reusable mapping '{sub._m.mapping_name}' could not be converted"
            )
        projected: dict[str, tuple[str, str, ValueInfo]] = {}
        for o_attr in out_sig.attributes:
            if o_attr.expression is not None or o_attr.parsed_expression is not None:
                tr, inferred = sub._translate_with_type(
                    o_attr.expression,
                    parsed=o_attr.parsed_expression,
                    refs=o_attr.expr_refs or None,
                    scope=up_flow.scope(),
                    component=f"{out_sig.name}.{o_attr.name}",
                    datatype=o_attr.datatype,
                )
                expr_sql = tr.sql
                eff_info = (
                    inferred
                    if (inferred.kind not in (ValueType.UNKNOWN, ValueType.NULL) or inferred.is_run_id)
                    else ValueInfo(classify_datatype(o_attr.datatype))
                )
            else:
                matches = [(c_u, a_u) for (c_u, a_u) in up_flow.cols if a_u == o_attr.name.upper()]
                if len(matches) == 1:
                    c_u, a_u = matches[0]
                    expr_sql = f"{up_flow.relation}.{up_flow.cols[(c_u, a_u)]}"
                    inferred, failure = sub._typeflow.check_sql(
                        expr_sql,
                        scope=up_flow.scope(),
                        component=f"{out_sig.name}.{o_attr.name}",
                        datatype=o_attr.datatype,
                    )
                    if failure is not None:
                        sub._diag("ODI-GEN-007", failure[0], failure[1])
                        expr_sql = failure[2]
                    eff_info = (
                        inferred
                        if (inferred.kind not in (ValueType.UNKNOWN, ValueType.NULL) or inferred.is_run_id)
                        else ValueInfo(classify_datatype(o_attr.datatype))
                    )
                else:
                    expr_sql = sub._block(
                        f"{out_sig.name}.{o_attr.name}",
                        f"output signature attribute '{o_attr.name}' has no expression and cannot be uniquely matched",
                    )
                    eff_info = ValueInfo(classify_datatype(o_attr.datatype))
            projected[o_attr.name.upper()] = (o_attr.name, expr_sql, eff_info)
        return up_flow.relation, projected, None

    def _emit_shared_reusable_model(
        self,
        rm: MappingIR,
        shared_pm: ProposedModel,
    ) -> list[tuple[str, str, ValueInfo]]:
        """Emit one shared int_rm_* dbt model for a source-backed reusable mapping."""
        aid_u = rm.artifact_id.upper()
        if aid_u in self._shared_rm_emitted:
            return self._shared_rm_emitted[aid_u]

        for k, v in (rm.resolved_vars or {}).items():
            self._rm_extra_vars.setdefault(k, v)

        rm_header = _reusable_header(rm)
        out_sigs = output_signatures(rm)
        rm_graph = build_component_graph(rm)

        block_reasons: list[str] = []
        if getattr(rm, "deploy_props", None):
            cmds = {k: v for k, v in rm.deploy_props.items() if k.endswith("_CMD") and v}
            if cmds:
                block_reasons.append(f"reusable mapping '{rm.mapping_name}' deployment spec runs {', '.join(sorted(cmds))} commands")
        for d in getattr(rm, "ingest_diagnostics", None) or []:
            if d.severity.value == "ERROR":
                self._diags.append(d)
                block_reasons.append(f"reusable mapping '{rm.mapping_name}' has ingest error {d.code}")
        if rm.target_components:
            block_reasons.append(f"reusable mapping '{rm.mapping_name}' contains internal TARGET datastore(s)")
        if len(out_sigs) != 1:
            block_reasons.append(
                f"reusable mapping '{rm.mapping_name}' must have exactly 1 OUTPUTSIGNATURE, found {len(out_sigs)}"
            )
        if rm_graph.defects:
            block_reasons.append(f"reusable mapping '{rm.mapping_name}' graph defects: {'; '.join(rm_graph.defects)}")

        if block_reasons:
            marker = self._block(rm.mapping_name, "; ".join(block_reasons))
            out_cols_fb: list[tuple[str, str, ValueInfo]] = []
            items: list[str] = []
            if out_sigs:
                for o_attr in out_sigs[0].attributes:
                    col_ident = quote_ident(o_attr.name, self._tgt)
                    items.append(f"{marker} as {col_ident}")
                    out_cols_fb.append((o_attr.name, col_ident, ValueInfo(classify_datatype(o_attr.datatype))))
            body_sql = "select\n    " + ",\n    ".join(items or [f"{marker} as blocked"])
            sql = render_template(
                "model_intermediate.sql.j2",
                provenance_header=rm_header,
                materialization=shared_pm.materialization,
                body_sql=body_sql,
            )
            self._shared_rm_files.append(
                GeneratedFile(relative_path=Path(shared_pm.relative_path), content=sql, file_kind="sql_model")
            )
            self._shared_rm_emitted[aid_u] = out_cols_fb
            return out_cols_fb

        out_sig = out_sigs[0]
        sub = self._spawn_sub_engine(rm, rm_graph, shared_model=True)
        rm_stg_by_comp = {
            s.name: self._stg_by_rm_source[(aid_u, s.name)]
            for s in rm.source_components
            if (aid_u, s.name) in self._stg_by_rm_source
        }
        only_inner = frozenset(c.name for c in rm.components if c.role != "SIGNATURE")
        rm_low = sub._lower_flow(rm_stg_by_comp, only_components=only_inner)
        out_rel, projected, out_err = self._lower_reusable_output_signature(sub, rm_low, out_sig)
        sub._check_remaining_refreshed_vars()

        out_cols: list[tuple[str, str, ValueInfo]] = []
        if out_err is not None or out_rel is None:
            marker = self._block(rm.mapping_name, out_err or f"failed to lower OUTPUTSIGNATURE of '{rm.mapping_name}'")
            items = []
            for o_attr in out_sig.attributes:
                col_ident = quote_ident(o_attr.name, self._tgt)
                items.append(f"{marker} as {col_ident}")
                out_cols.append((o_attr.name, col_ident, ValueInfo(classify_datatype(o_attr.datatype))))
            final_select = "select\n    " + ",\n    ".join(items or [f"{marker} as blocked"])
        else:
            items = []
            for o_attr in out_sig.attributes:
                orig_name, expr_sql, eff_info = projected[o_attr.name.upper()]
                col_ident = quote_ident(orig_name, self._tgt)
                items.append(f"{expr_sql} as {col_ident}")
                out_cols.append((orig_name, col_ident, eff_info))
            final_select = "select\n    " + ",\n    ".join(items or ["*"]) + f"\nfrom {out_rel}"

        body_sql = _with_ctes(rm_low.ctes, final_select)
        sql = render_template(
            "model_intermediate.sql.j2",
            provenance_header=rm_header,
            materialization=shared_pm.materialization,
            body_sql=body_sql,
        )
        self._shared_rm_files.append(
            GeneratedFile(relative_path=Path(shared_pm.relative_path), content=sql, file_kind="sql_model")
        )
        self._shared_rm_emitted[aid_u] = out_cols
        return out_cols

    def _lower_reusablemapping(self, low: _Lowering, comp: ComponentIR, _ups: list[str]) -> None:
        is_flatten, fl_err = parse_is_flatten(comp)
        if fl_err is not None:
            self._lower_blocked(low, comp, fl_err)
            return
        res = self._rm_index.resolve(comp, caller_mapping=self._m)
        if res.mapping is None:
            self._lower_blocked(low, comp, res.error or f"unresolved reusable mapping '{comp.name}'")
            return
        rm = res.mapping
        aid_u = rm.artifact_id.upper()
        if aid_u in self._rm_stack:
            self._lower_blocked(low, comp, f"cyclic reusable mapping reference to '{rm.artifact_id}'")
            return

        for k, v in (rm.resolved_vars or {}).items():
            self._rm_extra_vars.setdefault(k, v)

        out_sigs = output_signatures(rm)
        in_sigs = input_signatures(rm)
        rm_graph = build_component_graph(rm)

        if getattr(rm, "deploy_props", None):
            cmds = {k: v for k, v in rm.deploy_props.items() if k.endswith("_CMD") and v}
            if cmds:
                self._lower_blocked(
                    low, comp, f"reusable mapping '{rm.mapping_name}' deployment spec runs {', '.join(sorted(cmds))} commands"
                )
                return
        rm_ingest_errors = [d for d in (getattr(rm, "ingest_diagnostics", None) or []) if d.severity.value == "ERROR"]
        if rm_ingest_errors:
            self._diags.extend(rm_ingest_errors)
            codes = sorted({d.code for d in rm_ingest_errors})
            self._lower_blocked(
                low, comp, f"reusable mapping '{rm.mapping_name}' has ingest ERROR diagnostic(s) ({', '.join(codes)})"
            )
            return
        if rm.target_components:
            self._lower_blocked(
                low, comp, f"reusable mapping '{rm.mapping_name}' contains internal TARGET datastore(s)"
            )
            return
        if len(out_sigs) != 1:
            self._lower_blocked(
                low,
                comp,
                f"reusable mapping '{rm.mapping_name}' must have exactly 1 OUTPUTSIGNATURE, found {len(out_sigs)}",
            )
            return
        if rm_graph.defects:
            self._lower_blocked(
                low,
                comp,
                f"reusable mapping '{rm.mapping_name}' has graph defect(s): {'; '.join(rm_graph.defects)}",
            )
            return

        out_sig = out_sigs[0]
        out_pairs, out_match_err = self._match_reusable_output_attrs(comp, rm, out_sig)
        if out_match_err is not None:
            self._lower_blocked(low, comp, out_match_err)
            return

        shared_pm = self._shared_rm_models.get(aid_u)
        if (
            shared_pm is not None
            and is_flatten is not True
            and is_shared_model_eligible(rm, self._rm_index)
        ):
            in_bindings, in_err = self._match_reusable_input_bindings(comp, rm, in_sigs, low)
            if in_err is not None:
                self._lower_blocked(low, comp, in_err)
                return
            assert not in_bindings
            emitted_cols = self._emit_shared_reusable_model(rm, shared_pm)
            emitted_by_upper = {orig.upper(): (col_ident, info) for orig, col_ident, info in emitted_cols}
            cte = self._cte_name(comp.name, "rm")
            cols: dict[tuple[str, str], str] = {}
            out_types: dict[str, ValueInfo] = {}
            items: list[str] = []
            for caller_name, o_attr in out_pairs:
                col_ident, info = emitted_by_upper.get(
                    o_attr.name.upper(),
                    (quote_ident(o_attr.name, self._tgt), ValueInfo(classify_datatype(o_attr.datatype))),
                )
                alias = self._alias(comp.name, caller_name)
                cols[(comp.name.upper(), caller_name.upper())] = alias
                out_types[caller_name] = info
                items.append(f"{col_ident} as {alias}")
            body = (
                "select\n    "
                + ",\n    ".join(items or ["*"])
                + f"\nfrom {_ref_jinja(shared_pm.model_name)}"
            )
            low.ctes.append((cte, body))
            low.flows[comp.name] = _Flow(cte, cols)
            self._record_caller_reusable_types(comp.name, out_types)
            return

        in_bindings, in_err = self._match_reusable_input_bindings(comp, rm, in_sigs, low)
        if in_err is not None:
            self._lower_blocked(low, comp, in_err)
            return

        sub = self._spawn_sub_engine(rm, rm_graph, shared_model=False, inv_prefix=comp.name)
        rm_low = _Lowering()
        caller_in_attrs = [a for a in comp.attributes if a.direction == "INPUT"]
        has_cp_tags = any((a.properties or {}).get("__cp__") for a in caller_in_attrs)

        for in_sig, up_flow, to_cp in in_bindings:
            cp_attrs = (
                [a for a in caller_in_attrs if (a.properties or {}).get("__cp__") == to_cp]
                if has_cp_tags
                else (caller_in_attrs if len(in_sigs) == 1 else [])
            )
            cp_by_ref_id = {
                (a.properties or {}).get("__ref_id__", ""): a
                for a in cp_attrs
                if (a.properties or {}).get("__ref_id__")
            }
            cp_by_ref_name = {
                ((a.properties or {}).get("__ref_name__") or "").split(".")[-1].upper(): a
                for a in cp_attrs
                if (a.properties or {}).get("__ref_name__")
            }
            cp_by_upper = {a.name.upper(): a for a in cp_attrs}

            in_cte = self._cte_name(f"{comp.name}_{in_sig.name}", "rmin")
            in_cols: dict[tuple[str, str], str] = {}
            in_items: list[str] = []
            for sig_attr in in_sig.attributes:
                c_attr = (
                    cp_by_ref_id.get(sig_attr.attr_id)
                    or cp_by_ref_name.get(sig_attr.name.upper())
                    or cp_by_upper.get(sig_attr.name.upper())
                )
                if c_attr is not None and (c_attr.expression is not None or c_attr.parsed_expression is not None):
                    tr, inferred = self._translate_with_type(
                        c_attr.expression,
                        parsed=c_attr.parsed_expression,
                        refs=c_attr.expr_refs or None,
                        scope=up_flow.scope(),
                        component=f"{comp.name}.{c_attr.name}",
                        datatype=sig_attr.datatype,
                    )
                    expr_sql = tr.sql
                    eff_info = (
                        inferred
                        if (inferred.kind not in (ValueType.UNKNOWN, ValueType.NULL) or inferred.is_run_id)
                        else ValueInfo(classify_datatype(sig_attr.datatype))
                    )
                else:
                    matches = [(c_u, a_u) for (c_u, a_u) in up_flow.cols if a_u == sig_attr.name.upper()]
                    if len(matches) == 1:
                        c_u, a_u = matches[0]
                        expr_sql = f"{up_flow.relation}.{up_flow.cols[(c_u, a_u)]}"
                        inferred, failure = self._typeflow.check_sql(
                            expr_sql,
                            scope=up_flow.scope(),
                            component=f"{comp.name}.{sig_attr.name}",
                            datatype=sig_attr.datatype,
                        )
                        if failure is not None:
                            self._diag("ODI-GEN-007", failure[0], failure[1])
                            expr_sql = failure[2]
                        eff_info = (
                            inferred
                            if (inferred.kind not in (ValueType.UNKNOWN, ValueType.NULL) or inferred.is_run_id)
                            else ValueInfo(classify_datatype(sig_attr.datatype))
                        )
                    else:
                        expr_sql = self._block(
                            f"{comp.name}.{sig_attr.name}",
                            f"input signature attribute '{in_sig.name}.{sig_attr.name}' has no binding "
                            f"expression and cannot be uniquely matched in upstream flow",
                        )
                        eff_info = ValueInfo(classify_datatype(sig_attr.datatype))
                in_alias = sub._alias(in_sig.name, sig_attr.name)
                in_cols[(in_sig.name.upper(), sig_attr.name.upper())] = in_alias
                in_items.append(f"{expr_sql} as {in_alias}")
                sub._typeflow.record_attribute(in_sig.name, sig_attr.name, eff_info)

            rm_low.ctes.append(
                (in_cte, "select\n    " + ",\n    ".join(in_items or ["1 as no_columns"]) + f"\nfrom {up_flow.relation}")
            )
            rm_low.flows[in_sig.name] = _Flow(in_cte, in_cols)

        rm_stg_by_comp = {
            s.name: self._stg_by_rm_source[(aid_u, s.name)]
            for s in rm.source_components
            if (aid_u, s.name) in self._stg_by_rm_source
        }
        in_sig_names = frozenset(s.name for s in in_sigs)
        only_inner = frozenset(c.name for c in rm.components if c.role != "SIGNATURE")
        if only_inner:
            sub._lower_flow(
                rm_stg_by_comp,
                only_components=only_inner,
                satisfied=in_sig_names,
                existing_low=rm_low,
            )

        out_rel, projected, out_err = self._lower_reusable_output_signature(sub, rm_low, out_sig)
        sub._check_remaining_refreshed_vars()
        if out_err is not None or out_rel is None:
            low.ctes.extend(rm_low.ctes)
            self._lower_blocked(low, comp, out_err or f"failed to lower OUTPUTSIGNATURE of '{rm.mapping_name}'")
            return

        rm_out_cte = self._cte_name(comp.name, "rm")
        out_cols_map: dict[tuple[str, str], str] = {}
        out_types: dict[str, ValueInfo] = {}
        out_items: list[str] = []
        for caller_name, o_attr in out_pairs:
            _orig, expr_sql, eff_info = projected[o_attr.name.upper()]
            alias = self._alias(comp.name, caller_name)
            out_cols_map[(comp.name.upper(), caller_name.upper())] = alias
            out_types[caller_name] = eff_info
            out_items.append(f"{expr_sql} as {alias}")

        low.ctes.extend(rm_low.ctes)
        low.ctes.append(
            (rm_out_cte, "select\n    " + ",\n    ".join(out_items or ["*"]) + f"\nfrom {out_rel}")
        )
        low.flows[comp.name] = _Flow(rm_out_cte, out_cols_map)
        self._record_caller_reusable_types(comp.name, out_types)

    def _cast_to_string(self, value: str, dtype: str) -> str:
        # Oracle rejects unsized CAST(... AS varchar2/char) (ORA-00906) and CAST(num AS clob) (ORA-00932).
        if self._tgt.lower() == "oracle":
            if dtype in ("varchar2", "char"):
                return f"to_char({value})"
            if dtype == "clob":
                return f"to_clob(to_char({value}))"
        return f"cast({value} as {dtype})"

    def _render_target_expr_value(
        self,
        expr: str | None,
        *,
        tgt_name: str,
        attr: Any,
        scope: dict[tuple[str, str], tuple[str | None, str]],
        dtype: str | None,
        type_res: Any,
        type_blocked: bool,
        parsed: str | None = None,
        refs: dict[str, str] | None = None,
    ) -> str:
        tr, inferred = self._translate_with_type(
            expr,
            parsed=parsed,
            refs=refs,
            scope=scope,
            component=f"{tgt_name}.{attr.name}",
            datatype=attr.datatype,
            is_target=True,
        )
        if type_blocked:
            return todo_placeholder(
                "ODI-GEN-007", f"{tgt_name}.{attr.name}: lossy target type {attr.datatype}"
            )
        value = tr.sql
        if dtype and not tr.blocked:
            if not is_string_type(attr.datatype) or (
                type_res.overridden and not is_string_type(dtype)
            ):
                return f"cast({value} as {dtype})"
            if inferred.kind in (ValueType.NUMERIC, ValueType.NULL, ValueType.BOOLEAN):
                return self._cast_to_string(value, dtype)
        return value

    def _target_select(
        self,
        tgt: ComponentIR,
        scope: dict[tuple[str, str], tuple[str | None, str]],
        from_sql: str,
        *,
        pm: ProposedModel,
        ctes: list[tuple[str, str]],
        anti_join_keys: list[str] | None = None,
        mart_where_guard: str | None = None,
    ) -> str:
        items: list[str] = []
        for a in tgt.attributes:
            col = quote_ident(a.name, self._tgt)
            type_ov = resolve_column_override(
                self._m, tgt, a.name, self._cfg.overrides.type_overrides
            )
            type_res = resolve_target_datatype(
                a,
                self._tgt,
                source_dialect=self._src,
                override_type=type_ov,
            )
            dtype = type_res.sql_type
            type_blocked = False
            if type_res.lossy_reason is not None:
                self._diag(
                    "ODI-GEN-007",
                    f"{tgt.name}.{a.name}",
                    f"Blocked for review: target column '{tgt.name}.{a.name}': {type_res.lossy_reason}.",
                )
                type_blocked = True
            elif dtype is None:
                self._diag(
                    "ODI-GEN-007",
                    tgt.name,
                    f"Blocked for review: target column {a.name} has unknown datatype.",
                )

            unmapped = analyze_unmapped_target_column(
                self._m,
                tgt,
                a,
                materialization=pm.materialization,
                incremental_strategy=pm.incremental_strategy,
                unique_key=pm.unique_key,
                overrides=self._cfg.overrides,
            )
            if unmapped is not None:
                if unmapped.blocker is not None:
                    if unmapped.blocker_code == "ODI-GEN-009":
                        self._diag(
                            "ODI-GEN-009",
                            f"{tgt.name}.{a.name}",
                            f"Target '{tgt.name}': {unmapped.blocker}.",
                            severity=ErrorSeverity.ERROR,
                        )
                        value = todo_placeholder("ODI-GEN-009", f"{tgt.name}.{a.name}: unmapped column")
                    else:
                        self._diag(
                            "ODI-GEN-009",
                            tgt.name,
                            f"Target column '{a.name}' is not mapped in ODI.",
                        )
                        self._diag(
                            "ODI-GEN-007",
                            f"{tgt.name}.{a.name}",
                            f"Blocked for review: {unmapped.blocker}.",
                        )
                        value = todo_placeholder(
                            "ODI-GEN-007", f"{tgt.name}.{a.name}: unmapped primary key"
                        )
                elif unmapped.override_expr is not None and not unmapped.allow_null:
                    value = self._render_target_expr_value(
                        unmapped.override_expr,
                        tgt_name=tgt.name,
                        attr=a,
                        scope=scope,
                        dtype=dtype,
                        type_res=type_res,
                        type_blocked=type_blocked,
                    )
                else:
                    note = (
                        " (acknowledged via unmapped_column_overrides)"
                        if unmapped.override_expr is not None
                        else ""
                    )
                    self._diag(
                        "ODI-GEN-009",
                        tgt.name,
                        f"Target column '{a.name}' is not mapped in ODI; it is loaded as NULL{note}.",
                    )
                    if type_blocked:
                        value = todo_placeholder(
                            "ODI-GEN-007", f"{tgt.name}.{a.name}: lossy target type {a.datatype}"
                        )
                    elif dtype:
                        value = f"cast(null as {dtype})"
                    else:
                        value = todo_placeholder("ODI-GEN-007", f"{a.name} type")
            else:
                value = self._render_target_expr_value(
                    a.expression,
                    tgt_name=tgt.name,
                    attr=a,
                    scope=scope,
                    dtype=dtype,
                    type_res=type_res,
                    type_blocked=type_blocked,
                    parsed=a.parsed_expression,
                    refs=a.expr_refs or None,
                )
            items.append(f"{value} as {col}")

        select = "select\n    " + ",\n    ".join(items or ["*"]) + f"\nfrom {from_sql}"
        if mart_where_guard is not None:
            select = f"{select}\nwhere {mart_where_guard} is not null"
            return _with_ctes(ctes, select)
        if anti_join_keys:
            src_cte = self._cte_name(tgt.name, "ins_src")
            join_preds = "\n    and ".join(
                f"odi_tgt.{quote_ident(k, self._tgt)} = {src_cte}.{quote_ident(k, self._tgt)}"
                for k in anti_join_keys
            )
            final_select = (
                f"select *\nfrom {src_cte}\n"
                "{% if is_incremental() %}\n"
                "where not exists (\n"
                "    select 1\n"
                "    from {{ this }} odi_tgt\n"
                f"    where {join_preds}\n"
                ")\n"
                "{% endif %}"
            )
            return _with_ctes([*ctes, (src_cte, select)], final_select)
        return _with_ctes(ctes, select)

    def _scd2_type(self, target: ComponentIR, attr: AttributeIR) -> str | None:
        override = resolve_column_override(
            self._m, target, attr.name, self._cfg.overrides.type_overrides
        )
        return resolve_target_datatype(
            attr, self._tgt, source_dialect=self._src, override_type=override
        ).sql_type

    def _model_yml_entry(
        self, pm: ProposedModel, tgt: ComponentIR, *, folder_slug: str = ""
    ) -> dict[str, Any]:
        has_ckm = any(km.km_type == "CKM" for km in tgt.knowledge_modules)
        model_tests = build_component_tests(
            tgt,
            is_target=True,
            owner_label=pm.model_name,
            owner_jinja=_ref_jinja(pm.model_name),
            catalog=self._relation_catalog,
            source_dialect=self._src,
            target_dialect=self._tgt,
            source_artifact=self._m.artifact_id,
            provenance_header=self._prov_header,
            mapping=self._m,
            is_incremental=(pm.materialization in ("incremental", UNRESOLVED_MATERIALIZATION)),
            overrides=self._cfg.overrides,
        )
        self._diags.extend(model_tests.diagnostics)
        self._extra_files.extend(model_tests.singular_tests)
        self._fk_registry["models"][(folder_slug, pm.model_name)] = {
            "folder": folder_slug,
            "model_name": pm.model_name,
            "table_name": tgt.table_name or tgt.name,
            "comp_name": tgt.name,
            "model_schema": tgt.model_name or folder_slug,
            "columns": [a.name for a in tgt.attributes],
            "fk_specs": model_tests.fk_specs,
            "target_dialect": self._tgt,
            "provenance_header": self._prov_header,
        }
        col_entries: list[dict[str, Any]] = []
        for a in tgt.attributes:
            type_ov = resolve_column_override(
                self._m, tgt, a.name, self._cfg.overrides.type_overrides
            )
            type_res = resolve_target_datatype(
                a,
                self._tgt,
                source_dialect=self._src,
                override_type=type_ov,
            )
            col_entries.append(
                {
                    "name": a.name,
                    "quote": _needs_quoting(a.name),
                    "data_type": type_res.sql_type or "",
                    "tests": model_tests.column_tests.get(a.name, []),
                }
            )
        return {
            "name": pm.model_name,
            "description": f"Migrated from ODI mapping {self._m.mapping_name} target {tgt.name}",
            "contract_enforced": has_ckm or self._cfg.schema_freeze,
            "columns": col_entries,
            "data_tests": model_tests.table_tests,
            "unique_combination": model_tests.unique_combination,
        }


def _split_top_level(text: str) -> list[str]:
    """Split on commas that are outside parentheses and string literals."""
    parts: list[str] = []
    depth, start, in_str = 0, 0, False
    for i, ch in enumerate(text):
        if ch == "'":
            in_str = not in_str
        elif not in_str and ch == "(":
            depth += 1
        elif not in_str and ch == ")":
            depth -= 1
        elif not in_str and depth == 0 and ch == ",":
            parts.append(text[start:i])
            start = i + 1
    parts.append(text[start:])
    return [p for p in parts if p.strip()]


def _with_ctes(ctes: list[tuple[str, str]], final_select: str) -> str:
    if not ctes:
        return final_select
    blocks = [f"{name} as (\n" + escaping.indent_sql(body) + "\n)" for name, body in ctes]
    return "with " + ",\n\n".join(blocks) + "\n\n" + final_select


def _combine_guards(guards: Sequence[str]) -> str | None:
    """One WHERE guard expression that keeps every TODO(odi2dbt) placeholder in the model."""
    if not guards:
        return None
    if len(guards) == 1:
        return guards[0]
    return "coalesce(" + ", ".join(guards) + ")"


def _comment_safe(text: str) -> str:
    """Text that cannot end a SQL line comment or a Jinja block."""
    return re.sub(r"[^A-Za-z0-9 _.,:()=<>#$-]+", " ", text)[:160].strip()


def _staging_header(schema: str, comp: ComponentIR) -> str:
    return (
        "-- Generated by odi2dbt | DO NOT EDIT WITHOUT UPDATING PROVENANCE HEADER\n"
        f"-- Source: datastore={provenance_name(schema)}.{provenance_name(comp.table_name or comp.name)}\n"
        "-- Content-SHA256: __CONTENT_HASH_PLACEHOLDER__"
    )


def _reusable_header(rm: MappingIR) -> str:
    return (
        "-- Generated by odi2dbt | DO NOT EDIT WITHOUT UPDATING PROVENANCE HEADER\n"
        f"-- Source: folder={provenance_name(rm.folder_name or rm.project_name or 'DEFAULT')} "
        f"| reusable_mapping={provenance_name(rm.mapping_name)} "
        f"| SHA256: {provenance_name(rm.source_sha256)}\n"
        "-- Content-SHA256: __CONTENT_HASH_PLACEHOLDER__"
    )


def _provenance_sql_header(mapping: MappingIR) -> str:
    return (
        f"-- Generated by odi2dbt | DO NOT EDIT WITHOUT UPDATING PROVENANCE HEADER\n"
        f"-- Source: folder={provenance_name(mapping.folder_name or mapping.project_name or 'DEFAULT')} "
        f"| package={provenance_name(mapping.package_name)} "
        f"| mapping={provenance_name(mapping.mapping_name)} "
        f"| SHA256: {provenance_name(mapping.source_sha256)}\n"
        f"-- Content-SHA256: __CONTENT_HASH_PLACEHOLDER__"
    )
