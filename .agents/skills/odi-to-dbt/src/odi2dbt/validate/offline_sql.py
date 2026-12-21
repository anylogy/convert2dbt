"""Offline SQL gate: render every model like dbt and EXPLAIN it in DuckDB against stub tables.

No dbt runtime and no warehouse are needed. Sources become empty stub tables built from the
sources YAML; models that EXPLAIN cleanly become views, so downstream refs bind to the real
compiled column list. The final projection (names in order) of each model is captured with
DuckDB DESCRIBE for the schema-freeze gate.

All stub DDL quotes identifiers with sqlglot and uses a fixed set of DuckDB types; no raw name
or type text from YAML is formatted into SQL.
"""

from __future__ import annotations

import csv
import re
import tempfile
from collections.abc import Callable, Collection
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

import sqlglot
import yaml
from sqlglot import exp
from sqlglot.errors import ParseError, TokenError

from odi2dbt.core.strict_yaml import DuplicateKeyError, load_yaml_strict, normalize_dialect
from odi2dbt.models.diagnostics import ConversionDiagnostic, ErrorSeverity
from odi2dbt.validate.dbt_jinja import (
    MODELS_SCHEMA,
    DbtJinjaRenderer,
    DbtRenderError,
    Relation,
    project_vars_from_yaml,
    snapshot_name,
)

_EXCLUDED_DIRS = ("target", "dbt_packages", "vendor", "logs", ".venv", "__pycache__", ".odi2dbt")
_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")
_DECIMAL_RE = re.compile(r"\(\s*(\d{1,2})\s*(?:,\s*(\d{1,2})\s*)?\)")
SNAPSHOT_META_COLUMNS = ("dbt_scd_id", "dbt_updated_at", "dbt_valid_from", "dbt_valid_to")

def sqlglot_dialect(dialect: str | None) -> str:
    """Return the sqlglot dialect name; raise ValueError for an unknown dialect."""
    return normalize_dialect(dialect)


def clean_text(text: str, limit: int = 600) -> str:
    text = re.sub(r"\s+", " ", _ANSI_RE.sub("", text or "")).strip()
    return text if len(text) <= limit else "..." + text[-(limit - 3) :]


def quote_ident(name: str) -> str:
    """DuckDB-quoted identifier built by sqlglot (embedded quotes are escaped)."""
    return exp.to_identifier(str(name), quoted=True).sql(dialect="duckdb")


def stub_type(raw_type: str | None) -> str:
    """Map a declared column type to a fixed DuckDB type (never echo raw text)."""
    t = (raw_type or "").strip().lower()
    if not t:
        return "VARCHAR"
    if "timestamp" in t:
        if any(
            k in t
            for k in ("time zone", "timestamptz", "timestamp_tz", "timestamp_ltz", "timestampltz")
        ):
            return "TIMESTAMPTZ"
        return "TIMESTAMP"
    if t.startswith("date"):
        return "DATE"
    if "bool" in t:
        return "BOOLEAN"
    if any(k in t for k in ("float", "double", "real", "binary_")):
        return "DOUBLE"
    if any(k in t for k in ("dec", "num")):
        m = _DECIMAL_RE.search(t)
        if m:
            precision = max(1, min(int(m.group(1)), 38))
            scale = min(int(m.group(2) or 0), precision)
            return f"DECIMAL({precision}, {scale})"
        return "DECIMAL(38, 10)"
    if "int" in t:
        return "BIGINT"
    return "VARCHAR"


def stub_table_ddl(schema: str, table: str, cols: list[tuple[str, str | None]]) -> list[str]:
    """CREATE SCHEMA + CREATE TABLE statements for an empty stub table."""
    col_defs = [f"{quote_ident(c)} {stub_type(t)}" for c, t in cols] or [
        f"{quote_ident('_stub_col')} VARCHAR"
    ]
    return [
        f"CREATE SCHEMA IF NOT EXISTS {quote_ident(schema)}",
        f"CREATE TABLE IF NOT EXISTS {quote_ident(schema)}.{quote_ident(table)} "
        f"({', '.join(col_defs)})",
    ]


@dataclass
class SourceTable:
    source_name: str
    table_name: str
    schema: str
    identifier: str
    columns: list[tuple[str, str | None]]


@dataclass
class SeedTable:
    name: str
    rel: Path
    columns: list[tuple[str, str | None]]


def is_excluded(rel: Path) -> bool:
    return any(part in _EXCLUDED_DIRS for part in rel.parts)


def project_yaml_docs(root: Path) -> list[dict[str, Any]]:
    docs: list[dict[str, Any]] = []
    for yml in sorted([*root.rglob("*.yml"), *root.rglob("*.yaml")]):
        if is_excluded(yml.relative_to(root)):
            continue
        try:
            doc = load_yaml_strict(yml)
        except (yaml.YAMLError, DuplicateKeyError):
            continue
        if isinstance(doc, dict):
            docs.append(doc)
    return docs


def _parse_sources_from_doc(doc: dict[str, Any]) -> list[SourceTable]:
    out: list[SourceTable] = []
    for src in doc.get("sources") or []:
        if not isinstance(src, dict) or not src.get("name"):
            continue
        schema = str(src.get("schema") or src["name"])
        for tbl in src.get("tables") or []:
            if not isinstance(tbl, dict) or not tbl.get("name"):
                continue
            cols = [
                (str(c["name"]), c.get("data_type"))
                for c in tbl.get("columns") or []
                if isinstance(c, dict) and c.get("name")
            ]
            out.append(
                SourceTable(
                    str(src["name"]),
                    str(tbl["name"]),
                    schema,
                    str(tbl.get("identifier") or tbl["name"]),
                    cols,
                )
            )
    return out


def load_sources(root: Path) -> list[SourceTable]:
    out: list[SourceTable] = []
    for doc in project_yaml_docs(root):
        out.extend(_parse_sources_from_doc(doc))
    return out


def load_sources_for(
    root: Path, needed_sources: set[tuple[str, str]] | None = None
) -> list[SourceTable]:
    """Load source table definitions, reading only canonical source YAMLs when scoped."""
    if needed_sources is None:
        return load_sources(root)
    if not needed_sources:
        return []
    found: dict[tuple[str, str], SourceTable] = {}
    staging_dir = root / "models" / "staging"
    if staging_dir.is_dir():
        for src_name in sorted({s for s, _ in needed_sources}):
            for cand in (
                staging_dir / src_name / f"_{src_name}__sources.yml",
                staging_dir / src_name / f"_{src_name}__sources.yaml",
            ):
                if not cand.is_file():
                    continue
                try:
                    doc = load_yaml_strict(cand)
                except (yaml.YAMLError, DuplicateKeyError):
                    continue
                if not isinstance(doc, dict):
                    continue
                for st in _parse_sources_from_doc(doc):
                    key = (st.source_name.lower(), st.table_name.lower())
                    if key in needed_sources:
                        found[key] = st
    if needed_sources <= set(found):
        return [found[k] for k in sorted(found)]
    for st in load_sources(root):
        key = (st.source_name.lower(), st.table_name.lower())
        if key in needed_sources:
            found[key] = st
    return [found[k] for k in sorted(found)]


def _seed_paths(root: Path) -> list[str]:
    project_yml = root / "dbt_project.yml"
    if project_yml.is_file():
        try:
            doc = load_yaml_strict(project_yml) or {}
        except (yaml.YAMLError, DuplicateKeyError):
            doc = {}
        if isinstance(doc, dict) and isinstance(doc.get("seed-paths"), list):
            paths = [str(p) for p in doc["seed-paths"] if isinstance(p, str) and p.strip()]
            if paths:
                return paths
    return ["seeds"]


def _load_seed_configs(root: Path) -> dict[str, tuple[dict[str, str], str]]:
    """Map seed name -> (lower_col_name -> data_type, delimiter) from project YAML."""
    configs: dict[str, tuple[dict[str, str], str]] = {}
    for doc in project_yaml_docs(root):
        for seed in doc.get("seeds") or []:
            if not isinstance(seed, dict) or not seed.get("name"):
                continue
            name = str(seed["name"])
            col_types: dict[str, str] = {}
            for col in seed.get("columns") or []:
                if isinstance(col, dict) and col.get("name") and col.get("data_type"):
                    col_types[str(col["name"]).lower()] = str(col["data_type"])
            cfg = seed.get("config")
            delimiter = ","
            if isinstance(cfg, dict):
                raw_delim = cfg.get("delimiter")
                if isinstance(raw_delim, str) and len(raw_delim) == 1:
                    delimiter = raw_delim
                raw_types = cfg.get("column_types")
                if isinstance(raw_types, dict):
                    for k, v in raw_types.items():
                        if k and v:
                            col_types[str(k).lower()] = str(v)
            configs[name] = (col_types, delimiter)
    return configs


def load_seeds(root: Path) -> tuple[list[SeedTable], list[ConversionDiagnostic]]:
    """Discover dbt seed CSV files under seed-paths and pair headers with YAML column_types."""
    seed_cfg = _load_seed_configs(root)
    out: list[SeedTable] = []
    diags: list[ConversionDiagnostic] = []
    for rel_dir in _seed_paths(root):
        base = (root / rel_dir).resolve()
        if not base.is_dir() or not base.is_relative_to(root):
            continue
        for csv_file in sorted(base.rglob("*.csv")):
            rel = csv_file.relative_to(root)
            if is_excluded(rel):
                continue
            name = csv_file.stem
            col_types, delimiter = seed_cfg.get(name, ({}, ","))
            try:
                with csv_file.open("r", encoding="utf-8", newline="") as handle:
                    header = next(csv.reader(handle, delimiter=delimiter), None)
            except (OSError, UnicodeDecodeError, csv.Error) as exc:
                diags.append(_diag(rel, f"Cannot read seed CSV '{rel}': {exc}"))
                continue
            cleaned = [c.strip() for c in (header or []) if c and c.strip()]
            if not cleaned:
                diags.append(_diag(rel, f"Seed CSV '{rel}' has no header columns."))
                continue
            cols: list[tuple[str, str | None]] = [
                (col, col_types.get(col.lower())) for col in cleaned
            ]
            out.append(SeedTable(name=name, rel=rel, columns=cols))
    return out, diags


def load_model_contracts(root: Path) -> dict[str, list[tuple[str, str | None]]]:
    contracts: dict[str, list[tuple[str, str | None]]] = {}
    for doc in project_yaml_docs(root):
        for model in doc.get("models") or []:
            if not isinstance(model, dict) or not model.get("name"):
                continue
            cols = [
                (str(c["name"]), c.get("data_type"))
                for c in model.get("columns") or []
                if isinstance(c, dict) and c.get("name")
            ]
            if cols:
                contracts[str(model["name"])] = cols
    return contracts


if TYPE_CHECKING:
    import duckdb


def materialize_source_stubs(root: Path, con: duckdb.DuckDBPyConnection) -> int:
    created = 0
    for src in load_sources(root):
        for stmt in stub_table_ddl(src.schema, src.identifier, src.columns):
            con.execute(stmt)
        created += 1
    return created


def materialize_source_stubs_file(dbt_dir: Path, duckdb_path: Path) -> int:
    import duckdb

    con = duckdb.connect(str(duckdb_path))
    try:
        return materialize_source_stubs(dbt_dir.expanduser().resolve(), con)
    finally:
        con.close()


@dataclass
class ModelNode:
    name: str
    rel: Path
    content: str
    is_snapshot: bool
    refs: list[str] = field(default_factory=list)


def index_sql_files(root: Path) -> dict[str, list[tuple[Path, bool]]]:
    """Map model/snapshot file stems to relative paths without reading file contents."""
    by_stem: dict[str, list[tuple[Path, bool]]] = {}
    for sub, is_snap in (("models", False), ("snapshots", True)):
        base = root / sub
        if not base.is_dir():
            continue
        for sql_file in sorted(base.rglob("*.sql")):
            rel = sql_file.relative_to(root)
            if is_excluded(rel):
                continue
            by_stem.setdefault(sql_file.stem, []).append((rel, is_snap))
    return by_stem


def collect_nodes(root: Path) -> list[ModelNode]:
    nodes: list[ModelNode] = []
    for sub, is_snap in (("models", False), ("snapshots", True)):
        base = root / sub
        if not base.is_dir():
            continue
        for sql_file in sorted(base.rglob("*.sql")):
            rel = sql_file.relative_to(root)
            if is_excluded(rel):
                continue
            content = sql_file.read_text(encoding="utf-8")
            name = (snapshot_name(content) if is_snap else None) or sql_file.stem
            nodes.append(ModelNode(name, rel, content, is_snap))
    return nodes


def _topological_order(nodes: dict[str, ModelNode]) -> tuple[list[str], list[str]]:
    indeg = dict.fromkeys(nodes, 0)
    children: dict[str, list[str]] = {n: [] for n in nodes}
    for name, node in nodes.items():
        for dep in sorted(set(node.refs)):
            if dep in nodes and dep != name:
                indeg[name] += 1
                children[dep].append(name)
    ready = sorted(n for n, d in indeg.items() if d == 0)
    order: list[str] = []
    while ready:
        cur = ready.pop(0)
        order.append(cur)
        for child in sorted(children[cur]):
            indeg[child] -= 1
            if indeg[child] == 0:
                ready.append(child)
        ready.sort()
    return order, sorted(n for n in nodes if n not in order)


@dataclass
class OfflineExplainResult:
    models_total: int = 0
    models_explained: int = 0
    stub_tables_created: int = 0
    projections: dict[str, list[str]] = field(default_factory=dict)
    node_paths: dict[str, Path] = field(default_factory=dict)
    node_contents: dict[str, str] = field(default_factory=dict)
    snapshots: set[str] = field(default_factory=set)
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)


def _diag(rel: Path, message: str, severity: ErrorSeverity | None = None) -> ConversionDiagnostic:
    return ConversionDiagnostic.from_code(
        "ODI-VAL-006",
        source_artifact=str(rel),
        target_path=rel,
        message=message,
        severity=severity,
    )


def _to_duckdb(sql: str, dialect: str) -> str:
    if dialect == "duckdb":
        statements = [s for s in sqlglot.parse(sql, read="duckdb") if s is not None]
        if len(statements) != 1:
            raise ParseError(f"expected exactly one statement, found {len(statements)}")
        return sql.strip().rstrip(";")
    out = sqlglot.transpile(sql, read=dialect, write="duckdb")
    if len(out) != 1:
        raise ParseError(f"expected exactly one statement, found {len(out)}")
    return out[0]


def _snapshot_wrap(sql: str) -> str:
    return (
        "select *, cast(null as varchar) as dbt_scd_id, "
        "cast(null as timestamp) as dbt_updated_at, "
        "cast(null as timestamp) as dbt_valid_from, "
        f"cast(null as timestamp) as dbt_valid_to from ({sql}) as snap"
    )


def _explain_candidates(
    con: duckdb.DuckDBPyConnection, rendered_sql: str, dialect: str
) -> tuple[str | None, str]:
    candidates: list[str] = []
    note = ""
    try:
        candidates.append(_to_duckdb(rendered_sql, dialect))
    except (ParseError, TokenError) as exc:
        note = f"cannot transpile {dialect} SQL to DuckDB: {clean_text(str(exc), 300)}"
    raw = rendered_sql.strip().rstrip(";")
    if raw not in (c.strip() for c in candidates):
        try:
            if len([s for s in sqlglot.parse(raw, read="duckdb") if s is not None]) == 1:
                candidates.append(raw)
        except (ParseError, TokenError):
            pass
    import duckdb

    first_error = ""
    for cand in candidates:
        try:
            con.execute(f"EXPLAIN {cand}")
        except duckdb.Error as exc:
            first_error = first_error or str(exc)
            continue
        return cand, ""
    if note:
        first_error = f"{first_error} ({note})" if first_error else note
    return None, first_error or "no single SELECT statement found"


def _classify(rel: Path, msg: str, variant: str) -> str:
    text = clean_text(msg, 500)
    low = msg.lower()
    if "function with name" in low or ("function" in low and "does not exist" in low):
        return f"Offline EXPLAIN of '{rel}'{variant}: unknown SQL function: {text}"
    if "table with name" in low or "referenced table" in low:
        return f"Offline EXPLAIN of '{rel}'{variant}: missing relation: {text}"
    if "referenced column" in low or "column" in low and "not found" in low:
        return f"Offline EXPLAIN of '{rel}'{variant}: unknown column: {text}"
    return f"Offline EXPLAIN of '{rel}'{variant} failed: {text}"


def build_renderer(root: Path, dialect: str) -> DbtJinjaRenderer:
    project_yml = root / "dbt_project.yml"
    project_vars = (
        project_vars_from_yaml(project_yml.read_text(encoding="utf-8"))
        if project_yml.is_file()
        else None
    )
    macro_dir = root / "macros"
    macro_sources = (
        [p.read_text(encoding="utf-8") for p in sorted(macro_dir.rglob("*.sql"))]
        if macro_dir.is_dir()
        else []
    )
    return DbtJinjaRenderer(
        target_type=dialect, project_vars=project_vars, macro_sources=macro_sources
    )


def _collect_scoped_nodes(
    root: Path,
    renderer: DbtJinjaRenderer,
    target_rel_paths: Collection[Path],
    result: OfflineExplainResult,
) -> tuple[dict[str, ModelNode], set[str], set[tuple[str, str]]]:
    stem_index = index_sql_files(root)
    snapshot_name_index: dict[str, list[tuple[Path, bool]]] | None = None

    def _lookup_ref(ref_name: str) -> list[tuple[Path, bool]]:
        nonlocal snapshot_name_index
        hits = stem_index.get(ref_name)
        if hits:
            return hits
        if snapshot_name_index is None:
            snapshot_name_index = {}
            snap_dir = root / "snapshots"
            if snap_dir.is_dir():
                for sql_file in sorted(snap_dir.rglob("*.sql")):
                    rel = sql_file.relative_to(root)
                    if is_excluded(rel):
                        continue
                    sname = snapshot_name(sql_file.read_text(encoding="utf-8")) or sql_file.stem
                    snapshot_name_index.setdefault(sname, []).append((rel, True))
        return snapshot_name_index.get(ref_name, [])

    queue: list[tuple[Path, bool]] = []
    for raw_rel in sorted({Path(p) for p in target_rel_paths}):
        rel = raw_rel.relative_to(root) if raw_rel.is_absolute() and raw_rel.is_relative_to(root) else raw_rel
        if is_excluded(rel) or rel.suffix.lower() != ".sql":
            continue
        if not (root / rel).is_file():
            continue
        queue.append((rel, rel.parts[:1] == ("snapshots",)))

    visited: set[Path] = set()
    nodes: dict[str, ModelNode] = {}
    render_failed: set[str] = set()
    needed_sources: set[tuple[str, str]] = set()

    idx = 0
    while idx < len(queue):
        rel, is_snap = queue[idx]
        idx += 1
        if rel in visited:
            continue
        visited.add(rel)
        full = root / rel
        if not full.is_file():
            continue
        content = full.read_text(encoding="utf-8")
        name = (snapshot_name(content) if is_snap else None) or rel.stem
        if name in nodes:
            result.diagnostics.append(
                _diag(
                    rel,
                    f"Duplicate model name '{name}' ('{nodes[name].rel}' and "
                    f"'{rel}'); dbt refuses duplicate node names.",
                )
            )
            continue
        node = ModelNode(name, rel, content, is_snap)
        nodes[name] = node
        result.node_paths[name] = rel
        result.node_contents[name] = content
        if is_snap:
            result.snapshots.add(name)
        try:
            rendered = renderer.render(content)
            refs = list(rendered.refs)
            for s_name, t_name in rendered.sources:
                needed_sources.add((s_name.lower(), t_name.lower()))
            if rendered.uses_is_incremental:
                inc_rendered = renderer.render(content, is_incremental=True)
                for r in inc_rendered.refs:
                    if r not in refs:
                        refs.append(r)
                for s_name, t_name in inc_rendered.sources:
                    needed_sources.add((s_name.lower(), t_name.lower()))
            node.refs = refs
        except DbtRenderError as exc:
            render_failed.add(name)
            result.diagnostics.append(_diag(rel, f"dbt Jinja render failed for '{rel}': {exc}"))
            continue
        for ref_name in node.refs:
            for dep_rel, dep_is_snap in _lookup_ref(ref_name):
                if dep_rel not in visited:
                    queue.append((dep_rel, dep_is_snap))

    return nodes, render_failed, needed_sources


def run_offline_explain(
    dbt_dir: Path,
    *,
    target_dialect: str = "oracle",
    target_rel_paths: Collection[Path] | None = None,
) -> OfflineExplainResult:
    """Render every model and snapshot (or target_rel_paths + upstream refs) and EXPLAIN in DuckDB."""
    root = dbt_dir.expanduser().resolve()
    dialect = sqlglot_dialect(target_dialect)
    result = OfflineExplainResult()
    renderer = build_renderer(root, dialect)
    for err in renderer.macro_errors:
        result.diagnostics.append(_diag(Path("macros"), f"Project macro does not load: {err}"))

    nodes: dict[str, ModelNode] = {}
    render_failed: set[str] = set()
    needed_sources: set[tuple[str, str]] | None = None

    if target_rel_paths is not None:
        nodes, render_failed, needed_sources = _collect_scoped_nodes(
            root, renderer, target_rel_paths, result
        )
    else:
        for node in collect_nodes(root):
            if node.name in nodes:
                result.diagnostics.append(
                    _diag(
                        node.rel,
                        f"Duplicate model name '{node.name}' ('{nodes[node.name].rel}' and "
                        f"'{node.rel}'); dbt refuses duplicate node names.",
                    )
                )
                continue
            nodes[node.name] = node
            result.node_paths[node.name] = node.rel
            result.node_contents[node.name] = node.content
            if node.is_snapshot:
                result.snapshots.add(node.name)
    result.models_total = len(nodes)

    source_tables = load_sources_for(root, needed_sources)
    sources = {(s.source_name.lower(), s.table_name.lower()): s for s in source_tables}
    seed_list, seed_diags = load_seeds(root)
    result.diagnostics.extend(seed_diags)
    seeds: dict[str, SeedTable] = {}
    for seed in seed_list:
        if seed.name in nodes:
            result.diagnostics.append(
                _diag(
                    seed.rel,
                    f"Seed name '{seed.name}' ('{seed.rel}') collides with model "
                    f"'{nodes[seed.name].rel}'; dbt refuses duplicate node names.",
                )
            )
            continue
        if seed.name in seeds:
            result.diagnostics.append(
                _diag(
                    seed.rel,
                    f"Duplicate seed name '{seed.name}' ('{seeds[seed.name].rel}' and "
                    f"'{seed.rel}'); dbt refuses duplicate node names.",
                )
            )
            continue
        seeds[seed.name] = seed
    contracts_cache: dict[str, list[tuple[str, str | None]]] | None = (
        None if target_rel_paths is not None else load_model_contracts(root)
    )

    def _get_contracts() -> dict[str, list[tuple[str, str | None]]]:
        nonlocal contracts_cache
        if contracts_cache is None:
            contracts_cache = load_model_contracts(root)
        return contracts_cache

    def ref_rel(name: str) -> Relation:
        return Relation(None, MODELS_SCHEMA, name)

    def source_rel(source_name: str, table_name: str) -> Relation:
        src = sources.get((source_name.lower(), table_name.lower()))
        if src is None:
            return Relation(None, source_name, table_name)
        return Relation(None, src.schema, src.identifier)

    import duckdb

    with tempfile.TemporaryDirectory(prefix="odi2dbt_explain_") as tmp:
        con = duckdb.connect(str(Path(tmp) / "stubs.duckdb"))
        try:
            con.execute("SET TimeZone = 'UTC'")
            for src in source_tables:
                for stmt in stub_table_ddl(src.schema, src.identifier, src.columns):
                    con.execute(stmt)
            result.stub_tables_created = len(source_tables)
            con.execute(f"CREATE SCHEMA IF NOT EXISTS {quote_ident(MODELS_SCHEMA)}")
            for seed in seeds.values():
                for stmt in stub_table_ddl(MODELS_SCHEMA, seed.name, seed.columns):
                    con.execute(stmt)
                result.stub_tables_created += 1

            if target_rel_paths is None:
                for name, node in nodes.items():
                    try:
                        node.refs = renderer.render(node.content).refs
                    except DbtRenderError as exc:
                        render_failed.add(name)
                        result.diagnostics.append(
                            _diag(node.rel, f"dbt Jinja render failed for '{node.rel}': {exc}")
                        )

            order, cyclic = _topological_order(nodes)
            for name in cyclic:
                result.diagnostics.append(
                    _diag(nodes[name].rel, f"Model '{name}' is in or behind a ref cycle.")
                )
            state: dict[str, str] = {}
            seed_names = frozenset(seeds)
            for name in order:
                state[name] = _explain_node(
                    con,
                    renderer,
                    nodes[name],
                    nodes,
                    state,
                    _get_contracts,
                    dialect,
                    result,
                    ref_rel,
                    source_rel,
                    render_failed=name in render_failed,
                    seed_names=seed_names,
                )
        finally:
            con.close()
    return result


def _materialize_failed(
    con: duckdb.DuckDBPyConnection,
    node: ModelNode,
    get_contracts: Callable[[], dict[str, list[tuple[str, str | None]]]],
) -> str:
    cols = get_contracts().get(node.name)
    if not cols:
        return "failed"
    for stmt in stub_table_ddl(MODELS_SCHEMA, node.name, cols):
        con.execute(stmt)
    return "stubbed"


def _explain_node(
    con: duckdb.DuckDBPyConnection,
    renderer: DbtJinjaRenderer,
    node: ModelNode,
    nodes: dict[str, ModelNode],
    state: dict[str, str],
    get_contracts: Callable[[], dict[str, list[tuple[str, str | None]]]],
    dialect: str,
    result: OfflineExplainResult,
    ref_rel: Callable[[str], Relation],
    source_rel: Callable[[str, str], Relation],
    *,
    render_failed: bool,
    seed_names: frozenset[str] = frozenset(),
) -> str:
    if render_failed:
        return _materialize_failed(con, node, get_contracts)
    unknown = sorted({r for r in node.refs if r not in nodes and r not in seed_names})
    if unknown:
        result.diagnostics.append(
            _diag(node.rel, f"'{node.rel}' refs unknown model(s) {unknown}; dbt would not compile.")
        )
        return _materialize_failed(con, node, get_contracts)
    blocked = sorted({r for r in node.refs if state.get(r) == "failed"})
    if blocked:
        result.diagnostics.append(
            _diag(
                node.rel,
                f"Offline EXPLAIN of '{node.rel}' not run: upstream model(s) {blocked} failed "
                "and have no YAML contract to stub from.",
            )
        )
        return _materialize_failed(con, node, get_contracts)

    this = ref_rel(node.name)
    variants = [(False, "")]
    status = "failed"
    idx = 0
    while idx < len(variants):
        incremental, label = variants[idx]
        idx += 1
        try:
            rendered = renderer.render(
                node.content,
                this=this,
                is_incremental=incremental,
                ref_resolver=ref_rel,
                source_resolver=source_rel,
            )
        except DbtRenderError as exc:
            result.diagnostics.append(
                _diag(node.rel, f"dbt Jinja render failed for '{node.rel}'{label}: {exc}")
            )
            continue
        if rendered.uses_is_incremental and not incremental:
            variants.append((True, " (is_incremental() branch)"))
        sql, error = _explain_candidates(con, rendered.sql, dialect)
        if sql is None:
            result.diagnostics.append(_diag(node.rel, _classify(node.rel, error, label)))
            continue
        if incremental:
            continue
        import duckdb

        try:
            described = con.execute(f"DESCRIBE {sql}").fetchall()
        except duckdb.Error as exc:
            result.diagnostics.append(
                _diag(node.rel, f"Cannot resolve final projection of '{node.rel}': {exc}")
            )
            continue
        result.projections[node.name] = [str(r[0]) for r in described]
        view_sql = _snapshot_wrap(sql) if node.is_snapshot else sql
        con.execute(f"CREATE VIEW {quote_ident(MODELS_SCHEMA)}.{quote_ident(node.name)} AS {view_sql}")
        status = "ok"
        result.models_explained += 1
    if status != "ok":
        return _materialize_failed(con, node, get_contracts)
    return status
