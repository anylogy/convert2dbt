"""Gate 4A validator: dbt-core v1 (latest 1.x) compile and offline DuckDB stub EXPLAIN."""

from __future__ import annotations

import csv
import os
import re
import shutil
import subprocess
import sysconfig
import tempfile
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Any

import duckdb
import sqlglot
import yaml
from sqlglot import exp
from sqlglot.errors import ParseError, TokenError

from inf2dbt.convert.dbt_packages import check_project_packages
from inf2dbt.convert.expr_translator import normalize_dialect
from inf2dbt.core.strict_yaml import DuplicateKeyError, load_yaml_strict
from inf2dbt.models.diagnostics import ConversionDiagnostic, ErrorSeverity
from inf2dbt.validate.dbt_jinja import (
    MODELS_SCHEMA,
    DbtJinjaRenderer,
    DbtRenderError,
    Relation,
    project_vars_from_yaml,
    snapshot_name,
)

_MISSING_RELATION_PATTERNS = (
    "TABLE_OR_VIEW_NOT_FOUND",
    "does not exist",
    "Catalog Error: Table with name",
)

_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")
_VERSION_RE = re.compile(
    r"(?:installed:\s*|\bdbt(?:-core|-fusion)?\s+(?:version\s+)?)v?(\d+)\.(\d+)\.(\d+)",
    re.IGNORECASE,
)
_EXCLUDED_DIRS = ("target", "dbt_packages", "vendor", "logs", ".venv", "__pycache__")

REQUIRED_DBT_MAJOR = 1
MIN_DBT_MINOR = 8
DEFAULT_DBT_TIMEOUT_S = 900.0
TIMEOUT_ENV_VAR = "INF2DBT_SUBPROCESS_TIMEOUT"

SubprocessRunner = Callable[[list[str], Path], subprocess.CompletedProcess[str]]


@dataclass
class DbtValidationResult:
    command_executed: str | None = None
    dbt_available: bool = False
    dbt_version: str | None = None
    stub_tables_created: int = 0
    models_total: int = 0
    models_explained: int = 0
    models_skipped: int = 0
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return not any(d.severity == ErrorSeverity.ERROR for d in self.diagnostics)


_DEAD_PROXY = "http://127.0.0.1:9"  # discard port: nothing listens, so a request fails at once
_PROXY_ENV_KEYS = (
    "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"
)
_LOCAL_HOSTS = "localhost,127.0.0.1,::1"


def subprocess_env() -> dict[str, str]:
    """Environment for dbt / Recce child processes: no telemetry or version check in the air gap."""
    env = dict(os.environ)
    env["DO_NOT_TRACK"] = "1"
    env["DBT_SEND_ANONYMOUS_USAGE_STATS"] = "false"
    env["DBT_VERSION_CHECK"] = "false"
    env["DBT_DISABLE_VERSION_CHECK"] = "true"
    # `dbt --version` asks pypi.org for the latest release whatever DBT_VERSION_CHECK says,
    # and adapters may fetch too: a dead local proxy keeps every dbt child off the network.
    for key in _PROXY_ENV_KEYS:
        env[key] = _DEAD_PROXY
    env["NO_PROXY"] = env["no_proxy"] = _LOCAL_HOSTS
    return env


def resolve_timeout(timeout_s: float | None) -> float:
    """Explicit timeout, else $INF2DBT_SUBPROCESS_TIMEOUT, else the default."""
    if timeout_s is not None:
        return float(timeout_s)
    raw = os.environ.get(TIMEOUT_ENV_VAR)
    try:
        return float(raw) if raw else DEFAULT_DBT_TIMEOUT_S
    except ValueError:
        return DEFAULT_DBT_TIMEOUT_S


def make_subprocess_runner(timeout_s: float) -> SubprocessRunner:
    def _run(cmd: list[str], cwd: Path) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            cmd,
            cwd=str(cwd),
            capture_output=True,
            text=True,
            check=False,
            timeout=timeout_s,
            env=subprocess_env(),
        )

    return _run


def find_dbt_executable(explicit_path: str | None = None) -> str | None:
    """Locate dbt-core v1: explicit arg, $DBT_EXECUTABLE, this venv, PATH, or ~/.local/bin.

    The venv's own dbt is the pinned runtime stack (install_offline.sh INSTALL_RUNTIME=1), so
    it wins over any other dbt on PATH. check_airgap_ready.sh searches in the same order.
    """
    candidates = [
        explicit_path,
        os.environ.get("DBT_EXECUTABLE"),
        str(Path(sysconfig.get_path("scripts")) / "dbt"),
        shutil.which("dbt"),
        str(Path.home() / ".local" / "bin" / "dbt"),
    ]
    for cand in candidates:
        if cand and Path(cand).is_file():
            return str(cand)
    return None


def parse_dbt_version(output: str) -> tuple[int, int, int] | None:
    match = _VERSION_RE.search(_ANSI_RE.sub("", output or ""))
    if not match:
        return None
    return int(match.group(1)), int(match.group(2)), int(match.group(3))


def _clean(text: str, limit: int = 600) -> str:
    text = re.sub(r"\s+", " ", _ANSI_RE.sub("", text)).strip()
    return text if len(text) <= limit else "..." + text[-(limit - 3) :]


def _duckdb_safe_type(raw_type: str | None) -> str:
    if not raw_type:
        return "VARCHAR"
    t = raw_type.strip().lower()
    if any(k in t for k in ("int", "smallint", "bigint")):
        return "BIGINT"
    if any(k in t for k in ("num", "dec", "float", "double", "real")):
        return "DOUBLE"
    if "timestamp" in t:
        return "TIMESTAMP"
    if "date" in t:
        return "DATE"
    if "bool" in t:
        return "BOOLEAN"
    return "VARCHAR"


def _q(ident: str) -> str:
    return '"' + ident.replace("\x00", "").replace('"', '""') + '"'


@dataclass
class _SourceTable:
    source_name: str
    table_name: str
    schema: str
    identifier: str
    columns: list[tuple[str, str | None]]


@dataclass
class _SeedTable:
    name: str
    rel: Path
    columns: list[tuple[str, str | None]]


def _is_excluded(rel: Path) -> bool:
    return any(part in _EXCLUDED_DIRS for part in rel.parts)


def _project_yaml_docs(root: Path) -> list[dict[str, Any]]:
    docs: list[dict[str, Any]] = []
    for yml in sorted([*root.rglob("*.yml"), *root.rglob("*.yaml")]):
        if _is_excluded(yml.relative_to(root)):
            continue
        try:
            doc = load_yaml_strict(yml)
        except (yaml.YAMLError, DuplicateKeyError):
            continue
        if isinstance(doc, dict):
            docs.append(doc)
    return docs


def _load_sources(root: Path) -> list[_SourceTable]:
    out: list[_SourceTable] = []
    for doc in _project_yaml_docs(root):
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
                    _SourceTable(
                        str(src["name"]),
                        str(tbl["name"]),
                        schema,
                        str(tbl.get("identifier") or tbl["name"]),
                        cols,
                    )
                )
    return out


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
    for doc in _project_yaml_docs(root):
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


def _load_seeds(root: Path) -> tuple[list[_SeedTable], list[ConversionDiagnostic]]:
    """Discover dbt seed CSV files under seed-paths and pair headers with YAML column_types."""
    seed_cfg = _load_seed_configs(root)
    out: list[_SeedTable] = []
    diags: list[ConversionDiagnostic] = []
    for rel_dir in _seed_paths(root):
        base = (root / rel_dir).resolve()
        if not base.is_dir() or not base.is_relative_to(root):
            continue
        for csv_file in sorted(base.rglob("*.csv")):
            rel = csv_file.relative_to(root)
            if _is_excluded(rel):
                continue
            name = csv_file.stem
            col_types, delimiter = seed_cfg.get(name, ({}, ","))
            try:
                with csv_file.open("r", encoding="utf-8", newline="") as handle:
                    header = next(csv.reader(handle, delimiter=delimiter), None)
            except (OSError, UnicodeDecodeError, csv.Error) as exc:
                diags.append(
                    _explain_diag(rel, f"Cannot read seed CSV '{rel}': {exc}")
                )
                continue
            cleaned = [c.strip() for c in (header or []) if c and c.strip()]
            if not cleaned:
                diags.append(
                    _explain_diag(rel, f"Seed CSV '{rel}' has no header columns.")
                )
                continue
            cols: list[tuple[str, str | None]] = [
                (col, col_types.get(col.lower())) for col in cleaned
            ]
            out.append(_SeedTable(name=name, rel=rel, columns=cols))
    return out, diags


def _load_model_contracts(root: Path) -> dict[str, list[tuple[str, str | None]]]:
    contracts: dict[str, list[tuple[str, str | None]]] = {}
    for doc in _project_yaml_docs(root):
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


def _create_stub_table(
    con: duckdb.DuckDBPyConnection, schema: str, name: str, cols: list[tuple[str, str | None]]
) -> None:
    col_defs = [f"{_q(c)} {_duckdb_safe_type(t)}" for c, t in cols] or ['"_stub_col" VARCHAR']
    con.execute(f"CREATE SCHEMA IF NOT EXISTS {_q(schema)}")
    con.execute(f"CREATE TABLE IF NOT EXISTS {_q(schema)}.{_q(name)} ({', '.join(col_defs)})")


def materialize_duckdb_source_stubs(dbt_dir: Path, duckdb_path: Path) -> int:
    """Create empty DuckDB stub tables for every source table declared in the project YAML."""
    root = dbt_dir.expanduser().resolve()
    con = duckdb.connect(str(duckdb_path))
    tables_created = 0
    try:
        for src in _load_sources(root):
            _create_stub_table(con, src.schema, src.identifier, src.columns)
            tables_created += 1
    finally:
        con.close()
    return tables_created


@dataclass
class _ModelNode:
    name: str
    rel: Path
    content: str
    is_snapshot: bool
    refs: list[str] = field(default_factory=list)


def _collect_nodes(root: Path) -> list[_ModelNode]:
    nodes: list[_ModelNode] = []
    for sub, is_snap in (("models", False), ("snapshots", True)):
        base = root / sub
        if not base.is_dir():
            continue
        for sql_file in sorted(base.rglob("*.sql")):
            rel = sql_file.relative_to(root)
            if _is_excluded(rel):
                continue
            content = sql_file.read_text(encoding="utf-8")
            name = (snapshot_name(content) if is_snap else None) or sql_file.stem
            nodes.append(_ModelNode(name, rel, content, is_snap))
    return nodes


def _topological_order(nodes: dict[str, _ModelNode]) -> tuple[list[str], list[str]]:
    """Kahn order over known refs; returns (ordered names, names in or behind a cycle)."""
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
    cyclic = sorted(n for n in nodes if n not in order)
    return order, cyclic


def _explain_diag(rel: Path, message: str, severity: ErrorSeverity | None = None) -> Any:
    return ConversionDiagnostic.from_code(
        "INF-VAL-003",
        source_artifact=str(rel),
        target_path=rel,
        message=message,
        severity=severity,
    )


def _classify_duckdb_error(rel: Path, msg: str, variant: str) -> str:
    text = _clean(msg, 500)
    if "Function with name" in msg or "function" in msg.lower() and "does not exist" in msg:
        return (
            f"Offline EXPLAIN of '{rel}'{variant}: unknown SQL function (untranslated "
            f"Informatica or dialect-specific function leaking into SQL): {text}"
        )
    if "Table with name" in msg or "Referenced table" in msg:
        return f"Offline EXPLAIN of '{rel}'{variant}: missing relation: {text}"
    return f"Offline EXPLAIN of '{rel}'{variant} failed: {text}"


def run_offline_duckdb_explain(
    dbt_dir: Path,
    *,
    target_dialect: str = "postgres",
) -> DbtValidationResult:
    """Render every model and snapshot like dbt and EXPLAIN it in DuckDB, in dependency order.

    Sources become empty stub tables from the sources YAML. Each model that EXPLAINs cleanly
    becomes a view, so downstream refs bind to its real compiled column list. A model that fails
    is replaced by an empty table built from its YAML contract (when it has one), so its
    dependents are still checked. No error class is ignored: unknown functions and missing
    relations are ERRORs.
    """
    root = dbt_dir.expanduser().resolve()
    dialect = normalize_dialect(target_dialect)
    result = DbtValidationResult(command_executed="duckdb_offline_stubs", dbt_available=True)

    sources = {(s.source_name.lower(), s.table_name.lower()): s for s in _load_sources(root)}
    contracts = _load_model_contracts(root)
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
    renderer = DbtJinjaRenderer(
        target_type=dialect, project_vars=project_vars, macro_sources=macro_sources
    )

    def ref_rel(name: str) -> Relation:
        return Relation(None, MODELS_SCHEMA, name)

    def source_rel(source_name: str, table_name: str) -> Relation:
        src = sources.get((source_name.lower(), table_name.lower()))
        if src is None:
            return Relation(None, source_name, table_name)
        return Relation(None, src.schema, src.identifier)

    all_nodes = _collect_nodes(root)
    nodes: dict[str, _ModelNode] = {}
    for node in all_nodes:
        if node.name in nodes:
            result.diagnostics.append(
                _explain_diag(
                    node.rel,
                    f"Duplicate model name '{node.name}' ('{nodes[node.name].rel}' and "
                    f"'{node.rel}'); dbt refuses duplicate node names.",
                )
            )
            continue
        nodes[node.name] = node
    result.models_total = len(nodes)

    seed_list, seed_diags = _load_seeds(root)
    result.diagnostics.extend(seed_diags)
    seeds: dict[str, _SeedTable] = {}
    for seed in seed_list:
        if seed.name in nodes:
            result.diagnostics.append(
                _explain_diag(
                    seed.rel,
                    f"Seed name '{seed.name}' ('{seed.rel}') collides with model "
                    f"'{nodes[seed.name].rel}'; dbt refuses duplicate node names.",
                )
            )
            continue
        if seed.name in seeds:
            result.diagnostics.append(
                _explain_diag(
                    seed.rel,
                    f"Duplicate seed name '{seed.name}' ('{seeds[seed.name].rel}' and "
                    f"'{seed.rel}'); dbt refuses duplicate node names.",
                )
            )
            continue
        seeds[seed.name] = seed

    with tempfile.TemporaryDirectory(prefix="inf2dbt_stubs_") as tmp:
        db_file = Path(tmp) / "stubs.duckdb"
        result.stub_tables_created = materialize_duckdb_source_stubs(root, db_file)
        con = duckdb.connect(str(db_file))
        try:
            con.execute(f"CREATE SCHEMA IF NOT EXISTS {_q(MODELS_SCHEMA)}")
            for seed in seeds.values():
                _create_stub_table(con, MODELS_SCHEMA, seed.name, seed.columns)
                result.stub_tables_created += 1
            if dialect == "oracle":
                # Register Oracle-native hash/hex functions so DuckDB EXPLAIN binds Oracle SQL
                # without false unknown-function errors (sqlglot does not rewrite STANDARD_HASH).
                con.execute(
                    "CREATE MACRO IF NOT EXISTS standard_hash(x, algo) "
                    "AS md5(CAST(x AS VARCHAR))"
                )
                con.execute(
                    "CREATE MACRO IF NOT EXISTS rawtohex(x) AS CAST(x AS VARCHAR)"
                )

            render_failed: set[str] = set()
            for name, node in nodes.items():
                try:
                    node.refs = renderer.render(node.content).refs
                except DbtRenderError as exc:
                    render_failed.add(name)
                    result.diagnostics.append(
                        _explain_diag(node.rel, f"dbt Jinja render failed for '{node.rel}': {exc}")
                    )

            order, cyclic = _topological_order(nodes)
            for name in cyclic:
                result.models_skipped += 1
                result.diagnostics.append(
                    _explain_diag(nodes[name].rel, f"Model '{name}' is in or behind a ref cycle.")
                )

            state: dict[str, str] = {}
            seed_names = frozenset(seeds)
            for name in order:
                node = nodes[name]
                status = _explain_node(
                    con,
                    renderer,
                    node,
                    nodes,
                    state,
                    contracts,
                    dialect,
                    result,
                    ref_rel,
                    source_rel,
                    render_failed=name in render_failed,
                    seed_names=seed_names,
                )
                state[name] = status
        finally:
            con.close()

    return result


def _materialize_failed(
    con: duckdb.DuckDBPyConnection,
    node: _ModelNode,
    contracts: dict[str, list[tuple[str, str | None]]],
) -> str:
    cols = contracts.get(node.name)
    if not cols:
        return "failed"
    _create_stub_table(con, MODELS_SCHEMA, node.name, cols)
    return "stubbed"


def _rewrite_oracle_for_duckdb(tree: exp.Expression) -> exp.Expression:
    """Lower Oracle 19c VALIDATE_CONVERSION(expr AS type, fmt) so DuckDB EXPLAIN binds it."""

    def _transform(node: exp.Expression) -> exp.Expression:
        if isinstance(node, exp.Anonymous) and node.name.upper() == "VALIDATE_CONVERSION":
            args = list(node.expressions)
            if args and isinstance(args[0], exp.Alias):
                str_expr = exp.Cast(this=args[0].this, to=exp.DataType.build("VARCHAR"))
                if len(args) >= 2 and isinstance(args[1], exp.Literal) and args[1].is_string:
                    safe_fmt = args[1].this.replace("'", "''")
                    fmt = sqlglot.parse_one(f"TO_DATE(x, '{safe_fmt}')", read="oracle").args[
                        "format"
                    ]
                    check: exp.Expression = exp.StrToTime(this=str_expr, format=fmt, safe=True)
                else:
                    check = exp.TryCast(this=str_expr, to=exp.DataType.build("TIMESTAMP"))
                return exp.Case(
                    ifs=[
                        exp.If(
                            this=exp.Is(this=check, expression=exp.Null(), negate=True),
                            true=exp.Literal.number(1),
                        )
                    ],
                    default=exp.Literal.number(0),
                )
        return node

    return tree.transform(_transform)


def _to_duckdb(sql: str, dialect: str) -> str:
    if dialect == "duckdb":
        return sql
    parsed = [s for s in sqlglot.parse(sql, read=dialect) if s is not None]
    if len(parsed) != 1:
        raise ParseError(f"expected exactly one statement, found {len(parsed)}")
    stmt = _rewrite_oracle_for_duckdb(parsed[0]) if dialect == "oracle" else parsed[0]
    return stmt.sql(dialect="duckdb")


def _snapshot_wrap(sql: str) -> str:
    return (
        "select *, cast(null as varchar) as dbt_scd_id, "
        "cast(null as timestamp) as dbt_updated_at, "
        "cast(null as timestamp) as dbt_valid_from, "
        f"cast(null as timestamp) as dbt_valid_to from ({sql}) as snap"
    )


def _explain_candidates(
    con: duckdb.DuckDBPyConnection, rendered_sql: str, dialect: str, is_snapshot: bool
) -> tuple[str | None, str]:
    """EXPLAIN the model in DuckDB; return (sql that bound, "") or (None, first error).

    The SQL transpiled from the target dialect is tried first, then the SQL as rendered: Gate 2
    already checks target-dialect syntax, so this gate only needs one form that binds (tables,
    columns, functions). A transpile that rewrites a function wrongly must not be a false error.
    """
    candidates: list[str] = []
    transpile_note = ""
    try:
        candidates.append(_to_duckdb(rendered_sql, dialect))
    except (ParseError, TokenError) as exc:
        transpile_note = f"cannot transpile {dialect} SQL to DuckDB: {_clean(str(exc), 300)}"
    if rendered_sql.strip() not in (c.strip() for c in candidates):
        candidates.append(rendered_sql.strip().rstrip(";"))
    first_error = ""
    for cand in candidates:
        sql = _snapshot_wrap(cand) if is_snapshot else cand
        try:
            con.execute(f"EXPLAIN {sql}")
        except duckdb.Error as exc:
            first_error = first_error or str(exc)
            continue
        return sql, ""
    if transpile_note:
        first_error = f"{first_error} ({transpile_note})"
    return None, first_error


def _explain_node(
    con: duckdb.DuckDBPyConnection,
    renderer: DbtJinjaRenderer,
    node: _ModelNode,
    nodes: dict[str, _ModelNode],
    state: dict[str, str],
    contracts: dict[str, list[tuple[str, str | None]]],
    dialect: str,
    result: DbtValidationResult,
    ref_rel: Callable[[str], Relation],
    source_rel: Callable[[str, str], Relation],
    *,
    render_failed: bool,
    seed_names: frozenset[str] = frozenset(),
) -> str:
    if render_failed:
        result.models_skipped += 1
        return _materialize_failed(con, node, contracts)

    unknown = sorted({r for r in node.refs if r not in nodes and r not in seed_names})
    if unknown:
        result.diagnostics.append(
            _explain_diag(
                node.rel, f"'{node.rel}' refs unknown model(s) {unknown}; dbt would not compile."
            )
        )
        result.models_skipped += 1
        return _materialize_failed(con, node, contracts)
    blocked = sorted({r for r in node.refs if state.get(r) == "failed"})
    if blocked:
        result.diagnostics.append(
            _explain_diag(
                node.rel,
                f"Offline EXPLAIN of '{node.rel}' skipped: upstream model(s) {blocked} failed "
                "and have no YAML contract to stub from.",
                severity=ErrorSeverity.WARNING,
            )
        )
        result.models_skipped += 1
        return _materialize_failed(con, node, contracts)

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
                _explain_diag(node.rel, f"dbt Jinja render failed for '{node.rel}'{label}: {exc}")
            )
            continue
        if rendered.uses_is_incremental and not incremental:
            variants.append((True, " (is_incremental() branch)"))
        sql, error = _explain_candidates(con, rendered.sql, dialect, node.is_snapshot)
        if sql is None:
            result.diagnostics.append(
                _explain_diag(node.rel, _classify_duckdb_error(node.rel, error, label))
            )
            continue
        if not incremental:
            con.execute(f"CREATE VIEW {_q(MODELS_SCHEMA)}.{_q(node.name)} AS {sql}")
            status = "ok"
            result.models_explained += 1

    if status != "ok":
        return _materialize_failed(con, node, contracts)
    return status


def _profile_name(root: Path) -> str:
    project_yml = root / "dbt_project.yml"
    if project_yml.is_file():
        try:
            doc = load_yaml_strict(project_yml) or {}
        except (yaml.YAMLError, DuplicateKeyError):
            doc = {}
        if isinstance(doc, dict) and doc.get("profile"):
            return str(doc["profile"])
    return "corporate_dwh"


def _not_run(root: Path, message: str) -> ConversionDiagnostic:
    return ConversionDiagnostic.from_code(
        "INF-VAL-006", source_artifact=str(root), message=f"NOT_RUN: {message}"
    )


def profile_source_problem(profiles_dir: Path | None, offline_stubs: bool) -> str | None:
    """Return why dbt has no explicit profile source, or None when it has one."""
    if profiles_dir is None:
        if offline_stubs:
            return None
        return (
            "no dbt profile was given: pass --offline-stubs (a temporary DuckDB stub profile) or "
            "--profiles-dir <dir> (a profiles.yml for a non-production target); validate never "
            "uses ~/.dbt, $DBT_PROFILES_DIR or a profiles.yml in the working directory."
        )
    if not (profiles_dir / "profiles.yml").is_file():
        return f"--profiles-dir {profiles_dir} has no profiles.yml."
    return None


def check_dbt_version(
    exec_path: str,
    root: Path,
    run_fn: SubprocessRunner,
    *,
    required_major: int = REQUIRED_DBT_MAJOR,
    min_minor: int = MIN_DBT_MINOR,
) -> tuple[str | None, ConversionDiagnostic | None]:
    """Run `dbt --version`; return (version, None) for dbt-core v1 (>= 1.8), else a diagnostic."""
    try:
        proc = run_fn([exec_path, "--version"], root)
    except subprocess.TimeoutExpired:
        return None, _not_run(root, f"'{exec_path} --version' timed out.")
    except OSError as exc:
        return None, _not_run(root, f"cannot run '{exec_path} --version': {exc}")
    output = (proc.stdout or "") + "\n" + (proc.stderr or "")
    version = parse_dbt_version(output)
    if version is None:
        return None, _not_run(
            root,
            f"cannot determine the dbt version from '{exec_path} --version' "
            f"(exit {proc.returncode}): {_clean(output, 200)}. dbt-core v{required_major} "
            f"(>={required_major}.{min_minor}) is required.",
        )
    text = ".".join(str(v) for v in version)
    if version[0] != required_major or version[1] < min_minor:
        return text, _not_run(
            root,
            f"dbt {text} at '{exec_path}' is not supported; this project targets "
            f"dbt-core v{required_major} (>={required_major}.{min_minor}, latest 1.x). "
            f"Install dbt-core v{required_major} or point --dbt-executable / "
            "$DBT_EXECUTABLE at it.",
        )
    return text, None


def _declared_local_packages(root: Path) -> list[str]:
    """Return local package names declared in packages.yml or dependencies.yml."""
    names: list[str] = []
    for file_name in ("packages.yml", "dependencies.yml"):
        dep_file = root / file_name
        if not dep_file.is_file():
            continue
        try:
            data = load_yaml_strict(dep_file) or {}
        except (OSError, yaml.YAMLError, DuplicateKeyError):
            return []
        if not isinstance(data, dict):
            return []
        for entry in data.get("packages") or []:
            if (
                isinstance(entry, dict)
                and set(entry) == {"local"}
                and isinstance(entry["local"], str)
            ):
                names.append(PurePosixPath(entry["local"]).name)
    return names


def _ensure_local_dbt_deps(
    exec_path: str,
    root: Path,
    profiles_dir: Path | None,
    run_fn: SubprocessRunner,
) -> ConversionDiagnostic | None:
    """Install verified vendored local packages via `dbt deps` when dbt_packages/ is incomplete.

    Refuses to run `dbt deps` unless every package entry passes local SHA256SUMS verification
    with zero Hub or external dependencies, preserving zero network egress in the air gap.
    """
    local_pkgs = _declared_local_packages(root)
    if not local_pkgs or all((root / "dbt_packages" / name).is_dir() for name in local_pkgs):
        return None
    if check_project_packages(root, packages_mode="local"):
        return None
    deps_cmd = [exec_path, "deps", "--project-dir", str(root)]
    if profiles_dir is not None:
        deps_cmd.extend(["--profiles-dir", str(profiles_dir)])
    try:
        proc = run_fn(deps_cmd, root)
    except subprocess.TimeoutExpired as exc:
        return _not_run(root, f"dbt deps timed out after {exc.timeout} s: {' '.join(deps_cmd)}")
    except OSError as exc:
        return _not_run(root, f"cannot run dbt deps: {exc}")
    if proc.returncode != 0:
        combined = (proc.stderr or "") + "\n" + (proc.stdout or "")
        return ConversionDiagnostic.from_code(
            "INF-VAL-003",
            source_artifact=str(root),
            message=f"dbt deps failed (exit {proc.returncode}): {_clean(combined)}",
        )
    return None


def run_dbt_compile(
    dbt_dir: Path,
    *,
    dbt_executable: str | None = None,
    profiles_dir: Path | None = None,
    offline_stubs: bool = False,
    allow_missing_relations: bool = False,
    timeout_s: float | None = None,
    runner: SubprocessRunner | None = None,
) -> DbtValidationResult:
    """Run `dbt compile` (dbt-core v1 only) and surface failures as INF-VAL-003 ERRORs.

    The child process gets DO_NOT_TRACK=1 and DBT_SEND_ANONYMOUS_USAGE_STATS=false and a
    timeout (timeout_s, else $INF2DBT_SUBPROCESS_TIMEOUT, else 900 s). A missing executable,
    an unsupported version, a missing profile source or a timeout is an INF-VAL-006 ERROR: the
    gate did not run. dbt always gets an explicit --profiles-dir (the offline DuckDB stub
    profile or profiles_dir), so it never falls back to ~/.dbt, $DBT_PROFILES_DIR or
    ./profiles.yml, which may point at a production database.
    Missing-relation errors are downgraded to WARNING only when both offline_stubs and
    allow_missing_relations are set, and the diagnostic says so.
    """
    root = dbt_dir.expanduser().resolve()
    exec_path = find_dbt_executable(dbt_executable)
    run_fn = runner or make_subprocess_runner(resolve_timeout(timeout_s))

    if exec_path is None:
        return DbtValidationResult(
            dbt_available=False,
            diagnostics=[
                _not_run(
                    root,
                    "dbt executable not found (explicit path, $DBT_EXECUTABLE, PATH, "
                    "~/.local/bin); Gate 4A dbt compile was requested but did not run.",
                )
            ],
        )

    result = DbtValidationResult(dbt_available=True)
    version, version_diag = check_dbt_version(exec_path, root, run_fn)
    result.dbt_version = version
    if version_diag is not None:
        result.diagnostics.append(version_diag)
        return result
    profiles_dir = profiles_dir.expanduser().resolve() if profiles_dir is not None else None
    profile_problem = profile_source_problem(profiles_dir, offline_stubs)
    if profile_problem is not None:
        result.diagnostics.append(
            _not_run(root, f"{profile_problem} Gate 4A dbt compile did not run.")
        )
        return result

    with tempfile.TemporaryDirectory(prefix="inf2dbt_dbt_prof_") as tmp:
        tmp_path = Path(tmp)
        effective_profiles_dir = profiles_dir
        if effective_profiles_dir is None and offline_stubs:
            db_file = tmp_path / "offline.duckdb"
            result.stub_tables_created = materialize_duckdb_source_stubs(root, db_file)
            prof_yml = tmp_path / "profiles.yml"
            prof_yml.write_text(
                yaml.safe_dump(
                    {
                        _profile_name(root): {
                            "target": "dev",
                            "outputs": {"dev": {"type": "duckdb", "path": str(db_file)}},
                        }
                    },
                    sort_keys=False,
                ),
                encoding="utf-8",
            )
            effective_profiles_dir = tmp_path

        deps_diag = _ensure_local_dbt_deps(exec_path, root, effective_profiles_dir, run_fn)
        if deps_diag is not None:
            result.diagnostics.append(deps_diag)
            return result

        cmd = [exec_path, "compile"]
        if effective_profiles_dir is not None:
            cmd.extend(["--profiles-dir", str(effective_profiles_dir)])
        result.command_executed = " ".join(cmd)

        try:
            proc = run_fn(cmd, root)
        except subprocess.TimeoutExpired as exc:
            result.diagnostics.append(
                _not_run(root, f"dbt compile timed out after {exc.timeout} s: {' '.join(cmd)}")
            )
            return result
        if proc.returncode != 0:
            combined = (proc.stderr or "") + "\n" + (proc.stdout or "")
            missing_relation = any(p in combined for p in _MISSING_RELATION_PATTERNS)
            if offline_stubs and allow_missing_relations and missing_relation:
                result.diagnostics.append(
                    ConversionDiagnostic.from_code(
                        "INF-VAL-003",
                        source_artifact=str(root),
                        severity=ErrorSeverity.WARNING,
                        message=(
                            "dbt compile reported a missing relation; downgraded to WARNING "
                            "only because offline stub mode was run with "
                            f"allow_missing_relations: {_clean(combined, 400)}"
                        ),
                    )
                )
            else:
                result.diagnostics.append(
                    ConversionDiagnostic.from_code(
                        "INF-VAL-003",
                        source_artifact=str(root),
                        message=(
                            f"dbt compile failed (exit {proc.returncode}): {_clean(combined)}"
                        ),
                    )
                )

    return result
