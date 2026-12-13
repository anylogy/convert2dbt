"""Resolve reconcile table names to catalog objects, so a self-compare cannot pass (#74).

A self-compare always passes and proves nothing: the target is the source table under
another name (``main.t`` and ``t``, an Oracle synonym), or a view whose query reads the
source table. find_self_compare() asks the engine catalog what each name refers to.

Supported catalogs: DuckDB (duckdb_tables, duckdb_views, duckdb_databases) and Oracle
(ALL_OBJECTS, ALL_SYNONYMS, ALL_VIEWS, ALL_MVIEWS). For other engines, for remote objects
(database links), and for a name or view query that cannot be resolved or parsed, the
result is None ("not determined") and only the name-based check of the runner applies.
references/reconcile-config.md lists what stays undetectable.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

import sqlglot
from sqlglot import exp
from sqlglot.errors import ParseError, TokenError

_MAX_DEPTH = 8

NameParts = list[tuple[str, bool]]


class _Executor(Protocol):
    @property
    def dialect(self) -> str: ...

    def fetch(self, sql: str) -> tuple[list[str], list[tuple[Any, ...]]]: ...


@dataclass(frozen=True)
class RelationId:
    """Catalog identity: engine database (file, PDB), schema or owner, and object name."""

    database: str
    schema: str
    name: str

    def __str__(self) -> str:
        return f"{self.schema}.{self.name}"


@dataclass(frozen=True)
class ResolvedRelation:
    ident: RelationId
    kind: str
    query: str | None = None
    context: tuple[str, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class SelfCompareFinding:
    """same_relation: both names resolve to one object (filters may still tell them apart)."""

    same_relation: bool
    message: str


def _lit(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _table_parts(tbl: exp.Table) -> NameParts | None:
    parts: NameParts = []
    for key in ("catalog", "db", "this"):
        node = tbl.args.get(key)
        if node is None:
            continue
        if not isinstance(node, exp.Identifier):
            return None
        parts.append((node.name, bool(node.quoted)))
    return parts or None


def _name_parts(name: str, dialect: str) -> NameParts | None:
    try:
        tbl = sqlglot.parse_one(name.strip(), into=exp.Table, read=dialect)
    except (ParseError, TokenError, ValueError):
        return None
    return _table_parts(tbl) if isinstance(tbl, exp.Table) else None


def _query_tables(query: str, dialect: str) -> list[NameParts]:
    """Table references of a view query (CTE names and table functions are skipped)."""
    try:
        tree = sqlglot.parse_one(query, read=dialect)
    except (ParseError, TokenError, ValueError):
        return []
    if isinstance(tree, exp.Create):
        tree = tree.expression
    if tree is None:
        return []
    cte_names = {c.alias_or_name.lower() for c in tree.find_all(exp.CTE)}
    out: list[NameParts] = []
    for tbl in tree.find_all(exp.Table):
        parts = _table_parts(tbl)
        if parts is None:
            continue
        if len(parts) == 1 and parts[0][0].lower() in cte_names:
            continue
        out.append(parts)
    return out


class _Catalog(Protocol):
    dialect: str

    def resolve(
        self, parts: NameParts, context: tuple[str, ...] = ()
    ) -> ResolvedRelation | None: ...


class _DuckDBCatalog:
    """DuckDB names are case-insensitive, also when quoted."""

    dialect = "duckdb"

    def __init__(self, ex: _Executor) -> None:
        self._ex = ex
        _h, rows = ex.fetch("SELECT current_database(), current_schema()")
        self._cur_db = str(rows[0][0])
        self._cur_schema = str(rows[0][1])
        self._db_ids: dict[str, str] = {}

    def _db_identity(self, database: str) -> str:
        key = database.lower()
        if key not in self._db_ids:
            _h, rows = self._ex.fetch(
                "SELECT path FROM duckdb_databases() "
                f"WHERE lower(database_name) = {_lit(key)}"
            )
            path = rows[0][0] if rows and rows[0][0] else None
            if path:
                self._db_ids[key] = f"duckdb-file:{Path(str(path)).resolve()}"
            else:
                conn = getattr(self._ex, "con", self._ex)
                self._db_ids[key] = f"duckdb-memory:{id(conn)}:{key}"
        return self._db_ids[key]

    def _lookup(self, database: str, schema: str, name: str) -> ResolvedRelation | None:
        where = (
            f"lower(database_name) = {_lit(database.lower())} "
            f"AND lower(schema_name) = {_lit(schema.lower())}"
        )
        _h, rows = self._ex.fetch(
            "SELECT database_name, schema_name, table_name, 'TABLE', NULL FROM duckdb_tables() "
            f"WHERE {where} AND lower(table_name) = {_lit(name.lower())} "
            "UNION ALL "
            "SELECT database_name, schema_name, view_name, 'VIEW', sql FROM duckdb_views() "
            f"WHERE NOT internal AND {where} AND lower(view_name) = {_lit(name.lower())}"
        )
        if not rows:
            return None
        db, sch, obj, kind, sql = rows[0]
        return ResolvedRelation(
            ident=RelationId(self._db_identity(str(db)), str(sch).lower(), str(obj).lower()),
            kind=str(kind),
            query=str(sql) if sql else None,
            context=(str(db), str(sch)),
        )

    def resolve(self, parts: NameParts, context: tuple[str, ...] = ()) -> ResolvedRelation | None:
        names = [p for p, _quoted in parts]
        if len(names) == 3:
            candidates = [(names[0], names[1], names[2])]
        elif len(names) == 2:
            candidates = [(self._cur_db, names[0], names[1]), (names[0], "main", names[1])]
        else:
            candidates = []
            if len(context) == 2:
                candidates.append((context[0], context[1], names[0]))
            candidates += [
                ("temp", "main", names[0]),
                (self._cur_db, self._cur_schema, names[0]),
                (self._cur_db, "main", names[0]),
            ]
        seen: set[tuple[str, str, str]] = set()
        for cand in candidates:
            key = (cand[0].lower(), cand[1].lower(), cand[2].lower())
            if key in seen:
                continue
            seen.add(key)
            found = self._lookup(*cand)
            if found is not None:
                return found
        return None


class _OracleCatalog:
    """Oracle folds unquoted names to upper case; synonyms are followed (not over DB links)."""

    dialect = "oracle"

    def __init__(self, ex: _Executor) -> None:
        self._ex = ex
        _h, rows = ex.fetch(
            "SELECT SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA'), "
            "SYS_CONTEXT('USERENV', 'DB_UNIQUE_NAME'), SYS_CONTEXT('USERENV', 'CON_NAME') "
            "FROM DUAL"
        )
        self._cur_schema = str(rows[0][0])
        self._db = f"oracle:{rows[0][1]}:{rows[0][2]}"

    def _first(self, sql: str) -> tuple[Any, ...] | None:
        _h, rows = self._ex.fetch(sql)
        return rows[0] if rows else None

    def _lookup(self, owner: str, name: str, depth: int = 0) -> ResolvedRelation | None:
        _h, rows = self._ex.fetch(
            "SELECT object_type FROM all_objects "
            f"WHERE owner = {_lit(owner)} AND object_name = {_lit(name)} "
            "AND object_type IN ('TABLE', 'VIEW', 'SYNONYM', 'MATERIALIZED VIEW')"
        )
        types = {str(r[0]).upper() for r in rows}
        if not types:
            return None
        ident = RelationId(self._db, owner, name)
        if "SYNONYM" in types:
            syn = self._first(
                "SELECT table_owner, table_name, db_link FROM all_synonyms "
                f"WHERE owner = {_lit(owner)} AND synonym_name = {_lit(name)}"
            )
            if syn is None or syn[2] or depth >= _MAX_DEPTH:
                return None
            return self._lookup(str(syn[0]), str(syn[1]), depth + 1)
        if "MATERIALIZED VIEW" in types:
            row = self._first(
                "SELECT query FROM all_mviews "
                f"WHERE owner = {_lit(owner)} AND mview_name = {_lit(name)}"
            )
            return ResolvedRelation(ident, "VIEW", str(row[0]) if row else None, (owner,))
        if "VIEW" in types:
            row = self._first(
                "SELECT text FROM all_views "
                f"WHERE owner = {_lit(owner)} AND view_name = {_lit(name)}"
            )
            return ResolvedRelation(ident, "VIEW", str(row[0]) if row else None, (owner,))
        return ResolvedRelation(ident, "TABLE")

    def resolve(self, parts: NameParts, context: tuple[str, ...] = ()) -> ResolvedRelation | None:
        names = [text if quoted else text.upper() for text, quoted in parts]
        if len(names) == 2:
            return self._lookup(names[0], names[1])
        if len(names) == 1:
            owner = context[0] if context else self._cur_schema
            return self._lookup(owner, names[0]) or self._lookup("PUBLIC", names[0])
        return None


def _catalog_for(ex: _Executor) -> _Catalog | None:
    dialect = str(ex.dialect).strip().lower()
    if dialect == "duckdb":
        return _DuckDBCatalog(ex)
    if dialect == "oracle":
        return _OracleCatalog(ex)
    return None


def _reads(
    cat: _Catalog,
    rel: ResolvedRelation,
    wanted: RelationId,
    depth: int = 0,
    seen: set[RelationId] | None = None,
) -> bool:
    """True when view rel reads wanted directly or through nested views."""
    if rel.kind != "VIEW" or not rel.query or depth >= _MAX_DEPTH:
        return False
    seen = seen if seen is not None else {rel.ident}
    for parts in _query_tables(rel.query, cat.dialect):
        ref = cat.resolve(parts, rel.context)
        if ref is None or ref.ident in seen:
            continue
        if ref.ident == wanted:
            return True
        seen.add(ref.ident)
        if _reads(cat, ref, wanted, depth + 1, seen):
            return True
    return False


def find_self_compare(
    source_ex: _Executor,
    target_ex: _Executor,
    source_table: str,
    target_table: str,
) -> SelfCompareFinding | None:
    """Report when source and target are one object, or one is a view that reads the other.

    Returns None when they are distinct objects or when the catalog cannot tell. Catalog
    errors also return None: the tiers then run and report their own errors.
    """
    try:
        src_cat = _catalog_for(source_ex)
        tgt_cat = src_cat if target_ex is source_ex else _catalog_for(target_ex)
        if src_cat is None or tgt_cat is None:
            return None
        src_parts = _name_parts(source_table, src_cat.dialect)
        tgt_parts = _name_parts(target_table, tgt_cat.dialect)
        if src_parts is None or tgt_parts is None:
            return None
        src = src_cat.resolve(src_parts)
        tgt = tgt_cat.resolve(tgt_parts)
        if src is None or tgt is None:
            return None
        if src.ident == tgt.ident:
            return SelfCompareFinding(
                True,
                f"source_table '{source_table}' and target_table '{target_table}' are the "
                f"same relation ({src.ident})",
            )
        if _reads(tgt_cat, tgt, src.ident):
            return SelfCompareFinding(
                False,
                f"target_table '{target_table}' is a view that reads the source table "
                f"({src.ident}), so the comparison checks the legacy data against itself; "
                "compare the table the dbt model builds instead",
            )
        if _reads(src_cat, src, tgt.ident):
            return SelfCompareFinding(
                False,
                f"source_table '{source_table}' is a view that reads the target table "
                f"({tgt.ident}), so the comparison checks the dbt data against itself",
            )
    except Exception:
        return None
    return None
