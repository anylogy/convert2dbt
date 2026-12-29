"""Gates 1-3 static validation: Jinja/YAML/Cosmos AST, sqlglot dialect, and Schema-Freeze."""

from __future__ import annotations

import ast
import re
from collections import Counter
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from typing import Any

import jinja2
import sqlglot
import yaml
from sqlglot import exp
from sqlglot.errors import ParseError, TokenError

from inf2dbt.convert.dbt_packages import check_project_packages
from inf2dbt.convert.deterministic import OWN_ROWS_CTE, _sql_ident
from inf2dbt.convert.expr_translator import (
    UnknownDatatypeError,
    map_informatica_datatype,
    normalize_dialect,
)
from inf2dbt.core.scd2 import INPUT_SUFFIX
from inf2dbt.core.strict_yaml import DuplicateKeyError, load_yaml_strict
from inf2dbt.models.diagnostics import ConversionDiagnostic, EmittedFile, ErrorSeverity
from inf2dbt.models.ir import MappingIR
from inf2dbt.validate.dbt_jinja import (
    DbtBlockTags,
    DbtJinjaRenderer,
    DbtRenderError,
    make_syntax_environment,
    project_vars_from_yaml,
)
from inf2dbt.validate.jinja_allowlist import (
    defined_macro_names,
    find_forbidden_constructs,
    find_forbidden_yaml_config,
)

_DbtBlockTags = DbtBlockTags

_INFORMATICA_ONLY_FUNCTIONS = (
    "IIF",
    "DECODE",
    "ISNULL",
    "TO_INTEGER",
    "TO_BIGINT",
    "TO_FLOAT",
    "TO_DECIMAL",
    "IS_SPACES",
    "IS_NUMBER",
    "IS_DATE",
    "REPLACESTR",
    "REPLACECHR",
    "REG_MATCH",
    "REG_EXTRACT",
    "REG_REPLACE",
    "ADD_TO_DATE",
    "GET_DATE_PART",
    "SET_DATE_PART",
    "DATE_COMPARE",
    "MAKE_DATE_TIME",
    "SETVARIABLE",
    "SETMAXVARIABLE",
    "SETMINVARIABLE",
    "SETCOUNTVARIABLE",
    "ABORT",
    "INDEXOF",
    "CHRCODE",
    "ENC_BASE64",
    "DEC_BASE64",
)

_UNTRANSLATED_TOKEN_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    *[
        (f"{name}(...)", re.compile(rf"\b{name}\s*\(", re.IGNORECASE))
        for name in _INFORMATICA_ONLY_FUNCTIONS
    ],
    (":LKP.*", re.compile(r":LKP\.[A-Za-z_][A-Za-z0-9_]*", re.IGNORECASE)),
    ("SYSDATE", re.compile(r"\bSYSDATE\b", re.IGNORECASE)),
    ("SESSSTARTTIME", re.compile(r"\bSESSSTARTTIME\b", re.IGNORECASE)),
    ("$$VAR", re.compile(r"\$\$[A-Za-z_][A-Za-z0-9_]*")),
]

# DATE_DIFF is a real function in DuckDB/Trino/BigQuery, so only the Informatica shape
# (third argument is an Informatica date-format literal) is an untranslated token.
_INFA_DATE_DIFF_RE = re.compile(
    r"\bDATE_DIFF\s*\([^()]*,\s*'(?:Y{1,4}|MM|MON|MONTH|D|DD|DDD|DY|DAY|HH|HH12|HH24|MI|SS|MS|"
    r"US|NS)'\s*\)",
    re.IGNORECASE,
)

_PROVENANCE_MAPPING_RE = re.compile(r"mapping=([^\s|]+)")
_EXCLUDED_DIRS = (
    "target",
    "dbt_packages",
    "vendor",
    "logs",
    ".inf2dbt",
    ".venv",
    "__pycache__",
)
_NON_MODEL_BLOCK_RE = re.compile(r"\{%-?\s*(?:macro|test|data_test|materialization)\b")

_TYPE_EQUIVALENTS = {
    "TEXT": "VARCHAR",
    "NVARCHAR": "VARCHAR",
    "NCHAR": "CHAR",
    "BPCHAR": "CHAR",
    "DATETIME": "TIMESTAMP",
}


@dataclass
class ValidationReport:
    files_checked: int = 0
    sql_files_checked: int = 0
    yaml_files_checked: int = 0
    dag_files_checked: int = 0
    schema_contracts_checked: int = 0
    gates_not_run: list[str] = field(default_factory=list)
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return not self.gates_not_run and not any(
            d.severity.value == "ERROR" for d in self.diagnostics
        )

    @property
    def error_count(self) -> int:
        return sum(1 for d in self.diagnostics if d.severity.value == "ERROR")

    @property
    def warning_count(self) -> int:
        return sum(1 for d in self.diagnostics if d.severity.value == "WARNING")


@dataclass(frozen=True)
class ContractColumn:
    name: str
    data_type: str | None = None


def _contract_type(port: Any, target_dialect: str, overrides: dict[str, str] | None) -> str | None:
    """Mapped type of a frozen target column; None (type not checked) when unmapped.

    convert already blocks an unmapped datatype with INF-GEN-006, so validate does not repeat it.
    """
    if not port.datatype:
        return None
    try:
        return map_informatica_datatype(
            port.datatype,
            target_dialect,
            precision=port.precision,
            scale=port.scale,
            datatype_overrides=overrides,
        )
    except UnknownDatatypeError:
        return None


_SQL_COMMENT_OR_STRING_RE = re.compile(
    r"--[^\n]*|/\*.*?(?:\*/|\Z)|'(?:''|[^'])*('?)",
    re.DOTALL,
)


def _strip_sql_comments_and_strings(sql: str, *, keep_strings: bool = False) -> str:
    """Strip SQL comments (and, unless keep_strings, string literal bodies) before scanning."""
    if keep_strings:
        return _SQL_COMMENT_OR_STRING_RE.sub(
            lambda m: m.group(0) if m.group(1) is not None else "",
            sql,
        )
    return _SQL_COMMENT_OR_STRING_RE.sub(
        lambda m: f"'{m.group(1)}" if m.group(1) is not None else "",
        sql,
    )


_PLACEHOLDER_RE = re.compile(r"TODO\(inf2dbt\)[^\n]*", re.IGNORECASE)
_SOURCE_CALL_RE = re.compile(r"\bsource\(\s*['\"]([^'\"]+)['\"]\s*,\s*['\"]([^'\"]+)['\"]\s*\)")


def _diag(
    code: str,
    rel: Path | None,
    artifact: str,
    message: str,
    severity: ErrorSeverity | None = None,
) -> ConversionDiagnostic:
    return ConversionDiagnostic.from_code(
        code, source_artifact=artifact, target_path=rel, message=message, severity=severity
    )


def _check_unresolved_placeholders(
    content: str,
    rel_path: Path,
    source_artifact: str,
) -> list[ConversionDiagnostic]:
    """Fail on TODO(inf2dbt) markers: each one stands for logic that was not converted."""
    hits = _PLACEHOLDER_RE.findall(content)
    if not hits:
        return []
    return [
        _diag(
            "INF-VAL-004",
            rel_path,
            source_artifact,
            f"{len(hits)} unresolved conversion placeholder(s) in '{rel_path}', "
            f"first: {hits[0][:160]}",
        )
    ]


def _declared_sources(files: list[EmittedFile]) -> set[tuple[str, str]]:
    declared: set[tuple[str, str]] = set()
    for ef in files:
        if ef.relative_path.suffix.lower() not in (".yml", ".yaml"):
            continue
        try:
            data = load_yaml_strict(ef.content) or {}
        except (yaml.YAMLError, DuplicateKeyError):
            continue
        if not isinstance(data, dict):
            continue
        for src in data.get("sources") or []:
            if not isinstance(src, dict) or "name" not in src:
                continue
            for tbl in src.get("tables") or []:
                if isinstance(tbl, dict) and "name" in tbl:
                    declared.add((str(src["name"]).lower(), str(tbl["name"]).lower()))
    return declared


def _check_undeclared_sources(files: list[EmittedFile]) -> list[ConversionDiagnostic]:
    """Fail on source() calls that no sources YAML declares (dbt would not compile)."""
    declared = _declared_sources(files)
    diags: list[ConversionDiagnostic] = []
    for ef in files:
        if ef.relative_path.suffix.lower() != ".sql":
            continue
        missing = sorted(
            {
                f"{s}.{t}"
                for s, t in _SOURCE_CALL_RE.findall(ef.content)
                if (s.lower(), t.lower()) not in declared
            }
        )
        if missing:
            diags.append(
                _diag(
                    "INF-VAL-004",
                    ef.relative_path,
                    _extract_provenance_mapping(ef.content) or str(ef.relative_path),
                    f"Undeclared source(s) in '{ef.relative_path}': {', '.join(missing)}",
                )
            )
    return diags


def _check_jinja_syntax(
    content: str,
    rel_path: Path,
    source_artifact: str,
) -> list[ConversionDiagnostic]:
    try:
        make_syntax_environment().parse(content)
    except jinja2.TemplateSyntaxError as exc:
        return [
            _diag(
                "INF-VAL-003",
                rel_path,
                source_artifact,
                f"Jinja syntax error in '{rel_path}' line {exc.lineno}: {exc.message}",
            )
        ]
    return []


def _check_yaml_syntax(
    content: str,
    rel_path: Path,
    source_artifact: str,
) -> tuple[Any, list[ConversionDiagnostic]]:
    try:
        return load_yaml_strict(content), []
    except (yaml.YAMLError, DuplicateKeyError) as exc:
        return None, [
            _diag(
                "INF-VAL-003",
                rel_path,
                source_artifact,
                f"YAML parse error in '{rel_path}': {exc}",
            )
        ]


def _check_python_ast(
    content: str,
    rel_path: Path,
    source_artifact: str,
) -> list[ConversionDiagnostic]:
    try:
        ast.parse(content, filename=str(rel_path))
    except SyntaxError as exc:
        return [
            _diag(
                "INF-VAL-003",
                rel_path,
                source_artifact,
                f"Airflow Cosmos DAG Python AST error in '{rel_path}' line {exc.lineno}: {exc.msg}",
            )
        ]
    return []


def _defines_macros(rel_path: Path) -> bool:
    """Files that dbt reads as macro or generic-test definitions."""
    parts = rel_path.parts
    return "macros" in parts or ("tests" in parts and "generic" in parts)


def _check_forbidden_sql(
    content: str, rel_path: Path, source_artifact: str, local_macros: frozenset[str]
) -> list[ConversionDiagnostic]:
    """Generated SQL/Jinja may use only allowlisted dbt Jinja (see jinja_allowlist)."""
    labels = find_forbidden_constructs(
        content,
        allow_macro_definitions=_defines_macros(rel_path),
        local_macros=local_macros,
    )
    if not labels:
        return []
    return [
        _diag(
            "INF-VAL-005",
            rel_path,
            source_artifact,
            f"Jinja outside the allowlist in generated '{rel_path}': {', '.join(labels[:10])}. "
            "Generated files may use only ref, source, var, config (listed keys), "
            "is_incremental, this, target, run_started_at, invocation_id, read-only adapter "
            "lookups, listed package macros, the project's own macros, and pure filters and "
            "control flow; nothing that runs SQL, changes the database or reads the "
            "environment.",
        )
    ]


def _check_forbidden_yaml(
    data: Any, content: str, rel_path: Path, source_artifact: str
) -> list[ConversionDiagnostic]:
    hits = find_forbidden_yaml_config(data, project_file=rel_path == Path("dbt_project.yml"))
    labels = find_forbidden_constructs(content)
    if not hits and not labels:
        return []
    found = [*hits, *labels]
    return [
        _diag(
            "INF-VAL-005",
            rel_path,
            source_artifact,
            f"dbt config or Jinja outside the allowlist in generated '{rel_path}': "
            f"{', '.join(found[:10])}.",
        )
    ]


_ORACLE_MD5_RE = re.compile(r"\bMD5\s*\(", re.IGNORECASE)
_ORACLE_LENGTHLESS_VARCHAR2_RE = re.compile(r"\bAS\s+N?VARCHAR2\s*\)", re.IGNORECASE)
_ORACLE_ROW_NUMBER_NO_ORDER_RE = re.compile(
    r"\bROW_NUMBER\s*\(\s*\)\s+OVER\s*\(\s*\)", re.IGNORECASE
)
_ORACLE_TABLE_AS_ALIAS_RE = re.compile(
    r"\b(?:FROM|JOIN)\s+(?:[A-Za-z_][A-Za-z0-9_$.]*|\([^()]*\))\s+AS\s+[A-Za-z_][A-Za-z0-9_]*\b",
    re.IGNORECASE,
)
_INCREMENTAL_MAT_RE = re.compile(r"""materialized\s*=\s*['"]incremental['"]""", re.IGNORECASE)
_ON_SCHEMA_CHANGE_RE = re.compile(r"\bon_schema_change\s*=", re.IGNORECASE)
_UNIQUE_KEY_RE = re.compile(r"\bunique_key\s*=", re.IGNORECASE)
_OWN_ROWS_CTE_RE = re.compile(rf"^{OWN_ROWS_CTE} as \(.*?^\)", re.MULTILINE | re.DOTALL)
_IS_INCREMENTAL_RE = re.compile(r"\bis_incremental\s*\(", re.IGNORECASE)


def _scan_untranslated_tokens(
    sql: str, rel_path: Path, dialect: str, source_artifact: str
) -> list[ConversionDiagnostic]:
    diagnostics: list[ConversionDiagnostic] = []
    scan_text = _strip_sql_comments_and_strings(sql)
    for label, pattern in _UNTRANSLATED_TOKEN_PATTERNS:
        if not pattern.search(scan_text):
            continue
        if label == "SYSDATE" and dialect == "oracle":
            continue
        diagnostics.append(
            _diag(
                "INF-VAL-001",
                rel_path,
                source_artifact,
                f"Untranslated Informatica token '{label}' detected in '{rel_path}'.",
            )
        )
    if _INFA_DATE_DIFF_RE.search(_strip_sql_comments_and_strings(sql, keep_strings=True)):
        diagnostics.append(
            _diag(
                "INF-VAL-001",
                rel_path,
                source_artifact,
                f"Untranslated Informatica token 'DATE_DIFF(d1, d2, fmt)' detected in "
                f"'{rel_path}'.",
            )
        )
    if dialect == "oracle":
        if _ORACLE_MD5_RE.search(scan_text):
            diagnostics.append(
                _diag(
                    "INF-VAL-001",
                    rel_path,
                    source_artifact,
                    f"Oracle does not provide an MD5() SQL function (ORA-00904) in '{rel_path}'; "
                    "use LOWER(RAWTOHEX(STANDARD_HASH(expr, 'MD5'))).",
                )
            )
        if _ORACLE_LENGTHLESS_VARCHAR2_RE.search(scan_text):
            diagnostics.append(
                _diag(
                    "INF-VAL-001",
                    rel_path,
                    source_artifact,
                    f"Oracle requires an explicit length on VARCHAR2/NVARCHAR2 inside CAST() "
                    f"(ORA-00906) in '{rel_path}', e.g. VARCHAR2(4000).",
                )
            )
        if _ORACLE_ROW_NUMBER_NO_ORDER_RE.search(scan_text):
            diagnostics.append(
                _diag(
                    "INF-VAL-001",
                    rel_path,
                    source_artifact,
                    f"Oracle 19c requires ORDER BY inside ROW_NUMBER() OVER (...) (ORA-30485) "
                    f"in '{rel_path}'; use ROWNUM or add ORDER BY.",
                )
            )
        if _ORACLE_TABLE_AS_ALIAS_RE.search(scan_text):
            diagnostics.append(
                _diag(
                    "INF-VAL-001",
                    rel_path,
                    source_artifact,
                    f"Oracle 19c rejects AS before table/subquery aliases (ORA-00933) in "
                    f"'{rel_path}'; omit AS on FROM/JOIN aliases.",
                )
            )
    return diagnostics


def _check_incremental_config(
    content: str,
    rel_path: Path,
    source_artifact: str,
    *,
    has_enforced_contract: bool,
) -> list[ConversionDiagnostic]:
    """Validate incremental model config for schema-freeze contracts and duplication risk."""
    if not _INCREMENTAL_MAT_RE.search(content):
        return []
    diags: list[ConversionDiagnostic] = []
    if has_enforced_contract and not _ON_SCHEMA_CHANGE_RE.search(content):
        diags.append(
            _diag(
                "INF-VAL-002",
                rel_path,
                source_artifact,
                f"Incremental model '{rel_path}' has an enforced schema contract but does not "
                "set on_schema_change='fail' (dbt raises InvalidConfig without it).",
            )
        )
    # That CTE reads the target's own rows; it does not keep loaded rows out of the next run.
    filters = _OWN_ROWS_CTE_RE.sub("", content)
    if not _UNIQUE_KEY_RE.search(content) and not _IS_INCREMENTAL_RE.search(filters):
        diags.append(
            _diag(
                "INF-VAL-001",
                rel_path,
                source_artifact,
                f"Incremental model '{rel_path}' has neither unique_key nor an is_incremental() "
                "predicate; re-runs will append duplicate rows unless a watermark or table "
                "materialization is configured.",
                severity=ErrorSeverity.WARNING,
            )
        )
    return diags


_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")


def _clean_error(exc: BaseException, limit: int = 400) -> str:
    """Error text without terminal colour codes, on one line, bounded in length."""
    text = re.sub(r"\s+", " ", _ANSI_RE.sub("", str(exc))).strip()
    return text if len(text) <= limit else text[: limit - 3] + "..."


def _parse_single_query(
    sql: str, rel_path: Path, dialect: str, source_artifact: str, variant: str
) -> tuple[exp.Expression | None, list[ConversionDiagnostic]]:
    """Parse rendered SQL; require exactly one statement and that it is a SELECT/WITH query."""
    try:
        statements = [s for s in sqlglot.parse(sql, read=dialect) if s is not None]
    except (ParseError, TokenError) as exc:
        return None, [
            _diag(
                "INF-VAL-001",
                rel_path,
                source_artifact,
                f"Target dialect ({dialect}) SQL syntax error in '{rel_path}'{variant}: "
                f"{_clean_error(exc)}",
            )
        ]
    if len(statements) != 1:
        kinds = ", ".join(type(s).__name__.upper() for s in statements) or "none"
        return None, [
            _diag(
                "INF-VAL-005",
                rel_path,
                source_artifact,
                f"'{rel_path}'{variant} must contain exactly one SQL statement, found "
                f"{len(statements)} ({kinds}).",
            )
        ]
    stmt = statements[0]
    if not isinstance(stmt, exp.Query):
        return None, [
            _diag(
                "INF-VAL-005",
                rel_path,
                source_artifact,
                f"'{rel_path}'{variant} must be a SELECT/WITH query, found "
                f"{type(stmt).__name__.upper()} statement.",
            )
        ]
    return stmt, []


def _check_rendered_sql(
    renderer: DbtJinjaRenderer,
    content: str,
    rel_path: Path,
    dialect: str,
    source_artifact: str,
) -> tuple[exp.Expression | None, list[ConversionDiagnostic]]:
    """Gate 2: render like dbt (full-refresh and incremental branches), then parse."""
    diagnostics: list[ConversionDiagnostic] = []
    parsed_full: exp.Expression | None = None
    variants: list[tuple[bool, str]] = [(False, "")]
    idx = 0
    seen_sql: set[str] = set()
    while idx < len(variants):
        incremental, label = variants[idx]
        idx += 1
        try:
            result = renderer.render(content, is_incremental=incremental)
        except DbtRenderError as exc:
            diagnostics.append(
                _diag(
                    "INF-VAL-001",
                    rel_path,
                    source_artifact,
                    f"dbt Jinja render failed for '{rel_path}'{label}: {exc}",
                )
            )
            continue
        if result.missing_vars:
            diagnostics.append(
                _diag(
                    "INF-VAL-001",
                    rel_path,
                    source_artifact,
                    f"'{rel_path}' uses var(s) {sorted(result.missing_vars)} with no default and "
                    "no entry in dbt_project.yml vars; dbt compile would fail.",
                )
            )
        if result.uses_is_incremental and not incremental:
            variants.append((True, " (is_incremental() branch)"))
        if result.sql in seen_sql:
            continue
        seen_sql.add(result.sql)
        diagnostics.extend(
            _scan_untranslated_tokens(result.sql, rel_path, dialect, source_artifact)
        )
        parsed, parse_diags = _parse_single_query(
            result.sql, rel_path, dialect, source_artifact, label
        )
        diagnostics.extend(parse_diags)
        if not incremental:
            parsed_full = parsed
    unique: dict[tuple[str, str], ConversionDiagnostic] = {}
    for d in diagnostics:
        unique.setdefault((d.code, d.message), d)
    return parsed_full, list(unique.values())


def _check_sql_dialect_and_tokens(
    content: str,
    rel_path: Path,
    target_dialect: str,
    source_artifact: str,
) -> tuple[exp.Expression | None, list[ConversionDiagnostic]]:
    """Render with default stubs and parse (kept for callers of the old helper)."""
    dialect = normalize_dialect(target_dialect)
    return _check_rendered_sql(
        DbtJinjaRenderer(target_type=dialect), content, rel_path, dialect, source_artifact
    )


@lru_cache(maxsize=1024)
def _normalize_type(raw: str, dialect: str) -> tuple[str, tuple[str, ...]]:
    try:
        dt = exp.DataType.build(raw, dialect=dialect)
    except Exception:
        return (re.sub(r"\s+", " ", raw.strip().upper()), ())
    base = dt.this.name if hasattr(dt.this, "name") else str(dt.this).upper()
    base = _TYPE_EQUIVALENTS.get(base, base)
    params = tuple(re.sub(r"\s+", "", e.sql(dialect=dialect)) for e in dt.expressions)
    return base, params


def _types_compatible(a: str, b: str, dialect: str) -> bool:
    base_a, params_a = _normalize_type(a, dialect)
    base_b, params_b = _normalize_type(b, dialect)
    if base_a != base_b:
        return False
    return not params_a or not params_b or params_a == params_b


def _check_schema_freeze_contract(
    parsed_sql: exp.Expression,
    expected: list[ContractColumn] | list[str],
    rel_path: Path,
    source_artifact: str,
    dialect: str = "postgres",
) -> list[ConversionDiagnostic]:
    """Gate 3: the final SELECT must project the frozen contract columns, in order, once each.

    Where the final SELECT casts a column, the cast type must match the contract type.
    """
    contract = [c if isinstance(c, ContractColumn) else ContractColumn(c) for c in expected]
    if not contract:
        return []

    def _v(message: str) -> ConversionDiagnostic:
        return _diag(
            "INF-VAL-002",
            rel_path,
            source_artifact,
            f"Schema-freeze violation in '{rel_path}': " + message,
        )

    selects = getattr(parsed_sql, "selects", None)
    if not selects:
        return [_v("no top-level SELECT columns.")]

    if any(isinstance(s, exp.Star) or s.sql().strip().endswith(".*") for s in selects):
        return [
            _v(
                f"SELECT * projection is prohibited; explicitly project all {len(contract)} "
                "<TARGETFIELD> columns in contract order."
            )
        ]

    actual = [s.alias_or_name.lower() for s in selects]
    expected_names = [c.name.lower() for c in contract]
    diagnostics: list[ConversionDiagnostic] = []

    dups = sorted(name for name, n in Counter(actual).items() if n > 1)
    missing = [c for c in expected_names if c not in actual]
    extra = [c for c in actual if c not in expected_names]
    if dups:
        diagnostics.append(_v(f"duplicate output column(s) {dups[:10]}."))
    if missing:
        diagnostics.append(_v(f"missing <TARGETFIELD> column(s) {missing[:10]}."))
    if extra:
        diagnostics.append(
            _v(f"extra/renamed column(s) {extra[:10]} not in legacy <TARGETFIELD> contract.")
        )
    if not dups and not missing and not extra and actual != expected_names:
        pos = next(i for i, (a, e) in enumerate(zip(actual, expected_names, strict=True)) if a != e)
        diagnostics.append(
            _v(
                f"column order differs from the <TARGETFIELD> contract at position {pos + 1}: "
                f"found '{actual[pos]}', expected '{expected_names[pos]}'. "
                f"Expected order: {expected_names}."
            )
        )

    declared = {c.name.lower(): c.data_type for c in contract if c.data_type}
    for sel in selects:
        inner = sel.unalias() if isinstance(sel, exp.Alias) else sel
        if not isinstance(inner, exp.Cast):
            continue
        col = sel.alias_or_name.lower()
        want = declared.get(col)
        if not want:
            continue
        got = inner.to.sql(dialect=dialect)
        if not _types_compatible(got, want, dialect):
            diagnostics.append(
                _v(f"column '{col}' is cast to '{got}' but the contract declares '{want}'.")
            )
    return diagnostics


def _check_yaml_contract_against_ir(
    yaml_cols: list[ContractColumn],
    ir_cols: list[ContractColumn],
    model_name: str,
    rel_path: Path,
    source_artifact: str,
    dialect: str,
) -> list[ConversionDiagnostic]:
    """The dbt model contract (YAML) must match the frozen IR target ports: names, order, types."""
    diags: list[ConversionDiagnostic] = []
    y_names = [c.name.lower() for c in yaml_cols]
    i_names = [c.name.lower() for c in ir_cols]
    if y_names != i_names:
        diags.append(
            _diag(
                "INF-VAL-002",
                rel_path,
                source_artifact,
                f"Schema-freeze violation: YAML contract of model '{model_name}' lists columns "
                f"{y_names[:12]} but the <TARGETFIELD> contract is {i_names[:12]} "
                "(names and order must match).",
            )
        )
        return diags
    for y, i in zip(yaml_cols, ir_cols, strict=True):
        if y.data_type and i.data_type and not _types_compatible(y.data_type, i.data_type, dialect):
            diags.append(
                _diag(
                    "INF-VAL-002",
                    rel_path,
                    source_artifact,
                    f"Schema-freeze violation: YAML contract of model '{model_name}' declares "
                    f"'{y.name}' as '{y.data_type}' but the <TARGETFIELD> type maps to "
                    f"'{i.data_type}'.",
                )
            )
    return diags


def _build_expected_target_columns(
    mappings: list[MappingIR],
    target_dialect: str = "postgres",
    datatype_overrides: dict[str, str] | None = None,
) -> dict[tuple[str | None, str], list[ContractColumn]]:
    """Index frozen <TARGETFIELD> contracts (ordered names + mapped types) by (mapping, stem)."""
    index: dict[tuple[str | None, str], list[ContractColumn]] = {}
    for m in mappings:
        for node in m.nodes:
            if node.node_type != "Target Definition" or not node.ports:
                continue
            cols = [
                ContractColumn(
                    _sql_ident(p.name),
                    _contract_type(p, target_dialect, datatype_overrides),
                )
                for p in node.ports
            ]
            tgt_slug = _sql_ident(node.transformation_name)
            inst_slug = _sql_ident(node.instance_name)
            m_slug = _sql_ident(m.mapping_name)
            if m_slug.startswith("m_"):
                m_slug = m_slug[2:]
            for stem in (tgt_slug, inst_slug, f"{tgt_slug}__{m_slug}"):
                index[(m.mapping_name, stem)] = cols
                index.setdefault((None, stem), cols)
    return index


def _yaml_model_contracts(files: list[EmittedFile]) -> dict[str, list[ContractColumn]]:
    contracts: dict[str, list[ContractColumn]] = {}
    for ef in files:
        if ef.relative_path.suffix.lower() not in (".yml", ".yaml"):
            continue
        try:
            data = load_yaml_strict(ef.content) or {}
        except (yaml.YAMLError, DuplicateKeyError):
            continue
        if not isinstance(data, dict):
            continue
        for model in data.get("models") or []:
            if not isinstance(model, dict) or not model.get("name"):
                continue
            cols = [
                ContractColumn(
                    str(c["name"]),
                    str(c["data_type"]) if c.get("data_type") else None,
                )
                for c in model.get("columns") or []
                if isinstance(c, dict) and c.get("name")
            ]
            if cols:
                contracts[str(model["name"]).lower()] = cols
    return contracts


def _extract_provenance_mapping(content: str) -> str | None:
    for line in content.splitlines()[:5]:
        match = _PROVENANCE_MAPPING_RE.search(line)
        if match:
            return match.group(1).strip()
    return None


def _is_excluded(rel: Path) -> bool:
    return any(part in _EXCLUDED_DIRS for part in rel.parts)


def _is_non_model_sql(ef: EmittedFile) -> bool:
    rel = ef.relative_path
    return (
        ef.file_kind == "macro"
        or "macros" in rel.parts
        or bool(_NON_MODEL_BLOCK_RE.search(ef.content))
    )


def _is_mart_model(ef: EmittedFile) -> bool:
    rel = ef.relative_path
    return rel.suffix.lower() == ".sql" and "marts" in rel.parts and not _is_non_model_sql(ef)


def build_renderer(files: list[EmittedFile], target_dialect: str) -> DbtJinjaRenderer:
    """Create a renderer with the project's vars and macros from the given files."""
    project_vars: dict[str, Any] | None = None
    for ef in files:
        if ef.relative_path.name == "dbt_project.yml" and len(ef.relative_path.parts) == 1:
            project_vars = project_vars_from_yaml(ef.content)
    macro_sources = [
        ef.content
        for ef in files
        if ef.relative_path.suffix.lower() == ".sql"
        and ("macros" in ef.relative_path.parts or ef.file_kind == "macro")
        and not _is_excluded(ef.relative_path)
    ]
    return DbtJinjaRenderer(
        target_type=normalize_dialect(target_dialect),
        project_vars=project_vars,
        macro_sources=macro_sources,
    )


def validate_emitted_files(
    files: list[EmittedFile],
    *,
    target_dialect: str = "postgres",
    mappings: list[MappingIR] | None = None,
    schema_freeze: bool = True,
    datatype_overrides: dict[str, str] | None = None,
    jobs: int = 1,
) -> ValidationReport:
    """Run Gates 1-3 static validation over in-memory EmittedFile objects.

    Gate 3 needs the IR (`mappings`). When schema_freeze is on, mart models exist and no IR
    mapping is supplied, the gate cannot run: the report records it in `gates_not_run` and
    carries an INF-VAL-006 ERROR, so the report does not pass.
    """
    report = ValidationReport()
    dialect = normalize_dialect(target_dialect)
    expected_map = _build_expected_target_columns(mappings or [], dialect, datatype_overrides)
    yaml_contracts = _yaml_model_contracts(files)
    renderer = build_renderer(files, dialect)
    local_macros = frozenset().union(
        *(
            defined_macro_names(ef.content)
            for ef in files
            if ef.relative_path.suffix.lower() == ".sql"
            and _defines_macros(ef.relative_path)
            and not _is_excluded(ef.relative_path)
        )
    )

    if schema_freeze and not mappings and any(_is_mart_model(ef) for ef in files):
        report.gates_not_run.append("gate3_schema_freeze")
        report.diagnostics.append(
            _diag(
                "INF-VAL-006",
                None,
                "validate",
                "NOT_RUN: Gate 3 schema-freeze could not run because no IR mappings were "
                "supplied (pass --ir-dir). Mart models were not checked against the frozen "
                "<TARGETFIELD> contract.",
            )
        )

    from inf2dbt.core.parallel import map_ordered

    def _validate_one_file(
        ef: EmittedFile,
    ) -> tuple[int, int, int, int, list[ConversionDiagnostic]]:
        sql_n = 0
        yaml_n = 0
        dag_n = 0
        contract_n = 0
        diags: list[ConversionDiagnostic] = []
        rel = ef.relative_path
        suffix = rel.suffix.lower()
        prov_mapping = _extract_provenance_mapping(ef.content)
        artifact = prov_mapping or str(rel)
        vendored = _is_excluded(rel)

        if suffix == ".sql":
            sql_n = 1
            diags.extend(_check_unresolved_placeholders(ef.content, rel, artifact))
            forbidden = (
                [] if vendored else _check_forbidden_sql(ef.content, rel, artifact, local_macros)
            )
            diags.extend(forbidden)
            jinja_diags = _check_jinja_syntax(ef.content, rel, artifact)
            diags.extend(jinja_diags)
            if forbidden or jinja_diags or vendored or _is_non_model_sql(ef):
                return sql_n, yaml_n, dag_n, contract_n, diags

            parsed, sql_diags = _check_rendered_sql(renderer, ef.content, rel, dialect, artifact)
            diags.extend(sql_diags)
            stem = rel.stem.lower()
            has_enforced_yaml = stem in yaml_contracts and schema_freeze
            diags.extend(
                _check_incremental_config(
                    ef.content, rel, artifact, has_enforced_contract=has_enforced_yaml
                )
            )

            if not (schema_freeze and parsed is not None and "marts" in rel.parts):
                return sql_n, yaml_n, dag_n, contract_n, diags
            ir_cols = expected_map.get((prov_mapping, stem)) or expected_map.get((None, stem))
            yaml_cols = yaml_contracts.get(stem)
            if ir_cols:
                contract_n = 1
                type_source = ir_cols
                if yaml_cols:
                    diags.extend(
                        _check_yaml_contract_against_ir(
                            yaml_cols, ir_cols, stem, rel, artifact, dialect
                        )
                    )
                    if [c.name.lower() for c in yaml_cols] == [c.name.lower() for c in ir_cols]:
                        type_source = [
                            ContractColumn(i.name, y.data_type or i.data_type)
                            for y, i in zip(yaml_cols, ir_cols, strict=True)
                        ]
                diags.extend(
                    _check_schema_freeze_contract(parsed, type_source, rel, artifact, dialect)
                )
            elif mappings and not stem.endswith(INPUT_SUFFIX):
                # The input of an SCD Type 2 snapshot is not a legacy table.
                diags.append(
                    _diag(
                        "INF-VAL-006",
                        rel,
                        artifact,
                        f"NOT_RUN: no frozen <TARGETFIELD> contract in the IR matches mart model "
                        f"'{rel}'; Gate 3 schema-freeze was not checked for it.",
                        severity=ErrorSeverity.WARNING,
                    )
                )

        elif suffix in (".yml", ".yaml"):
            yaml_n = 1
            data, ydiags = _check_yaml_syntax(ef.content, rel, artifact)
            diags.extend(ydiags)
            if not ydiags and not vendored:
                diags.extend(_check_forbidden_yaml(data, ef.content, rel, artifact))

        elif suffix == ".py":
            dag_n = 1
            diags.extend(_check_python_ast(ef.content, rel, artifact))

        return sql_n, yaml_n, dag_n, contract_n, diags

    for sql_n, yaml_n, dag_n, contract_n, diags in map_ordered(
        _validate_one_file, files, jobs=jobs
    ):
        report.files_checked += 1
        report.sql_files_checked += sql_n
        report.yaml_files_checked += yaml_n
        report.dag_files_checked += dag_n
        report.schema_contracts_checked += contract_n
        report.diagnostics.extend(diags)

    return report


def collect_project_files(dbt_dir: Path, airflow_dags_dir: Path | None = None) -> list[EmittedFile]:
    """Read the generated project files that validation covers (vendor/, target/ excluded)."""
    root = dbt_dir.expanduser().resolve()
    if not root.is_dir():
        raise FileNotFoundError(f"dbt project directory not found: {dbt_dir}")

    collected: list[EmittedFile] = []
    seen_paths: set[Path] = set()
    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue
        rel = path.relative_to(root)
        if _is_excluded(rel):
            continue
        if path.suffix.lower() not in (".sql", ".yml", ".yaml", ".py"):
            continue
        seen_paths.add(path.resolve())
        kind = "sql_model"
        if "macros" in rel.parts:
            kind = "macro"
        elif "snapshots" in rel.parts:
            kind = "snapshot"
        elif "tests" in rel.parts:
            kind = "singular_test"
        elif path.suffix.lower() in (".yml", ".yaml"):
            kind = "schema_yml"
        elif path.suffix.lower() == ".py":
            kind = "cosmos_dag"
        collected.append(
            EmittedFile(
                relative_path=rel,
                content=path.read_text(encoding="utf-8"),
                file_kind=kind,
            )
        )

    if airflow_dags_dir is not None:
        dags_root = airflow_dags_dir.expanduser().resolve()
        if dags_root.is_dir():
            for py_file in sorted(dags_root.rglob("*.py")):
                if py_file.resolve() in seen_paths:
                    continue
                collected.append(
                    EmittedFile(
                        relative_path=Path("airflow/dags") / py_file.relative_to(dags_root),
                        content=py_file.read_text(encoding="utf-8"),
                        file_kind="cosmos_dag",
                    )
                )
    return collected


def validate_project_directory(
    dbt_dir: Path,
    *,
    airflow_dags_dir: Path | None = None,
    mappings: list[MappingIR] | None = None,
    target_dialect: str = "postgres",
    schema_freeze: bool = True,
    datatype_overrides: dict[str, str] | None = None,
    packages_mode: str = "local",
    jobs: int = 1,
) -> ValidationReport:
    """Run Gates 1-3 static validation over a generated dbt-core v1 project and Airflow DAG dir.

    `packages_mode` is the project's dbt package source: "local" (air-gapped default) allows
    only the vendored packages; "hub" also allows the listed dbt Hub packages.
    """
    collected = collect_project_files(dbt_dir, airflow_dags_dir)
    report = validate_emitted_files(
        collected,
        target_dialect=target_dialect,
        mappings=mappings,
        schema_freeze=schema_freeze,
        datatype_overrides=datatype_overrides,
        jobs=jobs,
    )
    report.diagnostics.extend(_check_undeclared_sources(collected))
    package_problems = check_project_packages(
        dbt_dir.expanduser().resolve(), packages_mode=packages_mode
    )
    if package_problems:
        report.diagnostics.append(
            _diag(
                "INF-VAL-005",
                Path("packages.yml"),
                "packages.yml",
                "dbt packages outside the allowlist: "
                f"{'; '.join(package_problems[:10])}. In local mode `dbt deps` may install "
                "only the vendored packages, unchanged; nothing from git, a tarball or dbt Hub.",
            )
        )
    return report
