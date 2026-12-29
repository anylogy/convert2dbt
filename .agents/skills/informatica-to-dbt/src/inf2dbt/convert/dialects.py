"""Custom sqlglot Parser and Generator dialects for Informatica PowerCenter.

Owns:
- InformaticaDialect(Oracle): source parser for prefix IN(...), 2-arg conditional
  aggregates, DATE_DIFF, ADD_TO_DATE, SYSTIMESTAMP([fmt]), REPLACECHR, REPLACESTR,
  and native DECODE (exp.DecodeCase).
- OracleExadata19c(Oracle): single target generator for Oracle Exadata 19c SQL
  (STANDARD_HASH MD5, sized VARCHAR2(4000), NUMTODSINTERVAL, ADD_MONTHS clamp,
  TRANSLATE non-empty sentinel, 6-arg REGEXP_REPLACE, legacy Oracle types).
- DuckDBLocal(DuckDB): single target generator for local development and parity
  testing on DuckDB.
"""

from __future__ import annotations

from sqlglot import Dialect, exp
from sqlglot.dialects.duckdb import DuckDB
from sqlglot.dialects.oracle import Oracle
from sqlglot.tokens import TokenType

SECONDS_PER_UNIT: dict[str, str] = {
    "DAY": "86400.0",
    "HOUR": "3600.0",
    "MINUTE": "60.0",
    "SECOND": "1.0",
    "MILLISECOND": "0.001",
    "MICROSECOND": "0.000001",
    "NANOSECOND": "0.000000001",
}


# Custom source AST nodes (sqlglot 30.x requires (exp.Expression, exp.Func))


class InfaPrefixIn(exp.Expression, exp.Func):
    """Informatica prefix IN(expr, v1, v2[, ..., case_flag])."""

    arg_types = {"expressions": True}
    is_var_len_args = True


class InfaCondAgg(exp.Expression, exp.Func):
    """Informatica 2-argument conditional aggregate SUM(val, cond), COUNT(val, cond), etc."""

    arg_types = {"this": True, "expression": True, "agg": True}


class InfaDateDiff(exp.Expression, exp.Func):
    """Raw Informatica DATE_DIFF(date1, date2, format) preserving literal unit args."""

    arg_types = {"expressions": True}
    is_var_len_args = True


class InfaAddToDate(exp.Expression, exp.Func):
    """Raw Informatica ADD_TO_DATE(date, format, amount)."""

    arg_types = {"expressions": True}
    is_var_len_args = True


class InfaSystimestamp(exp.Expression, exp.Func):
    """Informatica SYSTIMESTAMP / SYSTIMESTAMP() / SYSTIMESTAMP('MS')."""

    arg_types = {"expressions": False}
    is_var_len_args = True


class InfaReplaceChr(exp.Expression, exp.Func):
    """Raw Informatica REPLACECHR(case_flag, input, old_char_set, new_char)."""

    arg_types = {"expressions": True}
    is_var_len_args = True


class InfaReplaceStr(exp.Expression, exp.Func):
    """Raw Informatica REPLACESTR(case_flag, input, old1[, old2, ...], new)."""

    arg_types = {"expressions": True}
    is_var_len_args = True


UNLOWERED_INFA_NODES: tuple[type[exp.Expression], ...] = (
    InfaPrefixIn,
    InfaCondAgg,
    InfaDateDiff,
    InfaAddToDate,
    InfaSystimestamp,
    InfaReplaceChr,
    InfaReplaceStr,
)


class InfaDateDiffOp(exp.Expression, exp.Func):
    """Validated DATE_DIFF(this, expression, unit) rendered by target generators."""

    arg_types = {"this": True, "expression": True, "unit": True}


class InfaAddToDateOp(exp.Expression, exp.Func):
    """Validated ADD_TO_DATE(this, unit, amount) rendered by target generators."""

    arg_types = {"this": True, "amount": True, "unit": True}


class InfaFirstLastOp(exp.Expression, exp.Func):
    """Validated Aggregator FIRST/LAST with deterministic ORDER BY and optional filter."""

    arg_types = {"this": True, "order_by": True, "cond": False, "fname": True}


class InfaReplaceChrOp(exp.Expression, exp.Func):
    """Validated REPLACECHR(this, from_set, new_char) rendered by target generators."""

    arg_types = {"this": True, "from_set": True, "new_char": True}


class InfaReplaceStrOp(exp.Expression, exp.Func):
    """Validated regex REPLACESTR(this, pattern, replacement, sensitive) for target generators."""

    arg_types = {"this": True, "pattern": True, "replacement": True, "sensitive": True}


class InformaticaDialect(Oracle):
    """sqlglot source dialect for Informatica PowerCenter expressions."""

    class Parser(Oracle.Parser):
        NO_PAREN_FUNCTIONS = {
            k: v
            for k, v in Oracle.Parser.NO_PAREN_FUNCTIONS.items()
            if k != TokenType.SYSTIMESTAMP
        }

        def _parse_infa_systimestamp(self) -> exp.Expression:
            if self._match(TokenType.L_PAREN):
                args = self._parse_csv(self._parse_disjunction)
                self._match_r_paren()
                return self.expression(InfaSystimestamp(expressions=args))
            return self.expression(InfaSystimestamp(expressions=[]))

        def _parse_infa_prefix_in(self) -> exp.Expression:
            self._match_l_paren()
            args = self._parse_csv(self._parse_disjunction)
            self._match_r_paren()
            return self.expression(InfaPrefixIn(expressions=args))

        def _parse_infa_agg(
            self, agg_name: str, default_cls: type[exp.Expression]
        ) -> exp.Expression:
            distinct = self._match(TokenType.DISTINCT)
            if agg_name == "COUNT" and not distinct and self._match(TokenType.STAR):
                if self._match(TokenType.COMMA):
                    cond = self._parse_disjunction()
                    return self.expression(
                        InfaCondAgg(
                            this=exp.Literal.number(1),
                            expression=cond,
                            agg=exp.Var(this="COUNT"),
                        )
                    )
                return self.expression(exp.Count(this=exp.Star()))
            args = self._parse_csv(self._parse_disjunction)
            if len(args) == 2 and not distinct:
                return self.expression(
                    InfaCondAgg(this=args[0], expression=args[1], agg=exp.Var(this=agg_name))
                )
            if len(args) == 1:
                inner = exp.Distinct(expressions=[args[0]]) if distinct else args[0]
                return self.expression(default_cls(this=inner))
            return self.expression(exp.Anonymous(this=agg_name, expressions=args))

        PRIMARY_PARSERS = {
            **Oracle.Parser.PRIMARY_PARSERS,
            TokenType.IN: lambda self, _: self._parse_infa_prefix_in(),
            TokenType.SYSTIMESTAMP: lambda self, _: self._parse_infa_systimestamp(),
        }

        FUNCTIONS = {
            **Oracle.Parser.FUNCTIONS,
            "DATE_DIFF": lambda args: InfaDateDiff(expressions=args),
            "ADD_TO_DATE": lambda args: InfaAddToDate(expressions=args),
            "REPLACECHR": lambda args: InfaReplaceChr(expressions=args),
            "REPLACESTR": lambda args: InfaReplaceStr(expressions=args),
        }

        FUNCTION_PARSERS = {
            **Oracle.Parser.FUNCTION_PARSERS,
            "SUM": lambda self: self._parse_infa_agg("SUM", exp.Sum),
            "COUNT": lambda self: self._parse_infa_agg("COUNT", exp.Count),
            "AVG": lambda self: self._parse_infa_agg("AVG", exp.Avg),
            "MIN": lambda self: self._parse_infa_agg("MIN", exp.Min),
            "MAX": lambda self: self._parse_infa_agg("MAX", exp.Max),
        }


def _oracle_md5_sql(gen: Oracle.Generator, expression: exp.MD5) -> str:
    arg = gen.sql(expression, "this")
    return f"LOWER(RAWTOHEX(STANDARD_HASH({arg}, 'MD5')))"


def _oracle_date_diff_sql(gen: Oracle.Generator, expression: InfaDateDiffOp) -> str:
    d1 = gen.sql(expression, "this")
    d2 = gen.sql(expression, "expression")
    unit = expression.args["unit"].name.upper()
    if unit in ("MONTH", "YEAR"):
        months = f"MONTHS_BETWEEN({d1}, {d2})"
        return months if unit == "MONTH" else f"({months} / 12.0)"
    secs = f"((CAST({d1} AS DATE) - CAST({d2} AS DATE)) * 86400)"
    return f"({secs} / {SECONDS_PER_UNIT[unit]})"


def _oracle_add_to_date_sql(gen: Oracle.Generator, expression: InfaAddToDateOp) -> str:
    d = gen.sql(expression, "this")
    n = gen.sql(expression, "amount")
    unit = expression.args["unit"].name.upper()
    if unit in ("YEAR", "MONTH"):
        months = f"({n}) * 12" if unit == "YEAR" else n
        return (
            f"LEAST(ADD_MONTHS({d}, {months}), ADD_MONTHS(TRUNC({d}, 'MM'), {months})"
            f" + (CAST({d} AS DATE) - TRUNC({d}, 'MM')))"
        )
    divisors = {"MILLISECOND": 1000, "MICROSECOND": 1000000, "NANOSECOND": 1000000000}
    if unit in divisors:
        return f"({d} + NUMTODSINTERVAL(({n}) / {divisors[unit]}, 'SECOND'))"
    return f"({d} + NUMTODSINTERVAL({n}, '{unit}'))"


def _oracle_replacechr_sql(gen: Oracle.Generator, expression: InfaReplaceChrOp) -> str:
    src = gen.sql(expression, "this")
    from_set = expression.args["from_set"].this
    new_char = expression.args["new_char"].this
    if new_char:
        from_lit = gen.sql(exp.Literal.string(from_set))
        to_lit = gen.sql(exp.Literal.string(new_char * len(from_set)))
        return f"TRANSLATE({src}, {from_lit}, {to_lit})"
    # Oracle '' is NULL, so keep a non-colliding sentinel character to delete from_set.
    keep = next(c for c in "#~!%&@" if c not in from_set)
    from_lit = gen.sql(exp.Literal.string(keep + from_set))
    keep_lit = gen.sql(exp.Literal.string(keep))
    return f"TRANSLATE({src}, {from_lit}, {keep_lit})"


def _oracle_replacestr_sql(gen: Oracle.Generator, expression: InfaReplaceStrOp) -> str:
    src = gen.sql(expression, "this")
    pat = gen.sql(expression, "pattern")
    rep = gen.sql(expression, "replacement")
    flag = "c" if expression.args["sensitive"].this else "i"
    return f"REGEXP_REPLACE({src}, {pat}, {rep}, 1, 0, '{flag}')"


def _oracle_first_last_sql(gen: Oracle.Generator, expression: InfaFirstLastOp) -> str:
    # FIRST and LAST skip NULLs and rows that fail the filter, so sort those rows out of the way.
    fname = expression.args["fname"].name.upper()
    val = gen.sql(expression, "this")
    keys = gen.sql(expression, "order_by").strip().removeprefix("ORDER BY").strip()
    filt = f"{val} IS NOT NULL"
    cond = expression.args.get("cond")
    if cond is not None:
        filt += f" AND ({gen.sql(cond)})"
    hit, miss = (0, 1) if fname == "FIRST" else (1, 0)
    return (
        f"MAX(CASE WHEN {filt} THEN {val} END) KEEP (DENSE_RANK {fname} "
        f"ORDER BY CASE WHEN {filt} THEN {hit} ELSE {miss} END, {keys})"
    )


class OracleExadata19c(Oracle):
    """Single owner for Oracle Exadata 19c SQL emission."""

    class Generator(Oracle.Generator):
        TYPE_MAPPING = {
            **Oracle.Generator.TYPE_MAPPING,
            exp.DataType.Type.XML: "XMLTYPE",
            exp.DataType.Type.GEOMETRY: "SDO_GEOMETRY",
            exp.DataType.Type.VARIANT: "ANYDATA",
        }

        TRANSFORMS = {
            **Oracle.Generator.TRANSFORMS,
            exp.MD5: _oracle_md5_sql,
            InfaDateDiffOp: _oracle_date_diff_sql,
            InfaAddToDateOp: _oracle_add_to_date_sql,
            InfaFirstLastOp: _oracle_first_last_sql,
            InfaReplaceChrOp: _oracle_replacechr_sql,
            InfaReplaceStrOp: _oracle_replacestr_sql,
        }

        def datatype_sql(self, expression: exp.DataType) -> str:
            if expression.this == exp.DataType.Type.VARCHAR and not expression.expressions:
                # Oracle 19c rejects lengthless CAST(... AS VARCHAR2) with ORA-00906.
                return "VARCHAR2(4000)"
            return super().datatype_sql(expression)

        def boolean_sql(self, expression: exp.Boolean) -> str:
            # Oracle 19c has no SQL BOOLEAN type (ORA-00904 / ORA-00920), and Oracle 23ai
            # rejects NUMBER = BOOLEAN (ORA-00932). PowerCenter TRUE/FALSE evaluate to 1/0.
            child: exp.Expression = expression
            parent = expression.parent
            while isinstance(parent, exp.Paren):
                child = parent
                parent = parent.parent
            if isinstance(parent, exp.Not):
                return "(1 = 1)" if expression.this else "(1 = 0)"
            if (
                parent is None
                or isinstance(parent, (exp.Where, exp.Having, exp.And, exp.Or))
                or (isinstance(parent, exp.If) and child.arg_key == "this")
            ):
                return "1 = 1" if expression.this else "1 = 0"
            return "1" if expression.this else "0"


def _duckdb_month_index(expr_sql: str) -> str:
    x = f"CAST({expr_sql} AS TIMESTAMP)"
    return (
        f"(YEAR({x}) * 12 + MONTH({x})"
        f" + DATE_DIFF('microsecond', DATE_TRUNC('MONTH', {x}), {x})"
        f" / (86400000000.0 * DAY(LAST_DAY({x}))))"
    )


def _duckdb_date_diff_sql(gen: DuckDB.Generator, expression: InfaDateDiffOp) -> str:
    d1 = gen.sql(expression, "this")
    d2 = gen.sql(expression, "expression")
    unit = expression.args["unit"].name.upper()
    if unit in ("MONTH", "YEAR"):
        months = f"({_duckdb_month_index(d1)} - {_duckdb_month_index(d2)})"
        return months if unit == "MONTH" else f"({months} / 12.0)"
    secs = (
        f"(DATE_DIFF('microsecond', CAST({d2} AS TIMESTAMP), CAST({d1} AS TIMESTAMP))"
        " / 1000000.0)"
    )
    return f"({secs} / {SECONDS_PER_UNIT[unit]})"


def _duckdb_add_to_date_sql(gen: DuckDB.Generator, expression: InfaAddToDateOp) -> str:
    d = gen.sql(expression, "this")
    n = gen.sql(expression, "amount")
    unit = expression.args["unit"].name.upper()
    return f"({d} + ({n}) * INTERVAL '1 {unit}')"


def _duckdb_first_last_sql(gen: DuckDB.Generator, expression: InfaFirstLastOp) -> str:
    fname = expression.args["fname"].name.upper()
    val = gen.sql(expression, "this")
    order_by = gen.sql(expression, "order_by").strip()
    filt = f"{val} IS NOT NULL"
    cond = expression.args.get("cond")
    if cond is not None:
        filt += f" AND ({gen.sql(cond)})"
    return f"{fname}({val} {order_by}) FILTER (WHERE {filt})"


def _duckdb_replacechr_sql(gen: DuckDB.Generator, expression: InfaReplaceChrOp) -> str:
    src = gen.sql(expression, "this")
    from_set = expression.args["from_set"].this
    new_char = expression.args["new_char"].this
    from_lit = gen.sql(exp.Literal.string(from_set))
    to_lit = gen.sql(exp.Literal.string(new_char * len(from_set)))
    return f"TRANSLATE({src}, {from_lit}, {to_lit})"


def _duckdb_replacestr_sql(gen: DuckDB.Generator, expression: InfaReplaceStrOp) -> str:
    src = gen.sql(expression, "this")
    pat = gen.sql(expression, "pattern")
    rep = gen.sql(expression, "replacement")
    flags = "g" if expression.args["sensitive"].this else "gi"
    return f"REGEXP_REPLACE({src}, {pat}, {rep}, '{flags}')"


class DuckDBLocal(DuckDB):
    """Single owner for DuckDB local development and parity-test SQL emission."""

    class Generator(DuckDB.Generator):
        TRANSFORMS = {
            **DuckDB.Generator.TRANSFORMS,
            InfaDateDiffOp: _duckdb_date_diff_sql,
            InfaAddToDateOp: _duckdb_add_to_date_sql,
            InfaFirstLastOp: _duckdb_first_last_sql,
            InfaReplaceChrOp: _duckdb_replacechr_sql,
            InfaReplaceStrOp: _duckdb_replacestr_sql,
        }


def target_write_dialect(dialect: str) -> str | type[Dialect]:
    """Return the sqlglot write dialect for a normalized target dialect name."""
    if dialect == "oracle":
        return OracleExadata19c
    if dialect == "duckdb":
        return DuckDBLocal
    return dialect
