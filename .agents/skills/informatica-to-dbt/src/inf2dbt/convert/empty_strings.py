"""Keep PowerCenter's empty strings apart from NULL in Oracle conditions.

Oracle stores '' as NULL, so ``LTRIM(RTRIM(X)) = ''`` is never true and ``X != ''`` is never
true either. PowerCenter keeps the two apart: a blank field trims to an empty string, which is
not NULL. This module rewrites the parts of a parsed Informatica expression whose result
depends on the difference, before the normal lowering:

- a test for an empty string becomes a test of the length, where a value that is not NULL in
  PowerCenter but NULL in Oracle has length 0;
- other comparisons that an empty string can change use CHR(0) for the empty string;
- ``ISNULL(LTRIM(X))`` tests X, because trimming never makes a NULL.

A column that an earlier transformation computed may hold either '' or NULL, and Oracle has
already lost which one. EmptyStringError says so where the answer would depend on it.

Everything else is left as it is, so most expressions do not change. ``pos`` marks a place where
FALSE and NULL act alike (a WHEN or a filter), ``neg`` the inside of a NOT in such a place.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Literal

from sqlglot import exp

from inf2dbt.convert.dialects import (
    InfaCondAgg,
    InfaPrefixIn,
    InfaReplaceChr,
    InfaReplaceStr,
)

# Internal function: store a previous-row value with '' as CHR(0), so that it can be compared.
MARK_EMPTY = "INF2DBT_MARK_EMPTY"

Context = Literal["pos", "neg", "exact"]

_NEGATED: dict[type[exp.Expression], type[exp.Expression]] = {
    exp.EQ: exp.NEQ,
    exp.NEQ: exp.EQ,
    exp.GT: exp.LTE,
    exp.LTE: exp.GT,
    exp.GTE: exp.LT,
    exp.LT: exp.GTE,
}
_MIRRORED: dict[type[exp.Expression], type[exp.Expression]] = {
    exp.EQ: exp.EQ,
    exp.NEQ: exp.NEQ,
    exp.GT: exp.LT,
    exp.LT: exp.GT,
    exp.GTE: exp.LTE,
    exp.LTE: exp.GTE,
}
_SAME_LENGTH = (exp.Upper, exp.Lower, exp.Initcap, exp.Reverse)
_REPLACE_NODES = (exp.Replace, exp.RegexpReplace, exp.Translate)
_REPLACE_NAMES = frozenset({"REG_REPLACE", "REGEXP_REPLACE", "REPLACE", "TRANSLATE"})
_TRIM_NAMES = frozenset({"TRIM", "LTRIM", "RTRIM"})
_AGGREGATES = (exp.Max, exp.Min, exp.First, exp.Last)
_TEXT_AGGREGATES = frozenset({"MAX", "MIN", "FIRST", "LAST"})
# PowerCenter returns 0 when the text to convert is blank.
_TO_NUMBER_NAMES = frozenset({"TO_INTEGER", "TO_BIGINT", "TO_DECIMAL", "TO_FLOAT"})
# The generator's own TO_CHAR(number) adds the 0 before a leading decimal point.
_LEADING_POINT = "^(-?)[.]"


class EmptyStringError(ValueError):
    """The result depends on '' or NULL, and Oracle cannot tell which one the column holds."""


def _false(_column: exp.Column) -> bool:
    return False


def _unwrap(node: exp.Expression) -> exp.Expression:
    while isinstance(node, exp.Paren):
        node = node.this
    return node


def _is_empty_literal(node: exp.Expression) -> bool:
    return isinstance(node, exp.Literal) and node.is_string and node.this == ""


def _int(node: exp.Expression | None) -> int | None:
    if isinstance(node, exp.Literal) and not node.is_string and str(node.this).isdigit():
        return int(node.this)
    return None


def _name(node: exp.Expression) -> str:
    return node.name.upper() if isinstance(node, exp.Anonymous) else ""


def _decode_parts(
    node: exp.DecodeCase,
) -> tuple[exp.Expression, list[tuple[exp.Expression, exp.Expression]], exp.Expression | None]:
    subject, *rest = node.expressions
    default = rest.pop() if len(rest) % 2 else None
    return subject, list(zip(rest[::2], rest[1::2], strict=True)), default


def _is_true(node: exp.Expression) -> bool:
    return isinstance(node, exp.Boolean) and bool(node.this)


def _operands(node: exp.Expression) -> list[exp.Expression]:
    """Flatten a || b || c and CONCAT(a, b)."""
    node = _unwrap(node)
    if isinstance(node, exp.DPipe):
        return [*_operands(node.this), *_operands(node.expression)]
    if isinstance(node, exp.Concat):
        return [o for e in node.expressions for o in _operands(e)]
    return [node]


def _replaced_text(node: exp.Expression) -> exp.Expression | None:
    """The input string of a replace function, or None when node is another function."""
    if isinstance(node, (InfaReplaceChr, InfaReplaceStr)):
        return node.expressions[1] if len(node.expressions) > 1 else None
    if isinstance(node, _REPLACE_NODES):
        return node.this
    if _name(node) in _REPLACE_NAMES and node.expressions:
        return node.expressions[0]
    return None


def may_be_empty(
    node: exp.Expression | None,
    column: Callable[[exp.Column], bool] = _false,
    is_text: Callable[[exp.Expression], bool] = lambda _n: True,
) -> bool:
    """True when PowerCenter can compute '' here. Works on Informatica and on Oracle SQL trees."""

    def _any(*nodes: exp.Expression | None) -> bool:
        return any(may_be_empty(n, column, is_text) for n in nodes if n is not None)

    if node is None:
        return False
    node = _unwrap(node)
    if isinstance(node, exp.Literal):
        return _is_empty_literal(node)
    if isinstance(node, exp.Column):
        return column(node)
    if isinstance(node, exp.Trim) or _name(node) in _TRIM_NAMES:
        return True
    if isinstance(node, exp.Substring):
        start, length = _int(node.args.get("start")), node.args.get("length")
        if start in (0, 1) and (length is None or (_int(length) or 0) > 0):
            return _any(node.this)
        return True
    if isinstance(node, _SAME_LENGTH):
        return _any(node.this)
    if _replaced_text(node) is not None:
        pattern = node.args.get("expression")
        return not (isinstance(pattern, exp.Literal) and pattern.this == _LEADING_POINT)
    if isinstance(node, exp.If):
        if node.args.get("false") is None and is_text(node.args["true"]):
            return True
        return _any(node.args.get("true"), node.args.get("false"))
    if isinstance(node, exp.Case):
        return _any(*[i.args.get("true") for i in node.args["ifs"]], node.args.get("default"))
    if isinstance(node, exp.DecodeCase):
        _, pairs, default = _decode_parts(node)
        return _any(*[r for _, r in pairs], default)
    if isinstance(node, exp.Coalesce):
        return _any(node.this, *node.expressions)
    if isinstance(node, (exp.DPipe, exp.Concat)):
        ops = _operands(node)
        if any(isinstance(o, exp.Literal) and not _is_empty_literal(o) for o in ops):
            return False
        return _any(*ops)
    if isinstance(node, _AGGREGATES):
        return _any(node.this)
    if isinstance(node, InfaCondAgg):
        return node.args["agg"].name.upper() in _TEXT_AGGREGATES and _any(node.this)
    if isinstance(node, exp.Window):
        return _any(node.this)
    if _name(node) == "SETVARIABLE" and len(node.expressions) == 2:
        return _any(node.expressions[1])
    return False


@dataclass
class _Rewriter:
    """opaque: computed columns that hold '' or NULL; never_null: string parameters."""

    opaque: Callable[[exp.Column], bool]
    never_null: Callable[[exp.Column], bool]
    is_text: Callable[[exp.Expression], bool]
    # Tests whose neighbours make '' and NULL give the same result (see _chain).
    settled: set[int] = field(default_factory=set)

    def maybe(self, node: exp.Expression | None) -> bool:
        return may_be_empty(node, lambda c: self.opaque(c) or self.never_null(c), self.is_text)

    # --- NULL tests as PowerCenter sees them ---

    def _nullable_parts(self, node: exp.Expression) -> list[exp.Expression] | None:
        """Inputs that make a string function NULL, or None when node is not one."""
        text = _replaced_text(node)
        if text is not None:
            return [text]
        if isinstance(node, exp.Trim):
            parts = [node.this, node.expression]
        elif isinstance(node, exp.Substring):
            parts = [node.this, node.args.get("start"), node.args.get("length")]
        elif isinstance(node, _SAME_LENGTH):
            parts = [node.this]
        elif isinstance(node, exp.Pad):
            parts = [node.this, node.args.get("expression"), node.args.get("fill_pattern")]
        elif _name(node) in _TRIM_NAMES:
            parts = list(node.expressions)
        else:
            return None
        return [p for p in parts if p is not None and not isinstance(p, exp.Literal)]

    def roots(self, node: exp.Expression) -> set[str]:
        """The values that decide whether node is NULL."""
        node = _unwrap(node)
        parts = self._nullable_parts(node)
        if parts is None:
            return {node.sql().lower()}
        return {r for p in parts for r in self.roots(p)}

    def not_null(self, node: exp.Expression) -> exp.Expression | None:
        """Condition for "not NULL in PowerCenter"; None when it always holds."""
        node = _unwrap(node)
        if isinstance(node, exp.Literal):
            return None
        if isinstance(node, exp.Column):
            if self.never_null(node):
                return None
            if self.opaque(node):
                raise EmptyStringError(
                    f"'{node.name}' was computed by an earlier transformation and can be an empty "
                    "string or NULL. Oracle stores both as NULL, so this test cannot tell them "
                    "apart. Make the test in the transformation that computes the value, or "
                    "handle NULL and empty the same way"
                )
        parts = self._nullable_parts(node)
        if parts is not None:
            conds = [c for p in parts if (c := self.not_null(p)) is not None]
            return _join(exp.And, conds) if conds else None
        if isinstance(node, (exp.DPipe, exp.Concat)):
            tests = [self.not_null(o) for o in _operands(node)]
            if any(t is None for t in tests):
                return None
            return _join(exp.Or, [t for t in tests if t is not None])
        marked = self.marked(node) if self.maybe(node) else self.value(node)
        tested = marked if isinstance(marked, exp.Column) else exp.Paren(this=marked)
        return exp.Not(this=exp.Is(this=tested, expression=exp.Null()))

    # --- values ---

    def _guarded(self, node: exp.Expression, body: exp.Expression) -> exp.Expression:
        cond = self.not_null(node)
        if cond is None:
            return body
        return exp.Case(ifs=[exp.If(this=cond, true=body)])

    def marked(self, node: exp.Expression) -> exp.Expression:
        """node with '' as CHR(0), which sorts before every other text, and NULL as NULL."""
        node = _unwrap(node)
        if not self.maybe(node):
            return self.value(node)
        mark = _mark()
        if _is_empty_literal(node):
            return mark
        if isinstance(node, exp.If):
            false = node.args.get("false")
            return exp.If(
                this=self.condition(node.this, "pos"),
                true=self.marked(node.args["true"]),
                false=mark if false is None else self.marked(false),
            )
        if isinstance(node, exp.DecodeCase):
            decode = self._decode(node, self.marked)
            assert isinstance(decode, exp.DecodeCase)
            return decode
        if isinstance(node, exp.Coalesce):
            return exp.Coalesce(
                this=self.marked(node.this), expressions=[self.marked(e) for e in node.expressions]
            )
        if isinstance(node, (*_AGGREGATES, InfaCondAgg)):
            out = node.copy()
            out.set("this", self.marked(node.this))
            if isinstance(node, InfaCondAgg):
                out.set("expression", self.condition(node.expression, "pos"))
            return out
        known = isinstance(node, (exp.Column, exp.DPipe, exp.Concat))
        if not known and self._nullable_parts(node) is None:
            raise EmptyStringError(
                f"'{node.sql()[:80]}' can be an empty string, which Oracle stores as NULL"
            )
        body = exp.Coalesce(this=self.value(node), expressions=[mark])
        return self._guarded(node, body)

    def number(self, node: exp.Expression) -> exp.Expression:
        """LENGTH and INSTR give 0 for an empty string, not NULL."""
        text = node.this
        out = self._children(node)
        if not self.maybe(text):
            return out
        return self._guarded(text, exp.Coalesce(this=out, expressions=[exp.Literal.number(0)]))

    def value(self, node: exp.Expression) -> exp.Expression:
        """Rewrite a value; conditions inside it start again as ``pos`` or ``exact``."""
        if _name(node) == MARK_EMPTY:
            return self.marked(node.expressions[0])
        if isinstance(node, (exp.Length, exp.StrPosition)):
            return self.number(node)
        if isinstance(node, exp.If):
            out = node.copy()
            out.set("this", self.condition(node.this, "pos"))
            for key in ("true", "false"):
                if node.args.get(key) is not None:
                    out.set(key, self.value(node.args[key]))
            return out
        if isinstance(node, exp.DecodeCase) and len(node.expressions) >= 3:
            return self._decode(node, self.value)
        if isinstance(node, exp.Coalesce) and self.maybe(node.this):
            if all(_is_empty_literal(_unwrap(e)) for e in node.expressions):
                return self._children(node)
            cond = self.not_null(node.this)
            if cond is None:
                return self.value(node.this)
            first, *more = [self.value(e) for e in node.expressions]
            fallback = exp.Coalesce(this=first, expressions=more) if more else first
            return exp.Case(ifs=[exp.If(this=cond, true=self.value(node.this))], default=fallback)
        if isinstance(node, exp.Pad) and self.maybe(node.this):
            size = node.args["expression"]
            fill = node.args.get("fill_pattern") or exp.Literal.string(" ")
            padding = exp.Pad(
                this=fill.copy(), expression=size.copy(), fill_pattern=fill.copy(), is_left=False
            )
            return self._guarded(
                node, exp.Coalesce(this=self._children(node), expressions=[padding])
            )
        if _name(node) in _TO_NUMBER_NAMES and node.expressions and self.maybe(node.expressions[0]):
            zero = exp.Literal.number(0)
            return self._guarded(
                node.expressions[0], exp.Coalesce(this=self._children(node), expressions=[zero])
            )
        if isinstance(node, InfaCondAgg):
            out = node.copy()
            out.set("this", self._aggregated(node.args["agg"].name, node.this))
            out.set("expression", self.condition(node.expression, "pos"))
            return self._unmark(out, node.args["agg"].name, node.this)
        if isinstance(node, (exp.Count, exp.Min, exp.First, exp.Last)) and self.maybe(node.this):
            kind = type(node).__name__
            out = node.copy()
            out.set("this", self._aggregated(kind, node.this))
            return self._unmark(out, kind, node.this)
        if isinstance(node, (exp.Greatest, exp.Least)) and any(
            self.maybe(a) for a in (node.this, *node.expressions)
        ):
            raise EmptyStringError(
                "GREATEST / LEAST has an argument that can be an empty string, which Oracle "
                "stores as NULL"
            )
        if _is_condition(node):
            return self.condition(node, "exact")
        return self._children(node)

    def _aggregated(self, agg: str, text: exp.Expression) -> exp.Expression:
        """COUNT, MIN, FIRST and LAST include an empty string and skip a NULL."""
        if agg.upper() in ("COUNT", "MIN", "FIRST", "LAST") and self.maybe(text):
            return self.marked(text)
        return self.value(text)

    def _unmark(self, out: exp.Expression, agg: str, text: exp.Expression) -> exp.Expression:
        if agg.upper() not in ("MIN", "FIRST", "LAST") or not self.maybe(text):
            return out
        return exp.Nullif(this=out, expression=_mark())

    def _children(self, node: exp.Expression) -> exp.Expression:
        out = node.copy()
        for key, child in node.args.items():
            if isinstance(child, exp.Expression):
                out.set(key, self.value(child))
            elif isinstance(child, list):
                out.set(
                    key, [self.value(c) if isinstance(c, exp.Expression) else c for c in child]
                )
        return out

    def _decode(
        self, node: exp.DecodeCase, result: Callable[[exp.Expression], exp.Expression]
    ) -> exp.Expression:
        subject, pairs, default = _decode_parts(node)
        if default is None:
            tail = []
        else:
            tail = [result(default)]
        args: list[exp.Expression] = []
        if _is_true(_unwrap(subject)):
            args.append(subject.copy())
            for cond, res in pairs:
                args += [self.condition(cond, "pos"), result(res)]
        elif any(
            self.maybe(s) or (isinstance(_unwrap(s), exp.Null) and self.maybe(subject))
            for s, _ in pairs
        ):
            args.append(exp.Boolean(this=True))
            for search, res in pairs:
                if isinstance(_unwrap(search), exp.Null):
                    cond = _is_null(subject.copy())
                else:
                    cond = exp.EQ(this=exp.Paren(this=subject.copy()), expression=search.copy())
                args += [self.condition(cond, "pos"), result(res)]
        else:
            args.append(self.value(subject))
            for search, res in pairs:
                args += [self.value(search), result(res)]
        return exp.DecodeCase(expressions=[*args, *tail])

    # --- conditions ---

    def condition(self, node: exp.Expression, ctx: Context) -> exp.Expression:
        if isinstance(node, exp.Paren):
            return exp.Paren(this=self.condition(node.this, ctx))
        if isinstance(node, exp.Not):
            flipped: Context = {"pos": "neg", "neg": "pos", "exact": "exact"}[ctx]  # type: ignore[assignment]
            return exp.Not(this=self.condition(node.this, flipped))
        if isinstance(node, (exp.And, exp.Or)):
            return self._chain(node, ctx)
        if type(node) in _NEGATED:
            return self._compare(node, ctx)
        if isinstance(node, (exp.In, InfaPrefixIn)):
            return self._in(node, ctx)
        name, args = _name(node), node.expressions if isinstance(node, exp.Anonymous) else []
        if name == "ISNULL" and len(args) == 1 and self.maybe(args[0]):
            if id(node) in self.settled:
                return self._children(node)
            cond = self.not_null(args[0])
            if cond is None:
                return exp.Boolean(this=False)
            inner = _unwrap(cond)
            if isinstance(inner, exp.Not) and isinstance(inner.this, exp.Is):
                return exp.Paren(this=inner.this)
            return exp.Paren(this=exp.Not(this=exp.Paren(this=cond)))
        if name == "IS_SPACES" and len(args) == 1 and self.maybe(args[0]):
            raw = self._children(node)
            if ctx == "neg" or id(node) in self.settled:
                return raw
            blank = self._length_test(args[0], exp.EQ, ctx)
            return exp.Paren(this=exp.Or(this=blank, expression=raw))
        if name in ("IS_NUMBER", "REG_MATCH") and args and self.maybe(args[0]):
            if name == "REG_MATCH" and _matches_empty(args[1:]):
                raise EmptyStringError(
                    "REG_MATCH has a pattern that can match an empty string, which Oracle stores "
                    "as NULL"
                )
            out = self._children(node)
            if ctx != "pos":
                out.set("expressions", [self.marked(args[0]), *out.expressions[1:]])
            return out
        if isinstance(node, (exp.If, exp.DecodeCase, exp.Coalesce)):
            return self.value(node)
        return self._children(node)

    def _length_test(
        self, text: exp.Expression, op: type[exp.Expression], ctx: Context
    ) -> exp.Expression:
        if op is exp.EQ and ctx == "pos" and self.maybe(text):
            blank: exp.Expression = exp.Is(
                this=exp.Paren(this=self.value(text)), expression=exp.Null()
            )
            cond = self.not_null(text)
            if cond is not None:
                blank = exp.And(this=cond, expression=blank)
            return exp.Paren(this=blank)
        length = self.number(exp.Length(this=text.copy()))
        return op(this=length, expression=exp.Literal.number(0))

    def _compare(self, node: exp.Expression, ctx: Context) -> exp.Expression:
        left, right = _unwrap(node.this), _unwrap(node.expression)
        op = type(node)
        if isinstance(right, (exp.Length, exp.StrPosition)) or _is_empty_literal(left):
            left, right, op = right, left, _MIRRORED[op]
        if id(node) in self.settled and (hit := _emptiness_test(node)) is not None:
            is_null = _is_null(self.value(hit[0]))
            return is_null if hit[1] else exp.Not(this=is_null)
        acts_as = _NEGATED[op] if ctx == "neg" else op
        if isinstance(left, (exp.Length, exp.StrPosition)) and self.maybe(left.this):
            number = _int(right)
            # An empty string gives FALSE here and the plain function gives NULL: no difference.
            plain = (
                ctx != "exact"
                and number is not None
                and (
                    acts_as is exp.GT
                    or (acts_as in (exp.GTE, exp.EQ) and number > 0)
                    or (acts_as is exp.NEQ and number == 0)
                )
            )
            if plain:
                return self._children(node)
            if isinstance(left, exp.Length) and number == 0:
                return self._length_test(left.this, op, ctx)
            return op(this=self.number(left), expression=self.value(right))
        if not (self.maybe(left) or self.maybe(right)):
            return self._children(node)
        if not (self._text(left) and self._text(right)):
            return self._children(node)
        if _is_empty_literal(right) and op in (exp.EQ, exp.NEQ):
            if _is_empty_literal(left):
                return exp.Boolean(this=op is exp.EQ)
            if ctx != "exact" and acts_as is exp.NEQ:
                length = exp.Length(this=self.value(left))
                return op(this=length, expression=exp.Literal.number(0))
            return self._length_test(left, op, ctx)
        one_sided = not (self.maybe(left) and self.maybe(right))
        if ctx != "exact" and acts_as is exp.EQ and one_sided:
            return self._children(node)
        return op(this=self.marked(left), expression=self.marked(right))

    def _text(self, node: exp.Expression) -> bool:
        return self.maybe(node) or self.is_text(node) or isinstance(node, exp.Null)

    def _in(self, node: exp.Expression, ctx: Context) -> exp.Expression:
        prefix = isinstance(node, InfaPrefixIn)
        subject = node.expressions[0] if prefix else node.this
        items = node.expressions[1:] if prefix else node.expressions
        if not (self.maybe(subject) or any(self.maybe(i) for i in items)):
            return self._children(node)
        if ctx == "pos" and not any(self.maybe(i) for i in items):
            return self._children(node)
        out = node.copy()
        if prefix:
            out.set("expressions", [self.marked(e) for e in node.expressions])
        else:
            out.set("this", self.marked(subject))
            out.set("expressions", [self.marked(i) for i in items])
        return out

    def _chain(self, node: exp.Expression, ctx: Context) -> exp.Expression:
        """AND / OR. ``ISNULL(X) OR X = ''`` needs no difference between '' and NULL.

        The same holds for ``NOT ISNULL(X) AND X != ''``. Both tests are then plain NULL tests.
        """
        wants = isinstance(node, exp.Or)
        atoms = _atoms(node, type(node))
        nulls: dict[str, exp.Expression] = {}
        empties: list[tuple[exp.Expression, exp.Expression]] = []
        for atom in atoms:
            test, sense = _strip_not(atom)
            if _name(test) == "ISNULL" and len(test.expressions) == 1 and sense == wants:
                nulls[_unwrap(test.expressions[0]).sql().lower()] = test
            elif (hit := _emptiness_test(test)) is not None and (hit[1] == sense) == wants:
                empties.append((test, hit[0]))
        for test, text in empties:
            own = _unwrap(text).sql().lower()
            roots = self.roots(text)
            if own in nulls or roots <= set(nulls):
                self.settled.add(id(test))
                self.settled |= {id(nulls[k]) for k in {own, *roots} & set(nulls)}
        left, right = self.condition(node.this, ctx), self.condition(node.expression, ctx)
        return left if left == right else type(node)(this=left, expression=right)


def _mark() -> exp.Expression:
    return exp.Chr(expressions=[exp.Literal.number(0)])


def _is_null(node: exp.Expression) -> exp.Expression:
    return exp.Anonymous(this="ISNULL", expressions=[node])


def _join(op: type[exp.Expression], parts: list[exp.Expression]) -> exp.Expression:
    unique = list({p.sql(): p for p in parts}.values())
    out = unique[0]
    for part in unique[1:]:
        out = op(this=out, expression=part)
    return exp.Paren(this=out) if len(unique) > 1 else out


def _atoms(node: exp.Expression, chain: type[exp.Expression]) -> list[exp.Expression]:
    inner = _unwrap(node)
    if type(inner) is chain:
        return [*_atoms(inner.this, chain), *_atoms(inner.expression, chain)]
    return [inner]


def _strip_not(node: exp.Expression) -> tuple[exp.Expression, bool]:
    sense = True
    node = _unwrap(node)
    while isinstance(node, exp.Not):
        node, sense = _unwrap(node.this), not sense
    return node, sense


def _emptiness_test(node: exp.Expression) -> tuple[exp.Expression, bool] | None:
    """Return (text, True) for ``text = ''`` and (text, False) for ``text != ''``."""
    if _name(node) == "IS_SPACES" and len(node.expressions) == 1:
        return node.expressions[0], True
    if type(node) not in _NEGATED:
        return None
    left, right, op = _unwrap(node.this), _unwrap(node.expression), type(node)
    if _is_empty_literal(left) or isinstance(right, exp.Length):
        left, right, op = right, left, _MIRRORED[op]
    if isinstance(left, exp.Length):
        if _int(right) == 0 and op in (exp.EQ, exp.LTE):
            return left.this, True
        if (_int(right) == 0 and op in (exp.GT, exp.NEQ)) or (_int(right) == 1 and op is exp.GTE):
            return left.this, False
        return None
    if _is_empty_literal(right) and op in (exp.EQ, exp.NEQ):
        return left, op is exp.EQ
    return None


def _matches_empty(args: list[exp.Expression]) -> bool:
    pattern = args[0] if args else None
    if not (isinstance(pattern, exp.Literal) and pattern.is_string):
        return True
    try:
        return re.fullmatch(pattern.this, "") is not None
    except re.error:
        return True


def _is_condition(node: exp.Expression) -> bool:
    return (
        type(node) in _NEGATED
        or isinstance(node, (exp.And, exp.Or, exp.Not, exp.In, InfaPrefixIn))
        or _name(node) in ("ISNULL", "IS_SPACES", "IS_NUMBER", "REG_MATCH")
    )


def rewrite_empty_strings(
    tree: exp.Expression,
    *,
    opaque: Callable[[exp.Column], bool],
    never_null: Callable[[exp.Column], bool],
    is_text: Callable[[exp.Expression], bool],
    is_condition: bool = False,
) -> exp.Expression:
    """Return the Informatica tree with tests that tell '' from NULL on Oracle.

    is_condition: the tree is a filter, where NULL acts like FALSE.
    """
    rewriter = _Rewriter(opaque=opaque, never_null=never_null, is_text=is_text)
    return rewriter.condition(tree, "pos") if is_condition else rewriter.value(tree)
