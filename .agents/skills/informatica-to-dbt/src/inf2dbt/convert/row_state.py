"""Plan window-function rewrites for LOCAL VARIABLE ports that keep state across rows.

PowerCenter evaluates the variable ports of an Expression top to bottom for each row and keeps
their values for the next row. SQL has no such order, so this module only runs when a reviewer
recorded the input row order in ``overrides.yml`` ``row_order``. It rewrites these shapes:

- a read of a variable declared later (its previous-row value): ``lag``;
- a counter ``IIF(ISNULL(v) OR v = 0, n, v + n)``: ``row_number``;
- the same counter with a start that is an expression, such as ``MAX_KEY + 1``: the first row
  with a start that is not NULL or 0 starts it, and later rows count on from there;
- an ``IIF``/``DECODE`` tree whose leaves set the variable, keep it, or add to it: every row that
  sets the variable starts an island, and later rows of the island carry or add to its value.

Everything else raises RowStateError, and the caller blocks the port as before.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from inf2dbt.models.ir import NodeIR, PortIR

_IDENT_RE = re.compile(r"\$*[A-Za-z_][\w$#]*")
_STRING_OR_COMMENT_RE = re.compile(r"('(?:''|[^'])*')|--[^\n]*|//[^\n]*")
_INT_RE = re.compile(r"\d+")
_EXACT_TYPES = frozenset(
    {"decimal", "integer", "small integer", "bigint", "number", "number(p,s)", "numeric"}
)
# Whole numbers add exactly in floating point too; other amounts could round differently.
_NUMERIC_TYPES = _EXACT_TYPES | {"double", "real", "float"}
_CMP_OPS = ("!=", "<>", "^=", "=")


class RowStateError(ValueError):
    """The variable does not have a shape this module can rewrite."""


@dataclass(frozen=True)
class LagItem:
    """The previous-row value of ``port``, readable as ``symbol``."""

    symbol: str
    port: PortIR


@dataclass(frozen=True)
class CounterItem:
    """``start, start + step, ...`` over all input rows."""

    port: PortIR
    start: int
    step: int

    @property
    def symbol(self) -> str:
        return self.port.name


@dataclass(frozen=True)
class StartedCounterItem:
    """``start`` on the first row where it is not NULL or 0, then ``+ step`` on every row."""

    port: PortIR
    start: str
    step: int

    @property
    def symbol(self) -> str:
        return self.port.name


@dataclass(frozen=True)
class CarryItem:
    """Informatica expressions for: does this row set the port, to what, and what does it add."""

    port: PortIR
    is_set: str
    set_value: str
    added: str
    adds: bool

    @property
    def symbol(self) -> str:
        return self.port.name

    @property
    def never_set(self) -> bool:
        """True for a plain running total: no row starts it again."""
        return all(_unwrap(leaf) == "0" for leaf in _result_leaves(self.is_set))

    @property
    def set_to_null(self) -> bool:
        """True when a row that sets the variable can only set it to NULL.

        Such a column would be an untyped NULL, which Oracle refuses to add to a number.
        """
        return all(_unwrap(leaf).upper() == "NULL" for leaf in _result_leaves(self.set_value))


StateItem = LagItem | CounterItem | StartedCounterItem | CarryItem


@dataclass(frozen=True)
class RowStatePlan:
    """``stages`` hold items that can be computed together; ``ports`` are the rewritten variables.

    ``ports`` maps each LOCAL VARIABLE that stays inline to its rewritten expression.
    ``available[i]`` lists the inline variables that stage i may read.
    """

    stages: list[list[StateItem]]
    ports: dict[str, str]
    available: list[set[str]]


def strip_comments(expr: str) -> str:
    return _STRING_OR_COMMENT_RE.sub(lambda m: m.group(1) or " ", expr).strip()


def _idents(expr: str) -> set[str]:
    bare = _STRING_OR_COMMENT_RE.sub(" ", expr)
    return {m.group(0).lower() for m in _IDENT_RE.finditer(bare)}


def _rename(expr: str, names: dict[str, str]) -> str:
    out: list[str] = []
    last = 0
    for m in _STRING_OR_COMMENT_RE.finditer(expr):
        out += [_rename_bare(expr[last : m.start()], names), m.group(0)]
        last = m.end()
    out.append(_rename_bare(expr[last:], names))
    return "".join(out)


def _rename_bare(text: str, names: dict[str, str]) -> str:
    return _IDENT_RE.sub(lambda m: names.get(m.group(0).lower(), m.group(0)), text)


def _split_top_level(text: str) -> list[str]:
    """Split at commas outside parentheses and string literals."""
    parts: list[str] = []
    depth = start = i = 0
    while i < len(text):
        ch = text[i]
        if ch == "'":
            m = _STRING_OR_COMMENT_RE.match(text, i)
            if m is None:
                raise RowStateError("unterminated string literal")
            i = m.end()
            continue
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth < 0:
                raise RowStateError("unbalanced parentheses")
        elif ch == "," and depth == 0:
            parts.append(text[start:i].strip())
            start = i + 1
        i += 1
    if depth:
        raise RowStateError("unbalanced parentheses")
    parts.append(text[start:].strip())
    return parts


def _enclosed(text: str) -> str | None:
    """Return the inside of text when one pair of parentheses wraps all of it."""
    if not (text.startswith("(") and text.endswith(")")):
        return None
    inner = text[1:-1]
    try:
        _split_top_level(inner)
    except RowStateError:
        return None
    return inner.strip()


def _unwrap(text: str) -> str:
    text = text.strip()
    while (inner := _enclosed(text)) is not None:
        text = inner
    return text


def _call(text: str) -> tuple[str, list[str]] | None:
    """Return (name, arguments) when the whole text is one IIF or DECODE call."""
    m = re.match(r"(IIF|DECODE)\s*(?=\()", text, re.IGNORECASE)
    if m is None:
        return None
    inner = _enclosed(text[m.end() :].strip())
    return None if inner is None else (m.group(1).upper(), _split_top_level(inner))


@dataclass(frozen=True)
class _Leaf:
    is_set: str
    value: str
    added: str


def _map_leaves(expr: str, port: PortIR, exact_inputs: dict[str, PortIR]) -> _Leaf:
    """Rewrite an expression that reads its own port into set/value/added expressions."""
    text = _unwrap(expr)
    me = port.name.lower()
    if me not in _idents(text):
        return _Leaf("1", text, "0")
    if text.lower() == me:
        return _Leaf("0", "NULL", "0")
    call = _call(text)
    if call is None:
        return _Leaf("0", "NULL", _increment(text, port, exact_inputs))
    name, args = call
    if name == "IIF":
        if len(args) != 3:
            raise RowStateError("IIF without a value for the false case")
        tests, results = [0], [1, 2]
    else:
        if len(args) < 3:
            raise RowStateError("DECODE with fewer than 3 arguments")
        results = [i for i in range(2, len(args), 2)]
        if len(args) % 2 == 0:
            results.append(len(args) - 1)
        tests = [i for i in range(len(args)) if i not in results]
    if any(me in _idents(args[i]) for i in tests):
        raise RowStateError("a condition reads the variable's own previous value")
    leaves = {i: _map_leaves(args[i], port, exact_inputs) for i in results}

    def _build(attr: str, missing_default: str) -> str:
        out = [getattr(leaves[i], attr) if i in leaves else args[i] for i in range(len(args))]
        if name == "DECODE" and len(args) % 2 == 1:
            out.append(missing_default)
        return f"{name}({', '.join(out)})"

    # DECODE without a default gives NULL, which sets the variable.
    return _Leaf(_build("is_set", "1"), _build("value", "NULL"), _build("added", "0"))


def _increment(text: str, port: PortIR, exact_inputs: dict[str, PortIR]) -> str:
    """Return e for ``v + e``, ``v - e`` or ``e + v`` when adding e is exact."""
    me = re.escape(port.name)
    operand = r"(\d+|[A-Za-z_][\w$#]*)"
    m = re.fullmatch(rf"{me}\s*([+-])\s*{operand}", text, re.IGNORECASE)
    sign, amount = (m.group(1), m.group(2)) if m else ("+", "")
    if m is None:
        m = re.fullmatch(rf"{operand}\s*\+\s*{me}", text, re.IGNORECASE)
        amount = m.group(1) if m else ""
    datatype = port.datatype.strip().lower()
    if m is None or datatype not in _NUMERIC_TYPES:
        raise RowStateError(f"'{text[:80]}' does not set, keep or add to the variable")
    if not _INT_RE.fullmatch(amount):
        added = exact_inputs.get(amount.lower())
        if (
            added is None
            or datatype not in _EXACT_TYPES
            or (added.scale or 0) > (port.scale or 0)
        ):
            raise RowStateError(
                f"'{text[:80]}' adds something other than a whole number or an exact numeric "
                "input port that fits the variable's scale"
            )
    return amount if sign == "+" else f"(0 - {amount})"


def _counter(expr: str, port: PortIR) -> CounterItem | StartedCounterItem | None:
    """Match ``IIF(ISNULL(v) OR v = 0, n, v + n)``; v starts at 0, so row k gets n * k.

    The start may differ from the step because the first test holds only on the first row.
    """
    call = _call(_unwrap(expr))
    if call is None or call[0] != "IIF" or len(call[1]) != 3:
        return None
    if port.datatype.strip().lower() not in _NUMERIC_TYPES:
        return None
    me = port.name.lower()
    test, start, nxt = (re.sub(r"\s+", " ", _unwrap(a)).strip().lower() for a in call[1])
    terms = {_unwrap(t).replace(" ", "") for t in re.split(r"\bor\b", test)}
    if not terms <= {f"isnull({me})", f"{me}=0"} or f"{me}=0" not in terms:
        return None
    step = re.fullmatch(rf"{re.escape(me)} ?\+ ?(\d+)", nxt)
    if step is None or int(step.group(1)) < 1:
        return None
    if _INT_RE.fullmatch(start):
        return CounterItem(port, int(start), int(step.group(1))) if int(start) >= 1 else None
    if len(terms) != 2 or me in _idents(start):
        # Without ISNULL a NULL start would stay NULL instead of starting again.
        return None
    return StartedCounterItem(port, call[1][1], int(step.group(1)))


def _use_original(variables: list[PortIR]) -> list[PortIR]:
    """Replace reads of a plain copy's previous value with the variable it copies.

    ``v_PREV = v`` declared after ``v`` holds, until its own turn, what ``v`` had on the previous
    row. Up to and including ``v``, reading either one gives the same value.
    """
    out = list(variables)
    index = {p.name.lower(): i for i, p in enumerate(variables)}
    for j, copy in enumerate(variables):
        i = index.get(strip_comments(copy.expression or "").lower(), j)
        if i >= j:
            continue
        original = variables[i]
        same_type = (copy.datatype, copy.precision, copy.scale) == (
            original.datatype,
            original.precision,
            original.scale,
        )
        if not same_type:
            continue
        for k in range(i + 1):
            text = strip_comments(out[k].expression or "")
            if copy.name.lower() in _idents(text):
                text = _rename(text, {copy.name.lower(): original.name})
                out[k] = out[k].model_copy(update={"expression": text})
    return out


def plan_row_state(node: NodeIR, *, oracle: bool = False) -> RowStatePlan:
    """Plan the rewrite of every stateful LOCAL VARIABLE of an Expression."""
    variables = [p for p in node.ports if p.port_type == "LOCAL VARIABLE"]
    index = {p.name.lower(): i for i, p in enumerate(variables)}
    exact_inputs = {
        p.name.lower(): p
        for p in node.ports
        if p.port_type in ("INPUT", "INPUT/OUTPUT")
        and p.datatype.strip().lower() in _EXACT_TYPES
        and not (p.default_value or "").strip()
    }
    taken = {p.name.lower() for p in node.ports}
    if len(index) != len(variables):
        raise RowStateError("two variable ports have the same name")
    variables = _use_original(variables)

    lags: dict[str, LagItem] = {}
    carries: dict[str, CounterItem | StartedCounterItem | CarryItem] = {}
    exprs: dict[str, str] = {}
    needs: dict[str, set[str]] = {}
    for i, port in enumerate(variables):
        me = port.name.lower()
        expr = strip_comments(port.expression or "NULL")
        renames: dict[str, str] = {}
        for ref in sorted(_idents(expr)):
            if index.get(ref, -1) > i:
                if ref not in lags:
                    symbol = f"inf_prev_{len(lags) + 1}"
                    if symbol in taken:
                        raise RowStateError(f"port name {symbol} is reserved")
                    lags[ref] = LagItem(symbol, variables[index[ref]])
                renames[ref] = lags[ref].symbol
        expr = _rename(expr, renames)
        refs = _idents(expr)
        needs[me] = {r for r in refs if r in index and r != me} | {
            lags[r].symbol for r in renames
        }
        if me in refs:
            counter = _counter(expr, port)
            if counter is not None:
                carries[me] = counter
            else:
                try:
                    leaf = _map_leaves(expr, port, exact_inputs)
                except RowStateError as exc:
                    raise RowStateError(f"LOCAL VARIABLE '{port.name}': {exc}") from None
                carries[me] = CarryItem(
                    port, leaf.is_set, leaf.value, leaf.added, adds=not _is_zero(leaf.added)
                )
        else:
            exprs[port.name] = expr
    for ref, lag in lags.items():
        needs[lag.symbol] = {ref}

    if oracle:
        _refuse_visible_empty_strings(node, exprs, lags, carries)
    else:
        _refuse_booleans(variables, {*lags, *carries}, exprs, carries)

    items: dict[str, StateItem] = {**{lag.symbol: lag for lag in lags.values()}, **carries}
    stages: list[list[StateItem]] = []
    available: list[set[str]] = []
    done: set[str] = set()
    while len(done) < len(items):
        ready_inline = _closure(needs, items, done)
        ready = [
            item
            for name, item in items.items()
            if name not in done and needs[name] <= ready_inline | done
        ]
        if not ready:
            raise RowStateError(
                "variables read each other's current and previous values in a circle"
            )
        stages.append(ready)
        available.append(ready_inline)
        done |= {item.symbol.lower() for item in ready}
    return RowStatePlan(stages=stages, ports=exprs, available=available)


def _closure(needs: dict[str, set[str]], items: dict[str, StateItem], done: set[str]) -> set[str]:
    """Return the inline variables whose inputs are all computed."""
    known: set[str] = set()
    while True:
        more = {
            n for n in needs if n not in items and n not in known and needs[n] <= known | done
        }
        if not more:
            return known
        known |= more


def _is_zero(added: str) -> bool:
    """True when no leaf adds anything (every leaf of the ``added`` tree is 0)."""
    text = _unwrap(added)
    if text == "0":
        return True
    call = _call(text)
    if call is None:
        return False
    name, args = call
    results = args[1:] if name == "IIF" else [*args[2:-1:2], args[-1]]
    return all(_is_zero(r) for r in results)


def _refuse_booleans(
    variables: list[PortIR],
    stored: set[str],
    exprs: dict[str, str],
    carries: dict[str, CounterItem | StartedCounterItem | CarryItem],
) -> None:
    """Outside Oracle, TRUE/FALSE are SQL booleans, which cannot follow the initial value 0."""
    for port in variables:
        me = port.name.lower()
        if me not in stored:
            continue
        carry = carries.get(me)
        text = carry.set_value if isinstance(carry, CarryItem) else exprs.get(port.name, "")
        if any(_unwrap(leaf).lower() in ("true", "false") for leaf in _result_leaves(text)):
            raise RowStateError(f"LOCAL VARIABLE '{port.name}' keeps TRUE/FALSE across rows")


def _result_leaves(expr: str) -> list[str]:
    text = _unwrap(expr)
    call = _call(text)
    if call is None:
        return [text]
    name, args = call
    results = args[1:] if name == "IIF" else args[2::2] + ([args[-1]] if len(args) % 2 == 0 else [])
    return [leaf for r in results for leaf in _result_leaves(r)]


def _refuse_visible_empty_strings(
    node: NodeIR,
    exprs: dict[str, str],
    lags: dict[str, LagItem],
    carries: dict[str, CounterItem | StartedCounterItem | CarryItem],
) -> None:
    """Oracle stores '' as NULL, so refuse where the initial '' of a string could be told apart.

    A previous-row value may be compared (the caller uses a value no column holds), and a kept
    value may be written out (Oracle stores the '' as NULL anyway). Other uses are refused.
    """
    texts = [*exprs.values()]
    for carry in carries.values():
        if isinstance(carry, CarryItem):
            texts += [carry.is_set, carry.set_value, carry.added]
    outputs = [
        strip_comments(p.expression or "")
        for p in node.ports
        if p.port_type not in ("LOCAL VARIABLE", "INPUT")
    ]
    for lag in lags.values():
        if is_string_port(lag.port) and not all(_only_compared(t, lag.symbol) for t in texts):
            raise RowStateError(
                f"the previous value of '{lag.port.name}' is used outside a comparison, and "
                "Oracle cannot hold its initial empty string"
            )
        ops = "|".join(re.escape(op) for op in _CMP_OPS)
        empty = rf"\b{lag.symbol}\s*(?:{ops})\s*''(?!')|(?<!')''\s*(?:{ops})\s*{lag.symbol}\b"
        if any(re.search(empty, t, re.IGNORECASE) for t in texts):
            raise RowStateError(
                f"the previous value of '{lag.port.name}' is compared with '', and Oracle "
                "stores an empty string as NULL"
            )
    for name, item in carries.items():
        if not is_string_port(item.port):
            continue
        uses = [t for t in [*texts, *outputs] if name in _idents(t)]
        if name in lags or any(_unwrap(t).lower() != name for t in uses):
            raise RowStateError(
                f"LOCAL VARIABLE '{item.port.name}' is used in another expression, and Oracle "
                "cannot hold its initial empty string"
            )


def is_string_port(port: PortIR) -> bool:
    return port.datatype.strip().lower() in ("string", "nstring", "text", "ntext")


def _only_compared(expr: str, symbol: str) -> bool:
    """True when each use of symbol is one whole side of ``=`` or ``!=``."""
    bare = _STRING_OR_COMMENT_RE.sub("''", expr)
    ident = r"[\w$#]+|''"
    ops = "|".join(re.escape(op) for op in _CMP_OPS)
    edge_l, edge_r = r"(?:^|[(,]|\band\b|\bor\b|\bnot\b)\s*", r"\s*(?:$|[),]|\band\b|\bor\b)"
    pattern = re.compile(
        rf"{edge_l}(?:{symbol}\s*(?:{ops})\s*(?:{ident})|(?:{ident})\s*(?:{ops})\s*{symbol})"
        rf"(?={edge_r})",
        re.IGNORECASE,
    )
    total = len(re.findall(rf"\b{symbol}\b", bare, re.IGNORECASE))
    return len(pattern.findall(bare)) == total
