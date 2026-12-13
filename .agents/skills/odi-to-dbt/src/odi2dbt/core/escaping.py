"""Escape untrusted export text for the one file position it is written into.

Names, descriptions, expressions, literals and SQL from an ETL export are untrusted input.
They can contain line breaks, quotes, comment markers, Jinja delimiters or Python code.
The generated files run with production credentials: Airflow imports every DAG file and
renders templated operator fields (op_kwargs, op_args, bash_command, a FileSensor filepath)
as Jinja, and dbt renders every model, snapshot, macro and nearly every YAML value (vars too)
as Jinja before it runs it.
So every export string goes through the one function below that matches its destination:

| Destination in a generated file                         | Function        |
| ------------------------------------------------------- | --------------- |
| Python string literal                                   | `py_str`        |
| Python literal of plain data (str, int, list, dict)     | `py_literal`    |
| Python literal in an Airflow templated operator field   | `airflow_literal` |
| one-line `#` comment (Python, YAML, shell)              | `hash_comment`  |
| one-line `--` comment in a dbt SQL file                 | `sql_comment`   |
| body of a Jinja comment `{# ... #}`                     | `jinja_comment` |
| SQL text that dbt renders (literals, overrides)         | `jinja_text`    |
| Jinja string literal inside `{{ ... }}` or `{% ... %}`  | `jinja_str`     |
| YAML scalar that dbt renders (models, sources, vars)    | `dbt_yaml_str`  |
| YAML value (str, list, dict, ...) that dbt renders      | `dbt_yaml_value`|
| YAML scalar that nothing renders (offload manifests)    | `yaml_str`      |
| YAML value that nothing renders                         | `yaml_value`    |

`indent_sql` indents generated SQL that holds such text: a line break inside a quoted SQL
literal or identifier is part of the value, so it gets no indent.

`jinja_text` writes the `{` of each Jinja opener as `{% raw %}{{% endraw %}`, which dbt renders
back to `{`, so dbt prints the export text literally (proven by a real `dbt compile` in the
tests). The marker has no quote, so it also stays inside a quoted SQL literal, a quoted SQL
identifier or a YAML string when a SQL or YAML parser reads the file before dbt renders it.
The generator never writes that marker for its own Jinja, so `has_escaped_jinja` tells the
converter that export text with Jinja delimiters reached a file: the mapping is then blocked
for review.

Keep the copies in step: this file is identical in both skills
(`.github/scripts/check_shared_files.py`).
"""

from __future__ import annotations

import ast
import math
import re
from typing import Any

ESCAPED_JINJA_OPEN = "{% raw %}{{% endraw %}"
_JINJA_OPEN_RE = re.compile(r"\{(?=[{%#]|\Z)")
# PEP 263: a comment on line 1 or 2 that matches this sets the source encoding of a Python
# file. A name like "x coding: utf-7" would make Python decode "+AAo-" as a line break.
_CODING_COOKIE_RE = re.compile(r"coding([:=])")
_SPACES_RE = re.compile(r"\s+")
_YAML_PLAIN_RE = re.compile(r"[A-Za-z_](?:[A-Za-z0-9_. ]*[A-Za-z0-9_])?(?:\(\d+(?:, ?\d+)*\))?")
_YAML_RESERVED_WORDS = frozenset(
    {"y", "n", "yes", "no", "true", "false", "on", "off", "null", "nan", "inf"}
)
_YAML_NAMED_ESCAPES = {
    "\\": "\\\\",
    '"': '\\"',
    "\0": "\\0",
    "\a": "\\a",
    "\b": "\\b",
    "\t": "\\t",
    "\n": "\\n",
    "\v": "\\v",
    "\f": "\\f",
    "\r": "\\r",
    "\x1b": "\\e",
}


def _visible(ch: str) -> str:
    code = ord(ch)
    if code <= 0xFF:
        return f"\\x{code:02x}"
    if code <= 0xFFFF:
        return f"\\u{code:04x}"
    return f"\\U{code:08x}"


def one_line(text: Any) -> str:
    """Return `text` on one line with only printable characters.

    Each run of whitespace (line breaks included) becomes one space; any other character that
    is not printable (control, format such as bidi overrides, unassigned) becomes a visible
    backslash escape. The result cannot end a comment or start a new line in any language.
    """
    collapsed = _SPACES_RE.sub(" ", str(text)).strip()
    return "".join(ch if ch.isprintable() else _visible(ch) for ch in collapsed)


def is_one_line(text: Any) -> bool:
    """True when `text` has only printable characters: no line break, control or format."""
    return str(text).isprintable()


def hash_comment(text: Any) -> str:
    """Text for a one-line `#` comment in Python, YAML or shell.

    Also breaks the PEP 263 coding cookie (`coding:` / `coding=`), which on line 1 or 2 of a
    Python file would change how Python decodes the rest of the file.
    """
    return _CODING_COOKIE_RE.sub(r"coding \1", one_line(text))


def jinja_text(text: Any) -> str:
    """Text that dbt renders as Jinja (SQL string literals, SQL overrides, YAML values).

    Every `{` that would open `{{`, `{%` or `{#` (or that ends the text) is written as
    `{% raw %}{{% endraw %}`, so dbt renders the original text and runs none of it. Like any
    text dbt renders, line breaks come out as line feeds. Do not place the result right after
    a `{` of other text.
    """
    return _JINJA_OPEN_RE.sub(lambda _m: ESCAPED_JINJA_OPEN, str(text))


def unescape_jinja_text(text: str) -> str:
    """Invert `jinja_text`: every marker it wrote, and only those, becomes `{` again."""
    return text.replace(ESCAPED_JINJA_OPEN, "{")


def has_escaped_jinja(text: str) -> bool:
    """True when `text` holds export text that had Jinja delimiters (see `jinja_text`)."""
    return ESCAPED_JINJA_OPEN in text


def sql_comment(text: Any) -> str:
    """Text for a one-line `--` comment in a dbt SQL file (dbt renders comments as Jinja)."""
    return jinja_text(one_line(text).replace("*/", "* /"))


def jinja_comment(text: Any) -> str:
    """Text for the body of a Jinja comment `{# ... #}`: one line that cannot close it."""
    return one_line(text).replace("#}", "# }")


def jinja_str(text: Any) -> str:
    """A Jinja string literal for use inside `{{ ... }}` or `{% ... %}`.

    ASCII only, with `{`, `}`, `%` and `#` written as escapes, so no Jinja or dbt scanner
    can see a delimiter in it. Jinja decodes the escapes back to the original text.
    """
    literal = ascii(str(text))
    return (
        literal.replace("{", "\\x7b")
        .replace("}", "\\x7d")
        .replace("%", "\\x25")
        .replace("#", "\\x23")
    )


def py_str(text: Any) -> str:
    """A Python string literal for `text` (repr: quotes, backslashes, line breaks escaped)."""
    return str.__repr__(str(text))


def _check_plain_data(value: Any, path: str) -> None:
    if value is None or isinstance(value, (bool, int, str)):
        return
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"{path}: {value!r} has no Python literal")
        return
    if isinstance(value, (list, tuple)):
        for idx, item in enumerate(value):
            _check_plain_data(item, f"{path}[{idx}]")
        return
    if isinstance(value, dict):
        for key, item in value.items():
            _check_plain_data(key, f"{path} key")
            _check_plain_data(item, f"{path}[{key!r}]")
        return
    raise TypeError(f"{path}: {type(value).__name__} is not plain data")


def py_literal(value: Any) -> str:
    """A Python literal for plain data (None, bool, int, float, str, list, tuple, dict).

    Raises TypeError or ValueError for anything else, and checks that the result reads back
    as the same value, so the literal can never hold code.
    """
    _check_plain_data(value, "value")
    literal = repr(value)
    if ast.literal_eval(literal) != value:
        raise ValueError(f"repr of {type(value).__name__} does not read back as the same value")
    return literal


def _map_strings(value: Any, func: Any) -> Any:
    if isinstance(value, str):
        return func(value)
    if isinstance(value, list):
        return [_map_strings(item, func) for item in value]
    if isinstance(value, tuple):
        return tuple(_map_strings(item, func) for item in value)
    if isinstance(value, dict):
        return {key: _map_strings(item, func) for key, item in value.items()}
    return value


def airflow_literal(value: Any) -> str:
    """A Python literal for plain data that Airflow renders as Jinja at task run time.

    Airflow renders every string in a templated operator field (PythonOperator op_kwargs and
    op_args, BashOperator bash_command, FileSensor filepath), nested ones too. Each string
    value goes through `jinja_text` first, so the callable gets the original text back and
    no export text runs as a template (`{{ conn.x.password }}`, `{{ var.value.y }}`).
    """
    return py_literal(_map_strings(value, jinja_text))


def yaml_str(text: Any, *, plain_if_safe: bool = False) -> str:
    """A YAML scalar that loads back as exactly `text` (for YAML nothing renders as Jinja).

    Double-quoted with every character that could end the scalar, break the line or be
    rejected by a loader written as an escape. With `plain_if_safe`, an identifier-like word
    that loads as a string is written without quotes.
    """
    value = str(text)
    if (
        plain_if_safe
        and _YAML_PLAIN_RE.fullmatch(value)
        and value.lower() not in _YAML_RESERVED_WORDS
    ):
        return value
    out = ['"']
    for ch in value:
        named = _YAML_NAMED_ESCAPES.get(ch)
        if named is not None:
            out.append(named)
        elif not ch.isprintable():
            out.append(_visible(ch))
        else:
            out.append(ch)
    out.append('"')
    return "".join(out)


def dbt_yaml_str(text: Any, *, plain_if_safe: bool = False) -> str:
    """A YAML scalar in a dbt file: dbt renders it as Jinja and gets back exactly `text`."""
    return yaml_str(jinja_text(text), plain_if_safe=plain_if_safe)


def _flow_yaml(value: Any, scalar: Any) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"{value!r} has no portable YAML form")
        return repr(value)
    if isinstance(value, str):
        return scalar(value)
    if isinstance(value, (list, tuple)):
        return "[" + ", ".join(_flow_yaml(item, scalar) for item in value) + "]"
    if isinstance(value, dict):
        pairs = (f"{scalar(str(k))}: {_flow_yaml(v, scalar)}" for k, v in value.items())
        return "{" + ", ".join(pairs) + "}"
    raise TypeError(f"{type(value).__name__} is not plain data")


def yaml_value(value: Any) -> str:
    """Flow-style YAML for plain data that nothing renders; strings go through yaml_str."""
    return _flow_yaml(value, yaml_str)


def dbt_yaml_value(value: Any) -> str:
    """Flow-style YAML for plain data in a dbt file; strings go through dbt_yaml_str."""
    return _flow_yaml(value, dbt_yaml_str)


_JINJA_CLOSERS = {"{{": "}}", "{%": "%}", "{#": "#}"}
_LINE_START_RE = re.compile(r"\n(?=[^\n])")


def indent_sql(sql: str, prefix: str = "    ", *, first: bool = True) -> str:
    """Indent the lines of generated SQL, but never a line inside a quoted literal.

    Like Jinja's `indent(width, first)`, without its two faults for SQL: it adds `prefix`
    after a line break inside '...' or "..." (export text, so the value would change), and it
    splits on every Unicode line boundary (\x0b, \x85, \u2028, ...), not only on "\n".
    Empty lines get no prefix. Generator Jinja tags (`{{ }}`, `{% %}`, `{# #}`) are opaque:
    quotes in them do not open or close a SQL literal. Export text in the SQL is escaped
    (jinja_text), so every Jinja tag in it is the generator's own or an escape.
    """
    out: list[str] = []
    quote: str | None = None
    closer: str | None = None
    i, n = 0, len(sql)

    def newline() -> None:
        out.append("\n")
        if i + 1 < n and sql[i + 1] != "\n":
            out.append(prefix)

    while i < n:
        ch = sql[i]
        if closer is not None:
            if sql.startswith(closer, i):
                out.append(closer)
                i += 2
                closer = None
                continue
            if ch == "\n" and quote is None:
                newline()
            else:
                out.append(ch)
            i += 1
            continue
        pair = sql[i : i + 2]
        if pair in _JINJA_CLOSERS:
            closer = _JINJA_CLOSERS[pair]
            out.append(pair)
            i += 2
            continue
        if quote is not None:
            out.append(ch)
            if ch == quote:
                if sql.startswith(quote, i + 1):
                    out.append(quote)
                    i += 1
                else:
                    quote = None
        elif ch in "'\"":
            quote = ch
            out.append(ch)
        elif pair == "--":
            end = sql.find("\n", i)
            end = n if end < 0 else end
            out.append(sql[i:end])
            i = end
            continue
        elif pair == "/*":
            end = sql.find("*/", i + 2)
            end = n if end < 0 else end + 2
            out.append(_LINE_START_RE.sub(lambda _m: "\n" + prefix, sql[i:end]))
            i = end
            continue
        elif ch == "\n":
            newline()
        else:
            out.append(ch)
        i += 1
    body = "".join(out)
    return prefix + body if first else body
