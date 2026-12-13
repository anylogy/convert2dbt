from __future__ import annotations

import ast
import random
import re

import jinja2.sandbox
import pytest
import yaml

from inf2dbt.core import escaping

_EDGE_CASES = [
    "",
    "a",
    "{",
    "{{",
    "{{{",
    "{%",
    "{#",
    "#}",
    "x{",
    "{'{'}",
    "{{ cycler.__init__.__globals__.os.system('id') }}",
    "{% set x = 1 %}{# c #}",
    "a'b\"c\\d",
    "line\nbreak\r\n\x0b\x0c\x85  end",
    "-- */ /* # %} }} {%- raw %}{% endraw %}",
    "coding: utf-7 +AAo-",
    "\u202e rtl \x00 nul \x7f del \ufeff bom",
    "tab\tx",
    "y",
    "no",
    "null",
    "1.5",
    "퟿\U0001f600",
    "\\",
    "\r",
    "a\r",
    "\n",
]
_ALPHABET = [*"{}%#-*/'\"\\\n\r :ab", "\x85", "\x00", " ", "\xe9"]


def _samples() -> list[str]:
    rnd = random.Random(76)
    out = list(_EDGE_CASES)
    for _ in range(1500):
        out.append("".join(rnd.choice(_ALPHABET) for _ in range(rnd.randint(0, 14))))
    return out


SAMPLES = _samples()
# dbt and Airflow render with Jinja, which reads every line break as "\n".
_ENV = jinja2.sandbox.ImmutableSandboxedEnvironment(keep_trailing_newline=True)


def _jinja_newlines(text: str) -> str:
    return text.replace("\r\n", "\n").replace("\r", "\n")


def _render(text: str) -> str:
    return _ENV.from_string(text).render()


@pytest.mark.parametrize("chunk", range(0, len(SAMPLES), 250))
def test_dbt_and_airflow_destinations_render_back_to_the_text(chunk: int) -> None:
    for s in SAMPLES[chunk : chunk + 250]:
        assert _render(escaping.jinja_text(s)) == _jinja_newlines(s), repr(s)
        assert escaping.unescape_jinja_text(escaping.jinja_text(s)) == s, repr(s)
        assert _render("{{ " + escaping.jinja_str(s) + " }}") == s, repr(s)
        assert not set("{}%#") & set(escaping.jinja_str(s)), repr(s)
        loaded = yaml.safe_load("k: " + escaping.dbt_yaml_str(s))["k"]
        assert _render(loaded) == _jinja_newlines(s), repr(s)
        loaded = yaml.safe_load("k: " + escaping.dbt_yaml_value([s, {s: s}]))["k"]
        assert [_render(loaded[0]), _render(next(iter(loaded[1].values())))] == [
            _jinja_newlines(s)
        ] * 2


@pytest.mark.parametrize("chunk", range(0, len(SAMPLES), 250))
def test_python_and_plain_yaml_destinations_load_back_to_the_text(chunk: int) -> None:
    for s in SAMPLES[chunk : chunk + 250]:
        assert ast.literal_eval(escaping.py_str(s)) == s, repr(s)
        data = {"k": [s, 1, None, True, 2.5], s: (s,)}
        assert ast.literal_eval(escaping.py_literal(data)) == data
        rendered = ast.literal_eval(escaping.airflow_literal({"m": [s]}))["m"][0]
        assert _render(rendered) == _jinja_newlines(s), repr(s)
        assert yaml.safe_load("k: " + escaping.yaml_str(s)) == {"k": s}, repr(s)
        plain = escaping.yaml_str(s, plain_if_safe=True)
        assert yaml.safe_load("k: " + plain) == {"k": s}, (s, plain)
        assert yaml.safe_load("k: " + escaping.yaml_value([s, {s: 1}])) == {"k": [s, {s: 1}]}


@pytest.mark.parametrize("chunk", range(0, len(SAMPLES), 250))
def test_comment_destinations_stay_one_inert_line(chunk: int) -> None:
    cookie = re.compile(r"^[ \t\f]*#.*?coding[:=][ \t]*([-\w.]+)")
    for s in SAMPLES[chunk : chunk + 250]:
        for comment in (
            escaping.hash_comment(s),
            escaping.sql_comment(s),
            escaping.jinja_comment(s),
        ):
            assert escaping.is_one_line(comment), repr(comment)
        assert "#}" not in escaping.jinja_comment(s)
        assert "*/" not in escaping.sql_comment(s)
        header = "# " + escaping.hash_comment(s)
        assert cookie.match(header) is None, header
        namespace: dict[str, object] = {}
        exec(compile(header + "\ny = 2\n", "generated", "exec"), namespace)
        assert namespace["y"] == 2
        sql = _render("-- " + escaping.sql_comment(s) + "\nselect 1")
        assert sql.endswith("\nselect 1") and sql.count("\n") == 1, repr(sql)
        sql = _render("/* " + escaping.sql_comment(s) + " */ select 1")
        assert sql.endswith(" */ select 1") and sql.count("*/") == 1, repr(sql)
        assert _render("{# " + escaping.jinja_comment(s) + " #}ok") == "ok"


def test_coding_cookie_is_broken_on_any_header_line() -> None:
    text = "x coding: utf-7 and coding=latin-1"
    assert escaping.hash_comment(text) == "x coding : utf-7 and coding =latin-1"


def test_escaped_jinja_marker_is_only_written_for_jinja_openers() -> None:
    assert escaping.jinja_text("a{b} {c}") == "a{b} {c}"
    assert escaping.has_escaped_jinja(escaping.jinja_text("{{"))
    assert escaping.has_escaped_jinja(escaping.jinja_text("{%"))
    assert escaping.has_escaped_jinja(escaping.jinja_text("{#"))
    assert escaping.jinja_text("x{") == "x" + escaping.ESCAPED_JINJA_OPEN
    assert not set("'\"") & set(escaping.ESCAPED_JINJA_OPEN)


def test_plain_yaml_names_cover_identifiers_dotted_names_and_sql_types() -> None:
    for name in (
        "a",
        "a_b",
        "dbt_utils.unique_combination_of_columns",
        "numeric(10, 2)",
        "double precision",
        "varchar(100)",
    ):
        assert escaping.yaml_str(name, plain_if_safe=True) == name
    for name in ("yes", "No", "null", "1a", "a:b", "a #b", " a", "a.", ".inf"):
        assert escaping.yaml_str(name, plain_if_safe=True).startswith('"'), name


def test_py_literal_refuses_anything_but_plain_data() -> None:
    with pytest.raises((TypeError, ValueError)):
        escaping.py_literal({"k": object()})
    with pytest.raises((TypeError, ValueError)):
        escaping.py_literal(float("nan"))
