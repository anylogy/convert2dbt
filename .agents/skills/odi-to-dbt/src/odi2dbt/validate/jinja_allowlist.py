"""Allowlists for the dbt Jinja and the dbt config that generated files may contain.

Generated models, snapshots, macros, analyses and YAML must be read-only: they may build a
SELECT, never run SQL at compile time, change the database, read the environment or reach
Python modules.
A denylist cannot promise that, because dbt puts hundreds of macros in the Jinja context
(`dbt.truncate_relation`, `drop_relation`, `run_query`, package macros that run any SQL, ...).
So this module parses each template into a Jinja AST and accepts only the constructs listed
here; everything else is reported.
The list is the Jinja the generators emit (an inventory over all fixture exports), plus pure
filters, tests and control flow.
dbt config set in YAML (dbt_project.yml and property files) is checked against the same
config-key allowlist as `config()` in SQL, so the two paths cannot disagree.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from functools import lru_cache
from typing import Any

import jinja2
import jinja2.ext
import jinja2.nodes as nodes
import jinja2.parser
import jinja2.sandbox

from .dbt_jinja import KNOWN_PACKAGE_NAMESPACES

ALLOWED_CALLABLES = frozenset({"ref", "source", "var", "config", "is_incremental"})

ALLOWED_VALUES = frozenset({"this", "run_started_at", "invocation_id", "execute"})

ALLOWED_ATTRIBUTES: dict[str, frozenset[str]] = {
    "this": frozenset({"database", "schema", "identifier", "name", "table"}),
    "target": frozenset({"database", "schema", "name", "type"}),
    "run_started_at": frozenset({"strftime", "isoformat"}),
    "adapter": frozenset({"get_relation", "get_columns_in_relation", "quote"}),
    "dbt_utils": frozenset({"generate_surrogate_key"}),
    "audit_helper": frozenset({"compare_relations", "compare_all_columns"}),
    "audit_helper_ext": frozenset({"compare_all_columns"}),
}

# run_started_at.astimezone(modules.pytz.timezone("<name>")).strftime(...) is allowed as a whole;
# neither `modules` nor `astimezone` is allowed in any other form.
_RUN_START_FORMATS = ALLOWED_ATTRIBUTES["run_started_at"]

ALLOWED_CONFIG_KEYS = frozenset(
    {
        "column_types",
        "contract",
        "delimiter",
        "docs",
        "enabled",
        "meta",
        "materialized",
        "quote_columns",
        "tags",
        "on_schema_change",
        "unique_key",
        "incremental_strategy",
        "merge_update_columns",
        "merge_exclude_columns",
        "target_schema",
        "strategy",
        "check_cols",
        "updated_at",
    }
)
ALLOWED_CONFIG_VALUES: dict[str, frozenset[str]] = {
    "materialized": frozenset({"view", "table", "incremental", "ephemeral"}),
    "incremental_strategy": frozenset({"merge", "append", "delete+insert", "insert_overwrite"}),
}

# Pure Jinja filters. `attr`, `map`, `select*` and `reject*` are not listed: they reach
# attributes or filters by a string name and so get around the attribute allowlist.
ALLOWED_FILTERS = frozenset(
    {
        "abs",
        "capitalize",
        "d",
        "default",
        "first",
        "float",
        "indent",
        "int",
        "join",
        "last",
        "length",
        "list",
        "lower",
        "replace",
        "reverse",
        "round",
        "sort",
        "string",
        "title",
        "tojson",
        "trim",
        "unique",
        "upper",
    }
)

ALLOWED_TESTS = frozenset(
    {
        "boolean",
        "defined",
        "divisibleby",
        "eq",
        "equalto",
        "even",
        "false",
        "float",
        "ge",
        "gt",
        "in",
        "integer",
        "iterable",
        "le",
        "lower",
        "lt",
        "mapping",
        "ne",
        "none",
        "number",
        "odd",
        "sequence",
        "string",
        "true",
        "undefined",
        "upper",
    }
)

RESERVED_NAMES = (
    ALLOWED_CALLABLES
    | ALLOWED_VALUES
    | frozenset(ALLOWED_ATTRIBUTES)
    | KNOWN_PACKAGE_NAMESPACES
    | frozenset(
        {
            "adapter",
            "api",
            "builtins",
            "context",
            "dbt",
            "env_var",
            "exceptions",
            "graph",
            "load_result",
            "log",
            "modules",
            "return",
            "run_query",
            "statement",
            "store_result",
        }
    )
)

_DBT_BLOCK_TAGS = frozenset(
    {"snapshot", "test", "data_test", "materialization", "docs", "unit_test"}
)
_DEFINITION_BLOCKS = frozenset({"test", "data_test"})

_STATEMENT_LABELS: dict[type[nodes.Node], str] = {
    nodes.ExprStmt: "{% do %}",
    nodes.CallBlock: "{% call %}",
    nodes.FilterBlock: "{% filter %}",
    nodes.With: "{% with %}",
    nodes.AssignBlock: "{% set %}...{% endset %}",
    nodes.Import: "{% import %}",
    nodes.FromImport: "{% from ... import %}",
    nodes.Include: "{% include %}",
    nodes.Extends: "{% extends %}",
    nodes.Block: "{% block %}",
    nodes.EvalContextModifier: "{% autoescape %}",
    nodes.ScopedEvalContextModifier: "{% autoescape %}",
}

_EXPRESSION_TYPES: tuple[type[nodes.Node], ...] = (
    nodes.Const,
    nodes.TemplateData,
    nodes.Tuple,
    nodes.List,
    nodes.Dict,
    nodes.Pair,
    nodes.Keyword,
    nodes.CondExpr,
    nodes.BinExpr,
    nodes.UnaryExpr,
    nodes.Compare,
    nodes.Operand,
    nodes.Concat,
    nodes.Slice,
    nodes.Getitem,
)


def _is_local_run_start(node: nodes.Node) -> bool:
    """True for run_started_at.astimezone(modules.pytz.timezone("<literal>"))."""

    def _one_arg(call: nodes.Node, *path: str) -> nodes.Node | None:
        if not isinstance(call, nodes.Call) or len(call.args) != 1:
            return None
        if call.kwargs or call.dyn_args is not None or call.dyn_kwargs is not None:
            return None
        callee: nodes.Node = call.node
        for attr in reversed(path[1:]):
            if not isinstance(callee, nodes.Getattr) or callee.attr != attr:
                return None
            callee = callee.node
        if not isinstance(callee, nodes.Name) or callee.name != path[0]:
            return None
        return call.args[0]

    zone = _one_arg(node, "run_started_at", "astimezone")
    name = _one_arg(zone, "modules", "pytz", "timezone") if zone is not None else None
    return isinstance(name, nodes.Const) and isinstance(name.value, str)


class _DbtBlockParser(jinja2.ext.Extension):
    tags = set(_DBT_BLOCK_TAGS)

    def parse(self, parser: jinja2.parser.Parser) -> nodes.Node:
        token = next(parser.stream)
        while parser.stream.current.type != "block_end":
            next(parser.stream)
        body = parser.parse_statements((f"name:end{token.value}",), drop_needle=True)
        node = nodes.Scope(body, lineno=token.lineno)
        node.dbt_block = token.value
        return node


_ENV = jinja2.sandbox.ImmutableSandboxedEnvironment(
    extensions=[_DbtBlockParser, "jinja2.ext.do", "jinja2.ext.loopcontrols"]
)


@dataclass
class _Frame:
    bound: set[str] = field(default_factory=set)
    macros: frozenset[str] = frozenset()
    in_macro: bool = False

    def child(self) -> _Frame:
        return _Frame(set(self.bound), self.macros, self.in_macro)


@dataclass
class _Checker:
    allow_definitions: bool
    found: list[str] = field(default_factory=list)

    def report(self, label: str) -> None:
        if label not in self.found:
            self.found.append(label)

    def body(self, stmts: Iterable[nodes.Node], frame: _Frame) -> None:
        for stmt in stmts:
            self.stmt(stmt, frame)

    def stmt(self, node: nodes.Node, frame: _Frame) -> None:
        if isinstance(node, nodes.Output):
            for child in node.nodes:
                self.expr(child, frame)
        elif isinstance(node, nodes.If):
            self.if_stmt(node, frame)
        elif isinstance(node, nodes.For):
            self.for_stmt(node, frame)
        elif isinstance(node, nodes.Assign):
            self.expr(node.node, frame)
            frame.bound |= self.bind(node.target)
        elif isinstance(node, nodes.Macro):
            self.macro(node, frame)
        elif isinstance(node, nodes.Scope):
            self.block(node, frame)
        elif isinstance(node, (nodes.Continue, nodes.Break)):
            pass
        elif isinstance(node, nodes.ExprStmt):
            self.report("{% do %}")
            self.expr(node.node, frame)
        elif isinstance(node, nodes.CallBlock):
            self.report("{% call %}")
            self.expr(node.call, frame)
        else:
            self.report(_STATEMENT_LABELS.get(type(node), f"{{% {type(node).__name__} %}}"))

    def if_stmt(self, node: nodes.If, frame: _Frame) -> None:
        self.expr(node.test, frame)
        for elif_ in node.elif_:
            self.expr(elif_.test, frame)
        bound_after: list[set[str]] = []
        for stmts in (node.body, *(e.body for e in node.elif_), node.else_):
            inner = frame.child()
            self.body(stmts, inner)
            bound_after.append(inner.bound)
        if node.else_:
            frame.bound |= set.intersection(*bound_after)

    def for_stmt(self, node: nodes.For, frame: _Frame) -> None:
        self.expr(node.iter, frame)
        if node.recursive:
            self.report("{% for ... recursive %}")
        inner = frame.child()
        inner.bound |= self.bind(node.target) | {"loop"}
        if node.test is not None:
            self.expr(node.test, inner)
        self.body(node.body, inner)
        self.body(node.else_, frame.child())

    def macro(self, node: nodes.Macro, frame: _Frame) -> None:
        if not self.allow_definitions:
            self.report("{% macro %}")
            return
        if node.name in RESERVED_NAMES:
            self.report(f"macro named '{node.name}'")
        for default in node.defaults:
            self.expr(default, frame)
        inner = _Frame(set(), frame.macros, in_macro=True)
        for arg in node.args:
            inner.bound |= self.bind(arg)
        inner.bound |= {"varargs", "kwargs"}
        self.body(node.body, inner)

    def block(self, node: nodes.Scope, frame: _Frame) -> None:
        tag = getattr(node, "dbt_block", None)
        if tag == "snapshot" or (tag in _DEFINITION_BLOCKS and self.allow_definitions):
            self.body(node.body, _Frame(set(), frame.macros, in_macro=tag != "snapshot"))
        elif tag is not None:
            self.report(f"{{% {tag} %}}")
        else:
            self.body(node.body, frame.child())

    def bind(self, target: nodes.Node) -> set[str]:
        if isinstance(target, nodes.Name):
            if target.name in RESERVED_NAMES:
                self.report(f"binds dbt name '{target.name}'")
            return {target.name}
        if isinstance(target, nodes.Tuple):
            names: set[str] = set()
            for item in target.items:
                names |= self.bind(item)
            return names
        self.report(f"assignment to {type(target).__name__}")
        return set()

    def expr(self, node: nodes.Node, frame: _Frame) -> None:
        if isinstance(node, nodes.Name):
            self.name(node.name, frame)
        elif isinstance(node, nodes.Getattr):
            self.getattr(node, frame)
        elif isinstance(node, nodes.Call):
            self.call(node, frame)
        elif isinstance(node, nodes.Filter):
            self.filter_or_test(node, "filter", ALLOWED_FILTERS, frame)
        elif isinstance(node, nodes.Test):
            self.filter_or_test(node, "test", ALLOWED_TESTS, frame)
        elif isinstance(node, _EXPRESSION_TYPES):
            for child in node.iter_child_nodes():
                self.expr(child, frame)
        else:
            self.report(f"Jinja expression {type(node).__name__}")

    def name(self, name: str, frame: _Frame) -> None:
        if name in frame.bound or name in ALLOWED_VALUES:
            return
        if name in ALLOWED_CALLABLES or name in frame.macros:
            self.report(f"'{name}' used without a call")
        elif name in ALLOWED_ATTRIBUTES:
            self.report(f"'{name}' used without an allowed attribute")
        else:
            self.report(f"unknown name '{name}'")

    def getattr(self, node: nodes.Getattr, frame: _Frame) -> None:
        if node.attr.startswith("_"):
            self.report(f"attribute '{node.attr}'")
            return
        base = node.node
        if isinstance(base, nodes.Name) and base.name not in frame.bound:
            allowed = ALLOWED_ATTRIBUTES.get(base.name)
            if allowed is None:
                self.name(base.name, frame)
            elif node.attr not in allowed:
                self.report(f"{base.name}.{node.attr}")
            return
        if (
            node.attr in _RUN_START_FORMATS
            and not {"run_started_at", "modules"} & set(frame.bound)
            and _is_local_run_start(base)
        ):
            return
        self.expr(base, frame)

    def call(self, node: nodes.Call, frame: _Frame) -> None:
        callee = node.node
        if isinstance(callee, nodes.Name) and callee.name not in frame.bound:
            if callee.name == "config":
                self.config(node)
            elif callee.name == "return" and frame.in_macro:
                pass
            elif callee.name not in ALLOWED_CALLABLES and callee.name not in frame.macros:
                self.name(callee.name, frame)
        else:
            self.expr(callee, frame)
        for child in (*node.args, *node.kwargs, node.dyn_args, node.dyn_kwargs):
            if child is not None:
                self.expr(child, frame)

    def config(self, node: nodes.Call) -> None:
        if node.args or node.dyn_args is not None or node.dyn_kwargs is not None:
            self.report("config() with positional or ** arguments")
        for kw in node.kwargs:
            if kw.key not in ALLOWED_CONFIG_KEYS:
                self.report(f"config({kw.key}=...)")
                continue
            allowed = ALLOWED_CONFIG_VALUES.get(kw.key)
            if allowed is not None and not (
                isinstance(kw.value, nodes.Const) and kw.value.value in allowed
            ):
                self.report(f"config({kw.key}=...) with a value outside {sorted(allowed)}")

    def filter_or_test(
        self,
        node: nodes.Filter | nodes.Test,
        kind: str,
        allowed: frozenset[str],
        frame: _Frame,
    ) -> None:
        if node.name not in allowed:
            self.report(f"{kind} '{node.name}'")
        for child in (node.node, *node.args, *node.kwargs, node.dyn_args, node.dyn_kwargs):
            if child is not None:
                self.expr(child, frame)


@lru_cache(maxsize=128)
def _parse(content: str) -> nodes.Template | str:
    try:
        return _ENV.parse(content)
    except jinja2.TemplateSyntaxError as exc:
        return f"Jinja that does not parse (line {exc.lineno}: {exc.message})"


def _macro_defs(template: nodes.Template) -> Iterator[str]:
    for macro in template.find_all(nodes.Macro):
        yield macro.name


def defined_macro_names(content: str) -> frozenset[str]:
    """Return the names of the macros a macros/ file defines (empty if it does not parse)."""
    template = _parse(content)
    if isinstance(template, str):
        return frozenset()
    return frozenset(_macro_defs(template))


def find_forbidden_constructs(
    content: str,
    *,
    allow_macro_definitions: bool = False,
    local_macros: Iterable[str] = (),
) -> list[str]:
    """Return labels of the Jinja constructs in `content` that are not on the allowlist.

    `allow_macro_definitions` is for files under macros/ (and generic tests): they may define
    macros, whose bodies are checked too. `local_macros` names the project's own macros, which
    any file may call. A file that does not parse returns one label, so callers fail closed.
    """
    template = _parse(content)
    if isinstance(template, str):
        return [template]
    macros = frozenset(local_macros)
    if allow_macro_definitions:
        macros |= frozenset(_macro_defs(template))
    checker = _Checker(allow_definitions=allow_macro_definitions)
    checker.body(template.body, _Frame(set(), macros))
    return checker.found


ALLOWED_CONFIG_SUBKEYS: dict[str, frozenset[str]] = {
    "contract": frozenset({"enforced", "alias_types"}),
    "docs": frozenset({"show", "node_color"}),
}

ALLOWED_TEST_CONFIG_KEYS = frozenset(
    {"severity", "error_if", "warn_if", "where", "limit", "enabled", "tags", "meta"}
)
# dbt also reads test config from the test arguments; these keys there write tables.
_TEST_ARGUMENT_WRITE_KEYS = frozenset(
    {"store_failures", "store_failures_as", "schema", "database", "alias"}
)

ALLOWED_PROJECT_KEYS = frozenset(
    {
        "name",
        "version",
        "config-version",
        "profile",
        "model-paths",
        "analysis-paths",
        "test-paths",
        "seed-paths",
        "macro-paths",
        "snapshot-paths",
        "docs-paths",
        "asset-paths",
        "clean-targets",
        "target-path",
        "packages-install-path",
        "require-dbt-version",
        "vars",
        "models",
        "snapshots",
        "seeds",
        "sources",
        "data_tests",
        "tests",
    }
)
_PROJECT_CONFIG_TREES = frozenset(
    {"models", "snapshots", "seeds", "sources", "data_tests", "tests"}
)

# Dict-valued configs. In a project tree a key without `+` and with a dict value is a folder,
# unless it names one of these, which dbt reads as config.
_DICT_CONFIG_NAMES = frozenset(
    {
        "column_types",
        "contract",
        "docs",
        "grants",
        "hours_to_expiration",
        "labels",
        "meta",
        "partition_by",
        "persist_docs",
        "quoting",
    }
)

_PROPERTY_RESOURCES = frozenset({"models", "sources", "snapshots", "seeds", "analyses", "macros"})
ALLOWED_PROPERTY_TOP_KEYS = _PROPERTY_RESOURCES | {"version"}
_NODE_KEYS = frozenset(
    {"name", "description", "config", "columns", "data_tests", "tests", "docs", "meta"}
)
_PROPERTY_ENTRY_KEYS: dict[str, frozenset[str]] = {
    "models": _NODE_KEYS,
    "snapshots": _NODE_KEYS,
    "seeds": _NODE_KEYS,
    "analyses": _NODE_KEYS,
    "macros": frozenset({"name", "description", "arguments", "docs", "meta"}),
    "sources": frozenset(
        {"name", "description", "schema", "database", "loader", "tables", "config", "meta"}
        | {"tags", "quoting"}
    ),
}
_SOURCE_TABLE_KEYS = frozenset(
    {"name", "description", "identifier", "columns", "config", "meta", "tags", "quoting"}
    | {"data_tests", "tests"}
)
_COLUMN_KEYS = frozenset(
    {"name", "description", "data_type", "data_tests", "tests", "meta", "quote", "tags"}
)
_QUOTING_KEYS = frozenset({"database", "schema", "identifier"})


def _config_name(key: str) -> str:
    return key.lstrip("+").replace("-", "_").lower()


@dataclass
class _YamlChecker:
    found: list[str] = field(default_factory=list)

    def report(self, label: str) -> None:
        if label not in self.found:
            self.found.append(label)

    def config_entry(self, key: str, value: Any, path: str) -> None:
        name = _config_name(key)
        if name not in ALLOWED_CONFIG_KEYS:
            self.report(path)
            return
        allowed = ALLOWED_CONFIG_VALUES.get(name)
        if allowed is not None and value not in allowed:
            self.report(f"{path}={value!r}")
        subkeys = ALLOWED_CONFIG_SUBKEYS.get(name)
        if subkeys is not None:
            if not isinstance(value, dict):
                self.report(f"{path} (not a mapping)")
            else:
                for sub in value:
                    if str(sub) not in subkeys:
                        self.report(f"{path}.{sub}")

    def config_block(self, value: Any, path: str) -> None:
        if not isinstance(value, dict):
            self.report(f"{path} (not a mapping)")
            return
        for key, sub in value.items():
            self.config_entry(str(key), sub, f"{path}.{key}")

    def project_tree(self, value: Any, path: str) -> None:
        if not isinstance(value, dict):
            self.report(f"{path} (not a mapping)")
            return
        for key, sub in value.items():
            key_s = str(key)
            here = f"{path}.{key_s}"
            is_folder = (
                not key_s.startswith("+")
                and isinstance(sub, dict)
                and _config_name(key_s) not in _DICT_CONFIG_NAMES
            )
            if is_folder:
                self.project_tree(sub, here)
            else:
                self.config_entry(key_s, sub, here)

    def keys(self, value: dict[Any, Any], allowed: frozenset[str], path: str) -> None:
        for key in value:
            if str(key) not in allowed:
                self.report(f"{path}.{key}" if path else str(key))

    def entries(self, value: Any, path: str) -> Iterator[tuple[str, dict[Any, Any]]]:
        if not isinstance(value, list):
            self.report(f"{path} (not a list)")
            return
        for idx, item in enumerate(value):
            if isinstance(item, dict):
                yield f"{path}[{idx}]", item
            else:
                self.report(f"{path}[{idx}] (not a mapping)")

    def node(self, item: dict[Any, Any], allowed: frozenset[str], path: str) -> None:
        self.keys(item, allowed, path)
        if "config" in item:
            self.config_block(item["config"], f"{path}.config")
        if "quoting" in item:
            self.quoting(item["quoting"], f"{path}.quoting")
        for tests_key in ("data_tests", "tests"):
            if tests_key in item:
                self.data_tests(item[tests_key], f"{path}.{tests_key}")
        if "columns" in item:
            for cpath, col in self.entries(item["columns"], f"{path}.columns"):
                self.node(col, _COLUMN_KEYS, cpath)

    def quoting(self, value: Any, path: str) -> None:
        if not isinstance(value, dict):
            self.report(f"{path} (not a mapping)")
            return
        self.keys(value, _QUOTING_KEYS, path)

    def data_tests(self, value: Any, path: str) -> None:
        if not isinstance(value, list):
            self.report(f"{path} (not a list)")
            return
        for idx, test in enumerate(value):
            here = f"{path}[{idx}]"
            if isinstance(test, str):
                continue
            if not isinstance(test, dict) or len(test) != 1:
                self.report(f"{here} (not a test name or a one-key mapping)")
                continue
            ((name, args),) = test.items()
            if args is None:
                continue
            if not isinstance(args, dict):
                self.report(f"{here}.{name} (arguments not a mapping)")
                continue
            for key, sub in args.items():
                if _config_name(str(key)) in _TEST_ARGUMENT_WRITE_KEYS:
                    self.report(f"{here}.{name}.{key}")
                elif key == "config":
                    if not isinstance(sub, dict):
                        self.report(f"{here}.{name}.config (not a mapping)")
                        continue
                    for ckey in sub:
                        if _config_name(str(ckey)) not in ALLOWED_TEST_CONFIG_KEYS:
                            self.report(f"{here}.{name}.config.{ckey}")

    def project(self, data: dict[Any, Any]) -> None:
        self.keys(data, ALLOWED_PROJECT_KEYS, "")
        for key in _PROJECT_CONFIG_TREES:
            if key in data and data[key] is not None:
                self.project_tree(data[key], key)

    def properties(self, data: dict[Any, Any]) -> None:
        self.keys(data, ALLOWED_PROPERTY_TOP_KEYS, "")
        for resource in _PROPERTY_RESOURCES:
            if resource not in data or data[resource] is None:
                continue
            for path, item in self.entries(data[resource], resource):
                self.node(item, _PROPERTY_ENTRY_KEYS[resource], path)
                if resource == "sources" and "tables" in item:
                    for tpath, table in self.entries(item["tables"], f"{path}.tables"):
                        self.node(table, _SOURCE_TABLE_KEYS, tpath)


def find_forbidden_yaml_config(data: Any, *, project_file: bool) -> list[str]:
    """Return the dotted paths of YAML keys and values outside the dbt config allowlist.

    `project_file` is true for the root dbt_project.yml. Other YAML is checked as a dbt
    property file when its top level names a dbt resource (models, sources, ...); YAML that
    dbt does not read as properties (packages.yml, selectors.yml, offload manifests) is not
    dbt config and returns no paths.
    """
    checker = _YamlChecker()
    if project_file:
        if not isinstance(data, dict):
            return ["dbt_project.yml (not a mapping)"]
        checker.project(data)
    elif isinstance(data, dict) and _PROPERTY_RESOURCES & {str(k) for k in data}:
        checker.properties(data)
    return checker.found
