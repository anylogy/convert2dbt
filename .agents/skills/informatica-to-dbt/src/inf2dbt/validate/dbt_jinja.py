"""Offline dbt-like Jinja rendering for validation (no dbt runtime, no warehouse).

The renderer uses a real Jinja engine with dbt-shaped stubs (ref, source, var, config, this,
is_incremental, adapter, target, run_started_at, ...) so generated models render the way dbt
would render them, instead of regex substitution.
The files it renders may hold Jinja from an untrusted export, so rendering is fenced twice:
the renderer refuses any model or macro file with Jinja outside the allowlist in
jinja_allowlist (DbtRenderError, nothing runs), and it renders in an
ImmutableSandboxedEnvironment, so even allowed Jinja cannot reach Python internals.
Side-effect constructs (run_query, statement, adapter.execute, env_var, modules) also render as
inert stubs.
"""

from __future__ import annotations

import datetime as _dt
import json
import re
import zoneinfo
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any

import jinja2
import jinja2.ext
import jinja2.nodes
import jinja2.parser
import jinja2.runtime
import jinja2.sandbox
import yaml

from inf2dbt.core.strict_yaml import DuplicateKeyError, load_yaml_strict

RUN_STARTED_AT = _dt.datetime(2000, 1, 1, 0, 0, 0, tzinfo=_dt.UTC)

MODELS_SCHEMA = "inf2dbt_models"

KNOWN_PACKAGE_NAMESPACES = frozenset(
    {
        "dbt",
        "dbt_utils",
        "audit_helper",
        "audit_helper_ext",
        "dbt_expectations",
        "dbt_date",
        "codegen",
    }
)

_SNAPSHOT_NAME_RE = re.compile(r"\{%-?\s*snapshot\s+([A-Za-z_][A-Za-z0-9_]*)")


class DbtRenderError(Exception):
    """A model cannot be rendered the way dbt would render it."""


class _MacroReturn(Exception):  # noqa: N818 - control-flow signal, not an error
    def __init__(self, value: Any) -> None:
        super().__init__("return")
        self.value = value


class DbtBlockTags(jinja2.ext.Extension):
    """Parse dbt block tags ({% snapshot %}, {% test %}, ...) that plain Jinja rejects.

    A snapshot renders its body (the snapshot SELECT). Other blocks are syntax-checked and
    render to nothing.
    """

    tags = {"snapshot", "test", "materialization", "docs", "data_test", "unit_test"}

    def parse(self, parser: jinja2.parser.Parser) -> jinja2.nodes.Node:
        token = next(parser.stream)
        lineno = token.lineno
        while parser.stream.current.type != "block_end":
            next(parser.stream)
        body = parser.parse_statements((f"name:end{token.value}",), drop_needle=True)
        if token.value == "snapshot":
            return jinja2.nodes.Scope(body, lineno=lineno)
        return jinja2.nodes.Scope([], lineno=lineno)


def make_syntax_environment() -> jinja2.Environment:
    """Environment for syntax-only parsing of dbt Jinja (sandboxed, like every renderer)."""
    return jinja2.sandbox.ImmutableSandboxedEnvironment(
        extensions=[DbtBlockTags, "jinja2.ext.do", "jinja2.ext.loopcontrols"],
    )


def snapshot_name(content: str) -> str | None:
    match = _SNAPSHOT_NAME_RE.search(content)
    return match.group(1) if match else None


def project_vars_from_yaml(dbt_project_yml: str) -> dict[str, Any]:
    """Flatten `vars` of dbt_project.yml: global vars plus vars scoped to this project."""
    try:
        doc = load_yaml_strict(dbt_project_yml) or {}
    except (yaml.YAMLError, DuplicateKeyError):
        return {}
    if not isinstance(doc, dict):
        return {}
    raw = doc.get("vars") or {}
    if not isinstance(raw, dict):
        return {}
    out: dict[str, Any] = {}
    project_name = str(doc.get("name") or "")
    for key, value in raw.items():
        if isinstance(value, dict) and str(key) == project_name:
            continue
        out[str(key)] = value
    scoped = raw.get(project_name)
    if isinstance(scoped, dict):
        out.update({str(k): v for k, v in scoped.items()})
    return out


@dataclass
class Relation:
    """Minimal stand-in for dbt's Relation object."""

    database: str | None
    schema: str | None
    identifier: str
    quote: bool = True

    @property
    def name(self) -> str:
        return self.identifier

    @property
    def table(self) -> str:
        return self.identifier

    def _q(self, part: str) -> str:
        return '"' + part.replace('"', '""') + '"' if self.quote else part

    def render(self) -> str:
        parts = [p for p in (self.schema, self.identifier) if p]
        return ".".join(self._q(p) for p in parts)

    def include(self, *args: Any, **kwargs: Any) -> Relation:
        return self

    def __str__(self) -> str:
        return self.render()

    def __html__(self) -> str:
        return self.render()


@dataclass
class RenderResult:
    sql: str
    refs: list[str] = field(default_factory=list)
    sources: list[tuple[str, str]] = field(default_factory=list)
    config: dict[str, Any] = field(default_factory=dict)
    uses_is_incremental: bool = False
    missing_vars: list[str] = field(default_factory=list)


def _plain_ref(name: str) -> Relation:
    return Relation(None, None, name, quote=False)


def _plain_source(source_name: str, table_name: str) -> Relation:
    return Relation(None, source_name, table_name, quote=False)


class _ConfigStub:
    def __init__(self, sink: dict[str, Any]) -> None:
        self._sink = sink

    def __call__(self, *args: Any, **kwargs: Any) -> str:
        for arg in args:
            if isinstance(arg, dict):
                self._sink.update(arg)
        self._sink.update(kwargs)
        return ""

    def get(self, key: str, default: Any = None) -> Any:
        return self._sink.get(key, default)

    def require(self, key: str) -> Any:
        if key not in self._sink:
            raise DbtRenderError(f"config '{key}' is required")
        return self._sink[key]


def _cross_db_macros() -> dict[str, Callable[..., str]]:
    """Inert SQL stand-ins for the dbt / dbt_utils cross-database macros."""

    def _concat(fields: Iterable[Any]) -> str:
        return "(" + " || ".join(str(f) for f in fields) + ")"

    def _surrogate_key(field_list: Any = None, *args: Any) -> str:
        fields = field_list if isinstance(field_list, list | tuple) else [field_list, *args]
        parts = [f"coalesce(cast({f} as varchar), '')" for f in fields if f is not None]
        return "md5(" + (" || '-' || ".join(parts) or "''") + ")"

    return {
        "type_string": lambda *a, **k: "varchar",
        "type_int": lambda *a, **k: "integer",
        "type_bigint": lambda *a, **k: "bigint",
        "type_numeric": lambda *a, **k: "numeric",
        "type_float": lambda *a, **k: "float",
        "type_boolean": lambda *a, **k: "boolean",
        "type_timestamp": lambda *a, **k: "timestamp",
        "current_timestamp": lambda *a, **k: "current_timestamp",
        "safe_cast": lambda f, t, *a, **k: f"cast({f} as {t})",
        "concat": lambda fields, *a, **k: _concat(fields),
        "hash": lambda f, *a, **k: f"md5(cast({f} as varchar))",
        "date_trunc": lambda part, d, *a, **k: f"date_trunc('{part}', {d})",
        "dateadd": lambda part, n, d, *a, **k: f"({d} + ({n}) * interval '1 {part}')",
        "datediff": lambda a_, b_, part, *a, **k: (
            f"(extract(epoch from (cast({b_} as timestamp) - cast({a_} as timestamp))))"
        ),
        "generate_surrogate_key": _surrogate_key,
        "surrogate_key": _surrogate_key,
    }


class _PackageStub:
    """Namespace for dbt / package macros (dbt_utils.x(...)): known ones render SQL."""

    def __init__(self, name: str) -> None:
        self._name = name
        self._known = _cross_db_macros()

    def __getattr__(self, item: str) -> Callable[..., str]:
        if item.startswith("__"):
            raise AttributeError(item)
        if item in self._known:
            return self._known[item]
        return lambda *a, **k: "NULL"


class DbtJinjaRenderer:
    """Render dbt models offline in a Jinja sandbox with dbt-like stubs.

    Only files whose Jinja passes the allowlist are rendered or loaded as macros; anything
    else raises DbtRenderError (render) or lands in `macro_errors` (macros), unrendered.
    """

    def __init__(
        self,
        *,
        target_type: str = "postgres",
        project_vars: dict[str, Any] | None = None,
        macro_sources: Iterable[str] = (),
        package_names: Iterable[str] = (),
    ) -> None:
        self.target_type = target_type
        self.project_vars = project_vars
        self._ref_resolver: Callable[[str], Relation] = _plain_ref
        self._source_resolver: Callable[[str, str], Relation] = _plain_source
        self._this: Relation = _plain_ref("this_model")
        self._is_incremental = False
        self._state = RenderResult(sql="")
        self._macro_names: frozenset[str] = frozenset()
        self.env = jinja2.sandbox.ImmutableSandboxedEnvironment(
            extensions=[DbtBlockTags, "jinja2.ext.do", "jinja2.ext.loopcontrols"],
            undefined=jinja2.StrictUndefined,
            keep_trailing_newline=True,
        )
        self.env.filters.update(
            {
                "as_bool": lambda v: str(v).strip().lower() in ("true", "1", "yes"),
                "as_number": lambda v: float(v) if "." in str(v) else int(v),
                "as_text": lambda v: str(v),
                "as_native": lambda v: v,
            }
        )
        self._install_globals(set(package_names) | KNOWN_PACKAGE_NAMESPACES)
        self.macro_errors: list[str] = []
        self._load_macros(list(macro_sources))

    def _install_globals(self, packages: set[str]) -> None:
        renderer = self

        def ref(*args: Any, **kwargs: Any) -> Relation:
            if not args:
                raise DbtRenderError("ref() needs a model name")
            name = str(args[-1])
            renderer._state.refs.append(name)
            return renderer._ref_resolver(name)

        def source(source_name: str, table_name: str) -> Relation:
            renderer._state.sources.append((str(source_name), str(table_name)))
            return renderer._source_resolver(str(source_name), str(table_name))

        missing = object()

        def var(name: str, default: Any = missing) -> Any:
            vars_ = renderer.project_vars
            if vars_ is not None and name in vars_:
                return vars_[name]
            if default is not missing:
                return default
            if vars_ is not None and name not in renderer._state.missing_vars:
                renderer._state.missing_vars.append(name)
            return "NULL"

        def is_incremental() -> bool:
            renderer._state.uses_is_incremental = True
            return renderer._is_incremental

        def do_return(value: Any = None) -> Any:
            raise _MacroReturn(value)

        def raise_compiler_error(msg: str = "") -> Any:
            raise DbtRenderError(f"raise_compiler_error: {msg}")

        class _ThisProxy:
            def __getattr__(self, item: str) -> Any:
                return getattr(renderer._this, item)

            def __str__(self) -> str:
                return str(renderer._this)

            def __html__(self) -> str:
                return str(renderer._this)

        def dispatch(macro_name: str, macro_namespace: str | None = None) -> Callable[..., Any]:
            for cand in (f"{renderer.target_type}__{macro_name}", f"default__{macro_name}"):
                fn = renderer.env.globals.get(cand)
                if callable(fn):
                    return fn
            return _PackageStub(macro_namespace or "dbt").__getattr__(macro_name)

        def _quote_ident(ident: str) -> str:
            raw = str(ident)
            d = renderer.target_type.strip().lower()
            if d in ("spark", "sparksql", "databricks", "bigquery"):
                return "`" + raw.replace("`", "``") + "`"
            if d in ("tsql", "sqlserver"):
                return "[" + raw.replace("]", "]]") + "]"
            return '"' + raw.replace('"', '""') + '"'

        adapter = SimpleNamespace(
            dispatch=dispatch,
            quote=_quote_ident,
            get_relation=lambda *a, **k: None,
            get_columns_in_relation=lambda *a, **k: [],
            execute=lambda *a, **k: (None, None),
            type=lambda: renderer.target_type,
            already_exists=lambda *a, **k: False,
        )
        target = SimpleNamespace(
            name="validate",
            target_name="validate",
            schema=MODELS_SCHEMA,
            database="validate",
            type=self.target_type,
            threads=1,
            profile_name="validate",
            user="validate",
        )
        self._config_stub = _ConfigStub(self._state.config)
        g: dict[str, Any] = {
            "config": self._config_stub,
            "ref": ref,
            "source": source,
            "var": var,
            "this": _ThisProxy(),
            "is_incremental": is_incremental,
            "adapter": adapter,
            "target": target,
            "run_started_at": RUN_STARTED_AT,
            "invocation_id": "00000000-0000-0000-0000-000000000000",
            "execute": True,
            "flags": SimpleNamespace(FULL_REFRESH=False, WHICH="compile", STORE_FAILURES=False),
            "graph": {"nodes": {}, "sources": {}, "exposures": {}, "metrics": {}},
            "env_var": lambda name, default="": default,
            "modules": SimpleNamespace(
                datetime=_dt, re=re, pytz=SimpleNamespace(timezone=zoneinfo.ZoneInfo)
            ),
            "run_query": lambda *a, **k: None,
            "statement": lambda *a, caller=None, **k: "",
            "load_result": lambda *a, **k: None,
            "log": lambda *a, **k: "",
            "print": lambda *a, **k: "",
            "exceptions": SimpleNamespace(
                raise_compiler_error=raise_compiler_error,
                warn=lambda *a, **k: "",
            ),
            "return": do_return,
            "tojson": lambda v, *a, **k: json.dumps(v),
            "fromjson": lambda s, *a, **k: json.loads(s),
            "toyaml": lambda v, *a, **k: yaml.safe_dump(v),
            "fromyaml": lambda s, *a, **k: load_yaml_strict(s),
            "zip": zip,
            "set": set,
            "local_md5": lambda s: __import__("hashlib").md5(str(s).encode()).hexdigest(),
        }
        for pkg in packages:
            g[pkg] = _PackageStub(pkg)
        self.env.globals.update(g)

    def _wrap_macro(self, macro: Any) -> Callable[..., Any]:
        def _call(*args: Any, **kwargs: Any) -> Any:
            try:
                return macro(*args, **kwargs)
            except _MacroReturn as ret:
                return ret.value

        return _call

    def _load_macros(self, sources: list[str]) -> None:
        """Make project macros global, as dbt does.

        Files that do not parse or that use Jinja outside the allowlist are skipped and never
        evaluated (loading a template module runs its top-level code).
        """
        from .jinja_allowlist import defined_macro_names, find_forbidden_constructs

        parsed: list[str] = []
        for src in sources:
            try:
                self.env.parse(src)
            except jinja2.TemplateSyntaxError as exc:
                self.macro_errors.append(f"line {exc.lineno}: {exc.message}")
                continue
            parsed.append(src)
        names = frozenset().union(*(defined_macro_names(src) for src in parsed))
        usable: list[str] = []
        for src in parsed:
            labels = find_forbidden_constructs(
                src, allow_macro_definitions=True, local_macros=names
            )
            if labels:
                self.macro_errors.append(
                    f"macro file not loaded, Jinja outside the allowlist: {', '.join(labels[:5])}"
                )
                continue
            usable.append(src)
        self._macro_names = frozenset().union(*(defined_macro_names(src) for src in usable))
        modules: list[Any] = []
        try:
            modules.append(self.env.from_string("\n".join(usable)).module)
        except Exception:
            for src in usable:
                try:
                    modules.append(self.env.from_string(src).module)
                except Exception as exc:
                    self.macro_errors.append(str(exc))
        for module in modules:
            for name in dir(module):
                if name.startswith("_"):
                    continue
                obj = getattr(module, name)
                if isinstance(obj, jinja2.runtime.Macro):
                    self.env.globals[name] = self._wrap_macro(obj)

    def render(
        self,
        content: str,
        *,
        this: Relation | None = None,
        is_incremental: bool = False,
        ref_resolver: Callable[[str], Relation] | None = None,
        source_resolver: Callable[[str, str], Relation] | None = None,
    ) -> RenderResult:
        """Render one model or snapshot. Raises DbtRenderError on any render failure.

        Content with Jinja outside the allowlist is refused before anything renders.
        """
        from .jinja_allowlist import find_forbidden_constructs

        try:
            self.env.parse(content)
        except jinja2.TemplateSyntaxError as exc:
            raise DbtRenderError(f"Jinja syntax error line {exc.lineno}: {exc.message}") from exc
        labels = find_forbidden_constructs(content, local_macros=self._macro_names)
        if labels:
            raise DbtRenderError(
                "not rendered: Jinja outside the allowlist: " + ", ".join(labels[:5])
            )
        self._state = RenderResult(sql="")
        self._config_stub._sink = self._state.config
        self._this = this or _plain_ref("this_model")
        self._is_incremental = is_incremental
        self._ref_resolver = ref_resolver or _plain_ref
        self._source_resolver = source_resolver or _plain_source
        try:
            sql = self.env.from_string(content).render()
        except DbtRenderError:
            raise
        except jinja2.TemplateSyntaxError as exc:
            raise DbtRenderError(f"Jinja syntax error line {exc.lineno}: {exc.message}") from exc
        except jinja2.UndefinedError as exc:
            raise DbtRenderError(f"undefined Jinja name: {exc.message}") from exc
        except _MacroReturn as ret:
            sql = str(ret.value)
        except Exception as exc:
            raise DbtRenderError(f"{type(exc).__name__}: {exc}") from exc
        self._state.sql = sql
        return self._state
