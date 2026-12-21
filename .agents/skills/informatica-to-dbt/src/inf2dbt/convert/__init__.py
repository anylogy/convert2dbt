"""Deterministic conversion engine, expression translator, dbt emitter, and Cosmos DAG emitter."""

from importlib import import_module
from typing import Any

_LAZY_MODULES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("inf2dbt.convert.cosmos_emitter", ("emit_cosmos_dag",)),
    ("inf2dbt.convert.dbt_emitter", (
        "WriteSummary", "attach_provenance_header", "compute_content_hash",
        "render_template", "write_emitted_files",
    )),
    ("inf2dbt.convert.deterministic", (
        "DeterministicConversionEngine", "emit_project_scaffolding", "merge_schema_yml_files",
    )),
    ("inf2dbt.convert.egress_guard", (
        "DEFAULT_ALLOWED_API_HOSTS", "EgressBlockedError", "check_prompt_for_leaks",
        "load_env_allowed_hosts", "parse_allowed_hosts", "validate_api_endpoint",
    )),
    ("inf2dbt.convert.engine", ("ConversionEngine",)),
    ("inf2dbt.convert.expr_translator", (
        "TranslationResult", "map_informatica_datatype", "normalize_dialect",
        "strip_jinja_for_sqlglot", "translate_expression", "transpile_sql_override",
    )),
    ("inf2dbt.convert.llm_engine", (
        "HybridLlmEngine", "HybridRunMetrics", "LlmCaller",
        "LlmResponse", "load_prompt_pack", "resolve_ca_bundle",
    )),
)
_LAZY_EXPORTS = {name: mod for mod, names in _LAZY_MODULES for name in names}


def __getattr__(name: str) -> Any:
    mod_name = _LAZY_EXPORTS.get(name)
    if mod_name is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(import_module(mod_name), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted({*globals(), *__all__})


__all__ = [
    "ConversionEngine",
    "DEFAULT_ALLOWED_API_HOSTS",
    "DeterministicConversionEngine",
    "EgressBlockedError",
    "HybridLlmEngine",
    "HybridRunMetrics",
    "LlmCaller",
    "LlmResponse",
    "TranslationResult",
    "WriteSummary",
    "attach_provenance_header",
    "check_prompt_for_leaks",
    "compute_content_hash",
    "emit_cosmos_dag",
    "emit_project_scaffolding",
    "load_env_allowed_hosts",
    "load_prompt_pack",
    "map_informatica_datatype",
    "merge_schema_yml_files",
    "normalize_dialect",
    "parse_allowed_hosts",
    "render_template",
    "resolve_ca_bundle",
    "strip_jinja_for_sqlglot",
    "translate_expression",
    "transpile_sql_override",
    "validate_api_endpoint",
    "write_emitted_files",
]
