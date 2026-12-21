"""Conversion engines, expression translation, dbt emission, and Airflow Cosmos codegen."""

from importlib import import_module
from typing import Any

_LAZY_MODULES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("odi2dbt.convert.cosmos_emitter", ("build_cosmos_dag_file",)),
    ("odi2dbt.convert.dbt_emitter", (
        "EmitSummary", "PathContainmentError", "build_dbt_project_scaffold_files", "emit_files",
        "is_human_edited", "render_template", "safe_resolve_target", "stamp_content_hash",
    )),
    ("odi2dbt.convert.deterministic", ("DeterministicOdiEngine",)),
    ("odi2dbt.convert.egress_guard", ("EgressBlockedError", "validate_egress_url")),
    ("odi2dbt.convert.engine", ("ConversionEngine", "ConversionResult", "GeneratedFile")),
    ("odi2dbt.convert.expr_translator", ("TranslatedExpr", "translate_odi_expression")),
    ("odi2dbt.convert.llm_engine", ("HybridLlmEngine", "load_prompt_pack")),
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
    "ConversionResult",
    "DeterministicOdiEngine",
    "EgressBlockedError",
    "EmitSummary",
    "GeneratedFile",
    "HybridLlmEngine",
    "PathContainmentError",
    "TranslatedExpr",
    "build_cosmos_dag_file",
    "build_dbt_project_scaffold_files",
    "emit_files",
    "is_human_edited",
    "load_prompt_pack",
    "render_template",
    "safe_resolve_target",
    "stamp_content_hash",
    "translate_odi_expression",
    "validate_egress_url",
]
