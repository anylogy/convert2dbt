"""4-gate validation harness for odi2dbt."""

from importlib import import_module
from typing import Any

_LAZY_MODULES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("odi2dbt.validate.dbt_validator", ("DbtValidationReport", "validate_dbt_compile")),
    ("odi2dbt.validate.offline_sql", ("OfflineExplainResult", "run_offline_explain")),
    ("odi2dbt.validate.recce_runner", ("RecceReport", "run_recce_checks")),
    ("odi2dbt.validate.static_validator", (
        "StaticValidationReport", "validate_dbt_project_static",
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
    "DbtValidationReport",
    "OfflineExplainResult",
    "RecceReport",
    "StaticValidationReport",
    "run_offline_explain",
    "run_recce_checks",
    "validate_dbt_compile",
    "validate_dbt_project_static",
]
