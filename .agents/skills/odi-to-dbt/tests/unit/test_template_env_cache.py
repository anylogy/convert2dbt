"""Unit tests for cached Jinja2 environments in odi2dbt.convert.dbt_emitter."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from jinja2 import Environment

from odi2dbt.convert import dbt_emitter


@pytest.fixture(autouse=True)
def _clear_template_env_cache() -> Any:
    dbt_emitter._cached_template_env.cache_clear()
    yield
    dbt_emitter._cached_template_env.cache_clear()


def test_render_template_compiles_once(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str | None] = []
    orig_compile = Environment.compile

    def counted_compile(
        self: Environment,
        source: Any,
        name: str | None = None,
        filename: str | None = None,
        raw: bool = False,
        defer_init: bool = False,
    ) -> Any:
        calls.append(name)
        return orig_compile(
            self, source, name=name, filename=filename, raw=raw, defer_init=defer_init
        )

    monkeypatch.setattr(Environment, "compile", counted_compile)

    first = dbt_emitter.render_template("packages.yml.j2", packages_mode="local")
    second = dbt_emitter.render_template("packages.yml.j2", packages_mode="local")

    assert first == second
    assert calls == ["packages.yml.j2"]


def test_python_and_sql_envs_are_distinct(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "sample.sql.j2").write_text("select '{{ val }}'\n", encoding="utf-8")
    (tmp_path / "sample.py.j2").write_text("x = '{{ val }}'\n", encoding="utf-8")
    monkeypatch.setattr(dbt_emitter, "_resolve_templates_dir", lambda: tmp_path)

    sql_env = dbt_emitter._cached_template_env(str(tmp_path), python=False)
    py_env = dbt_emitter._cached_template_env(str(tmp_path), python=True)

    assert sql_env is not py_env
    assert sql_env.finalize is None
    assert py_env.finalize is dbt_emitter._python_finalize

    with pytest.raises(dbt_emitter.UnsafeTemplateValueError):
        dbt_emitter.render_template("sample.py.j2", val="line1\nline2")
    assert dbt_emitter.render_template("sample.sql.j2", val="line1\nline2") == (
        "select 'line1\nline2'\n"
    )


def test_different_templates_dir_uses_different_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()
    (dir_a / "sample.sql.j2").write_text("select 'a'\n", encoding="utf-8")
    (dir_b / "sample.sql.j2").write_text("select 'b'\n", encoding="utf-8")

    monkeypatch.setattr(dbt_emitter, "_resolve_templates_dir", lambda: dir_a)
    env_a = dbt_emitter._cached_template_env(
        str(dbt_emitter._resolve_templates_dir()), python=False
    )
    rendered_a = dbt_emitter.render_template("sample.sql.j2")

    monkeypatch.setattr(dbt_emitter, "_resolve_templates_dir", lambda: dir_b)
    env_b = dbt_emitter._cached_template_env(
        str(dbt_emitter._resolve_templates_dir()), python=False
    )
    rendered_b = dbt_emitter.render_template("sample.sql.j2")

    assert env_a is not env_b
    assert rendered_a == "select 'a'\n"
    assert rendered_b == "select 'b'\n"


def test_get_template_env_returns_fresh_instance() -> None:
    templates_dir = str(dbt_emitter._resolve_templates_dir())
    cached = dbt_emitter._cached_template_env(templates_dir, python=False)
    first = dbt_emitter.get_template_env(python=False)
    second = dbt_emitter.get_template_env(python=False)

    assert first is not second
    assert first is not cached
