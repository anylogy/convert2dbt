"""SESSSTARTTIME is the PowerCenter node's local time, so it needs session_timezone."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from inf2dbt.convert.expr_translator import (
    translate_expression,
    transpile_sql_override,
    use_session_timezone,
)
from inf2dbt.models.config import OverridesConfig
from inf2dbt.validate.dbt_jinja import DbtJinjaRenderer
from inf2dbt.validate.jinja_allowlist import find_forbidden_constructs

NATIVE = "select ID from T where D < SESSSTARTTIME"


def test_without_a_time_zone_it_blocks_and_names_the_override() -> None:
    for res in (
        translate_expression("SESSSTARTTIME", target_dialect="oracle"),
        transpile_sql_override(NATIVE, target_dialect="oracle"),
    ):
        assert [d.code for d in res.diagnostics] == ["INF-GEN-006"]
        assert "session_timezone in overrides.yml" in res.diagnostics[0].message
        assert "TODO(inf2dbt)" in res.sql


def test_the_run_start_is_written_in_the_site_time_zone() -> None:
    with use_session_timezone("Europe/Istanbul"):
        res = translate_expression("SESSSTARTTIME", target_dialect="oracle")
        native = transpile_sql_override(NATIVE, target_dialect="oracle")
    assert res.diagnostics == native.diagnostics == []
    assert res.sql in native.sql
    assert find_forbidden_constructs("select " + res.sql) == []
    # The offline renderer starts its run on 2000-01-01 00:00 UTC.
    assert "TIMESTAMP '2000-01-01 02:00:00.000000'" in DbtJinjaRenderer().render(res.sql).sql


@pytest.mark.parametrize("value", ["Istanbul", "", "Europe/Istanbul') }}", "../etc"])
def test_time_zone_must_be_an_iana_name(value: str) -> None:
    with pytest.raises(ValidationError, match="session_timezone must be an IANA"):
        OverridesConfig(session_timezone=value)


@pytest.mark.parametrize(
    "jinja",
    [
        "modules.pytz",
        "modules.re.compile('a')",
        "run_started_at.astimezone()",
        "run_started_at.astimezone(modules.pytz.timezone('UTC'))",
        "run_started_at.astimezone(modules.pytz.timezone(var('z'))).strftime('%Y')",
        "run_started_at.astimezone(modules.pytz.timezone('UTC')).tzinfo",
        "run_started_at.astimezone(modules.datetime.timezone('UTC')).strftime('%Y')",
    ],
)
def test_other_uses_of_modules_stay_forbidden(jinja: str) -> None:
    assert find_forbidden_constructs("{{ " + jinja + " }}")
