"""Reviewed layout of an SCD Type 2 history table, and the view that restores that layout.

A recorded history table becomes three dbt nodes:

1. `<table>__scd2_input`: one row per natural key with the values the legacy load would insert.
2. `snp_<table>`: a dbt snapshot that adds a version when a tracked column changes.
3. `<table>`: a view over the snapshot with the legacy column names and order.

The snapshot keeps dbt's own history columns, so it needs no adapter-specific options.

Keep the copies in step: identical in both skills (`.github/scripts/check_shared_files.py`).
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping, Sequence

from pydantic import BaseModel, ConfigDict, field_validator, model_validator

INPUT_SUFFIX = "__scd2_input"
INPUT_TAG = "scd2_input"
SNAPSHOT_TAG = "scd2"
HISTORY_TAG = "scd2_history"
_COLUMN_RE = re.compile(r"[A-Za-z][A-Za-z0-9_$#]*")
# The value lands in generated SQL, which dbt renders as Jinja.
_FLAG_VALUE_RE = re.compile(r"[A-Za-z0-9_ .+-]{1,30}")
_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")
_SCHEMA_RE = re.compile(r"[A-Za-z][A-Za-z0-9_]{0,127}")
TARGET_SCHEMA = "{{ target.schema }}"


def check_snapshot_schema(value: str) -> str:
    """Return a valid `snapshot_schema`: a plain schema name or `{{ target.schema }}`."""
    text = value.strip()
    if re.fullmatch(r"\{\{\s*target\.schema\s*\}\}", text):
        return TARGET_SCHEMA
    if not _SCHEMA_RE.fullmatch(text):
        raise ValueError(
            f"snapshot_schema must be a plain schema name or '{TARGET_SCHEMA}', got {value!r}"
        )
    return text


class Scd2Target(BaseModel):
    """One `scd2_targets` entry: the role of every column of the history table."""

    model_config = ConfigDict(extra="forbid")

    natural_key: list[str]
    tracked: list[str]
    valid_from: str
    valid_to: str
    open_end: str | None = None
    current_flag: str | None = None
    current_flag_values: list[str] | None = None
    surrogate_key: str | None = None

    @field_validator("open_end", mode="before")
    @classmethod
    def _check_open_end(cls, value: object) -> object:
        # YAML reads an unquoted 2400-01-01 as a date.
        text = value.isoformat() if hasattr(value, "isoformat") else value
        if text is not None:
            if not isinstance(text, str) or not _DATE_RE.fullmatch(text):
                raise ValueError(f"open_end must be a date such as 2400-01-01, got {value!r}")
            from datetime import date

            date.fromisoformat(text)
        return text

    @field_validator("current_flag_values", mode="before")
    @classmethod
    def _check_flag_values(cls, value: object) -> object:
        if value is None:
            return None
        if (
            not isinstance(value, list)
            or len(value) != 2
            or any(isinstance(v, bool) or not isinstance(v, (str, int)) for v in value)
            or any(not _FLAG_VALUE_RE.fullmatch(str(v)) for v in value)
            or str(value[0]) == str(value[1])
        ):
            raise ValueError(
                "current_flag_values needs two different plain values, [current, expired], "
                'such as ["Y", "N"] (quote Y and N)'
            )
        return [str(v) for v in value]

    @model_validator(mode="after")
    def _check_roles(self) -> Scd2Target:
        if not self.natural_key or not self.tracked:
            raise ValueError("natural_key and tracked need at least one column each")
        if (self.current_flag is None) != (self.current_flag_values is None):
            raise ValueError("current_flag and current_flag_values go together")
        columns = self.columns()
        for col in columns:
            if not _COLUMN_RE.fullmatch(col):
                raise ValueError(f"{col!r} is not a plain column name")
        lowered = [c.lower() for c in columns]
        repeated = sorted({c for c in columns if lowered.count(c.lower()) > 1})
        if repeated:
            raise ValueError(f"a column can have one role only: {', '.join(repeated)}")
        return self

    def input_columns(self) -> list[str]:
        return [*self.natural_key, *self.tracked]

    def columns(self) -> list[str]:
        extra = (self.valid_from, self.valid_to, self.current_flag, self.surrogate_key)
        return [*self.input_columns(), *(c for c in extra if c)]


def layout_problems(spec: Scd2Target, table_columns: Sequence[str]) -> list[str]:
    """Return why the entry does not describe the table: every column needs exactly one role."""
    known = {c.lower() for c in table_columns}
    recorded = {c.lower() for c in spec.columns()}
    problems: list[str] = []
    unknown = [c for c in spec.columns() if c.lower() not in known]
    if unknown:
        problems.append(f"names columns the target does not have: {', '.join(unknown)}")
    missing = [c for c in table_columns if c.lower() not in recorded]
    if missing:
        problems.append(f"gives no role to: {', '.join(missing)}")
    return problems


def history_projections(
    spec: Scd2Target,
    table_columns: Sequence[str],
    types: Mapping[str, str | None],
    quote: Callable[[str], str],
) -> list[str]:
    """Return the view's select list in the legacy column order.

    `types` maps lower-case column names to target SQL types. The surrogate key stays the
    snapshot's text id: a cast to the legacy number would fail.
    """
    open_end = f"date '{spec.open_end}'" if spec.open_end else None

    def typed(sql: str, column: str) -> str:
        sql_type = types.get(column.lower())
        return f"cast({sql} as {sql_type})" if sql_type else sql

    out: list[str] = []
    for column in table_columns:
        name = column.lower()
        if name == spec.valid_from.lower():
            sql = typed("dbt_valid_from", column)
        elif name == spec.valid_to.lower():
            sql = typed("dbt_valid_to", column)
            if open_end:
                closed, still_open = sql, typed(open_end, column)
                sql = f"case when dbt_valid_to is null then {still_open} else {closed} end"
        elif spec.current_flag and name == spec.current_flag.lower():
            assert spec.current_flag_values is not None
            current, expired = (v.replace("'", "''") for v in spec.current_flag_values)
            flag = f"case when dbt_valid_to is null then '{current}' else '{expired}' end"
            sql = typed(flag, column)
        elif spec.surrogate_key and name == spec.surrogate_key.lower():
            sql = "dbt_scd_id"
        else:
            out.append(quote(column))
            continue
        out.append(f"{sql} as {quote(column)}")
    return out


def review_note(spec: Scd2Target) -> str:
    """Return what differs from the legacy table, for the reviewer."""
    note = (
        f"New versions start at the time of the dbt snapshot run ({spec.valid_from}), not at a "
        "source date. Load the existing history into the snapshot table before the first run, "
        "or history starts empty."
    )
    if spec.surrogate_key:
        note += (
            f" {spec.surrogate_key} is now the snapshot's text id (dbt_scd_id): legacy key values "
            "and their type are not kept, so tables that store it must join on the new value."
        )
    return note
