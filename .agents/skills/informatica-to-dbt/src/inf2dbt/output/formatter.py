"""TOON, JSON, and Markdown formatters with --fields column projection."""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from typing import Any, Literal

import toon_format

OutputFormat = Literal["toon", "json", "md"]


def parse_fields(fields_arg: str | Iterable[str] | None) -> list[str]:
    """Parse a comma-separated or iterable --fields list, preserving order and deduplicating."""
    if not fields_arg:
        return []
    raw = (
        [part.strip() for part in fields_arg.split(",")]
        if isinstance(fields_arg, str)
        else [str(part).strip() for part in fields_arg]
    )
    seen: set[str] = set()
    ordered: list[str] = []
    for item in raw:
        if item and item not in seen:
            seen.add(item)
            ordered.append(item)
    return ordered


def project_rows(
    rows: list[dict[str, Any]],
    fields: list[str] | None = None,
) -> list[dict[str, Any]]:
    """Project each row dict down to the requested ordered columns."""
    if not fields:
        return rows
    return [{col: row.get(col, "") for col in fields} for row in rows]


def _render_markdown_table(rows: list[Mapping[str, Any]]) -> str:
    if not rows:
        return "_0 results found._"
    cols = list(rows[0].keys())
    header = "| " + " | ".join(cols) + " |"
    sep = "| " + " | ".join(":---" for _ in cols) + " |"
    lines = [header, sep]
    for row in rows:
        vals = [str(row.get(c, "")).replace("|", "\\|").replace("\n", " ") for c in cols]
        lines.append("| " + " | ".join(vals) + " |")
    return "\n".join(lines)


def format_markdown(payload: dict[str, Any]) -> str:
    """Render a structured payload into readable Markdown key-values and tables."""
    sections: list[str] = []
    scalar_lines: list[str] = []
    for key, val in payload.items():
        if isinstance(val, list) and (not val or isinstance(val[0], Mapping)):
            sections.append(f"### {key}\n\n{_render_markdown_table(val)}")
        elif isinstance(val, Mapping):
            kv = "\n".join(f"- **{k}**: `{v}`" for k, v in val.items()) if val else "_None._"
            sections.append(f"### {key}\n\n{kv}")
        else:
            scalar_lines.append(f"- **{key}**: `{val}`")
    if scalar_lines:
        sections.insert(0, "\n".join(scalar_lines))
    return "\n\n".join(sections)


def format_output(
    payload: dict[str, Any],
    *,
    fmt: OutputFormat = "toon",
) -> str:
    """Serialize structured output in TOON (default), JSON, or Markdown."""
    if fmt == "json":
        return json.dumps(payload, indent=2, ensure_ascii=False, default=str)
    if fmt == "md":
        return format_markdown(payload)
    if fmt == "toon":
        return toon_format.encode(payload)
    raise ValueError(f"Unsupported output format: {fmt}")
