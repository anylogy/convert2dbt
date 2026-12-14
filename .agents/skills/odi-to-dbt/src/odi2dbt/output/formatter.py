"""TOON, JSON, and Markdown output formatting with optional --fields projection."""

from __future__ import annotations

import json
from typing import Any, Literal

import toon_format

OutputFormat = Literal["toon", "json", "md"]


def project_rows(rows: list[dict[str, Any]], fields: list[str] | None) -> list[dict[str, Any]]:
    if not fields:
        return rows
    return [{k: r.get(k) for k in fields if k in r} for r in rows]


def _render_markdown(payload: dict[str, Any]) -> str:
    scalar_lines: list[str] = []
    sections: list[str] = []
    for key, val in payload.items():
        if isinstance(val, list) and val and isinstance(val[0], dict):
            table_lines = [f"### {key} ({len(val)})", ""]
            cols = list(val[0].keys())
            table_lines.append("| " + " | ".join(cols) + " |")
            table_lines.append("| " + " | ".join(":---" for _ in cols) + " |")
            for row in val:
                cells = [
                    str(row.get(c, "")).replace("|", "\\|").replace("\n", " ")
                    for c in cols
                ]
                table_lines.append("| " + " | ".join(cells) + " |")
            sections.append("\n".join(table_lines))
        elif isinstance(val, dict):
            kv_lines = [f"### {key}", ""]
            if not val:
                kv_lines.append("_None._")
            else:
                for k, v in val.items():
                    kv_lines.append(f"- **{k}**: `{v}`")
            sections.append("\n".join(kv_lines))
        else:
            scalar_lines.append(f"- **{key}**: `{val}`")
    if scalar_lines:
        sections.insert(0, "\n".join(scalar_lines))
    return "\n\n".join(sections) + "\n"


def format_output(
    payload: dict[str, Any],
    fmt: OutputFormat = "toon",
    *,
    fields: list[str] | None = None,
    list_keys: tuple[str, ...] = ("mappings", "assessments", "diagnostics"),
) -> str:
    out = dict(payload)
    if fields:
        for lk in list_keys:
            if lk in out and isinstance(out[lk], list) and out[lk] and isinstance(out[lk][0], dict):
                out[lk] = project_rows(out[lk], fields)

    if fmt == "json":
        return json.dumps(out, indent=2, default=str)
    if fmt == "md":
        return _render_markdown(out)
    return toon_format.encode(out)
