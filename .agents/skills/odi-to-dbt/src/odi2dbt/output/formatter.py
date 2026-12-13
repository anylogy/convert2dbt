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
    lines: list[str] = []
    for key, val in payload.items():
        if isinstance(val, list) and val and isinstance(val[0], dict):
            lines.append(f"\n### {key} ({len(val)})\n")
            cols = list(val[0].keys())
            lines.append("| " + " | ".join(cols) + " |")
            lines.append("| " + " | ".join(":---" for _ in cols) + " |")
            for row in val:
                lines.append("| " + " | ".join(str(row.get(c, "")) for c in cols) + " |")
        else:
            lines.append(f"- **{key}**: `{val}`")
    return "\n".join(lines) + "\n"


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
