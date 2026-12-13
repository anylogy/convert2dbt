"""Mode B reladiff adapter and Mode A dbt-audit-helper-ext macro emitter."""

from __future__ import annotations

import importlib.util
from pathlib import Path
from typing import Any

from odi2dbt.convert.dbt_emitter import render_template
from odi2dbt.convert.egress_guard import sanitize_diagnostic_text
from odi2dbt.convert.engine import GeneratedFile


def is_reladiff_available() -> bool:
    return importlib.util.find_spec("reladiff") is not None


def _split_relation(relation: str) -> tuple[str | None, str]:
    parts = [p.strip().strip('"').strip("`").strip("[]") for p in relation.split(".") if p.strip()]
    if len(parts) >= 2:
        return parts[-2], parts[-1]
    return None, parts[-1] if parts else relation


def build_audit_helper_test_file(
    *,
    model_name: str,
    source_relation: str,
    target_relation: str,
    join_columns: list[str],
) -> GeneratedFile:
    source_schema, source_identifier = _split_relation(source_relation)
    content = render_template(
        "recon_audit_helper.sql.j2",
        model_name=model_name,
        source_relation=source_relation,
        source_schema=source_schema,
        source_identifier=source_identifier,
        target_relation=target_relation,
        join_columns=join_columns,
    )
    return GeneratedFile(
        relative_path=Path(f"analyses/reconcile/recon_{model_name}.sql"),
        content=content,
        file_kind="sql_model",
    )


def run_reladiff_table(
    *,
    source_uri: str,
    target_uri: str,
    source_table: str,
    target_table: str,
    join_columns: list[str],
) -> dict[str, Any]:
    if not is_reladiff_available():
        return {"available": False, "verdict": "NOT_RUN", "message": "reladiff package not installed."}

    import reladiff

    if not join_columns:
        raise ValueError("reladiff needs at least one join column")
    try:
        t1 = reladiff.connect_to_table(source_uri, source_table, join_columns)
        t2 = reladiff.connect_to_table(target_uri, target_table, join_columns)
        diffs = list(reladiff.diff_tables(t1, t2))
    except Exception as exc:
        raise RuntimeError(sanitize_diagnostic_text(str(exc))) from None
    # A changed row is reported twice ('-' old, '+' new): count distinct keys, not diff rows.
    key_len = len(join_columns)
    keys = {tuple(row[:key_len]) for _sign, row in diffs}
    return {
        "available": True,
        "verdict": "PASS" if not keys else "FAIL",
        "mismatched_keys": len(keys),
        "diff_rows": len(diffs),
        "samples": [{"sign": sign, "row": list(row)} for sign, row in diffs[:50]],
        "summary": f"{len(keys)} mismatched key(s)",
    }
