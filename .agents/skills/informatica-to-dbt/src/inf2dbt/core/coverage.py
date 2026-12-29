"""Migration coverage: which share of the ingested mappings is verified, converted or blocked.

Every ingested mapping lands in exactly one bucket, so the buckets add up to `mappings`:

- `verified`: signed off, with every target model still valid.
- `converted`: the latest conversion is CONVERTED, not signed off yet.
- `blocked`: the latest conversion is PARTIAL or FAILED.
- `offloaded`, `manual_redesign`, `dormant`: never converted to dbt; the route of the latest
  assessment says why.
- `pending`: not converted yet.

Percentages use every ingested mapping as the denominator, so offloaded, manual and dormant
mappings lower them. They round down, so 100.0 always means all of them.

Keep the copies in step: identical in both skills (`.github/scripts/check_shared_files.py`).
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping
from typing import Any

BUCKETS = (
    "verified",
    "converted",
    "blocked",
    "offloaded",
    "manual_redesign",
    "dormant",
    "pending",
)
_CONVERSION_BUCKETS = {
    "VERIFIED": "verified",
    "CONVERTED": "converted",
    "PARTIAL": "blocked",
    "FAILED": "blocked",
}
_ROUTE_BUCKETS = {
    "OFFLOAD_ETL": "offloaded",
    "MANUAL_REDESIGN": "manual_redesign",
    "SKIP_DORMANT": "dormant",
}


def coverage_bucket(conversion_status: str | None, route: str | None) -> str:
    """Bucket of one mapping; a conversion outranks the assessed route."""
    by_conversion = _CONVERSION_BUCKETS.get(conversion_status or "")
    if by_conversion is not None:
        return by_conversion
    return _ROUTE_BUCKETS.get(route or "", "pending")


def _pct(part: int, total: int) -> float:
    return (part * 1000 // total) / 10 if total else 0.0


def _row(counts: Counter[str]) -> dict[str, Any]:
    total = sum(counts.values())
    return {
        "mappings": total,
        **{bucket: counts[bucket] for bucket in BUCKETS},
        "converted_pct": _pct(counts["verified"] + counts["converted"], total),
        "verified_pct": _pct(counts["verified"], total),
    }


def summarize_coverage(
    mapping_ids: Iterable[str],
    *,
    conversions: Mapping[str, str],
    routes: Mapping[str, str],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """(overall coverage, coverage per folder) for the ingested mappings.

    `conversions` and `routes` hold the latest conversion status and assessed route by
    artifact id (`<folder>/<mapping>`).
    """
    total: Counter[str] = Counter()
    by_folder: dict[str, Counter[str]] = {}
    for artifact_id in sorted(set(mapping_ids)):
        bucket = coverage_bucket(conversions.get(artifact_id), routes.get(artifact_id))
        folder = artifact_id.rpartition("/")[0] or "-"
        total[bucket] += 1
        by_folder.setdefault(folder, Counter())[bucket] += 1
    return _row(total), [{"folder": f, **_row(c)} for f, c in sorted(by_folder.items())]
