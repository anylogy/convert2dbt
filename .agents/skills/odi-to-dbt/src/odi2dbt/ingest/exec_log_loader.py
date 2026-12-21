"""Step 0 execution log loader (ODI SNP_SESSION / SNP_SESS_STEP) for dead-code pruning.

Rules (fail closed, a wrong DORMANT drops a live load):
- Names are matched after normalization: upper case, runs of spaces/'-' -> '_', and a trailing
  scenario version (' 001', ' Version 001', '_VERSION_001') removed. The mapping name and the
  package name (package scenario) are both tried.
- Only SESS_STATUS 'D' (done) and 'M' (done with warnings) count as executions. 'E' (error),
  'R' (running), 'W' (waiting), 'Q' (queued) and empty/unknown statuses do not count.
- Timestamps: ISO 8601, 'YYYY/MM/DD HH24:MI:SS', and Oracle NLS 'DD-MON-RR[RR] HH24:MI:SS[.FF]'
  (English month abbreviations). Day/month-ambiguous forms such as '03/11/2026' and numeric epochs
  are rejected with ODI-ING-018 (ERROR); names on rejected rows stay UNKNOWN.
- Naive timestamps use `naive_tz` (default: the local time zone of the server running odi2dbt).
- ACTIVE: >= 1 counted run in the window. DORMANT (ODI-ING-004 WARNING): the name is in the log
  but has no counted run in the window and no rejected row. UNKNOWN (ODI-ING-017 WARNING): the
  name is not in the log, or some of its rows were rejected.
"""

from __future__ import annotations

import csv
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta, tzinfo
from pathlib import Path
from typing import Any

from odi2dbt.models.diagnostics import ConversionDiagnostic
from odi2dbt.models.ir import MappingIR

_MAPPING_COLS = ("mapping_name", "step_name", "scen_name", "sess_name", "mapping")
_PACKAGE_COLS = ("package_name", "pack_name", "workflow_name")
_TIMESTAMP_COLS = (
    "sess_beg",
    "step_beg",
    "start_time",
    "sess_end",
    "end_time",
    "last_executed_at",
    "run_time",
)
_STATUS_COLS = ("sess_status", "step_status", "status", "run_status_code")

_SUCCESS_VALUES = {"d", "m", "done", "warning", "succeeded", "success", "completed"}

_MONTHS = {
    "JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
    "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
}  # fmt: skip
_ORACLE_TS_RE = re.compile(
    r"^(\d{1,2})-([A-Za-z]{3})-(\d{2}|\d{4})(?:[ T](\d{1,2})[:.](\d{2})[:.](\d{2})(?:[.,](\d{1,9}))?)?$"
)
_YMD_SLASH_RE = re.compile(
    r"^(\d{4})/(\d{1,2})/(\d{1,2})(?: (\d{1,2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?)?$"
)

_NAME_SEP_RE = re.compile(r"[\s\-]+")


class TimestampParseError(ValueError):
    pass


def _strip_version_suffix(text: str) -> str:
    """Strip trailing ``VERSION|VER <digits>`` or ``<whitespace><3 digits>`` suffixes."""
    head = text.rstrip("0123456789")
    digit_count = len(text) - len(head)
    if digit_count == 0:
        return text
    before_digits = head.rstrip(" _")
    for kw in ("VERSION", "VER"):
        if before_digits.endswith(kw):
            base = before_digits[: -len(kw)]
            trimmed = base.rstrip(" _")
            if len(trimmed) < len(base):
                return trimmed
    if digit_count == 3:
        trimmed = head.rstrip()
        if len(trimmed) < len(head):
            return trimmed
    return text


def normalize_scenario_name(name: str) -> str:
    """Normalize a mapping, package, or scenario name for log matching."""
    text = name.strip().upper()
    text = _strip_version_suffix(text).strip()
    return _NAME_SEP_RE.sub("_", text)


@dataclass
class ExecutionStats:
    execution_count: int = 0
    last_executed_at: datetime | None = None
    rows_seen: int = 0
    rows_rejected: int = 0
    statuses: dict[str, int] = field(default_factory=dict)

    def record(self, ts: datetime) -> None:
        self.execution_count += 1
        if self.last_executed_at is None or ts > self.last_executed_at:
            self.last_executed_at = ts


def _pick_column(row_lower: dict[str, Any], candidates: tuple[str, ...]) -> Any:
    for col in candidates:
        if col in row_lower and row_lower[col] not in (None, ""):
            return row_lower[col]
    return None


def _frac_to_us(frac: str | None) -> int:
    if not frac:
        return 0
    return int((frac + "000000")[:6])


def parse_log_timestamp(value: Any, *, naive_tz: tzinfo) -> datetime:
    """Parse one log timestamp. Raises TimestampParseError when not parseable or ambiguous."""
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=naive_tz)
    if isinstance(value, (int, float)):
        raise TimestampParseError(
            f"numeric timestamp {value!r} is ambiguous (seconds or milliseconds)"
        )
    text = str(value).strip()
    if not text:
        raise TimestampParseError("empty timestamp")

    m = _ORACLE_TS_RE.match(text)
    if m:
        day, mon, year_txt, hh, mi, ss, frac = m.groups()
        month = _MONTHS.get(mon.upper())
        if month is None:
            raise TimestampParseError(
                f"unknown month abbreviation '{mon}' (English NLS names expected)"
            )
        year = int(year_txt)
        if len(year_txt) == 2:
            year += 2000 if year < 50 else 1900  # Oracle RR rule
        try:
            dt = datetime(
                year, month, int(day), int(hh or 0), int(mi or 0), int(ss or 0), _frac_to_us(frac)
            )
        except ValueError as exc:
            raise TimestampParseError(str(exc)) from exc
        return dt.replace(tzinfo=naive_tz)

    m = _YMD_SLASH_RE.match(text)
    if m:
        y, mo, d, hh, mi, ss, frac = m.groups()
        try:
            dt = datetime(
                int(y), int(mo), int(d), int(hh or 0), int(mi or 0), int(ss or 0), _frac_to_us(frac)
            )
        except ValueError as exc:
            raise TimestampParseError(str(exc)) from exc
        return dt.replace(tzinfo=naive_tz)

    if re.match(r"^\d{4}-\d{2}-\d{2}", text):
        iso = text.replace("Z", "+00:00")
        # Python accepts at most 6 fractional digits; Oracle exports up to 9.
        iso = re.sub(r"(\.\d{6})\d+", r"\1", iso)
        try:
            dt = datetime.fromisoformat(iso)
        except ValueError as exc:
            raise TimestampParseError(str(exc)) from exc
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=naive_tz)

    raise TimestampParseError(
        f"unsupported or ambiguous timestamp '{text}' (use ISO 8601, YYYY/MM/DD, or DD-MON-RR)"
    )


def _is_successful(status_val: Any) -> bool:
    if status_val is None or status_val == "":
        return False
    return str(status_val).strip().lower() in _SUCCESS_VALUES


def _local_tz() -> tzinfo:
    tz = datetime.now().astimezone().tzinfo
    return tz if tz is not None else UTC


class OdiExecutionLogIndex:
    """In-memory index of successful ODI executions within the configured lookback window."""

    def __init__(
        self,
        *,
        lookback_days: int = 365,
        as_of: datetime | None = None,
        naive_tz: tzinfo | None = None,
    ) -> None:
        self.lookback_days = lookback_days
        self.naive_tz = naive_tz or _local_tz()
        self.as_of = as_of or datetime.now(UTC)
        if self.as_of.tzinfo is None:
            self.as_of = self.as_of.replace(tzinfo=self.naive_tz)
        self.cutoff = self.as_of - timedelta(days=lookback_days)
        self._by_name: dict[str, ExecutionStats] = {}
        self.rows_loaded: int = 0
        self.successful_runs_in_window: int = 0
        self.rows_rejected: int = 0
        self.diagnostics: list[ConversionDiagnostic] = []
        self._current_source = "execution-log"
        self._rejects_by_source: dict[str, list[str]] = {}

    def _names_of(self, row: dict[str, Any]) -> list[str]:
        keys: list[str] = []
        for col in _MAPPING_COLS + _PACKAGE_COLS:
            val = row.get(col)
            if val not in (None, ""):
                key = normalize_scenario_name(str(val))
                if key and key not in keys:
                    keys.append(key)
        return keys

    def _ingest_row(self, raw_row: dict[str, Any]) -> None:
        self.rows_loaded += 1
        row = {str(k).strip().lower(): v for k, v in raw_row.items() if k is not None}
        names = self._names_of(row)
        if not names:
            return
        status = _pick_column(row, _STATUS_COLS)
        status_key = str(status).strip().upper() if status not in (None, "") else "<empty>"
        stats_list = [self._by_name.setdefault(n, ExecutionStats()) for n in names]
        for st in stats_list:
            st.rows_seen += 1
            st.statuses[status_key] = st.statuses.get(status_key, 0) + 1

        raw_ts = _pick_column(row, _TIMESTAMP_COLS)
        try:
            ts = parse_log_timestamp(raw_ts, naive_tz=self.naive_tz)
        except TimestampParseError as exc:
            self.rows_rejected += 1
            for st in stats_list:
                st.rows_rejected += 1
            self._rejects_by_source.setdefault(self._current_source, []).append(
                f"{names[0]}: {exc}"
            )
            return

        if not _is_successful(status):
            return
        if ts < self.cutoff or ts > self.as_of + timedelta(days=1):
            return
        self.successful_runs_in_window += 1
        for st in stats_list:
            st.record(ts)

    def _flush_rejects(self) -> None:
        for source, problems in self._rejects_by_source.items():
            sample = "; ".join(problems[:3])
            self.diagnostics.append(
                ConversionDiagnostic.from_code(
                    "ODI-ING-018",
                    source_artifact=source,
                    message=f"{len(problems)} execution log row(s) rejected ({sample}).",
                )
            )
        self._rejects_by_source.clear()

    def load_csv(self, path: Path) -> None:
        delimiter = "\t" if path.suffix.lower() == ".tsv" else ","
        self._current_source = path.name
        with path.open("r", encoding="utf-8-sig", newline="") as fh:
            for row in csv.DictReader(fh, delimiter=delimiter):
                self._ingest_row(row)
        self._flush_rejects()

    def load_parquet(self, path: Path) -> None:
        self._current_source = path.name
        import duckdb

        con = duckdb.connect(":memory:")
        try:
            rel = con.execute("SELECT * FROM read_parquet(?)", [str(path)])
            cols = [desc[0] for desc in rel.description or []]
            for values in rel.fetchall():
                self._ingest_row(dict(zip(cols, values, strict=False)))
        finally:
            con.close()
        self._flush_rejects()

    def load_paths(self, paths: list[Path]) -> None:
        for raw in paths:
            p = raw.expanduser().resolve()
            if not p.exists():
                raise FileNotFoundError(f"Execution log path does not exist: {raw}")
            if p.is_file():
                self._load_single(p)
            elif p.is_dir():
                for child in sorted(p.rglob("*")):
                    if child.is_file() and child.suffix.lower() in (".csv", ".tsv", ".parquet"):
                        self._load_single(child)

    def _load_single(self, path: Path) -> None:
        suffix = path.suffix.lower()
        if suffix in (".csv", ".tsv"):
            self.load_csv(path)
        elif suffix == ".parquet":
            self.load_parquet(path)
        else:
            raise ValueError(f"Unsupported execution log format: {path}")

    def lookup(
        self, *, mapping_name: str, package_name: str | None = None
    ) -> ExecutionStats | None:
        """Merged stats for the mapping scenario and the package scenario (None when not in log)."""
        keys = [normalize_scenario_name(mapping_name)]
        if package_name:
            keys.append(normalize_scenario_name(package_name))
        found = [self._by_name[k] for k in dict.fromkeys(keys) if k in self._by_name]
        if not found:
            return None
        merged = ExecutionStats()
        for st in found:
            merged.execution_count += st.execution_count
            merged.rows_seen += st.rows_seen
            merged.rows_rejected += st.rows_rejected
            for k, v in st.statuses.items():
                merged.statuses[k] = merged.statuses.get(k, 0) + v
            if st.last_executed_at and (
                merged.last_executed_at is None or st.last_executed_at > merged.last_executed_at
            ):
                merged.last_executed_at = st.last_executed_at
        return merged

    def apply_to_mapping(self, mapping: MappingIR) -> tuple[MappingIR, ConversionDiagnostic | None]:
        stats = self.lookup(mapping_name=mapping.mapping_name, package_name=mapping.package_name)
        if stats is not None and stats.execution_count > 0:
            updated = mapping.model_copy(
                update={
                    "activity_status": "ACTIVE",
                    "execution_count_12m": stats.execution_count,
                    "last_executed_at": (
                        stats.last_executed_at.isoformat() if stats.last_executed_at else None
                    ),
                }
            )
            return updated, None

        if stats is None or stats.rows_rejected > 0:
            reason = (
                "is not in the execution log"
                if stats is None
                else f"has {stats.rows_rejected} execution log row(s) with unusable timestamps"
            )
            updated = mapping.model_copy(
                update={
                    "activity_status": "UNKNOWN",
                    "execution_count_12m": None,
                    "last_executed_at": None,
                }
            )
            diag = ConversionDiagnostic.from_code(
                "ODI-ING-017",
                source_artifact=updated.artifact_id,
                message=(
                    f"Mapping '{updated.mapping_name}' {reason} (names tried: "
                    f"{normalize_scenario_name(updated.mapping_name)}"
                    f"{', ' + normalize_scenario_name(updated.package_name) if updated.package_name else ''}); "
                    "activity UNKNOWN."
                ),
            )
            return updated, diag

        updated = mapping.model_copy(
            update={
                "activity_status": "DORMANT",
                "execution_count_12m": 0,
                "last_executed_at": None,
            }
        )
        status_txt = ", ".join(f"{k}={v}" for k, v in sorted(stats.statuses.items()))
        diag = ConversionDiagnostic.from_code(
            "ODI-ING-004",
            source_artifact=updated.artifact_id,
            message=(
                f"Mapping '{updated.mapping_name}' had 0 successful (D/M) runs within the last "
                f"{self.lookback_days} days ({stats.rows_seen} log row(s): {status_txt}); marked DORMANT. "
                "SKIP_DORMANT needs explicit approval in the proposal."
            ),
        )
        return updated, diag
