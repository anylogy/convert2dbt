"""Step 0 execution log loader (OPB_SESS_TASK_LOG / REP_SESS_LOG) for dead-code pruning."""

from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from inf2dbt.models.diagnostics import ConversionDiagnostic
from inf2dbt.models.ir import MappingIR

_FOLDER_COLS = ("folder_name", "subject_area", "folder")
_MAPPING_COLS = ("mapping_name", "mapping")
_WORKFLOW_COLS = ("workflow_name", "workflow")
_SESSION_COLS = ("session_name", "instance_name", "task_name", "sess_name")
_TIMESTAMP_COLS = (
    "actual_start",
    "start_time",
    "end_time",
    "last_executed_at",
    "run_time",
    "execution_time",
)
_STATUS_COLS = ("run_status_code", "status", "run_status")
_SUCCESS_VALUES = {"1", "succeeded", "success", "ok", "completed", "true"}

_DT_FORMATS = (
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M:%S.%f",
    "%Y/%m/%d %H:%M:%S",
    "%m/%d/%Y %H:%M:%S",
    "%m/%d/%Y %I:%M:%S %p",
    "%Y-%m-%d",
)


@dataclass
class ExecutionStats:
    execution_count: int = 0
    last_executed_at: datetime | None = None
    rows_seen: int = 0
    unusable_success_rows: int = 0

    def record(self, ts: datetime) -> None:
        self.execution_count += 1
        if self.last_executed_at is None or ts > self.last_executed_at:
            self.last_executed_at = ts


def _norm_key(value: Any) -> str | None:
    if value in (None, ""):
        return None
    cleaned = str(value).strip().lower()
    return cleaned or None


def _normalize_keys(names: list[str] | None) -> list[str]:
    keys: list[str] = []
    for name in names or []:
        key = _norm_key(name)
        if key and key not in keys:
            keys.append(key)
    return keys


def _normalize_session_keys(
    session_name: str | None = None,
    session_names: list[str] | None = None,
) -> list[str]:
    keys: list[str] = []
    if session_name:
        key = _norm_key(session_name)
        if key:
            keys.append(key)
    for name in session_names or []:
        key = _norm_key(name)
        if key and key not in keys:
            keys.append(key)
    return keys


def _merge_stats(stats_list: list[ExecutionStats]) -> ExecutionStats:
    if len(stats_list) == 1:
        return stats_list[0]
    merged = ExecutionStats()
    for st in stats_list:
        merged.execution_count += st.execution_count
        merged.rows_seen += st.rows_seen
        merged.unusable_success_rows += st.unusable_success_rows
        if st.last_executed_at is not None and (
            merged.last_executed_at is None or st.last_executed_at > merged.last_executed_at
        ):
            merged.last_executed_at = st.last_executed_at
    return merged


def _pick_column(row_lower: dict[str, Any], candidates: tuple[str, ...]) -> Any:
    for col in candidates:
        val = row_lower.get(col)
        if val is None:
            continue
        if isinstance(val, str) and not val.strip():
            continue
        return val
    return None


def _parse_timestamp(value: Any) -> datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=UTC)
    if isinstance(value, (int, float)):
        epoch = float(value)
        if epoch > 1e12:
            epoch /= 1000.0
        return datetime.fromtimestamp(epoch, tz=UTC)

    text = str(value).strip()
    if not text:
        return None
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
    except ValueError:
        pass
    for fmt in _DT_FORMATS:
        try:
            return datetime.strptime(text, fmt).replace(tzinfo=UTC)
        except ValueError:
            continue
    return None


def _is_successful(status_val: Any) -> bool:
    if status_val is None or status_val == "":
        return True
    return str(status_val).strip().lower() in _SUCCESS_VALUES


class ExecutionLogIndex:
    """In-memory index of successful PowerCenter executions within the lookback window."""

    def __init__(
        self,
        *,
        lookback_days: int = 365,
        as_of: datetime | None = None,
    ) -> None:
        self.lookback_days = lookback_days
        self.as_of = as_of or datetime.now(UTC)
        if self.as_of.tzinfo is None:
            self.as_of = self.as_of.replace(tzinfo=UTC)
        self.cutoff = self.as_of - timedelta(days=lookback_days)
        self._by_mapping: dict[str, ExecutionStats] = {}
        self._by_session: dict[str, ExecutionStats] = {}
        self._by_workflow: dict[str, ExecutionStats] = {}
        self._by_folder_mapping: dict[tuple[str, str], ExecutionStats] = {}
        self._by_folder_session: dict[tuple[str, str], ExecutionStats] = {}
        self._by_folder_workflow: dict[tuple[str, str], ExecutionStats] = {}
        self.rows_loaded: int = 0
        self.successful_runs_in_window: int = 0

    def _ingest_row(self, raw_row: dict[str, Any]) -> None:
        self.rows_loaded += 1
        row = {str(k).strip().lower(): v for k, v in raw_row.items() if k is not None}

        folder_key = _norm_key(_pick_column(row, _FOLDER_COLS))
        mapping_key = _norm_key(_pick_column(row, _MAPPING_COLS))
        session_key = _norm_key(_pick_column(row, _SESSION_COLS))
        workflow_key = _norm_key(_pick_column(row, _WORKFLOW_COLS))

        stats_entries: list[ExecutionStats] = []
        if folder_key:
            if mapping_key:
                stats_entries.append(
                    self._by_folder_mapping.setdefault((folder_key, mapping_key), ExecutionStats())
                )
            if session_key:
                stats_entries.append(
                    self._by_folder_session.setdefault((folder_key, session_key), ExecutionStats())
                )
            if workflow_key:
                stats_entries.append(
                    self._by_folder_workflow.setdefault(
                        (folder_key, workflow_key), ExecutionStats()
                    )
                )
        else:
            if mapping_key:
                stats_entries.append(self._by_mapping.setdefault(mapping_key, ExecutionStats()))
            if session_key:
                stats_entries.append(self._by_session.setdefault(session_key, ExecutionStats()))
            if workflow_key:
                stats_entries.append(self._by_workflow.setdefault(workflow_key, ExecutionStats()))

        status_val = _pick_column(row, _STATUS_COLS)
        if not _is_successful(status_val):
            for st in stats_entries:
                st.rows_seen += 1
            return

        ts = _parse_timestamp(_pick_column(row, _TIMESTAMP_COLS))
        if ts is None:
            for st in stats_entries:
                st.unusable_success_rows += 1
            return

        for st in stats_entries:
            st.rows_seen += 1

        if ts < self.cutoff or ts > self.as_of + timedelta(days=1):
            return

        self.successful_runs_in_window += 1
        for st in stats_entries:
            st.record(ts)

    def load_csv(self, path: Path) -> None:
        """Load OPB_SESS_TASK_LOG / REP_SESS_LOG export from CSV or TSV."""
        delimiter = "\t" if path.suffix.lower() == ".tsv" else ","
        with path.open("r", encoding="utf-8-sig", newline="") as fh:
            reader = csv.DictReader(fh, delimiter=delimiter)
            for row in reader:
                self._ingest_row(row)

    def load_parquet(self, path: Path) -> None:
        """Load execution logs from Parquet using DuckDB."""
        import duckdb

        con = duckdb.connect(":memory:")
        try:
            rel = con.execute("SELECT * FROM read_parquet(?)", [str(path)])
            cols = [desc[0] for desc in rel.description or []]
            for values in rel.fetchall():
                self._ingest_row(dict(zip(cols, values, strict=False)))
        finally:
            con.close()

    def load_paths(self, paths: list[Path]) -> None:
        """Load one or more CSV, TSV, or Parquet execution log files or directories."""
        for raw_path in paths:
            path = raw_path.expanduser().resolve()
            if not path.exists():
                raise FileNotFoundError(f"Execution log path does not exist: {raw_path}")
            if path.is_file():
                self._load_single(path)
            elif path.is_dir():
                for child in sorted(path.rglob("*")):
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

    def _resolve(
        self,
        *,
        mapping_name: str,
        folder_name: str | None = None,
        session_name: str | None = None,
        session_names: list[str] | None = None,
        workflow_names: list[str] | None = None,
        session_qualified: bool = False,
    ) -> tuple[ExecutionStats | None, bool]:
        """Return (active_stats, is_covered) for a mapping.

        ``active_stats`` is non-None only when at least one successful in-window run matched.
        ``is_covered`` is True only when loaded logs reliably cover this mapping (or its
        session/workflow) with zero unparseable successful timestamps blocking DORMANT.
        Folder-scoped log entries ``(folder_name, ...)`` take precedence and never bleed across
        folders sharing a workflow, session, or mapping name.
        """
        f_key = _norm_key(folder_name)
        m_key = _norm_key(mapping_name)
        s_keys = _normalize_session_keys(session_name, session_names)
        w_keys = _normalize_keys(workflow_names)

        def _lookup_mapping() -> ExecutionStats | None:
            if not m_key:
                return None
            if f_key:
                scoped = self._by_folder_mapping.get((f_key, m_key))
                if scoped is not None:
                    return scoped
            return self._by_mapping.get(m_key)

        def _lookup_sessions() -> list[ExecutionStats]:
            out: list[ExecutionStats] = []
            for k in s_keys:
                st = self._by_folder_session.get((f_key, k)) if f_key else None
                if st is None:
                    st = self._by_session.get(k)
                if st is not None:
                    out.append(st)
            return out

        def _lookup_workflows() -> list[ExecutionStats]:
            out: list[ExecutionStats] = []
            for k in w_keys:
                st = self._by_folder_workflow.get((f_key, k)) if f_key else None
                if st is None:
                    st = self._by_workflow.get(k)
                if st is not None:
                    out.append(st)
            return out

        m_stats = _lookup_mapping()
        s_stats = _lookup_sessions()
        w_stats = _lookup_workflows()

        if session_qualified and s_keys:
            active_s = [st for st in s_stats if st.execution_count > 0]
            if active_s:
                return _merge_stats(active_s), True
            if len(s_stats) == len(s_keys):
                if any(st.unusable_success_rows > 0 for st in s_stats):
                    return None, False
                if all(st.rows_seen > 0 for st in s_stats):
                    return None, True

        if m_stats is not None and m_stats.execution_count > 0:
            return m_stats, True
        active_s = [st for st in s_stats if st.execution_count > 0]
        if active_s:
            return _merge_stats(active_s), True

        if (m_stats is not None and m_stats.unusable_success_rows > 0) or any(
            st.unusable_success_rows > 0 for st in s_stats
        ):
            return None, False

        m_covered = m_stats is not None and m_stats.rows_seen > 0
        s_covered = (
            bool(s_keys)
            and len(s_stats) == len(s_keys)
            and all(st.rows_seen > 0 for st in s_stats)
        )
        if m_covered or s_covered:
            return None, True

        active_w = [st for st in w_stats if st.execution_count > 0]
        if active_w:
            return _merge_stats(active_w), True
        if w_keys and len(w_stats) == len(w_keys):
            if any(st.unusable_success_rows > 0 for st in w_stats):
                return None, False
            if all(st.rows_seen > 0 for st in w_stats):
                return None, True

        return None, False

    def lookup(
        self,
        *,
        mapping_name: str,
        folder_name: str | None = None,
        session_name: str | None = None,
        session_names: list[str] | None = None,
        workflow_names: list[str] | None = None,
    ) -> ExecutionStats | None:
        """Look up active execution statistics by mapping, then session, then workflow."""
        stats, _ = self._resolve(
            mapping_name=mapping_name,
            folder_name=folder_name,
            session_name=session_name,
            session_names=session_names,
            workflow_names=workflow_names,
        )
        return stats

    def is_covered(
        self,
        *,
        mapping_name: str,
        folder_name: str | None = None,
        session_name: str | None = None,
        session_names: list[str] | None = None,
        workflow_names: list[str] | None = None,
    ) -> bool:
        """Return True when loaded execution logs cover the mapping, session, or workflow."""
        _, covered = self._resolve(
            mapping_name=mapping_name,
            folder_name=folder_name,
            session_name=session_name,
            session_names=session_names,
            workflow_names=workflow_names,
        )
        return covered

    def apply_to_mapping(
        self,
        mapping: MappingIR,
        *,
        session_name: str | None = None,
        session_names: list[str] | None = None,
        workflow_names: list[str] | None = None,
    ) -> tuple[MappingIR, ConversionDiagnostic | None]:
        """Tag a MappingIR with ACTIVE, DORMANT, or UNKNOWN status from execution history."""
        effective_session = session_name or mapping.session_name
        stats, covered = self._resolve(
            mapping_name=mapping.mapping_name,
            folder_name=mapping.folder_name,
            session_name=effective_session,
            session_names=session_names,
            workflow_names=workflow_names,
            session_qualified=mapping.session_name is not None,
        )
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

        if not covered:
            updated = mapping.model_copy(
                update={
                    "activity_status": "UNKNOWN",
                    "execution_count_12m": None,
                    "last_executed_at": None,
                }
            )
            return updated, None

        updated = mapping.model_copy(
            update={
                "activity_status": "DORMANT",
                "execution_count_12m": 0,
                "last_executed_at": None,
            }
        )
        diag = ConversionDiagnostic.from_code(
            "INF-ING-004",
            source_artifact=updated.artifact_id,
            message=(
                f"Mapping '{updated.mapping_name}' had 0 successful runs within "
                f"the last {self.lookback_days} days; marked DORMANT (SKIP_DORMANT)."
            ),
        )
        return updated, diag
