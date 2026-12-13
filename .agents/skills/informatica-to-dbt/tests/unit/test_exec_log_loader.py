from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import duckdb

from inf2dbt.ingest.exec_log_loader import ExecutionLogIndex
from inf2dbt.ingest.normalizer import normalize_bundles
from inf2dbt.ingest.splitter import split_powermart_xml
from inf2dbt.ingest.xml_loader import load_powermart_xml

_SPLIT_SESSIONS_XML = """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="F1" SHARED="NOTSHARED">
      <SOURCE NAME="S1" DATABASETYPE="Oracle">
        <SOURCEFIELD NAME="ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
      </SOURCE>
      <TARGET NAME="T1" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
      </TARGET>
      <MAPPING NAME="m_two">
        <INSTANCE NAME="S1" TRANSFORMATION_NAME="S1"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="T1" TRANSFORMATION_NAME="T1"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
      </MAPPING>
      <SESSION NAME="s_m_two_active" MAPPINGNAME="m_two" REUSABLE="YES">
        <ATTRIBUTE NAME="Treat source rows as" VALUE="Insert"/>
      </SESSION>
      <SESSION NAME="s_m_two_dormant" MAPPINGNAME="m_two" REUSABLE="YES">
        <ATTRIBUTE NAME="Treat source rows as" VALUE="Update"/>
      </SESSION>
      <SESSION NAME="s_m_two_unknown" MAPPINGNAME="m_two" REUSABLE="YES">
        <ATTRIBUTE NAME="Treat source rows as" VALUE="Data Driven"/>
      </SESSION>
      <WORKFLOW NAME="wf_two">
        <TASKINSTANCE NAME="s_m_two_active" TASKNAME="s_m_two_active" TASKTYPE="Session"/>
        <TASKINSTANCE NAME="s_m_two_dormant" TASKNAME="s_m_two_dormant" TASKTYPE="Session"/>
        <TASKINSTANCE NAME="s_m_two_unknown" TASKNAME="s_m_two_unknown" TASKTYPE="Session"/>
      </WORKFLOW>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""


_UNSPLIT_MULTI_SESSION_XML = """<?xml version="1.0" encoding="UTF-8"?>
<POWERMART>
  <REPOSITORY NAME="R1">
    <FOLDER NAME="F1" SHARED="NOTSHARED">
      <SOURCE NAME="S1" DATABASETYPE="Oracle">
        <SOURCEFIELD NAME="ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
      </SOURCE>
      <TARGET NAME="T1" DATABASETYPE="Oracle">
        <TARGETFIELD NAME="ID" DATATYPE="integer" PRECISION="10" SCALE="0"/>
      </TARGET>
      <MAPPING NAME="m_shared">
        <INSTANCE NAME="S1" TRANSFORMATION_NAME="S1"
                  TRANSFORMATION_TYPE="Source Definition" TYPE="SOURCE"/>
        <INSTANCE NAME="T1" TRANSFORMATION_NAME="T1"
                  TRANSFORMATION_TYPE="Target Definition" TYPE="TARGET"/>
      </MAPPING>
      <SESSION NAME="s_shared_daily" MAPPINGNAME="m_shared" REUSABLE="YES">
        <ATTRIBUTE NAME="Treat source rows as" VALUE="Insert"/>
      </SESSION>
      <SESSION NAME="s_shared_monthly" MAPPINGNAME="m_shared" REUSABLE="YES">
        <ATTRIBUTE NAME="Treat source rows as" VALUE="Insert"/>
      </SESSION>
    </FOLDER>
  </REPOSITORY>
</POWERMART>
"""


def test_exec_log_csv_marks_active_and_dormant(
    employees_xml_path: Path,
    tmp_path: Path,
) -> None:
    log_csv = tmp_path / "opb_sess_task_log.csv"
    log_csv.write_text(
        "WORKFLOW_NAME,MAPPING_NAME,SESSION_NAME,ACTUAL_START,RUN_STATUS_CODE\n"
        "wf_m_employees_load,m_employees_load,s_m_employees_load,2026-11-01 03:00:00,1\n"
        "wf_m_employees_load,m_employees_load,s_m_employees_load,2026-11-15 03:00:00,1\n"
        "wf_m_employees_load,m_employees_load,s_m_employees_load,2026-11-20 03:00:00,3\n"
        "wf_old,m_old_mapping,s_old,2024-01-01 01:00:00,1\n",
        encoding="utf-8",
    )

    as_of = datetime(2026, 12, 1, tzinfo=UTC)
    idx = ExecutionLogIndex(lookback_days=365, as_of=as_of)
    idx.load_csv(log_csv)

    mapping = split_powermart_xml(load_powermart_xml(employees_xml_path)).mappings[0]
    active_m, diag = idx.apply_to_mapping(mapping, workflow_names=["wf_m_employees_load"])
    assert diag is None
    assert active_m.activity_status == "ACTIVE"
    assert active_m.execution_count_12m == 2
    assert active_m.last_executed_at == "2026-11-15T03:00:00+00:00"

    dormant_source = mapping.model_copy(update={"mapping_name": "m_old_mapping"})
    dormant_m, dormant_diag = idx.apply_to_mapping(dormant_source)
    assert dormant_m.activity_status == "DORMANT"
    assert dormant_m.execution_count_12m == 0
    assert dormant_diag is not None
    assert dormant_diag.code == "INF-ING-004"


def test_exec_log_parquet_loader(
    employees_xml_path: Path,
    tmp_path: Path,
) -> None:
    parquet_path = tmp_path / "rep_sess_log.parquet"
    con = duckdb.connect(":memory:")
    con.execute(
        f"""
        COPY (
            SELECT
                'wf_m_employees_load' AS WORKFLOW_NAME,
                'm_employees_load' AS MAPPING_NAME,
                's_m_employees_load' AS SESSION_NAME,
                '2026-10-10 12:00:00' AS START_TIME,
                'SUCCEEDED' AS STATUS
        ) TO '{parquet_path}' (FORMAT PARQUET)
        """
    )
    con.close()

    idx = ExecutionLogIndex(lookback_days=365, as_of=datetime(2026, 12, 1, tzinfo=UTC))
    idx.load_paths([parquet_path])

    mapping = split_powermart_xml(load_powermart_xml(employees_xml_path)).mappings[0]
    updated, diag = idx.apply_to_mapping(mapping)
    assert diag is None
    assert updated.activity_status == "ACTIVE"
    assert updated.execution_count_12m == 1


def test_exec_log_mapping_keyed_dormant_vs_unknown(
    employees_xml_path: Path,
    tmp_path: Path,
) -> None:
    log_csv = tmp_path / "mapping_log.csv"
    log_csv.write_text(
        "MAPPING_NAME,ACTUAL_START,RUN_STATUS_CODE\n"
        "m_active,2026-11-10 02:00:00,1\n"
        "m_old,2024-01-01 01:00:00,1\n"
        "m_failed,2026-11-20 04:00:00,3\n"
        "m_bad_ts,not-a-timestamp,1\n",
        encoding="utf-8",
    )

    idx = ExecutionLogIndex(lookback_days=365, as_of=datetime(2026, 12, 1, tzinfo=UTC))
    idx.load_csv(log_csv)
    base = split_powermart_xml(load_powermart_xml(employees_xml_path)).mappings[0]

    active_m, active_diag = idx.apply_to_mapping(
        base.model_copy(update={"mapping_name": "m_active"})
    )
    assert active_diag is None
    assert active_m.activity_status == "ACTIVE"
    assert active_m.execution_count_12m == 1

    old_m, old_diag = idx.apply_to_mapping(base.model_copy(update={"mapping_name": "m_old"}))
    assert old_m.activity_status == "DORMANT"
    assert old_m.execution_count_12m == 0
    assert old_diag is not None and old_diag.code == "INF-ING-004"

    failed_m, failed_diag = idx.apply_to_mapping(
        base.model_copy(update={"mapping_name": "m_failed"})
    )
    assert failed_m.activity_status == "DORMANT"
    assert failed_m.execution_count_12m == 0
    assert failed_diag is not None and failed_diag.code == "INF-ING-004"

    uncovered_m, uncovered_diag = idx.apply_to_mapping(
        base.model_copy(update={"mapping_name": "m_never_logged"})
    )
    assert uncovered_diag is None
    assert uncovered_m.activity_status == "UNKNOWN"
    assert uncovered_m.execution_count_12m is None
    assert uncovered_m.last_executed_at is None

    bad_ts_m, bad_ts_diag = idx.apply_to_mapping(
        base.model_copy(update={"mapping_name": "m_bad_ts"})
    )
    assert bad_ts_diag is None
    assert bad_ts_m.activity_status == "UNKNOWN"
    assert bad_ts_m.execution_count_12m is None


def test_exec_log_session_keyed_unsplit_mapping_via_normalizer(
    employees_xml_path: Path,
    tmp_path: Path,
) -> None:
    bundle = split_powermart_xml(load_powermart_xml(employees_xml_path))
    as_of = datetime(2026, 12, 1, tzinfo=UTC)

    active_csv = tmp_path / "sess_active.csv"
    active_csv.write_text(
        "SESSION_NAME,ACTUAL_START,RUN_STATUS_CODE\n"
        "s_m_employees_load,2026-11-15 03:00:00,1\n",
        encoding="utf-8",
    )
    idx_active = ExecutionLogIndex(lookback_days=365, as_of=as_of)
    idx_active.load_csv(active_csv)
    corpus_active = normalize_bundles([bundle], exec_logs=idx_active)
    m_active = corpus_active.mappings[0]
    assert m_active.session_name is None
    assert m_active.activity_status == "ACTIVE"
    assert m_active.execution_count_12m == 1
    assert not any(d.code == "INF-ING-004" for d in corpus_active.diagnostics)

    dormant_csv = tmp_path / "sess_dormant.csv"
    dormant_csv.write_text(
        "SESSION_NAME,ACTUAL_START,RUN_STATUS_CODE\n"
        "s_m_employees_load,2026-11-20 03:00:00,3\n",
        encoding="utf-8",
    )
    idx_dormant = ExecutionLogIndex(lookback_days=365, as_of=as_of)
    idx_dormant.load_csv(dormant_csv)
    corpus_dormant = normalize_bundles([bundle], exec_logs=idx_dormant)
    m_dormant = corpus_dormant.mappings[0]
    assert m_dormant.session_name is None
    assert m_dormant.activity_status == "DORMANT"
    assert m_dormant.execution_count_12m == 0
    assert any(d.code == "INF-ING-004" for d in corpus_dormant.diagnostics)

    uncovered_csv = tmp_path / "sess_other.csv"
    uncovered_csv.write_text(
        "SESSION_NAME,ACTUAL_START,RUN_STATUS_CODE\n"
        "s_some_other_job,2026-11-15 03:00:00,1\n",
        encoding="utf-8",
    )
    idx_uncovered = ExecutionLogIndex(lookback_days=365, as_of=as_of)
    idx_uncovered.load_csv(uncovered_csv)
    corpus_uncovered = normalize_bundles([bundle], exec_logs=idx_uncovered)
    m_uncovered = corpus_uncovered.mappings[0]
    assert m_uncovered.session_name is None
    assert m_uncovered.activity_status == "UNKNOWN"
    assert m_uncovered.execution_count_12m is None
    assert not any(d.code == "INF-ING-004" for d in corpus_uncovered.diagnostics)


def test_exec_log_session_keyed_split_mappings_via_normalizer(tmp_path: Path) -> None:
    xml_path = tmp_path / "split_sessions.xml"
    xml_path.write_text(_SPLIT_SESSIONS_XML, encoding="utf-8")
    bundle = split_powermart_xml(load_powermart_xml(xml_path))
    as_of = datetime(2026, 12, 1, tzinfo=UTC)

    sess_csv = tmp_path / "split_sess_only.csv"
    sess_csv.write_text(
        "SESSION_NAME,ACTUAL_START,RUN_STATUS_CODE\n"
        "s_m_two_active,2026-11-18 05:00:00,1\n"
        "s_m_two_dormant,2024-01-01 05:00:00,1\n"
        "s_m_two_dormant,2026-11-19 05:00:00,3\n",
        encoding="utf-8",
    )
    idx = ExecutionLogIndex(lookback_days=365, as_of=as_of)
    idx.load_csv(sess_csv)
    corpus = normalize_bundles([bundle], exec_logs=idx)

    by_sess = {m.session_name: m for m in corpus.mappings}
    assert set(by_sess.keys()) == {"s_m_two_active", "s_m_two_dormant", "s_m_two_unknown"}
    assert by_sess["s_m_two_active"].activity_status == "ACTIVE"
    assert by_sess["s_m_two_active"].execution_count_12m == 1
    assert by_sess["s_m_two_dormant"].activity_status == "DORMANT"
    assert by_sess["s_m_two_dormant"].execution_count_12m == 0
    assert by_sess["s_m_two_unknown"].activity_status == "UNKNOWN"
    assert by_sess["s_m_two_unknown"].execution_count_12m is None
    dormant_diags = [d for d in corpus.diagnostics if d.code == "INF-ING-004"]
    assert [d.source_artifact for d in dormant_diags] == ["F1/m_two@s_m_two_dormant"]

    full_csv = tmp_path / "split_full.csv"
    full_csv.write_text(
        "WORKFLOW_NAME,MAPPING_NAME,SESSION_NAME,ACTUAL_START,RUN_STATUS_CODE\n"
        "wf_two,m_two,s_m_two_active,2026-11-18 05:00:00,1\n"
        "wf_two,m_two,s_m_two_dormant,2024-01-01 05:00:00,1\n",
        encoding="utf-8",
    )
    idx_full = ExecutionLogIndex(lookback_days=365, as_of=as_of)
    idx_full.load_csv(full_csv)
    corpus_full = normalize_bundles([bundle], exec_logs=idx_full)

    by_sess_full = {m.session_name: m for m in corpus_full.mappings}
    assert by_sess_full["s_m_two_active"].activity_status == "ACTIVE"
    assert by_sess_full["s_m_two_dormant"].activity_status == "DORMANT"
    assert by_sess_full["s_m_two_dormant"].execution_count_12m == 0


def test_exec_log_unsplit_multiple_identical_sessions(tmp_path: Path) -> None:
    xml_path = tmp_path / "unsplit_multi.xml"
    xml_path.write_text(_UNSPLIT_MULTI_SESSION_XML, encoding="utf-8")
    bundle = split_powermart_xml(load_powermart_xml(xml_path))
    as_of = datetime(2026, 12, 1, tzinfo=UTC)

    both_active = tmp_path / "both_active.csv"
    both_active.write_text(
        "SESSION_NAME,ACTUAL_START,RUN_STATUS_CODE\n"
        "s_shared_daily,2026-11-10 01:00:00,1\n"
        "s_shared_daily,2026-11-11 01:00:00,1\n"
        "s_shared_monthly,2026-11-15 02:00:00,1\n",
        encoding="utf-8",
    )
    idx1 = ExecutionLogIndex(lookback_days=365, as_of=as_of)
    idx1.load_csv(both_active)
    m1 = normalize_bundles([bundle], exec_logs=idx1).mappings[0]
    assert m1.session_name is None
    assert m1.activity_status == "ACTIVE"
    assert m1.execution_count_12m == 3
    assert m1.last_executed_at == "2026-11-15T02:00:00+00:00"

    partial_cov = tmp_path / "partial_cov.csv"
    partial_cov.write_text(
        "SESSION_NAME,ACTUAL_START,RUN_STATUS_CODE\n"
        "s_shared_daily,2026-11-10 01:00:00,3\n",
        encoding="utf-8",
    )
    idx2 = ExecutionLogIndex(lookback_days=365, as_of=as_of)
    idx2.load_csv(partial_cov)
    c2 = normalize_bundles([bundle], exec_logs=idx2)
    assert c2.mappings[0].activity_status == "UNKNOWN"
    assert c2.mappings[0].execution_count_12m is None
    assert not any(d.code == "INF-ING-004" for d in c2.diagnostics)

    all_dormant = tmp_path / "all_dormant.csv"
    all_dormant.write_text(
        "SESSION_NAME,ACTUAL_START,RUN_STATUS_CODE\n"
        "s_shared_daily,2026-11-10 01:00:00,3\n"
        "s_shared_monthly,2024-01-01 01:00:00,1\n",
        encoding="utf-8",
    )
    idx3 = ExecutionLogIndex(lookback_days=365, as_of=as_of)
    idx3.load_csv(all_dormant)
    c3 = normalize_bundles([bundle], exec_logs=idx3)
    assert c3.mappings[0].activity_status == "DORMANT"
    assert c3.mappings[0].execution_count_12m == 0
    assert any(d.code == "INF-ING-004" for d in c3.diagnostics)


def test_exec_log_workflow_keyed_and_empty_log(
    employees_xml_path: Path,
    tmp_path: Path,
) -> None:
    base = split_powermart_xml(load_powermart_xml(employees_xml_path)).mappings[0]
    as_of = datetime(2026, 12, 1, tzinfo=UTC)

    wf_csv = tmp_path / "wf_only.csv"
    wf_csv.write_text(
        "WORKFLOW_NAME,ACTUAL_START,RUN_STATUS_CODE\n"
        "wf_active,2026-11-10 01:00:00,1\n"
        "wf_old,2024-01-01 01:00:00,1\n",
        encoding="utf-8",
    )
    idx_wf = ExecutionLogIndex(lookback_days=365, as_of=as_of)
    idx_wf.load_csv(wf_csv)

    active_m, d_act = idx_wf.apply_to_mapping(base, workflow_names=["wf_active"])
    assert d_act is None and active_m.activity_status == "ACTIVE"

    dormant_m, d_dor = idx_wf.apply_to_mapping(base, workflow_names=["wf_old"])
    assert dormant_m.activity_status == "DORMANT"
    assert d_dor is not None and d_dor.code == "INF-ING-004"

    unknown_m, d_unk = idx_wf.apply_to_mapping(base, workflow_names=["wf_missing"])
    assert d_unk is None and unknown_m.activity_status == "UNKNOWN"

    shared_wf_csv = tmp_path / "shared_wf.csv"
    shared_wf_csv.write_text(
        "WORKFLOW_NAME,MAPPING_NAME,SESSION_NAME,ACTUAL_START,RUN_STATUS_CODE\n"
        "wf_batch,m_active,s_active,2026-11-10 01:00:00,1\n"
        "wf_batch,m_old,s_old,2024-01-01 01:00:00,1\n",
        encoding="utf-8",
    )
    idx_shared = ExecutionLogIndex(lookback_days=365, as_of=as_of)
    idx_shared.load_csv(shared_wf_csv)
    dormant_in_shared, d_shared = idx_shared.apply_to_mapping(
        base.model_copy(update={"mapping_name": "m_old"}),
        session_name="s_old",
        workflow_names=["wf_batch"],
    )
    assert dormant_in_shared.activity_status == "DORMANT"
    assert dormant_in_shared.execution_count_12m == 0
    assert d_shared is not None and d_shared.code == "INF-ING-004"

    empty_csv = tmp_path / "empty.csv"
    empty_csv.write_text(
        "WORKFLOW_NAME,MAPPING_NAME,SESSION_NAME,ACTUAL_START,RUN_STATUS_CODE\n",
        encoding="utf-8",
    )
    idx_empty = ExecutionLogIndex(lookback_days=365, as_of=as_of)
    idx_empty.load_csv(empty_csv)
    empty_m, d_empty = idx_empty.apply_to_mapping(
        base,
        session_name="s_m_employees_load",
        workflow_names=["wf_m_employees_load"],
    )
    assert d_empty is None
    assert empty_m.activity_status == "UNKNOWN"
    assert empty_m.execution_count_12m is None
