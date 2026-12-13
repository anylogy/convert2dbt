from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from odi2dbt.analyze.complexity import assess_mapping
from odi2dbt.ingest.exec_log_loader import OdiExecutionLogIndex
from odi2dbt.models.ir import ComponentIR, KnowledgeModuleIR, MappingIR


def _dummy_mapping(name: str, **kwargs: object) -> MappingIR:
    return MappingIR(
        source_file="test.xml",
        source_sha256="0" * 64,
        folder_name="FINANCE",
        mapping_name=name,
        **kwargs,
    )


def test_snp_session_exec_log_active_vs_dormant(tmp_path: Path) -> None:
    log_csv = tmp_path / "snp_session.csv"
    log_csv.write_text(
        "SESS_NAME,SESS_BEG,SESS_STATUS\n"
        "MAP_ACTIVE_DONE,2026-11-20 03:00:00,D\n"
        "MAP_ACTIVE_WARN,2026-11-25 04:00:00,M\n"
        "MAP_WAITING_ONLY,2026-11-26 04:00:00,W\n"
        "MAP_FAILED_ONLY,2026-11-28 05:00:00,E\n"
        "MAP_STALE_OLD,2023-01-15 02:00:00,D\n",
        encoding="utf-8",
    )

    idx = OdiExecutionLogIndex(lookback_days=365, as_of=datetime(2026, 12, 5, tzinfo=UTC), naive_tz=UTC)
    idx.load_csv(log_csv)

    m_done, d_done = idx.apply_to_mapping(_dummy_mapping("MAP_ACTIVE_DONE"))
    assert m_done.activity_status == "ACTIVE"
    assert m_done.execution_count_12m == 1
    assert d_done is None

    m_warn, d_warn = idx.apply_to_mapping(_dummy_mapping("MAP_ACTIVE_WARN"))
    assert m_warn.activity_status == "ACTIVE"
    assert d_warn is None

    # 'W' is Waiting in SNP_SESSION (not Warning); it is not an execution.
    m_wait, d_wait = idx.apply_to_mapping(_dummy_mapping("MAP_WAITING_ONLY"))
    assert m_wait.activity_status == "DORMANT"
    assert d_wait is not None and d_wait.code == "ODI-ING-004"

    m_fail, d_fail = idx.apply_to_mapping(_dummy_mapping("MAP_FAILED_ONLY"))
    assert m_fail.activity_status == "DORMANT"
    assert d_fail is not None and d_fail.code == "ODI-ING-004"

    m_old, d_old = idx.apply_to_mapping(_dummy_mapping("MAP_STALE_OLD"))
    assert m_old.activity_status == "DORMANT"
    assert d_old is not None and d_old.code == "ODI-ING-004"

    rec = assess_mapping(m_old)
    assert rec.route == "SKIP_DORMANT"
    assert rec.approval_required is True
    assert rec.triggers[0] == "ZERO_RUNS_12M"


def test_complexity_escalation_for_scd2_and_non_sql_km() -> None:
    m_scd = _dummy_mapping(
        "MAP_DIM_CUSTOMER",
        components=[
            ComponentIR(comp_id="1", name="SRC_CUST", comp_type="DATASTORE", role="SOURCE"),
            ComponentIR(
                comp_id="2",
                name="DIM_CUST",
                comp_type="DATASTORE",
                role="TARGET",
                knowledge_modules=[
                    KnowledgeModuleIR(
                        km_type="IKM",
                        name="IKM Oracle Slowly Changing Dimension",
                        integration_type="SLOWLY_CHANGING_DIMENSION",
                    )
                ],
            ),
        ],
    )
    rec_scd = assess_mapping(m_scd)
    assert rec_scd.complexity_tier == "HIGH"
    assert rec_scd.route == "HYBRID_LLM"
    assert "IKM_SCD2_SNAPSHOT" in rec_scd.triggers

    m_jython = _dummy_mapping(
        "MAP_JYTHON_PROC",
        components=[
            ComponentIR(
                comp_id="1",
                name="TGT",
                comp_type="DATASTORE",
                role="TARGET",
                knowledge_modules=[
                    KnowledgeModuleIR(
                        km_type="PROCEDURE",
                        name="PRC_CUSTOM_JYTHON",
                        has_non_sql_steps=True,
                    )
                ],
            )
        ],
    )
    rec_jy = assess_mapping(m_jython)
    assert rec_jy.route == "OFFLOAD_ETL"
    codes = {d.code for d in rec_jy.diagnostics}
    assert {"ODI-GEN-001", "ODI-ANA-003"}.issubset(codes)
