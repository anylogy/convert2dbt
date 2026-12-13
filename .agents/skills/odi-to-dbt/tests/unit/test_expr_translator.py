from __future__ import annotations

from odi2dbt.convert.expr_translator import translate_odi_expression


def test_expr_ref_placeholder_and_oracle_to_duckdb_transpile() -> None:
    res = translate_odi_expression(
        "NVL(Default.SRC_A.AMT, 0)",
        parsed_expr="NVL(@{R0}, 0)",
        expr_refs={"R0": "SRC_A.AMT"},
        alias_map={"SRC_A": "src_src_a"},
        source_dialect="oracle",
        target_dialect="duckdb",
    )
    assert res.diagnostics == []
    assert "COALESCE" in res.sql.upper()
    assert "src_src_a.AMT" in res.sql


def test_dataset_prefix_stripped_in_join_condition() -> None:
    res = translate_odi_expression(
        "Default.OGG_DEPLOYMENT_HISTORY.I_DEPLOYMENT_HISTORY = Default.OGG_METADATA.CONTENT_VERSION",
        alias_map={
            "OGG_DEPLOYMENT_HISTORY": "src_hist",
            "OGG_METADATA": "src_meta",
        },
        source_dialect="oracle",
        target_dialect="postgres",
    )
    assert res.diagnostics == []
    assert "Default." not in res.sql
    assert "src_hist.I_DEPLOYMENT_HISTORY" in res.sql
    assert "src_meta.CONTENT_VERSION" in res.sql


def test_odi_vars_and_odiref_handling() -> None:
    res = translate_odi_expression(
        "STATUS = #FIN.ACTIVE_FLAG AND RUN_ID = <%=odiRef.getSession(\"SESS_NO\")%>",
        source_dialect="oracle",
        target_dialect="duckdb",
    )
    assert res.diagnostics == []
    assert "{{ var('fin_active_flag') }}" in res.sql
    assert "{{ invocation_id }}" in res.sql


def test_unresolved_odiref_emits_odi_prs_003() -> None:
    res = translate_odi_expression(
        "<%=odiRef.getTable(\"L\", \"INT_NAME\", \"W\")%>",
        source_artifact="DW/MAP_DATE",
        component_name="DATE_DIM",
    )
    assert [d.code for d in res.diagnostics] == ["ODI-PRS-003"]


def test_sequence_nextval_emits_odi_gen_005() -> None:
    res = translate_odi_expression(
        "SEQ_CUST_ID.NEXTVAL",
        source_dialect="oracle",
        target_dialect="oracle",
        source_artifact="DW/MAP_CUST",
    )
    assert any(d.code == "ODI-GEN-005" for d in res.diagnostics)


def test_invalid_sql_emits_odi_prs_001() -> None:
    res = translate_odi_expression(
        "SELECT FROM WHERE (((",
        source_dialect="oracle",
        target_dialect="duckdb",
    )
    assert any(d.code == "ODI-PRS-001" for d in res.diagnostics)


def _pg(expr: str, target: str = "postgres"):
    return translate_odi_expression(expr, source_dialect="oracle", target_dialect=target)


def test_to_char_with_nls_dependent_elements_is_blocked() -> None:
    for expr in ("TO_CHAR(D, 'DAY')", "TO_CHAR(D, 'Mon YYYY')", "TO_CHAR(D, 'D')", "TO_CHAR(N, '999D99')",
                 "TO_CHAR(N)", "TO_CHAR(D, 'DD', 'NLS_DATE_LANGUAGE=TURKISH')"):
        res = _pg(expr)
        assert res.blocked and "TODO(odi2dbt)" in res.sql, expr
        assert [d.code for d in res.diagnostics] == ["ODI-PRS-002"], expr


def test_to_char_with_fixed_numeric_elements_passes_on_postgres() -> None:
    for expr in ("TO_CHAR(D, 'YYYY-MM-DD HH24:MI:SS')", "TO_CHAR(D, 'DDD')", "TO_CHAR(N, 'FM9990.00')"):
        res = _pg(expr)
        assert not res.blocked and res.diagnostics == [], expr
        assert res.sql.upper().startswith("TO_CHAR("), expr


def test_decode_matches_null_like_oracle() -> None:
    assert "IS NULL AND" in _pg("DECODE(A, B, 1, 2)").sql
    assert "A IS NULL" in _pg("DECODE(A, '', 1, 2)").sql  # '' is NULL in Oracle
