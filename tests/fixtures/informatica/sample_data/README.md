# Informatica Fixture Sample Data

This directory contains synthetic, schema-accurate test data for the Informatica PowerCenter XML fixtures in `tests/fixtures/informatica/`.
All records are purely synthetic and contain zero real PII.

## File Inventory

| File | Rows / Columns | Target Fixture(s) | Purpose and Edge Cases Covered |
| :--- | :--- | :--- | :--- |
| `infa_fixtures.par` | 8 scoped sections | All 7 XML fixtures | Resolves all 123 `INF-ING-002` parameter and file variable bindings (`$$VAR100`, `$$VAR200`, `$$PP_END_YEAR`, `$$PP_NUM`, `$$MAP_PP_*`, `$Param_*`) across `[Global]` and workflow/session scopes. |
| `opb_sess_task_log.csv` | 129 rows / 7 cols | All 7 XML fixtures (66 mappings) | PowerCenter `OPB_SESS_TASK_LOG` export exercising Step 0 dead-code pruning: 60 `ACTIVE` mappings (recent successful Nov/Dec 2026 runs) and 6 `DORMANT` mappings (`m_Generic_Mapping`, `m_Pseudossn_Load_Archive_Pseudossn_Tbl_v1`, `m_CPM_Load_CPM_NEWPAY_STG_TYPE_3_FDR_TBL`, `m_LESRPT_Load_LESC`, `m_LESRPT_Load_LESR`, `m_LESRPT_Load_LESU`) with stale 2023 or failed (`RUN_STATUS_CODE=3`) runs. |
| `employees.csv` | 12 rows / 8 cols | `wf_m_employees_load.XML` | Source `hr.employees` table exercising pre-2020 `hired_date` SQ filter (`1008`), `$$VAR100` match (`1009`), `'000'` department prefix (`1010`), `'ZZZ'` department (`1011`), `'YYY'` last name (`1012`), NULL `loc_code` (`1007`), and 7 valid rows across 3 departments (`Analytics`, `Engineering`, `Finance`). |
| `pay_period.csv` | 8 rows / 10 cols | `hhs_comptime.xml`, `hhs_pay_calendar.xml`, `hhs_pseudossn.xml` | Shared Oracle `PAY_PERIOD` source and lookup table with current pay period `PP_END_YEAR=2026`, `PP_NUM=25` (`CURR_PP_FLAG='Y'`), adjacent historical/future biweekly periods, and holiday dates. |
| `comptime_u0287d01.csv` | 11 rows / 12 cols | `hhs_comptime.xml` | Delimited flat file `U0287D01` with 1 header row (`HDR000001`), 1 trailer row (`TRL000009`), 8 fully valid detail rows, and 1 detail row with malformed `DAILY_DATE_EARNED='BADDATE'` to test `IS_NUMBER(SSN)` and `IS_DATE(...)` branches. |
| `pseudossn_file.csv` | 8 rows / 66 cols | `hhs_pseudossn.xml` | Exact 66-column `PSEUDOSSN_FILE` schema with 1 header row (`H20261201`), 5 valid detail rows, 1 detail row missing `PSEUDO_SSN` to exercise `rtr_Good_Bad_Records` -> `ERROR_TBL`, and 1 trailer row (`T00000006`). |
| `ehrp/nwk_new_ehrp_actions_tbl.csv` | 6 rows / 4 cols | `hhs_ehrp2biis_update.xml` | Oracle driving table `NWK_NEW_EHRP_ACTIONS_TBL` (`EMPLID`, `EMPL_RCD`, `EFFDT`, `EFFSEQ`). |
| `ehrp/ps_gvt_job.csv` | 8 rows / 246 cols | `hhs_ehrp2biis_update.xml` | Full 246-column PeopleSoft `PS_GVT_JOB` source table (6 rows joining `NWK_NEW_EHRP_ACTIONS_TBL` with `GVT_NOA_CODE` values `100`, `702`, `815`, `840`, `948`, `352`, plus 2 non-matching rows). |
| `ehrp/sequence_num_tbl.csv` + 8 `ehrp/ps_*.csv` | 2-6 rows / 2-123 cols | `hhs_ehrp2biis_update.xml` | Exact lookup schemas for all 9 `m_EHRP2BIIS_UPDATE` Oracle lookups (`SEQUENCE_NUM_TBL`, `PS_GVT_EMPLOYMENT`, `PS_GVT_PERS_NID`, `PS_GVT_AWD_DATA`, `PS_GVT_EE_DATA_TRK`, `PS_HE_FILL_POS`, `PS_GVT_CITIZENSHIP`, `PS_GVT_PERS_DATA`, `PS_JPM_JP_ITEMS`). |

## Quick Verification Commands

Run full corpus ingestion with parameter bindings and Step 0 execution log pruning:

```bash
uv --directory .agents/skills/informatica-to-dbt run inf2dbt ingest \
  --input tests/fixtures/informatica \
  --params tests/fixtures/informatica/sample_data/infa_fixtures.par \
  --exec-logs tests/fixtures/informatica/sample_data/opb_sess_task_log.csv \
  --out-ir /tmp/infa_sample_ir \
  --state-db /tmp/infa_sample_state.db \
  --format toon
```

Expected result: 66 mappings ingested (`60 ACTIVE`, `6 DORMANT`), `0` `INF-ING-002` unbound parameter warnings, and `6` `INF-ING-004` dormant diagnostics.
