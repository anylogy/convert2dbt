# Informatica PowerCenter XML Test Fixtures

This directory contains real-world Informatica PowerCenter workflow XML fixtures spanning encodings, source/target technologies, and transformation complexity tiers.

## Provenance and Licensing

- `wf_m_employees_load.XML` - Synthetic PowerCenter `powrmart.dtd`-faithful `Windows-1252` fixture exercising multi-target fan-out, `Aggregator`, `Filter`, `Expression`, and mapping variables.
- `wf_m_union_ledger.xml` - Synthetic PowerCenter `powrmart.dtd`-faithful workflow export exercising `Custom Transformation` with `TEMPLATENAME="Union Transformation"`, `TEMPLATEID="303001"`, `<FIELDDEPENDENCY>`, multiple input groups including two groups from one upstream CTE, renamed input ports, an unconnected optional input port, and an unused input group.
- `hhs_*.xml` - Selected from [HHS/Informatica](https://github.com/HHS/Informatica) (`XML/` directory, released into the public domain under the Unlicense), renamed with `.xml` extensions for consistent discovery, and scrubbed of contact emails.

## Fixture Coverage Matrix

| Fixture File | Size | Encoding | Workflows / Mappings | Sources / Targets | Key Constructs Covered |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `wf_m_employees_load.XML` | 42 KB | `Windows-1252` | 1 / 1 | Teradata | Non-UTF-8 encoding trap, multi-target fan-out, `Aggregator`, `Filter`, `Expression`. |
| `wf_m_union_ledger.xml` | 17 KB | `ISO-8859-1` | 1 / 1 | Oracle (2 -> 1) | Real PowerCenter `Union Transformation` (`TYPE="Custom Transformation"`, `TEMPLATENAME="Union Transformation"`, `<FIELDDEPENDENCY>`), two input groups from one upstream CTE, renamed ports, unconnected optional port, disconnected group. |
| `hhs_comptime.xml` | 141 KB | `ISO-8859-1` | 1 / 3 | Oracle + Flat File | Multi-session workflow, `Email` task, 3 conditional `WORKFLOWLINK`s, `Aggregator`, `Filter`, `Lookup (Use Any)`. |
| `hhs_pay_calendar.xml` | 142 KB | `ISO-8859-1` | 1 / 4 | Oracle + Flat File | `Router`, `Update Strategy` (x3), `Lookup (Use Any)`, 3 Oracle SQL overrides, 4 conditional `WORKFLOWLINK`s. |
| `hhs_ehrp2biis_update.xml` | 522 KB | `ISO-8859-1` | 1 / 1 | Pure Oracle (2 -> 3) | Multi-target Oracle fan-out, 9 `Lookup`s, 4 Oracle SQL overrides, zero flat-file noise. |
| `hhs_pseudossn.xml` | 1.4 MB | `ISO-8859-1` | 1 / 10 | Oracle + Flat File | Broad transformation mix: `Joiner`, `Router`, `Sorter`, `Normalizer`, `Update Strategy`, `Aggregator`, 12 `Lookup`s, 120 `LOCAL VARIABLE` ports. |
| `hhs_les.xml` | 2.2 MB | `ISO-8859-1` | 1 / 32 | Pure Oracle (36 -> 35) | Monolithic XML splitting stress test, **Unconnected Lookups (`:LKP.` x8)**, **`Sequence` Generators (x5)**, 17 `Joiner`s, 21 `Normalizer`s, 18 SQL overrides, 32 conditional `WORKFLOWLINK`s. |
| `hhs_cpm.xml` | 6.9 MB | `ISO-8859-1` | 1 / 15 | Oracle + **VSAM** + Flat File | **`Mapplet`** (`Input`/`Output` transformations), **VSAM** fixed-width offload trigger (`OFFLOAD_ETL`), 22 `Lookup`s, 9 `Normalizer`s, 4 `Router`s, 572 `LOCAL VARIABLE` ports. |
| `sample_data/*` | 104 KB | UTF-8 CSV / `.par` | - | Synthetic test data | Scoped `.par` file binding all 123 parameters, `OPB_SESS_TASK_LOG` CSV (`60 ACTIVE` / `6 DORMANT`), and schema-accurate source/lookup CSVs (`employees.csv`, `pay_period.csv`, `comptime_u0287d01.csv`, `pseudossn_file.csv`, `ehrp/*.csv`). See [`sample_data/README.md`](sample_data/README.md). |
