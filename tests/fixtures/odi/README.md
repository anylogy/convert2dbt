# Oracle Data Integrator (ODI) 12c XML Test Fixtures

This directory contains real-world ODI 12c (`OdiVersion="12.2.1"`, `<SunopsisExport>`) XML exports and golden sample CSV files spanning standalone mappings, reusable mappings, single-mapping packages, multi-mapping packages, and Knowledge Modules (IKM/CKM).

## Provenance and Licensing

- `odi_adwc_sample.xml`, `odi_etl_offload_bdc.xml`, and `sample_data/*.csv` - Adapted from Oracle's official [oracle/data-warehouse-etl-offload-samples](https://github.com/oracle/data-warehouse-etl-offload-samples) repository, licensed under the Universal Permissive License (UPL), Version 1.0, and scrubbed of author email addresses.
- `odi_single_mapping_join.xml`, `odi_reusable_mapping.xml`, `odi_pkg_single_mapping.xml`, `odi_pkg_multi_mapping.xml`, and `odi_plain_export_mapping.xml` - Sanitized synthetic ODI 12.2.1 `<SunopsisExport>` XML fixtures covering `ISO8859_1` encoding, standalone mappings, reusable mappings, single-mapping packages, package exports with extra mappings, and plain-export rejection.

## Fixture Coverage Matrix

| Fixture File | Size | XML Prolog / Format | Mappings / Packages | Key ODI 12c Constructs Covered |
| :--- | :--- | :--- | :--- | :--- |
| `odi_adwc_sample.xml` | 4.4 MB | `ISO-8859-1` / SmartExport 12.2.1 | 8 / 1 (multi-mapping pkg) | `DATASTORE`, `EXPRESSION`, `FILE`, `JOIN`, `AGGREGATE`, `FILTER`, `DIMENSION`, `CUBE`, `IKM Oracle Slowly Changing Dimension`. |
| `odi_etl_offload_bdc.xml` | 3.3 MB | `ISO-8859-1` / SmartExport 12.2.1 | 7 / 2 (multi-mapping pkgs) | `DATASTORE`, `FILE`, `JOIN`, `AGGREGATE`, `CKM Hive`, `IKM Hive Control Append`, `IKM SQL to Hive-HBase-File (SQOOP)`. |
| `odi_single_mapping_join.xml` | 348 KB | `ISO8859_1` / SmartExport 12.2.1 | 1 / 0 | Non-IANA `ISO8859_1` encoding trap, standalone mapping with `DATASTORE`, `DATASET`, `JOIN`, `SnpTable`/`SnpCol`/`SnpKey`. |
| `odi_reusable_mapping.xml` | 49 KB | `ISO8859_1` / SmartExport 12.2.1 | 1 / 0 | Reusable mapping (`INPUTSIGNATURE` / `OUTPUTSIGNATURE` boundary components). |
| `odi_pkg_single_mapping.xml` | 362 KB | `ISO8859_1` / SmartExport 12.2.1 | 1 / 1 (single-mapping pkg) | Package that runs one mapping (`1 SnpPackage` -> `1 SnpMapping`). |
| `odi_pkg_multi_mapping.xml` | 630 KB | `ISO8859_1` / SmartExport 12.2.1 | 4 / 1 (the package runs 1 of them) | Package export with extra mappings that no package runs. Its package and one mapping are another version of those in `odi_pkg_single_mapping.xml`, so ingesting both stops with `ODI-ING-015`. |
| `odi_plain_export_mapping.xml` | 4.4 KB | `ISO-8859-1` / Plain Export | 1 / 0 | Minimal non-SmartExport XML (`SnpMapping` + `SnpFKXRef` + `DwgExportSummary`). |
| `sample_data/*.csv` | 12 KB | UTF-8 CSV | - | Golden source CSV rows (`SRC_PRODUCT.csv`, 50-row excerpts of `CUSTOMER_SRC_FILE.csv` and `ORDERS_FILE.csv`) for DuckDB parity tests. |
