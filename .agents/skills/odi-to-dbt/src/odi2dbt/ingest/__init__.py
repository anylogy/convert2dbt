"""ODI 12c XML ingestion, package guard, variable resolution, and IR normalization."""

from odi2dbt.ingest.exec_log_loader import OdiExecutionLogIndex
from odi2dbt.ingest.normalizer import (
    NormalizedCorpus,
    has_errors,
    ingest_odi_corpus,
    normalize_document,
    plan_ir_paths,
    safe_ir_filename,
    write_corpus_manifest,
    write_ir_json,
)
from odi2dbt.ingest.package_guard import GuardResult, validate_odi_document
from odi2dbt.ingest.var_parser import (
    VariableStore,
    extract_referenced_vars,
    find_referenced_refreshed_vars,
    resolve_mapping_vars,
)
from odi2dbt.ingest.xml_loader import (
    OdiRawDocument,
    OdiXmlLoadError,
    discover_odi_xml_files,
    load_odi_xml,
)

__all__ = [
    "GuardResult",
    "NormalizedCorpus",
    "OdiExecutionLogIndex",
    "OdiRawDocument",
    "OdiXmlLoadError",
    "VariableStore",
    "discover_odi_xml_files",
    "extract_referenced_vars",
    "find_referenced_refreshed_vars",
    "has_errors",
    "ingest_odi_corpus",
    "load_odi_xml",
    "normalize_document",
    "plan_ir_paths",
    "resolve_mapping_vars",
    "safe_ir_filename",
    "validate_odi_document",
    "write_corpus_manifest",
    "write_ir_json",
]
