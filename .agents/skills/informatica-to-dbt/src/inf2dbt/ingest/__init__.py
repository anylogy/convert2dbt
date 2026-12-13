"""Ingestion pipeline modules for PowerCenter XML, parameter files, and execution logs."""

from inf2dbt.ingest.exec_log_loader import ExecutionLogIndex, ExecutionStats
from inf2dbt.ingest.normalizer import NormalizedCorpus, normalize_bundles
from inf2dbt.ingest.param_parser import (
    ParameterStore,
    extract_referenced_params,
    resolve_mapping_params,
)
from inf2dbt.ingest.splitter import (
    FolderCatalog,
    IngestFilesResult,
    SessionSpec,
    ShortcutEntry,
    SplitBundle,
    load_ir_directory,
    load_ir_manifest,
    load_ir_mapplets,
    mapping_ir_stem,
    mapplet_ir_stem,
    split_powermart_xml,
    split_xml_files,
    workflow_ir_stem,
    write_ir_directory,
)
from inf2dbt.ingest.xml_loader import (
    LoadedXml,
    XmlLoadError,
    discover_xml_files,
    load_powermart_xml,
    normalize_text,
    strip_embedded_bom,
    strip_xml_attribute_boms,
)

__all__ = [
    "ExecutionLogIndex",
    "ExecutionStats",
    "FolderCatalog",
    "IngestFilesResult",
    "LoadedXml",
    "NormalizedCorpus",
    "ParameterStore",
    "SessionSpec",
    "ShortcutEntry",
    "SplitBundle",
    "XmlLoadError",
    "discover_xml_files",
    "extract_referenced_params",
    "load_ir_directory",
    "load_ir_manifest",
    "load_ir_mapplets",
    "load_powermart_xml",
    "mapping_ir_stem",
    "mapplet_ir_stem",
    "normalize_bundles",
    "normalize_text",
    "resolve_mapping_params",
    "split_powermart_xml",
    "split_xml_files",
    "strip_embedded_bom",
    "strip_xml_attribute_boms",
    "workflow_ir_stem",
    "write_ir_directory",
]
