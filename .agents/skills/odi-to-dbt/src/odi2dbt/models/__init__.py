"""Core Pydantic data models for odi2dbt."""

from odi2dbt.models.config import OverridesConfig, ProjectConfig, ReconcileConfig
from odi2dbt.models.diagnostics import (
    DIAGNOSTIC_REGISTRY,
    ConversionDiagnostic,
    ErrorKind,
    ErrorSeverity,
)
from odi2dbt.models.ir import (
    AttributeIR,
    ComponentIR,
    ConnectionIR,
    CorpusManifest,
    KnowledgeModuleIR,
    MappingIR,
    PackageIR,
    PackageStepIR,
    mapping_folder_key,
    mapping_package_key,
    package_mapping_key,
    package_mapping_keys,
    package_step_key,
)
from odi2dbt.models.proposal import (
    HierarchyProposal,
    OffloadTask,
    ProposedModel,
    ProposedSelector,
    ProposedSnapshot,
)

__all__ = [
    "AttributeIR",
    "ComponentIR",
    "ConnectionIR",
    "ConversionDiagnostic",
    "CorpusManifest",
    "DIAGNOSTIC_REGISTRY",
    "ErrorKind",
    "ErrorSeverity",
    "HierarchyProposal",
    "KnowledgeModuleIR",
    "MappingIR",
    "OffloadTask",
    "OverridesConfig",
    "PackageIR",
    "PackageStepIR",
    "ProjectConfig",
    "ProposedModel",
    "ProposedSelector",
    "ProposedSnapshot",
    "ReconcileConfig",
    "mapping_folder_key",
    "mapping_package_key",
    "package_mapping_key",
    "package_mapping_keys",
    "package_step_key",
]
