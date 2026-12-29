"""Canonical Intermediate Representation (IR) models for ODI 12c mappings and packages."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field

from odi2dbt.models.diagnostics import ConversionDiagnostic


class AttributeIR(BaseModel):
    attr_id: str
    name: str
    datatype: str | None = None
    length: int | None = None
    scale: int | None = None
    direction: Literal["INPUT", "OUTPUT", "EXPRESSION", "TARGET"] = "OUTPUT"
    nullable: bool = True
    is_pk: bool = False
    is_uk: bool = False
    scd_behavior: str | None = None
    expression: str | None = None
    parsed_expression: str | None = None
    expr_refs: dict[str, str] = Field(default_factory=dict)
    exec_location: Literal["SOURCE", "STAGING", "TARGET", "AUTO"] = "AUTO"
    sort_pos: int = 0
    grp_func: str | None = None
    properties: dict[str, str] = Field(default_factory=dict)
    input_expressions: dict[str, dict[str, Any]] = Field(default_factory=dict)


class KnowledgeModuleIR(BaseModel):
    km_type: Literal["LKM", "IKM", "CKM", "JKM", "XKM", "PROCEDURE"]
    name: str
    technology: str | None = None
    integration_type: str | None = None
    options: dict[str, str] = Field(default_factory=dict)
    has_non_sql_steps: bool = False


class ComponentIR(BaseModel):
    comp_id: str
    name: str
    comp_type: str
    role: Literal["SOURCE", "TRANSFORM", "TARGET", "SIGNATURE"] = "TRANSFORM"
    model_name: str | None = None
    table_name: str | None = None
    technology: str | None = None
    attributes: list[AttributeIR] = Field(default_factory=list)
    properties: dict[str, str] = Field(default_factory=dict)
    knowledge_modules: list[KnowledgeModuleIR] = Field(default_factory=list)
    constraints: list[dict[str, Any]] = Field(default_factory=list)
    owner_component: str | None = None
    property_expressions: dict[str, dict[str, Any]] = Field(default_factory=dict)
    cp_properties: dict[str, dict[str, str]] = Field(default_factory=dict)
    cp_parents: dict[str, str] = Field(default_factory=dict)
    cp_refs: dict[str, dict[str, str]] = Field(default_factory=dict)
    reusable_mapping_name: str | None = None
    reusable_mapping_global_id: str | None = None
    reusable_mapping_id: str | None = None


class ConnectionIR(BaseModel):
    from_comp: str
    from_cp: str
    to_comp: str
    to_cp: str


class MappingIR(BaseModel):
    ir_version: str = "1.0"
    source_file: str
    source_sha256: str
    source_encoding: str = "ISO-8859-1"
    project_name: str | None = None
    folder_name: str | None = None
    package_name: str | None = None
    mapping_name: str
    mapping_id: str | None = None
    global_id: str | None = None
    is_reusable: bool = False
    deployment_spec: str | None = None
    deploy_props: dict[str, str] = Field(default_factory=dict)
    source_technologies: list[str] = Field(default_factory=list)
    target_technologies: list[str] = Field(default_factory=list)
    components: list[ComponentIR] = Field(default_factory=list)
    connections: list[ConnectionIR] = Field(default_factory=list)
    variables: list[dict[str, str]] = Field(default_factory=list)
    resolved_vars: dict[str, str] = Field(default_factory=dict)
    target_load_order: list[str] = Field(default_factory=list)
    activity_status: Literal["ACTIVE", "DORMANT", "UNKNOWN"] = "UNKNOWN"
    last_executed_at: str | None = None
    execution_count_12m: int | None = None
    ingest_diagnostics: list[ConversionDiagnostic] = Field(default_factory=list)

    @property
    def artifact_id(self) -> str:
        prefix = self.folder_name or self.project_name or "DEFAULT"
        return f"{prefix}/{self.mapping_name}"

    @property
    def source_components(self) -> list[ComponentIR]:
        return [c for c in self.components if c.role == "SOURCE"]

    @property
    def target_components(self) -> list[ComponentIR]:
        return [c for c in self.components if c.role == "TARGET"]


class PackageStepIR(BaseModel):
    step_id: str
    name: str
    step_type: Literal["MAPPING", "VARIABLE", "PROCEDURE", "ODI_TOOL", "MODEL_CHECK", "OTHER"]
    mapping_name: str | None = None
    mapping_folder_name: str | None = None
    deployment_spec: str | None = None
    ok_next_step: str | None = None
    ko_next_step: str | None = None
    properties: dict[str, str] = Field(default_factory=dict)


class PackageIR(BaseModel):
    """One ODI package.

    With one mapping step, ``mapping_name`` names the mapping and the mapping's own DAG runs
    the package steps. With several mapping steps ``multi_mapping`` is true and
    ``mapping_name`` is empty: each mapping has its own DAG, and a package DAG starts those
    DAGs in the order of ``steps``.
    """

    ir_version: str = "1.0"
    source_file: str
    source_sha256: str
    folder_name: str | None = None
    package_name: str
    global_id: str | None = None
    mapping_name: str
    mapping_folder_name: str | None = None
    multi_mapping: bool = False
    steps: list[PackageStepIR] = Field(default_factory=list)
    aux_steps: list[PackageStepIR] = Field(default_factory=list)

    @property
    def artifact_id(self) -> str:
        prefix = self.folder_name or "DEFAULT"
        return f"{prefix}/{self.package_name}"


class CorpusManifest(BaseModel):
    ir_version: str = "1.0"
    run_id: str
    files_parsed: int = 0
    files_rejected: int = 0
    mappings: list[str] = Field(default_factory=list)
    reusable_mappings: list[str] = Field(default_factory=list)
    packages: list[str] = Field(default_factory=list)


def mapping_folder_key(mapping: MappingIR) -> str:
    """Return the canonical lowercase folder key for a ``MappingIR``."""
    return (mapping.folder_name or mapping.project_name or "DEFAULT").strip().lower()


def package_mapping_key(package: PackageIR) -> tuple[str, str]:
    """Return the folder-qualified ``(folder_lower, mapping_lower)`` key for a ``PackageIR``."""
    folder = (package.mapping_folder_name or package.folder_name or "DEFAULT").strip().lower()
    return (folder, package.mapping_name.strip().lower())


def package_mapping_keys(package: PackageIR) -> list[tuple[str, str]]:
    """Return the key of every mapping that ``package`` runs, in step order, once each."""
    if not package.multi_mapping:
        return [package_mapping_key(package)]
    return list(
        dict.fromkeys(
            package_step_key(package, s) for s in package.steps if s.step_type == "MAPPING"
        )
    )


def package_step_key(package: PackageIR, step: PackageStepIR) -> tuple[str, str]:
    """Return the ``mapping_package_key`` of the mapping that a MAPPING step runs."""
    folder = step.mapping_folder_name or package.folder_name or "DEFAULT"
    return (folder.strip().lower(), (step.mapping_name or step.name).strip().lower())


def mapping_package_key(mapping: MappingIR) -> tuple[str, str]:
    """Return the folder-qualified ``(folder_lower, mapping_lower)`` lookup key for a ``MappingIR``."""
    return (mapping_folder_key(mapping), mapping.mapping_name.strip().lower())
