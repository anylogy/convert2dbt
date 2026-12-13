"""Canonical Intermediate Representation (IR) Pydantic models for Informatica PowerCenter."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field

CanonicalPortType = Literal[
    "INPUT",
    "OUTPUT",
    "INPUT/OUTPUT",
    "LOCAL VARIABLE",
    "RETURN",
    "LOOKUP",
]

ActivityStatus = Literal["ACTIVE", "DORMANT", "UNKNOWN"]
CompletenessStatus = Literal["COMPLETE", "HAS_ORPHANS", "INCOMPLETE"]
ComplexityTier = Literal["LOW", "MEDIUM", "HIGH", "VERY_HIGH"]
RouteTarget = Literal[
    "DETERMINISTIC",
    "HYBRID_LLM",
    "OFFLOAD_ETL",
    "MANUAL_REDESIGN",
    "SKIP_DORMANT",
]


def normalize_port_type(raw_port_type: str | None) -> CanonicalPortType:
    """Normalize Informatica compound PORTTYPE values to canonical PortIR types."""
    if not raw_port_type:
        return "INPUT/OUTPUT"
    cleaned = raw_port_type.strip().upper()
    if cleaned in (
        "INPUT",
        "OUTPUT",
        "INPUT/OUTPUT",
        "LOCAL VARIABLE",
        "RETURN",
        "LOOKUP",
    ):
        return cleaned
    if "LOCAL VARIABLE" in cleaned:
        return "LOCAL VARIABLE"
    if "RETURN" in cleaned:
        return "RETURN"
    if "LOOKUP" in cleaned:
        return "LOOKUP"
    if "INPUT" in cleaned and "OUTPUT" in cleaned:
        return "INPUT/OUTPUT"
    if "OUTPUT" in cleaned:
        return "OUTPUT"
    if "INPUT" in cleaned:
        return "INPUT"
    return "INPUT/OUTPUT"


class PortIR(BaseModel):
    name: str
    datatype: str
    precision: int | None = None
    scale: int | None = None
    port_type: CanonicalPortType
    raw_port_type: str | None = None
    expression: str | None = None
    expression_type: str | None = None
    default_value: str | None = None
    group_name: str | None = None
    ref_field: str | None = None
    key_type: str | None = None
    nullable: str | None = None
    rank_port: bool = False
    master_port: bool = False
    sort_key: bool = False
    sort_direction: str | None = None
    field_attributes: dict[str, str] = Field(default_factory=dict)


def is_truthy_infa_flag(value: str | None) -> bool:
    """Return True for PowerCenter XML boolean truth values (YES/TRUE/1/Y)."""
    return (value or "").strip().upper() in ("YES", "TRUE", "1", "Y")


def is_joiner_master_port(port: PortIR) -> bool:
    """Return True when a Joiner port belongs to the Master stream."""
    if port.master_port:
        return True
    raw_tokens = {
        tok.strip().upper() for tok in (port.raw_port_type or "").split("/") if tok.strip()
    }
    if "MASTER" in raw_tokens:
        return True
    if (port.group_name or "").strip().upper() == "MASTER":
        return True
    for key, val in port.field_attributes.items():
        if key.strip().lower() in ("master", "is master", "master port", "ismaster"):
            if is_truthy_infa_flag(val):
                return True
    return False


class NodeIR(BaseModel):
    instance_name: str
    transformation_name: str
    node_type: str
    reusable: bool = False
    ports: list[PortIR] = Field(default_factory=list)
    attributes: dict[str, str] = Field(default_factory=dict)
    associated_sources: list[str] = Field(default_factory=list)


class ConnectorIR(BaseModel):
    from_instance: str
    from_field: str
    to_instance: str
    to_field: str


class MappingVariableIR(BaseModel):
    name: str
    datatype: str
    is_param: bool
    aggregation: str | None = None
    default_value: str | None = None


class MappingIR(BaseModel):
    ir_version: str = "1.0"
    source_file: str
    source_sha256: str
    folder_name: str
    mapping_name: str
    session_name: str | None = None
    source_db_types: list[str] = Field(default_factory=list)
    nodes: list[NodeIR] = Field(default_factory=list)
    connectors: list[ConnectorIR] = Field(default_factory=list)
    variables: list[MappingVariableIR] = Field(default_factory=list)
    target_load_order: list[str] = Field(default_factory=list)
    session_overrides: dict[str, dict[str, str]] = Field(default_factory=dict)
    resolved_params: dict[str, str] = Field(default_factory=dict)
    reused_mapplets: list[str] = Field(default_factory=list)
    activity_status: ActivityStatus = "UNKNOWN"
    last_executed_at: str | None = None
    execution_count_12m: int | None = None

    @property
    def artifact_id(self) -> str:
        base = f"{self.folder_name}/{self.mapping_name}"
        if self.session_name:
            return f"{base}@{self.session_name}"
        return base


class MappletIR(BaseModel):
    ir_version: str = "1.0"
    source_file: str
    source_sha256: str = ""
    folder_name: str
    mapplet_name: str
    nodes: list[NodeIR] = Field(default_factory=list)
    connectors: list[ConnectorIR] = Field(default_factory=list)
    variables: list[MappingVariableIR] = Field(default_factory=list)
    reuse_count: int = 0


class WorkflowTaskIR(BaseModel):
    instance_name: str
    task_type: str
    task_name: str | None = None
    reusable: bool = False
    mapping_name: str | None = None
    session_name: str | None = None
    attributes: dict[str, str] = Field(default_factory=dict)


class WorkflowLinkIR(BaseModel):
    from_task: str
    to_task: str
    condition: str | None = None


class WorkflowIR(BaseModel):
    ir_version: str = "1.0"
    source_file: str
    source_sha256: str = ""
    folder_name: str
    workflow_name: str
    schedule: dict[str, str] = Field(default_factory=dict)
    tasks: list[WorkflowTaskIR] = Field(default_factory=list)
    links: list[WorkflowLinkIR] = Field(default_factory=list)
    variables: dict[str, str] = Field(default_factory=dict)

    @property
    def artifact_id(self) -> str:
        return f"{self.folder_name}/{self.workflow_name}"


class ManifestEntry(BaseModel):
    artifact_id: str = ""
    folder_name: str = ""
    mapping_name: str | None = None
    workflow_name: str | None = None
    mapplet_name: str | None = None
    path: str


class CorpusManifest(BaseModel):
    ir_version: str = "1.0"
    run_id: str | None = None
    files_parsed: int = 0
    files_rejected: int = 0
    mappings: list[ManifestEntry | str] = Field(default_factory=list)
    workflows: list[ManifestEntry | str] = Field(default_factory=list)
    mapplets: list[ManifestEntry | str] = Field(default_factory=list)


class ComplexityMetrics(BaseModel):
    source_count: int = 0
    target_count: int = 0
    transformation_count: int = 0
    joiner_count: int = 0
    lookup_count: int = 0
    function_call_count: int = 0
    dense_expression_count: int = 0
    stateful_variable_count: int = 0
    has_cycle: bool = False
    fan_out_count: int = 0


class ComplexityAssessment(BaseModel):
    artifact_id: str
    folder_name: str
    mapping_name: str
    session_name: str | None = None
    activity_status: ActivityStatus = "UNKNOWN"
    complexity: ComplexityTier = "LOW"
    route: RouteTarget = "DETERMINISTIC"
    triggers: list[str] = Field(default_factory=list)
    token_estimate: int = 0
    exceeds_token_budget: bool = False
    metrics: ComplexityMetrics = Field(default_factory=ComplexityMetrics)
    execution_count_12m: int | None = None
    last_executed_at: str | None = None


class MissingWorkflowReference(BaseModel):
    workflow_artifact_id: str
    workflow_name: str
    folder_name: str
    task_instance_name: str
    session_name: str | None = None
    mapping_name: str | None = None
    reason: Literal["MISSING_SESSION_DEFINITION", "MISSING_MAPPING"]


class CorpusCompletenessSummary(BaseModel):
    completeness_status: CompletenessStatus = "COMPLETE"
    workflows_count: int = 0
    mappings_count: int = 0
    session_tasks_count: int = 0
    missing_session_definitions_count: int = 0
    missing_mappings_count: int = 0
    missing_references_count: int = 0
    orphan_mappings_count: int = 0
    missing_references: list[MissingWorkflowReference] = Field(default_factory=list)
    orphan_mappings: list[str] = Field(default_factory=list)
    route_counts: dict[str, int] = Field(default_factory=dict)
    complexity_counts: dict[str, int] = Field(default_factory=dict)
    transformation_type_counts: dict[str, int] = Field(default_factory=dict)
