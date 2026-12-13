"""ConversionEngine protocol and shared conversion result types."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

from odi2dbt.models.config import ProjectConfig
from odi2dbt.models.diagnostics import ConversionDiagnostic
from odi2dbt.models.ir import MappingIR
from odi2dbt.models.proposal import HierarchyProposal


@dataclass
class GeneratedFile:
    relative_path: Path
    content: str
    file_kind: str


@dataclass
class ConversionResult:
    artifact_id: str
    status: str
    engine_name: str
    files: list[GeneratedFile] = field(default_factory=list)
    diagnostics: list[ConversionDiagnostic] = field(default_factory=list)
    prompt_tokens: int = 0
    completion_tokens: int = 0
    shared: dict[str, Any] = field(default_factory=dict)


class ConversionEngine(Protocol):
    name: str

    def convert(
        self,
        mapping_ir: MappingIR,
        proposal: HierarchyProposal,
        config: ProjectConfig,
    ) -> ConversionResult:
        ...

    def fix(
        self,
        mapping_ir: MappingIR,
        previous_result: ConversionResult,
        validation_errors: list[ConversionDiagnostic],
        config: ProjectConfig,
    ) -> ConversionResult:
        ...
