"""Pluggable ConversionEngine protocol shared by deterministic and hybrid backends."""

from __future__ import annotations

from typing import Protocol

from inf2dbt.models.config import ProjectConfig
from inf2dbt.models.diagnostics import ConversionResult
from inf2dbt.models.ir import ComplexityAssessment, MappingIR
from inf2dbt.models.proposal import HierarchyProposal


class ConversionEngine(Protocol):
    @property
    def name(self) -> str: ...

    def supports(self, mapping_ir: MappingIR, assessment: ComplexityAssessment) -> bool: ...

    def convert(
        self,
        mapping_ir: MappingIR,
        proposal: HierarchyProposal,
        target_dialect: str,
        project_config: ProjectConfig,
    ) -> ConversionResult: ...
