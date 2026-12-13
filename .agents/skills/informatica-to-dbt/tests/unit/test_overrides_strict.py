from __future__ import annotations

import pytest
from pydantic import ValidationError

from inf2dbt.models.config import OverridesConfig


@pytest.mark.parametrize(
    "data",
    [
        {"materialisation_overrides": {"m": "table"}},
        {"param_defaults": {"$$X": "1"}},
        {"layer_overrides": {"m": "mart"}},
        {"materialization_overrides": {"m": "tabel"}},
    ],
)
def test_overrides_reject_unknown_keys_and_values(data: dict) -> None:
    with pytest.raises(ValidationError):
        OverridesConfig.model_validate(data)


def test_overrides_accept_documented_keys() -> None:
    cfg = OverridesConfig.model_validate(
        {
            "schema_mappings": {"HR_SRC_DB": "hr"},
            "model_name_overrides": {"a": "b"},
            "layer_overrides": {"b": "marts"},
            "materialization_overrides": {"b": "incremental"},
            "datatype_overrides": {"nstring": "nvarchar"},
            "session_variants": {"HR/m": "s_m"},
        }
    )
    assert cfg.layer_overrides == {"b": "marts"}
