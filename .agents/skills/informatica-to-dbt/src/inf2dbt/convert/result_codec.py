"""Turn a deterministic conversion result into JSON for the result store, and back."""

from __future__ import annotations

import json
from typing import Any

from inf2dbt.convert.deterministic import DeterministicConversionEngine
from inf2dbt.models import ConversionResult


def encode_result(result: ConversionResult) -> dict[str, Any] | None:
    """Return the JSON form, or ``None`` if the result must not be stored.

    Only a deterministic result that did not fail and that decodes to exactly the same
    values and types is stored.
    """
    try:
        payload = result.model_dump(mode="json")
        decoded = decode_result(json.loads(json.dumps(payload)), result.artifact_id)
    except (TypeError, ValueError):
        return None
    return payload if decoded == result and repr(decoded) == repr(result) else None


def decode_result(payload: Any, artifact_id: str) -> ConversionResult | None:
    """Return the stored result of ``artifact_id``, or ``None`` if it must be converted again."""
    try:
        result = ConversionResult.model_validate(payload)
    except ValueError:
        return None
    usable = (
        result.artifact_id == artifact_id
        and result.engine_name == DeterministicConversionEngine().name
        and result.status != "FAILED"
    )
    return result if usable else None
