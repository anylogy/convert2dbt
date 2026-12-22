"""Turn a deterministic conversion result into JSON for the result store, and back."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from odi2dbt.convert.deterministic import DeterministicOdiEngine
from odi2dbt.convert.engine import ConversionResult, GeneratedFile
from odi2dbt.models.diagnostics import ConversionDiagnostic


def encode_result(result: ConversionResult) -> dict[str, Any] | None:
    """Return the JSON form, or ``None`` if the result must not be stored.

    Only a deterministic result that did not fail and that decodes to exactly the same
    values and types is stored.
    """
    try:
        payload = {
            "artifact_id": result.artifact_id,
            "status": result.status,
            "engine_name": result.engine_name,
            "files": [[str(f.relative_path), f.content, f.file_kind] for f in result.files],
            "diagnostics": [d.model_dump(mode="json") for d in result.diagnostics],
            "prompt_tokens": result.prompt_tokens,
            "completion_tokens": result.completion_tokens,
            "shared": _encode_value(result.shared),
        }
        decoded = decode_result(json.loads(json.dumps(payload)), result.artifact_id)
    except (TypeError, ValueError):
        return None
    return payload if decoded == result and repr(decoded) == repr(result) else None


def decode_result(payload: Any, artifact_id: str) -> ConversionResult | None:
    """Return the stored result of ``artifact_id``, or ``None`` if it must be converted again."""
    try:
        result = ConversionResult(
            **{
                **payload,
                "files": [
                    GeneratedFile(Path(p), content, kind) for p, content, kind in payload["files"]
                ],
                "diagnostics": [
                    ConversionDiagnostic.model_validate(d) for d in payload["diagnostics"]
                ],
                "shared": _decode_value(payload["shared"]),
            }
        )
    except (KeyError, TypeError, ValueError):
        return None
    usable = (
        result.artifact_id == artifact_id
        and result.engine_name == DeterministicOdiEngine.name
        and result.status != "FAILED"
    )
    return result if usable else None


def _encode_value(value: Any) -> Any:
    """Tag containers, because ``shared`` has tuples and dicts with tuple keys."""
    if isinstance(value, dict):
        return {"dict": [[_encode_value(k), _encode_value(v)] for k, v in value.items()]}
    if isinstance(value, tuple):
        return {"tuple": [_encode_value(v) for v in value]}
    if isinstance(value, list):
        return [_encode_value(v) for v in value]
    return value


def _decode_value(value: Any) -> Any:
    if isinstance(value, list):
        return [_decode_value(v) for v in value]
    if isinstance(value, dict):
        if "tuple" in value:
            return tuple(_decode_value(v) for v in value["tuple"])
        return {_decode_value(k): _decode_value(v) for k, v in value["dict"]}
    return value
