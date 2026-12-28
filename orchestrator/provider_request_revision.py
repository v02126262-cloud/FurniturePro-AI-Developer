"""Stable content-derived revision for semantic provider requests."""
from __future__ import annotations

import hashlib
import json
import re


_DOMAIN = b"FurniturePro.ProviderRequestRevision.v1\0"
_DIGEST = re.compile(r"^[0-9a-f]{64}$")


def compute_request_revision(
    *, execution_id: str, task_id: str, phase: str, role: str,
    provider_id: str, model_id: str, prompt: str, max_output_chars: int,
) -> str:
    """Hash only generation semantics; never include attempt or lease metadata."""
    fields = {
        "execution_id": execution_id,
        "task_id": task_id,
        "phase": phase,
        "role": role,
        "provider_id": provider_id,
        "model_id": model_id,
        "prompt": prompt,
        "max_output_chars": max_output_chars,
    }
    for name, value in fields.items():
        if name == "max_output_chars":
            continue
        if not isinstance(value, str) or not value:
            raise ValueError(f"{name} must be non-empty text.")
    if (not isinstance(max_output_chars, int) or isinstance(max_output_chars, bool)
            or max_output_chars < 1):
        raise ValueError("max_output_chars must be a positive integer.")
    try:
        canonical = json.dumps(
            fields, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError, UnicodeEncodeError) as exc:
        raise ValueError("Provider request revision fields are not canonically encodable.") from exc
    return hashlib.sha256(_DOMAIN + canonical).hexdigest()


def is_request_revision(value: object) -> bool:
    return isinstance(value, str) and bool(_DIGEST.fullmatch(value))
