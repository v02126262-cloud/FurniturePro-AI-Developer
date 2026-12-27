"""Single-request IPC server for the capability-minimal provider child.

This process boundary is intentionally separate from worker_child: it never
imports or opens a queue, database, ledger, or sandbox. A trusted parent must
durably journal dispatch intent before launching it.
"""
from __future__ import annotations

from io import BytesIO
import struct
from typing import BinaryIO, Callable

from .provider_invocation_child import execute_provider_invocation
from .provider_invocation_envelope import (
    MAX_ENVELOPE_BYTES,
    ProviderInvocationRequest,
)

MAX_PROVIDER_IPC_FRAME_BYTES = MAX_ENVELOPE_BYTES
_FRAME_HEADER_BYTES = 4


class ProviderInvocationProcessError(RuntimeError):
    """Malformed or incomplete provider-child IPC."""


def _read_exactly(stream: BinaryIO, size: int) -> bytes:
    chunks = bytearray()
    while len(chunks) < size:
        part = stream.read(size - len(chunks))
        if not isinstance(part, bytes) or not part:
            raise ProviderInvocationProcessError("Provider IPC frame is truncated.")
        chunks.extend(part)
    return bytes(chunks)


def read_provider_frame(stream: BinaryIO) -> bytes:
    """Read exactly one bounded frame; the parent must close its write end."""
    header = _read_exactly(stream, _FRAME_HEADER_BYTES)
    size = struct.unpack("!I", header)[0]
    if not 1 <= size <= MAX_PROVIDER_IPC_FRAME_BYTES:
        raise ProviderInvocationProcessError("Provider IPC frame length is invalid.")
    payload = _read_exactly(stream, size)
    if stream.read(1):
        raise ProviderInvocationProcessError("Provider IPC accepts exactly one request.")
    return payload


def write_provider_frame(stream: BinaryIO, payload: bytes) -> None:
    if not isinstance(payload, bytes) or not 1 <= len(payload) <= MAX_PROVIDER_IPC_FRAME_BYTES:
        raise ProviderInvocationProcessError("Provider IPC response size is invalid.")
    frame = struct.pack("!I", len(payload)) + payload
    view = memoryview(frame)
    while view:
        written = stream.write(view)
        if not isinstance(written, int) or written <= 0:
            raise ProviderInvocationProcessError("Provider IPC response write failed.")
        view = view[written:]
    flush = getattr(stream, "flush", None)
    if callable(flush):
        flush()


def serve_provider_invocation_once(
    input_stream: BinaryIO,
    output_stream: BinaryIO,
    *,
    adapter_factory: Callable[[ProviderInvocationRequest], object],
) -> None:
    """Validate, invoke once, and emit one identity-bound result frame."""
    payload = read_provider_frame(input_stream)
    request = ProviderInvocationRequest.from_json(payload.decode("utf-8", errors="strict"))
    adapter = adapter_factory(request)
    result = execute_provider_invocation(request.to_json(), adapter=adapter)
    write_provider_frame(output_stream, result.encode("utf-8"))
