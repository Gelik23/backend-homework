"""One correlation ID carried by the API, outbox, relay and worker."""

from contextvars import ContextVar
from uuid import uuid4

TRACE_ID: ContextVar[str] = ContextVar("trace_id", default="-")


def current_trace_id() -> str:
    return TRACE_ID.get()


def request_trace_id(header: str | None) -> str:
    # Keep a caller-supplied ID when it is safe to return in a response header.
    if header and len(header) <= 128 and all(32 <= ord(char) <= 126 for char in header):
        return header
    return uuid4().hex
