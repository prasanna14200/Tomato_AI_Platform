"""Best-effort request event submission from trusted gateway boundaries."""

import logging
from datetime import UTC, datetime
from typing import Any

from .correlation import CORRELATION_STATE_KEY, RequestCorrelation, current_correlation
from .events import TraceEventV1
from .queue import BoundedTraceQueue

_logger = logging.getLogger("tomato.gateway")


def submit_request_event(
    scope: dict[str, Any], event_type: type[TraceEventV1], **fields: Any
) -> None:
    """Submit a bounded event only for a running, opted-in trace application."""
    if scope.get("method") != "POST" or scope.get("path") != "/v1/chat/completions":
        return
    application = scope.get("app")
    state = getattr(application, "state", None)
    if not getattr(state, "trace_request_events", False):
        return
    queue = getattr(state, "trace_queue", None)
    correlation = current_correlation()
    if type(queue) is not BoundedTraceQueue or type(correlation) is not RequestCorrelation:
        return
    scope_state = scope.get("state")
    if type(scope_state) is not dict or scope_state.get(CORRELATION_STATE_KEY) is not correlation:
        return
    try:
        event = event_type.from_correlation(correlation, timestamp_utc=datetime.now(UTC), **fields)
        queue.submit(event)
    except Exception:
        _logger.error("Request trace submission failed; internal_error")
