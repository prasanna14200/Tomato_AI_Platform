"""Bounded application-scoped queue for serialized trace events."""

from __future__ import annotations

import asyncio
import re
import threading
from dataclasses import dataclass
from typing import Literal, Protocol
from uuid import uuid4

from .events import (
    MAX_EVENT_BYTES,
    TraceEventError,
    TraceEventV1,
    serialize_event,
)

_COUNTER_LIMIT = 9_223_372_036_854_775_807
_OWNER_ID = re.compile(r"[0-9a-f]{32}\Z")


class TraceQueueError(ValueError):
    def __init__(self, reason: str) -> None:
        if type(reason) is not str or reason not in {
            "invalid_configuration",
            "oversized_event",
            "invalid_event",
            "serialization_failed",
            "count_full",
            "byte_full",
            "closed",
            "invalid_owner",
            "already_completed",
            "not_acquired",
        }:
            reason = "invalid_configuration"
        self.reason = reason
        super().__init__("Trace queue operation failed.")


@dataclass(frozen=True, slots=True)
class TraceQueueConfig:
    max_queued_events: int = 4096
    max_queued_bytes: int = 8 * 1024 * 1024
    max_event_bytes: int = MAX_EVENT_BYTES
    max_inflight_events: int = 64
    max_inflight_bytes: int = 64 * 1024

    def __post_init__(self) -> None:
        values = (
            self.max_queued_events,
            self.max_queued_bytes,
            self.max_event_bytes,
            self.max_inflight_events,
            self.max_inflight_bytes,
        )
        if any(type(value) is not int for value in values):
            raise TraceQueueError("invalid_configuration")
        if any(value <= 0 for value in values):
            raise TraceQueueError("invalid_configuration")
        if self.max_event_bytes != MAX_EVENT_BYTES:
            raise TraceQueueError("invalid_configuration")
        if self.max_queued_events > 65536:
            raise TraceQueueError("invalid_configuration")
        if self.max_queued_bytes > 256 * 1024 * 1024:
            raise TraceQueueError("invalid_configuration")
        if self.max_inflight_events > 4096:
            raise TraceQueueError("invalid_configuration")
        if self.max_inflight_bytes > 256 * 1024 * 1024:
            raise TraceQueueError("invalid_configuration")
        if self.max_inflight_bytes < MAX_EVENT_BYTES:
            raise TraceQueueError("invalid_configuration")


@dataclass(frozen=True, slots=True)
class TraceSnapshot:
    state: Literal["open", "closed"]
    queued_events: int
    queued_bytes: int
    inflight_events: int
    inflight_bytes: int
    accepted_events: int
    dropped_count_events: int
    dropped_byte_events: int
    rejected_invalid_events: int
    rejected_closed_events: int
    consumer_acquisitions: int
    consumer_completions: int
    discarded_events: int
    total_retained_bytes: int


@dataclass(frozen=True, slots=True)
class TraceSubmission:
    outcome: Literal[
        "accepted",
        "dropped_count",
        "dropped_bytes",
        "oversized",
        "invalid",
        "rejected_closed",
    ]


@dataclass(frozen=True, slots=True)
class QueuedTraceEvent:
    event_id: str
    payload: bytes

    def __post_init__(self) -> None:
        if (
            type(self.event_id) is not str
            or _OWNER_ID.fullmatch(self.event_id) is None
            or type(self.payload) is not bytes
            or not 1 <= len(self.payload) <= MAX_EVENT_BYTES
        ):
            raise TraceQueueError("invalid_event")


@dataclass(frozen=True, slots=True)
class TraceLease:
    owner_id: str
    event_id: str
    payload: bytes

    def __post_init__(self) -> None:
        if (
            type(self.owner_id) is not str
            or _OWNER_ID.fullmatch(self.owner_id) is None
            or type(self.event_id) is not str
            or _OWNER_ID.fullmatch(self.event_id) is None
            or type(self.payload) is not bytes
            or not 1 <= len(self.payload) <= MAX_EVENT_BYTES
        ):
            raise TraceQueueError("invalid_owner")


class TraceSubmitter(Protocol):
    def submit(self, event: TraceEventV1) -> TraceSubmission: ...


class BoundedTraceQueue:
    """Event-loop-owned FIFO queue; it is not a thread-safe mechanism."""

    def __init__(self, config: TraceQueueConfig | None = None) -> None:
        if config is None:
            config = TraceQueueConfig()
        if type(config) is not TraceQueueConfig:
            raise TraceQueueError("invalid_configuration")
        config.__post_init__()
        self._config = config
        self._queue: asyncio.Queue[QueuedTraceEvent] = asyncio.Queue(
            maxsize=config.max_queued_events
        )
        self._event_available = asyncio.Event()
        self._inflight: dict[str, tuple[QueuedTraceEvent, TraceLease]] = {}
        self._queued_bytes = 0
        self._inflight_bytes = 0
        self._state: Literal["open", "closed"] = "open"
        self._closed_event = asyncio.Event()
        self._owner_loop: asyncio.AbstractEventLoop | None = None
        self._owner_thread: int | None = None
        self._application_owner: object | None = None
        self._counters = {
            "accepted": 0,
            "dropped_count": 0,
            "dropped_bytes": 0,
            "rejected_invalid": 0,
            "rejected_closed": 0,
            "acquisitions": 0,
            "completions": 0,
            "discarded": 0,
        }

    def _check_mutation_owner(self) -> bool:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None
        thread_id = threading.get_ident()
        if loop is not None:
            if self._owner_loop is not None and self._owner_loop is not loop:
                return False
            if self._owner_thread is not None and self._owner_thread != thread_id:
                return False
            self._owner_loop = loop
            self._owner_thread = thread_id
            return True
        if self._owner_thread is not None and self._owner_thread != thread_id:
            return False
        self._owner_thread = thread_id
        return True

    def _counter(self, name: str) -> None:
        self._counters[name] = min(
            _COUNTER_LIMIT,
            self._counters[name] + 1,
        )

    def claim_application(self, owner: object) -> None:
        """One injected queue belongs to one application lifespan."""
        if (
            not self._check_mutation_owner()
            or self._state != "open"
            or self._application_owner is not None
        ):
            raise TraceQueueError("invalid_owner")
        self._application_owner = owner

    def submit(self, event: TraceEventV1) -> TraceSubmission:
        if not self._check_mutation_owner():
            self._counter("rejected_invalid")
            return TraceSubmission("invalid")
        if self._state != "open":
            self._counter("rejected_closed")
            return TraceSubmission("rejected_closed")
        if not isinstance(event, TraceEventV1):
            self._counter("rejected_invalid")
            return TraceSubmission("invalid")
        try:
            type(event).__post_init__(event)
            payload = serialize_event(event)
        except (TraceEventError, AttributeError, TypeError, ValueError, RecursionError):
            self._counter("rejected_invalid")
            return TraceSubmission("invalid")
        if len(payload) > self._config.max_event_bytes:
            self._counter("rejected_invalid")
            return TraceSubmission("oversized")
        if self._queue.full():
            self._counter("dropped_count")
            return TraceSubmission("dropped_count")
        if self._queued_bytes + len(payload) > self._config.max_queued_bytes:
            self._counter("dropped_bytes")
            return TraceSubmission("dropped_bytes")
        item = QueuedTraceEvent(event.event_id.value, payload)
        self._queue.put_nowait(item)
        self._event_available.set()
        self._queued_bytes += len(payload)
        self._counter("accepted")
        return TraceSubmission("accepted")

    submit_nowait = submit

    async def acquire(self) -> TraceLease | None:
        if not self._check_mutation_owner():
            raise TraceQueueError("invalid_owner")
        while True:
            if (
                len(self._inflight) >= self._config.max_inflight_events
                or self._inflight_bytes >= self._config.max_inflight_bytes
            ):
                if self._state == "closed":
                    return None
                await asyncio.sleep(0)
                continue

            try:
                item = self._queue.get_nowait()
            except asyncio.QueueEmpty:
                if self._state == "closed":
                    return None
                event_task = asyncio.create_task(self._event_available.wait())
                close_task = asyncio.create_task(self._closed_event.wait())
                try:
                    done, _pending = await asyncio.wait(
                        (event_task, close_task),
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                except asyncio.CancelledError:
                    event_task.cancel()
                    close_task.cancel()
                    await asyncio.gather(event_task, close_task, return_exceptions=True)
                    raise
                if event_task in done:
                    event_task.cancel()
                    close_task.cancel()
                    await asyncio.gather(close_task, return_exceptions=True)
                    try:
                        item = self._queue.get_nowait()
                    except asyncio.QueueEmpty:
                        continue
                else:
                    event_task.cancel()
                    await asyncio.gather(event_task, return_exceptions=True)
                    if not self._queue.empty():
                        try:
                            item = self._queue.get_nowait()
                        except asyncio.QueueEmpty:
                            return None
                    else:
                        return None

            if self._queue.empty():
                self._event_available.clear()

            if len(item.payload) > self._config.max_inflight_bytes - self._inflight_bytes:
                self._queue.put_nowait(item)
                self._queue._queue.rotate(1)
                self._event_available.set()
                if self._state == "closed":
                    return None
                await asyncio.sleep(0)
                continue
            owner_id = uuid4().hex
            while owner_id in self._inflight:
                owner_id = uuid4().hex
            lease = TraceLease(owner_id, item.event_id, item.payload)
            self._inflight[owner_id] = (item, lease)
            self._queued_bytes -= len(item.payload)
            self._inflight_bytes += len(item.payload)
            self._counter("acquisitions")
            return lease

    def acquire_nowait(self) -> TraceLease | None:
        if not self._check_mutation_owner():
            raise TraceQueueError("invalid_owner")
        if (
            len(self._inflight) >= self._config.max_inflight_events
            or self._inflight_bytes >= self._config.max_inflight_bytes
        ):
            return None
        item = self.peek_nowait()
        if (
            item is None
            or len(item.payload) > self._config.max_inflight_bytes - self._inflight_bytes
        ):
            return None
        item = self._queue.get_nowait()
        if self._queue.empty():
            self._event_available.clear()
        owner_id = uuid4().hex
        while owner_id in self._inflight:
            owner_id = uuid4().hex
        lease = TraceLease(owner_id, item.event_id, item.payload)
        self._inflight[owner_id] = (item, lease)
        self._queued_bytes -= len(item.payload)
        self._inflight_bytes += len(item.payload)
        self._counter("acquisitions")
        return lease

    def peek_nowait(self) -> QueuedTraceEvent | None:
        if not self._check_mutation_owner():
            return None
        try:
            return self._queue._queue[0]
        except (AttributeError, IndexError):
            return None

    def requeue_lease(self, lease: TraceLease) -> bool:
        if not self._check_mutation_owner():
            return False
        if type(lease) is not TraceLease:
            return False
        owned = self._inflight.get(lease.owner_id)
        if owned is None or owned[1] is not lease:
            return False
        # Requeue newest acquired first; otherwise repeated head insertion reverses FIFO.
        if next(reversed(self._inflight)) != lease.owner_id:
            return False
        item = owned[0]
        if (
            self._queue.full()
            or self._queued_bytes + len(item.payload) > self._config.max_queued_bytes
        ):
            return False
        self._queue.put_nowait(item)
        # The lease preceded all items submitted while it was in flight.
        self._queue._queue.rotate(1)
        del self._inflight[lease.owner_id]
        self._inflight_bytes -= len(item.payload)
        self._queued_bytes += len(item.payload)
        self._event_available.set()
        return True

    def complete(self, lease: TraceLease) -> bool:
        if not self._check_mutation_owner():
            return False
        if type(lease) is not TraceLease:
            return False
        owned = self._inflight.get(lease.owner_id)
        if owned is None or owned[1] is not lease:
            return False
        item = owned[0]
        del self._inflight[lease.owner_id]
        self._inflight_bytes -= len(item.payload)
        self._counter("completions")
        return True

    acknowledge = complete

    def discard(self, lease: TraceLease) -> bool:
        if not self._check_mutation_owner():
            return False
        if type(lease) is not TraceLease:
            return False
        owned = self._inflight.get(lease.owner_id)
        if owned is None or owned[1] is not lease:
            return False
        item = owned[0]
        del self._inflight[lease.owner_id]
        self._inflight_bytes -= len(item.payload)
        self._counter("discarded")
        return True

    def close(self) -> None:
        if not self._check_mutation_owner():
            raise TraceQueueError("invalid_owner")
        if self._state == "closed":
            return
        self._state = "closed"
        self._closed_event.set()

    async def wait_closed(self) -> None:
        await self._closed_event.wait()

    def snapshot(self) -> TraceSnapshot:
        return TraceSnapshot(
            state=self._state,
            queued_events=self._queue.qsize(),
            queued_bytes=self._queued_bytes,
            inflight_events=len(self._inflight),
            inflight_bytes=self._inflight_bytes,
            accepted_events=self._counters["accepted"],
            dropped_count_events=self._counters["dropped_count"],
            dropped_byte_events=self._counters["dropped_bytes"],
            rejected_invalid_events=self._counters["rejected_invalid"],
            rejected_closed_events=self._counters["rejected_closed"],
            consumer_acquisitions=self._counters["acquisitions"],
            consumer_completions=self._counters["completions"],
            discarded_events=self._counters["discarded"],
            total_retained_bytes=self._queued_bytes + self._inflight_bytes,
        )


TraceQueueSnapshot = TraceSnapshot
TraceQueueSubmission = TraceSubmission
TraceQueueLease = TraceLease
