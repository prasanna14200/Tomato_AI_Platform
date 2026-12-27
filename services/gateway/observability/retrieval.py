"""Bounded read-only retrieval of tenant-owned canonical trace events."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import math
import sqlite3
import threading
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from services.gateway.auth.models import AuthenticatedTeam

from .correlation import TraceId
from .events import MAX_EVENT_BYTES, EventId, TraceEventError, parse_event, serialize_event

_QUERY = """
SELECT CASE WHEN length(event_id) <= 32 THEN event_id END,
       CASE WHEN schema_version = 1 THEN 1 END,
       CASE WHEN length(event_type) <= 32 THEN event_type END,
       CASE WHEN length(request_id) <= 32 THEN request_id END,
       CASE WHEN length(trace_id) <= 32 THEN trace_id END,
       CASE WHEN length(team_id) <= 64 THEN team_id END,
       CASE WHEN attempt_id IS NULL OR length(attempt_id) <= 32
            THEN attempt_id ELSE 'oversized' END,
       CASE WHEN length(timestamp_utc) <= 27 THEN timestamp_utc END,
       CASE WHEN length(payload_sha256) <= 64 THEN payload_sha256 END,
       length(payload), substr(payload, 1, ?)
FROM trace_events
WHERE team_id = ? AND trace_id = ?
  AND (timestamp_utc, event_id) > (?, ?)
ORDER BY timestamp_utc, event_id
LIMIT ?
"""
_EMPTY_CURSOR_TIMESTAMP = ""


class TraceRetrievalError(ValueError):
    """Fixed diagnostic; database content and paths never enter its message."""

    def __init__(self, reason: str) -> None:
        if reason not in {"invalid_parameter", "not_found", "unavailable", "corrupted", "capacity"}:
            reason = "unavailable"
        self.reason = reason
        super().__init__("Trace retrieval failed.")


@dataclass(frozen=True, slots=True)
class TraceRetrievalConfig:
    database_path: str
    default_page_size: int = 10
    max_page_size: int = 50
    max_response_bytes: int = 65_536
    max_concurrent_reads: int = 2
    busy_timeout_seconds: float = 0.05
    read_timeout_seconds: float = 2.0
    shutdown_deadline_seconds: float = 2.0

    def __post_init__(self) -> None:
        if (
            type(self.database_path) is not str
            or not self.database_path.strip()
            or "\x00" in self.database_path
            or len(self.database_path) > 4096
            or type(self.default_page_size) is not int
            or type(self.max_page_size) is not int
            or not 1 <= self.default_page_size <= self.max_page_size <= 50
            or type(self.max_response_bytes) is not int
            or not 4096 <= self.max_response_bytes <= 262_144
            or type(self.max_concurrent_reads) is not int
            or not 1 <= self.max_concurrent_reads <= 4
        ):
            raise TraceRetrievalError("invalid_parameter")
        for value in (
            self.busy_timeout_seconds,
            self.read_timeout_seconds,
            self.shutdown_deadline_seconds,
        ):
            if type(value) is not float or not math.isfinite(value) or not 0 < value <= 60:
                raise TraceRetrievalError("invalid_parameter")


@dataclass(frozen=True, slots=True)
class TracePage:
    trace_id: str
    events: tuple[bytes, ...]
    next_cursor: str | None
    has_more: bool


def _timestamp(value: datetime) -> str:
    return value.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _encode_cursor(team_id: str, trace_id: str, timestamp: str, event_id: str) -> str:
    payload = json.dumps(
        {"v": 1, "team": team_id, "trace": trace_id, "ts": timestamp, "id": event_id},
        sort_keys=True,
        separators=(",", ":"),
    ).encode("ascii")
    return base64.urlsafe_b64encode(payload).rstrip(b"=").decode("ascii")


def _decode_cursor(value: str | None, team_id: str, trace_id: str) -> tuple[str, str]:
    if value is None:
        return _EMPTY_CURSOR_TIMESTAMP, ""
    if type(value) is not str or not 1 <= len(value) <= 512:
        raise TraceRetrievalError("invalid_parameter")
    try:
        raw = base64.b64decode(value + "=" * (-len(value) % 4), altchars=b"-_", validate=True)
        data = json.loads(raw)
        if (
            type(data) is not dict
            or set(data) != {"v", "team", "trace", "ts", "id"}
            or type(data["v"]) is not int
            or data["v"] != 1
            or data["team"] != team_id
            or data["trace"] != trace_id
            or type(data["ts"]) is not str
            or type(data["id"]) is not str
            or len(data["ts"]) != 27
            or not data["ts"].endswith("Z")
        ):
            raise ValueError
        EventId(data["id"])
        parsed = datetime.fromisoformat(data["ts"][:-1] + "+00:00")
        if _timestamp(parsed) != data["ts"]:
            raise ValueError
        if _encode_cursor(team_id, trace_id, data["ts"], data["id"]) != value:
            raise ValueError
        return data["ts"], data["id"]
    except (ValueError, TypeError, KeyError, UnicodeError, TraceEventError):
        raise TraceRetrievalError("invalid_parameter") from None


def serialize_page(page: TracePage) -> bytes:
    """Assemble already validated canonical event JSON into a fixed envelope."""
    trace = json.dumps(page.trace_id, separators=(",", ":")).encode("ascii")
    cursor = (
        b"null"
        if page.next_cursor is None
        else json.dumps(page.next_cursor, separators=(",", ":")).encode("ascii")
    )
    return (
        b'{"trace_id":'
        + trace
        + b',"events":['
        + b",".join(page.events)
        + b'],"next_cursor":'
        + cursor
        + b',"has_more":'
        + (b"true" if page.has_more else b"false")
        + b"}"
    )


class SQLiteTraceReader:
    """At most four concurrent read-only SQLite jobs, with no waiting job queue."""

    def __init__(self, config: TraceRetrievalConfig) -> None:
        if type(config) is not TraceRetrievalConfig:
            raise TraceRetrievalError("invalid_parameter")
        config.__post_init__()
        self._config = config
        self._executor = ThreadPoolExecutor(
            max_workers=config.max_concurrent_reads, thread_name_prefix="trace-read"
        )
        self._lock = threading.Lock()
        self._pending: set[Future[TracePage]] = set()
        self._closed = False

    @property
    def config(self) -> TraceRetrievalConfig:
        return self._config

    @property
    def outstanding_reads(self) -> int:
        with self._lock:
            return len(self._pending)

    def _read(
        self,
        team_id: str,
        trace_id: str,
        page_size: int,
        after: tuple[str, str],
    ) -> TracePage:
        path = Path(self._config.database_path)
        if not path.is_file():
            raise TraceRetrievalError("unavailable")
        connection: sqlite3.Connection | None = None
        try:
            connection = sqlite3.connect(
                path.resolve().as_uri() + "?mode=ro",
                uri=True,
                timeout=self._config.busy_timeout_seconds,
            )
            connection.execute("PRAGMA query_only=ON")
            version = connection.execute(
                "SELECT schema_version FROM trace_schema WHERE id=1"
            ).fetchone()
            if version != (1,):
                raise TraceRetrievalError("corrupted")
            rows = connection.execute(
                _QUERY,
                (MAX_EVENT_BYTES + 1, team_id, trace_id, after[0], after[1], page_size + 1),
            ).fetchall()
        except TraceRetrievalError:
            raise
        except (sqlite3.Error, OSError):
            raise TraceRetrievalError("unavailable") from None
        finally:
            if connection is not None:
                try:
                    connection.close()
                except sqlite3.Error:
                    raise TraceRetrievalError("unavailable") from None

        if not rows and after == (_EMPTY_CURSOR_TIMESTAMP, ""):
            raise TraceRetrievalError("not_found")
        validated: list[tuple[bytes, str, str]] = []
        for row in rows:
            try:
                (
                    event_id,
                    schema_version,
                    event_type,
                    request_id,
                    indexed_trace,
                    indexed_team,
                    attempt_id,
                    timestamp,
                    digest,
                    payload_length,
                    payload,
                ) = row
                if (
                    type(payload) is not bytes
                    or type(payload_length) is not int
                    or not 1 <= payload_length <= MAX_EVENT_BYTES
                    or len(payload) != payload_length
                ):
                    raise ValueError
                event = parse_event(payload)
                canonical = serialize_event(event)
                event_attempt = getattr(event, "attempt_id", None)
                if (
                    canonical != payload
                    or schema_version != 1
                    or event.event_id.value != event_id
                    or event.event_type != event_type
                    or event.request_id.value != request_id
                    or event.trace_id.value != indexed_trace
                    or event.team_id != indexed_team
                    or indexed_team != team_id
                    or indexed_trace != trace_id
                    or (event_attempt.value if event_attempt is not None else None) != attempt_id
                    or _timestamp(event.timestamp_utc) != timestamp
                    or hashlib.sha256(payload).hexdigest() != digest
                ):
                    raise ValueError
                validated.append((payload, timestamp, event_id))
            except (ValueError, TypeError, AttributeError, TraceEventError):
                raise TraceRetrievalError("corrupted") from None

        more = len(validated) > page_size
        selected: list[tuple[bytes, str, str]] = []
        for payload, timestamp, event_id in validated[:page_size]:
            candidate = selected + [(payload, timestamp, event_id)]
            cursor = _encode_cursor(team_id, trace_id, timestamp, event_id)
            trial = TracePage(trace_id, tuple(item[0] for item in candidate), cursor, True)
            if len(serialize_page(trial)) > self._config.max_response_bytes:
                more = True
                break
            selected = candidate
        if validated and not selected:
            raise TraceRetrievalError("capacity")
        cursor = (
            _encode_cursor(team_id, trace_id, selected[-1][1], selected[-1][2])
            if more and selected
            else None
        )
        return TracePage(trace_id, tuple(item[0] for item in selected), cursor, more)

    async def fetch_page(
        self,
        team: AuthenticatedTeam,
        trace_id: TraceId,
        *,
        page_size: int | None = None,
        cursor: str | None = None,
    ) -> TracePage:
        if type(team) is not AuthenticatedTeam or type(trace_id) is not TraceId:
            raise TraceRetrievalError("invalid_parameter")
        size = self._config.default_page_size if page_size is None else page_size
        if type(size) is not int or not 1 <= size <= self._config.max_page_size:
            raise TraceRetrievalError("invalid_parameter")
        after = _decode_cursor(cursor, team.team_id, trace_id.value)
        with self._lock:
            if self._closed:
                raise TraceRetrievalError("unavailable")
            if len(self._pending) >= self._config.max_concurrent_reads:
                raise TraceRetrievalError("capacity")
            try:
                future = self._executor.submit(
                    self._read, team.team_id, trace_id.value, size, after
                )
            except RuntimeError:
                raise TraceRetrievalError("unavailable") from None
            self._pending.add(future)

        def completed(done: Future[TracePage]) -> None:
            with self._lock:
                self._pending.discard(done)

        future.add_done_callback(completed)
        wrapped = asyncio.wrap_future(future)
        wrapped.add_done_callback(lambda done: None if done.cancelled() else done.exception())
        try:
            return await asyncio.wait_for(
                asyncio.shield(wrapped),
                timeout=self._config.read_timeout_seconds,
            )
        except asyncio.CancelledError:
            raise
        except TraceRetrievalError:
            raise
        except Exception:
            raise TraceRetrievalError("unavailable") from None

    async def close_async(self) -> bool:
        with self._lock:
            self._closed = True
            pending = tuple(self._pending)
        if not pending:
            self._executor.shutdown(wait=False, cancel_futures=False)
            return True
        try:
            await asyncio.wait_for(
                asyncio.shield(
                    asyncio.gather(
                        *(asyncio.wrap_future(item) for item in pending),
                        return_exceptions=True,
                    )
                ),
                timeout=self._config.shutdown_deadline_seconds,
            )
        except TimeoutError:
            self._executor.shutdown(wait=False, cancel_futures=False)
            return False
        finally:
            self._executor.shutdown(wait=False, cancel_futures=False)
        return True
