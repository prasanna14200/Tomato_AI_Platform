"""SQLite persistence and supervised worker for the Stage 6.4 trace queue."""

from __future__ import annotations

import asyncio
import hashlib
import math
import sqlite3
import threading
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from .events import (
    MAX_EVENT_BYTES,
    EventId,
    TraceEventError,
    parse_event,
    serialize_event,
)
from .queue import BoundedTraceQueue, TraceLease

SCHEMA_VERSION = 1
MAX_DATABASE_BYTES = 256 * 1024 * 1024
MAX_BATCH_EVENTS = 64
MAX_BATCH_BYTES = 64 * 1024
MAX_COUNTER = 9_223_372_036_854_775_807


def _sqlite_category(error: sqlite3.Error) -> str:
    code = getattr(error, "sqlite_errorcode", None)
    if type(code) is int:
        base = code & 0xFF
        if base in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}:
            return "transient_lock"
        if base in {sqlite3.SQLITE_FULL, sqlite3.SQLITE_NOMEM}:
            return "capacity"
    return "permanent"


class TracePersistenceError(ValueError):
    def __init__(self, reason: str) -> None:
        if type(reason) is not str or reason not in {
            "invalid_configuration",
            "invalid_event",
            "conflicting_duplicate",
            "unsupported_schema",
            "database_capacity",
            "transient_lock",
            "permanent_failure",
            "uncertain_commit",
            "cancelled",
        }:
            reason = "permanent_failure"
        self.reason = reason
        super().__init__("Trace persistence operation failed.")


@dataclass(frozen=True, slots=True)
class TracePersistenceConfig:
    database_path: str
    max_batch_events: int = 64
    max_batch_bytes: int = MAX_BATCH_BYTES
    collection_interval_seconds: float = 0.05
    busy_timeout_seconds: float = 0.05
    max_attempts: int = 3
    retry_delay_seconds: float = 0.05
    shutdown_deadline_seconds: float = 5.0
    max_database_bytes: int = MAX_DATABASE_BYTES
    wal_autocheckpoint_pages: int = 1000
    max_outstanding_writes: int = 1
    journal_size_limit_bytes: int = 16 * 1024 * 1024
    synchronous: str = "NORMAL"

    def __post_init__(self) -> None:
        if type(self.database_path) is not str or not self.database_path.strip():
            raise TracePersistenceError("invalid_configuration")
        if "\x00" in self.database_path or len(self.database_path) > 4096:
            raise TracePersistenceError("invalid_configuration")
        integer_values = (
            self.max_batch_events,
            self.max_batch_bytes,
            self.max_attempts,
            self.wal_autocheckpoint_pages,
            self.max_outstanding_writes,
            self.journal_size_limit_bytes,
            self.max_database_bytes,
        )
        if any(type(value) is not int for value in integer_values):
            raise TracePersistenceError("invalid_configuration")
        if not 1 <= self.max_batch_events <= MAX_BATCH_EVENTS:
            raise TracePersistenceError("invalid_configuration")
        if not MAX_EVENT_BYTES <= self.max_batch_bytes <= MAX_BATCH_BYTES:
            raise TracePersistenceError("invalid_configuration")
        if not 1 <= self.max_attempts <= 10:
            raise TracePersistenceError("invalid_configuration")
        if not 1 <= self.wal_autocheckpoint_pages <= 100_000:
            raise TracePersistenceError("invalid_configuration")
        if self.max_outstanding_writes != 1:
            raise TracePersistenceError("invalid_configuration")
        if not 1024 <= self.journal_size_limit_bytes <= 256 * 1024 * 1024:
            raise TracePersistenceError("invalid_configuration")
        if not 1024 <= self.max_database_bytes <= MAX_DATABASE_BYTES:
            raise TracePersistenceError("invalid_configuration")
        floats = (
            self.collection_interval_seconds,
            self.busy_timeout_seconds,
            self.retry_delay_seconds,
            self.shutdown_deadline_seconds,
        )
        if any(type(value) is not float for value in floats):
            raise TracePersistenceError("invalid_configuration")
        if any(not math.isfinite(value) or value <= 0 or value > 3600 for value in floats):
            raise TracePersistenceError("invalid_configuration")
        if type(self.synchronous) is not str or self.synchronous not in {"NORMAL", "FULL"}:
            raise TracePersistenceError("invalid_configuration")

    @classmethod
    def for_path(cls, database_path: str) -> TracePersistenceConfig:
        return cls(database_path=database_path)


@dataclass(frozen=True, slots=True)
class PersistenceResult:
    status: Literal[
        "inserted",
        "identical",
        "conflict",
        "invalid",
        "capacity",
        "transient_lock",
        "permanent",
        "uncertain_commit",
        "unsupported_schema",
    ]
    event_id: str | None = None
    inserted: int = 0
    identical: int = 0

    def __post_init__(self) -> None:
        status = self.status
        if type(status) is not str or status not in {
            "inserted",
            "identical",
            "conflict",
            "invalid",
            "capacity",
            "transient_lock",
            "permanent",
            "uncertain_commit",
            "unsupported_schema",
        }:
            raise TracePersistenceError("permanent_failure")
        if type(self.inserted) is not int or type(self.identical) is not int:
            raise TracePersistenceError("permanent_failure")
        if self.event_id is not None:
            try:
                EventId(self.event_id)
            except TraceEventError:
                raise TracePersistenceError("permanent_failure") from None
        if status == "inserted":
            valid = self.event_id is not None and self.inserted == 1 and self.identical == 0
        elif status == "identical":
            valid = self.event_id is not None and self.inserted == 0 and self.identical == 1
        elif status == "conflict":
            valid = self.event_id is not None and self.inserted == self.identical == 0
        else:
            valid = self.event_id is None and self.inserted == self.identical == 0
        if not valid:
            raise TracePersistenceError("permanent_failure")


@dataclass(frozen=True, slots=True)
class WorkerSnapshot:
    state: Literal["created", "running", "stopping", "stopped", "failed"]
    successful_batches: int
    persisted_events: int
    identical_replays: int
    conflicting_duplicates: int
    failed_transactions: int
    retry_attempts: int
    discarded_events: int
    unexpected_failures: int
    shutdown_deadline_exhaustions: int
    outstanding_writes: int


_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS trace_schema (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    schema_version INTEGER NOT NULL CHECK (schema_version = 1)
);
INSERT OR IGNORE INTO trace_schema(id, schema_version) VALUES (1, 1);

CREATE TABLE IF NOT EXISTS trace_events (
    event_id TEXT PRIMARY KEY,
    schema_version INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    request_id TEXT NOT NULL,
    trace_id TEXT NOT NULL,
    team_id TEXT,
    attempt_id TEXT,
    timestamp_utc TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL,
    payload BLOB NOT NULL,
    inserted_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_trace_events_request
    ON trace_events(request_id);
CREATE INDEX IF NOT EXISTS idx_trace_events_team
    ON trace_events(team_id);
CREATE INDEX IF NOT EXISTS idx_trace_events_team_trace_order
    ON trace_events(team_id, trace_id, timestamp_utc, event_id);
CREATE INDEX IF NOT EXISTS idx_trace_events_timestamp
    ON trace_events(timestamp_utc);
"""


class SQLiteTraceStore:
    """One connection owned and used only by a single dedicated writer thread."""

    def __init__(self, config: TracePersistenceConfig) -> None:
        if type(config) is not TracePersistenceConfig:
            raise TracePersistenceError("invalid_configuration")
        config.__post_init__()
        self._config = config
        self._connection: sqlite3.Connection | None = None
        self._outstanding = 0
        self._closed = False
        self._closing = False
        self._close_completed = False
        self._control_pending = False
        self._application_owner: object | None = None
        self._idle_callbacks: list[tuple[asyncio.AbstractEventLoop, Callable[[], None]]] = []
        self._lock = threading.Lock()
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="trace-sqlite")

    async def initialize_async(self) -> None:
        loop = asyncio.get_running_loop()
        with self._lock:
            if self._closed or self._closing:
                raise TracePersistenceError("permanent_failure")
            if self._control_pending:
                raise TracePersistenceError("transient_lock")
            self._control_pending = True
        try:
            future = self._executor.submit(self.initialize)
        except RuntimeError:
            with self._lock:
                self._control_pending = False
            raise TracePersistenceError("permanent_failure") from None

        def completed(finished) -> None:
            with self._lock:
                self._control_pending = False
            finished.exception()

        future.add_done_callback(completed)
        await asyncio.shield(asyncio.wrap_future(future, loop=loop))

    async def write_batch_async(self, payloads: tuple[bytes, ...]) -> tuple[PersistenceResult, ...]:
        loop = asyncio.get_running_loop()
        if type(payloads) is not tuple or len(payloads) > MAX_BATCH_EVENTS:
            return (PersistenceResult("invalid"),)
        if not 1 <= len(payloads) <= self._config.max_batch_events:
            return tuple(PersistenceResult("invalid") for _ in payloads)
        if any(
            type(payload) is not bytes or not 1 <= len(payload) <= MAX_EVENT_BYTES
            for payload in payloads
        ):
            return tuple(PersistenceResult("invalid") for _ in payloads)
        if sum(map(len, payloads)) > self._config.max_batch_bytes:
            return tuple(PersistenceResult("capacity") for _ in payloads)
        with self._lock:
            if self._closed or self._closing:
                raise TracePersistenceError("permanent_failure")
            if self._outstanding >= self._config.max_outstanding_writes:
                raise TracePersistenceError("transient_lock")
            self._outstanding += 1
        try:
            concurrent_future = self._executor.submit(self.write_batch, payloads)
        except RuntimeError:
            with self._lock:
                self._outstanding -= 1
            raise TracePersistenceError("permanent_failure") from None

        def completed(_future) -> None:
            with self._lock:
                self._outstanding -= 1
                callbacks = self._idle_callbacks if self._outstanding == 0 else []
                if callbacks:
                    self._idle_callbacks = []
            for owner_loop, callback in callbacks:
                try:
                    owner_loop.call_soon_threadsafe(callback)
                except RuntimeError:
                    pass

        concurrent_future.add_done_callback(completed)
        async_future = asyncio.wrap_future(concurrent_future, loop=loop)
        async_future.add_done_callback(
            lambda future: None if future.cancelled() else future.exception()
        )
        return await asyncio.shield(async_future)

    def on_writes_idle(self, callback: Callable[[], None]) -> None:
        """Release loop-owned leases only after the writer finishes retaining their bytes."""
        loop = asyncio.get_running_loop()
        with self._lock:
            if self._outstanding:
                self._idle_callbacks.append((loop, callback))
                return
        loop.call_soon(callback)

    async def row_count_async(self) -> int:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._executor, self.row_count)

    def row_count(self) -> int:
        if self._connection is None or self._closed:
            raise TracePersistenceError("permanent_failure")
        row = self._connection.execute("SELECT COUNT(*) FROM trace_events").fetchone()
        return int(row[0])

    async def close_async(self, *, deadline_seconds: float) -> bool:
        loop = asyncio.get_running_loop()
        if type(deadline_seconds) not in (int, float) or not math.isfinite(deadline_seconds):
            raise TracePersistenceError("invalid_configuration")
        with self._lock:
            if self._close_completed:
                self._executor.shutdown(wait=False, cancel_futures=True)
                return True
        end = loop.time() + max(0.0, min(deadline_seconds, 3600.0))
        with self._lock:
            self._closing = True
        while loop.time() < end:
            with self._lock:
                if self._close_completed:
                    self._executor.shutdown(wait=False, cancel_futures=True)
                    return True
                if not self._outstanding and not self._control_pending:
                    break
            await asyncio.sleep(min(0.01, max(0.0, end - loop.time())))
        remaining = end - loop.time()
        if remaining <= 0:
            return False
        with self._lock:
            if self._close_completed:
                self._executor.shutdown(wait=False, cancel_futures=True)
                return True
            if self._outstanding or self._control_pending:
                return False
            self._control_pending = True
        try:
            future = self._executor.submit(self.close)
        except RuntimeError:
            with self._lock:
                self._control_pending = False
            raise TracePersistenceError("permanent_failure") from None

        def completed(finished) -> None:
            with self._lock:
                self._control_pending = False
            finished.exception()

        future.add_done_callback(completed)
        try:
            await asyncio.wait_for(
                asyncio.shield(asyncio.wrap_future(future, loop=loop)),
                timeout=remaining,
            )
            self._executor.shutdown(wait=False, cancel_futures=True)
            return True
        except TimeoutError:
            return False
        except asyncio.CancelledError:
            raise
        except (RuntimeError, sqlite3.Error):
            raise TracePersistenceError("permanent_failure") from None

    @property
    def outstanding_writes(self) -> int:
        with self._lock:
            return self._outstanding

    @property
    def config(self) -> TracePersistenceConfig:
        return self._config

    def claim_application(self, owner: object) -> None:
        """Prevent concurrent application lifespans from sharing one writer."""
        with self._lock:
            if self._closed or self._closing or self._application_owner is not None:
                raise TracePersistenceError("invalid_configuration")
            self._application_owner = owner

    def initialize(self) -> None:
        if self._closed:
            raise TracePersistenceError("permanent_failure")
        if self._connection is not None:
            return
        connection: sqlite3.Connection | None = None
        try:
            path = Path(self._config.database_path)
            path.parent.mkdir(parents=True, exist_ok=True)
            connection = sqlite3.connect(
                path,
                timeout=self._config.busy_timeout_seconds,
                isolation_level=None,
                check_same_thread=True,
            )
            connection.execute(
                f"PRAGMA busy_timeout={int(self._config.busy_timeout_seconds * 1000)}"
            )
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute(f"PRAGMA synchronous={self._config.synchronous}")
            connection.execute(f"PRAGMA wal_autocheckpoint={self._config.wal_autocheckpoint_pages}")
            connection.execute(f"PRAGMA journal_size_limit={self._config.journal_size_limit_bytes}")
            page_size = int(connection.execute("PRAGMA page_size").fetchone()[0])
            max_pages = max(1, self._config.max_database_bytes // page_size)
            applied_max_pages = int(
                connection.execute(f"PRAGMA max_page_count={max_pages}").fetchone()[0]
            )
            if applied_max_pages > max_pages:
                raise TracePersistenceError("database_capacity")
            connection.executescript(_SCHEMA_SQL)
            row = connection.execute(
                "SELECT schema_version FROM trace_schema WHERE id=1"
            ).fetchone()
            if row is None or row[0] != SCHEMA_VERSION:
                raise TracePersistenceError("unsupported_schema")
            self._connection = connection
        except TracePersistenceError:
            if connection is not None:
                with suppress(sqlite3.Error):
                    connection.close()
            raise
        except sqlite3.Error as exc:
            if connection is not None:
                with suppress(sqlite3.Error):
                    connection.close()
            category = _sqlite_category(exc)
            if category == "capacity":
                raise TracePersistenceError("database_capacity") from None
            if category == "transient_lock":
                raise TracePersistenceError("transient_lock") from None
            raise TracePersistenceError("permanent_failure") from None
        except OSError:
            if connection is not None:
                with suppress(sqlite3.Error):
                    connection.close()
            raise TracePersistenceError("permanent_failure") from None

    def _database_size(self) -> int:
        try:
            path = Path(self._config.database_path)
            total = path.stat().st_size if path.exists() else 0
            for suffix in ("-wal", "-shm", "-journal"):
                sidecar = Path(str(path) + suffix)
                if sidecar.exists():
                    total += sidecar.stat().st_size
            return total
        except OSError:
            raise TracePersistenceError("permanent_failure") from None

    def write_batch(self, payloads: tuple[bytes, ...]) -> tuple[PersistenceResult, ...]:
        if self._connection is None or self._closed:
            return tuple(PersistenceResult("permanent", event_id=None) for _ in payloads)
        if type(payloads) is not tuple or not 1 <= len(payloads) <= self._config.max_batch_events:
            return tuple(PersistenceResult("invalid", event_id=None) for _ in payloads)
        if any(
            type(payload) is not bytes or not 1 <= len(payload) <= MAX_EVENT_BYTES
            for payload in payloads
        ):
            return tuple(PersistenceResult("invalid") for _ in payloads)
        if sum(len(payload) for payload in payloads) > self._config.max_batch_bytes:
            return tuple(PersistenceResult("capacity", event_id=None) for _ in payloads)
        try:
            current_size = self._database_size()
        except TracePersistenceError:
            return tuple(PersistenceResult("permanent", event_id=None) for _ in payloads)
        if (
            current_size + sum(len(payload) for payload in payloads)
            > self._config.max_database_bytes
        ):
            return tuple(PersistenceResult("capacity", event_id=None) for _ in payloads)
        if current_size > self._config.max_database_bytes:
            return tuple(PersistenceResult("capacity", event_id=None) for _ in payloads)

        parsed: list[tuple[str, str, str, str, str | None, str, bytes, str]] = []
        invalid_payload = False
        for payload in payloads:
            if type(payload) is not bytes or not 1 <= len(payload) <= MAX_EVENT_BYTES:
                invalid_payload = True
                continue
            try:
                event = parse_event(payload)
                canonical = serialize_event(event)
                if canonical != payload:
                    raise TraceEventError
                digest = hashlib.sha256(payload).hexdigest()
                attempt_id = getattr(event, "attempt_id", None)
                team_id = event.team_id
                parsed.append(
                    (
                        event.event_id.value,
                        event.event_type,
                        event.request_id.value,
                        event.trace_id.value,
                        team_id,
                        event.timestamp_utc.isoformat(timespec="microseconds").replace(
                            "+00:00", "Z"
                        ),
                        canonical,
                        attempt_id.value if attempt_id is not None else "",
                    )
                )
            except (TraceEventError, AttributeError, TypeError, ValueError, RecursionError):
                invalid_payload = True

        if invalid_payload:
            return tuple(PersistenceResult("invalid") for _ in payloads)

        try:
            self._connection.execute("BEGIN IMMEDIATE")
            outcome_rows: list[PersistenceResult] = []
            for (
                event_id,
                event_type,
                request_id,
                trace_id,
                team_id,
                event_timestamp,
                payload,
                attempt_id,
            ) in parsed:
                digest = hashlib.sha256(payload).hexdigest()
                existing = self._connection.execute(
                    "SELECT payload_sha256, payload FROM trace_events WHERE event_id=?",
                    (event_id,),
                ).fetchone()
                if existing is not None:
                    existing_digest, existing_payload = existing
                    if existing_digest == digest and bytes(existing_payload) == payload:
                        outcome_rows.append(PersistenceResult("identical", event_id, identical=1))
                        continue
                    self._connection.rollback()
                    return tuple(PersistenceResult("conflict", event_id) for _ in payloads)
                inserted_at = (
                    datetime.now(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")
                )
                self._connection.execute(
                    """
                    INSERT INTO trace_events(
                        event_id, schema_version, event_type, request_id, trace_id,
                        team_id, attempt_id, timestamp_utc, payload_sha256, payload, inserted_at
                    ) VALUES (?,1,?,?,?,?,?,?,?,?,?)
                    """,
                    (
                        event_id,
                        event_type,
                        request_id,
                        trace_id,
                        team_id,
                        attempt_id or None,
                        event_timestamp,
                        digest,
                        payload,
                        inserted_at,
                    ),
                )
                outcome_rows.append(PersistenceResult("inserted", event_id, inserted=1))
            try:
                self._connection.commit()
            except sqlite3.Error:
                with suppress(sqlite3.Error):
                    self._connection.rollback()
                return tuple(PersistenceResult("uncertain_commit") for _ in payloads)
            try:
                if self._database_size() > self._config.max_database_bytes:
                    return tuple(PersistenceResult("uncertain_commit") for _ in payloads)
            except TracePersistenceError:
                return tuple(PersistenceResult("uncertain_commit") for _ in payloads)
            return tuple(outcome_rows)
        except sqlite3.Error as exc:
            try:
                self._connection.rollback()
            except sqlite3.Error:
                pass
            category = _sqlite_category(exc)
            return tuple(PersistenceResult(category) for _ in payloads)

    def close(self) -> None:
        with self._lock:
            if self._close_completed:
                return
            self._closed = True
        if self._connection is not None:
            try:
                self._connection.close()
            except sqlite3.Error:
                raise TracePersistenceError("permanent_failure") from None
            self._connection = None
        with self._lock:
            self._close_completed = True


class TracePersistenceWorker:
    def __init__(
        self,
        queue: BoundedTraceQueue,
        store: SQLiteTraceStore,
        config: TracePersistenceConfig,
    ) -> None:
        if (
            type(queue) is not BoundedTraceQueue
            or type(store) is not SQLiteTraceStore
            or type(config) is not TracePersistenceConfig
            or store.config != config
        ):
            raise TracePersistenceError("invalid_configuration")
        config.__post_init__()
        self._queue = queue
        self._store = store
        self._config = config
        self._state: Literal["created", "running", "stopping", "stopped", "failed"] = "created"
        self._task: asyncio.Task[None] | None = None
        self._counters = {
            "worker_starts": 0,
            "successful_batches": 0,
            "persisted_events": 0,
            "identical_replays": 0,
            "conflicting_duplicates": 0,
            "failed_transactions": 0,
            "retry_attempts": 0,
            "discarded_events": 0,
            "unexpected_failures": 0,
            "shutdown_deadline_exhaustions": 0,
        }

    def _counter(self, name: str, amount: int = 1) -> None:
        self._counters[name] = min(MAX_COUNTER, self._counters[name] + amount)

    def start(self) -> None:
        if self._state != "created":
            return
        self._state = "running"
        self._counter("worker_starts")
        self._task = asyncio.create_task(self._run())

    def _discard_owned(self, leases: tuple[TraceLease, ...]) -> None:
        for lease in leases:
            if self._queue.discard(lease):
                self._counter("discarded_events")

    def _release_pending(self, leases: list[TraceLease]) -> None:
        if not leases:
            return
        owned = tuple(leases)
        if self._store.outstanding_writes:
            self._store.on_writes_idle(lambda: self._discard_owned(owned))
        else:
            self._discard_owned(owned)

    async def _run(self) -> None:
        pending: list[TraceLease] = []
        try:
            while True:
                lease = await self._queue.acquire()
                if lease is None:
                    if self._state == "stopping":
                        break
                    await asyncio.sleep(0)
                    continue
                leases = [lease]
                pending = leases
                deadline = (
                    asyncio.get_running_loop().time() + self._config.collection_interval_seconds
                )
                while len(leases) < self._config.max_batch_events:
                    remaining = deadline - asyncio.get_running_loop().time()
                    if remaining <= 0:
                        break
                    peek = self._queue.peek_nowait()
                    if peek is None:
                        await asyncio.sleep(min(0.001, remaining))
                        continue
                    if (
                        sum(len(item.payload) for item in leases) + len(peek.payload)
                        > self._config.max_batch_bytes
                    ):
                        break
                    next_lease = self._queue.acquire_nowait()
                    if next_lease is None:
                        break
                    leases.append(next_lease)
                payloads = tuple(item.payload for item in leases)
                await self._persist(leases, payloads)
                pending = []
        except asyncio.CancelledError:
            self._release_pending(pending)
            if self._state != "stopping":
                self._state = "failed"
                self._queue.close()
            raise
        except Exception:
            self._release_pending(pending)
            self._counter("unexpected_failures")
            self._state = "failed"
            self._queue.close()

    async def _persist(self, leases: list[TraceLease], payloads: tuple[bytes, ...]) -> None:
        attempts = 0
        while attempts < self._config.max_attempts:
            attempts += 1
            if attempts > 1:
                self._counter("retry_attempts")
                await asyncio.sleep(self._config.retry_delay_seconds)
            try:
                results = await self._store.write_batch_async(payloads)
            except asyncio.CancelledError:
                raise
            except TracePersistenceError as error:
                status = "transient_lock" if error.reason == "transient_lock" else "permanent"
                results = tuple(PersistenceResult(status) for _ in payloads)
            if (
                type(results) is not tuple
                or len(results) != len(payloads)
                or any(type(result) is not PersistenceResult for result in results)
                or any(
                    result.status in {"inserted", "identical"} and result.event_id != lease.event_id
                    for result, lease in zip(results, leases, strict=True)
                )
            ):
                raise TracePersistenceError("permanent_failure")
            for result in results:
                result.__post_init__()
            if all(result.status in {"inserted", "identical"} for result in results):
                for lease in leases:
                    self._queue.complete(lease)
                self._counter("successful_batches")
                self._counter("persisted_events", sum(result.inserted for result in results))
                self._counter("identical_replays", sum(result.identical for result in results))
                return
            if any(result.status == "conflict" for result in results):
                self._counter("conflicting_duplicates")
                for lease in leases:
                    self._queue.discard(lease)
                    self._counter("discarded_events")
                return
            if any(result.status == "invalid" for result in results):
                for lease in leases:
                    self._queue.discard(lease)
                    self._counter("discarded_events")
                return
            if any(
                result.status in {"permanent", "capacity", "unsupported_schema"}
                for result in results
            ):
                self._counter("failed_transactions")
                for lease in leases:
                    self._queue.discard(lease)
                    self._counter("discarded_events")
                return
            if any(result.status in {"transient_lock", "uncertain_commit"} for result in results):
                continue
        self._counter("failed_transactions")
        for lease in leases:
            self._queue.discard(lease)
            self._counter("discarded_events")

    async def shutdown(self) -> bool:
        if self._state == "stopped":
            return True
        loop = asyncio.get_running_loop()
        end = loop.time() + self._config.shutdown_deadline_seconds
        was_failed = self._state == "failed"
        timed_out = False
        self._state = "stopping"
        self._queue.close()
        if self._task is not None:
            try:
                await asyncio.wait_for(
                    asyncio.shield(self._task),
                    timeout=max(0.0, end - loop.time()),
                )
            except TimeoutError:
                timed_out = True
                self._task.cancel()
                remaining = end - loop.time()
                if remaining > 0:
                    try:
                        await asyncio.wait_for(asyncio.shield(self._task), timeout=remaining)
                    except (TimeoutError, asyncio.CancelledError):
                        pass
            except asyncio.CancelledError:
                raise
        if self._task is not None and not self._task.done():
            self._counter("shutdown_deadline_exhaustions")
            return False
        remaining = end - loop.time()
        if remaining <= 0 or not await self._store.close_async(deadline_seconds=remaining):
            self._counter("shutdown_deadline_exhaustions")
            return False
        failed = was_failed or self._state == "failed" or self._counters["unexpected_failures"] > 0
        self._state = "failed" if failed else "stopped"
        return not (failed or timed_out)

    @property
    def state(self) -> str:
        return self._state

    @property
    def queue(self) -> BoundedTraceQueue:
        return self._queue

    @property
    def store(self) -> SQLiteTraceStore:
        return self._store

    @property
    def config(self) -> TracePersistenceConfig:
        return self._config

    def snapshot(self) -> WorkerSnapshot:
        return WorkerSnapshot(
            state=self._state,
            successful_batches=self._counters["successful_batches"],
            persisted_events=self._counters["persisted_events"],
            identical_replays=self._counters["identical_replays"],
            conflicting_duplicates=self._counters["conflicting_duplicates"],
            failed_transactions=self._counters["failed_transactions"],
            retry_attempts=self._counters["retry_attempts"],
            discarded_events=self._counters["discarded_events"],
            unexpected_failures=self._counters["unexpected_failures"],
            shutdown_deadline_exhaustions=self._counters["shutdown_deadline_exhaustions"],
            outstanding_writes=self._store.outstanding_writes,
        )
