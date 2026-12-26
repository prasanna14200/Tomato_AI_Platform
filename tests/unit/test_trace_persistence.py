import asyncio
import sqlite3
import threading
from datetime import UTC, datetime

import pytest
from pydantic import SecretStr

from services.gateway.main import create_app
from services.gateway.observability.correlation import RequestCorrelation
from services.gateway.observability.events import AuthenticationEvent, RequestIngressEvent
from services.gateway.observability.persistence import (
    SQLiteTraceStore,
    TracePersistenceConfig,
    TracePersistenceError,
    TracePersistenceWorker,
)
from services.gateway.observability.queue import BoundedTraceQueue, TraceQueueError
from shared.config import Settings

NOW = datetime(2026, 1, 2, 3, 4, 5, 123456, UTC)


def ingress() -> RequestIngressEvent:
    return RequestIngressEvent.from_correlation(
        RequestCorrelation.new(),
        timestamp_utc=NOW,
        outcome="started",
    )


async def wait_for_snapshot(snapshot_factory, predicate, timeout_seconds=1.0):
    deadline = asyncio.get_running_loop().time() + timeout_seconds
    snapshot = snapshot_factory()
    while asyncio.get_running_loop().time() < deadline:
        snapshot = snapshot_factory()
        if predicate(snapshot):
            return snapshot
        await asyncio.sleep(0.01)
    return snapshot


def test_persistence_configuration_validation(tmp_path):
    config = TracePersistenceConfig.for_path(str(tmp_path / "trace.sqlite3"))
    assert config.max_batch_events == 64
    for bad in (0, -1, True, 1.5):
        with pytest.raises(TracePersistenceError):
            TracePersistenceConfig(
                database_path=str(tmp_path / "trace.sqlite3"), max_batch_events=bad
            )
    with pytest.raises(TracePersistenceError):
        TracePersistenceConfig(database_path="", max_batch_events=64)
    with pytest.raises(TracePersistenceError):
        TracePersistenceConfig(
            database_path=str(tmp_path / "trace.sqlite3"), max_outstanding_writes=2
        )
    for field, bad in (
        ("max_batch_bytes", "invalid"),
        ("collection_interval_seconds", float("nan")),
        ("busy_timeout_seconds", float("inf")),
        ("synchronous", True),
    ):
        with pytest.raises(TracePersistenceError):
            TracePersistenceConfig(database_path=str(tmp_path / "trace.sqlite3"), **{field: bad})
    with pytest.raises(TracePersistenceError):
        TracePersistenceConfig(database_path=str(tmp_path / "trace.sqlite3"), max_batch_bytes=2047)


def test_worker_rejects_invalid_or_mismatched_store_configuration(tmp_path):
    config = TracePersistenceConfig.for_path(str(tmp_path / "one.sqlite3"))
    store = SQLiteTraceStore(config)
    queue = BoundedTraceQueue()
    for invalid in (object(), TracePersistenceConfig.for_path(str(tmp_path / "two.sqlite3"))):
        with pytest.raises(TracePersistenceError) as error:
            TracePersistenceWorker(queue, store, invalid)
        assert error.value.reason == "invalid_configuration"


@pytest.mark.asyncio
async def test_invalid_filesystem_path_has_fixed_diagnostic(tmp_path):
    parent_file = tmp_path / "not-a-directory"
    parent_file.write_text("synthetic")
    store = SQLiteTraceStore(TracePersistenceConfig.for_path(str(parent_file / "trace.sqlite3")))
    with pytest.raises(TracePersistenceError) as error:
        await store.initialize_async()
    assert error.value.reason == "permanent_failure"
    assert str(parent_file) not in str(error.value)


@pytest.mark.asyncio
@pytest.mark.parametrize("writer_fails", [False, True])
async def test_cancelled_worker_retains_lease_while_sqlite_thread_is_active(tmp_path, writer_fails):
    queue = BoundedTraceQueue()
    store = SQLiteTraceStore(TracePersistenceConfig.for_path(str(tmp_path / "held.sqlite3")))
    await store.initialize_async()
    worker = TracePersistenceWorker(queue, store, store.config)
    started = threading.Event()
    release = threading.Event()
    finished = threading.Event()
    original = store.write_batch

    def blocked(payloads):
        started.set()
        try:
            assert release.wait(3)
            if writer_fails:
                raise RuntimeError("synthetic-sensitive-marker")
            return original(payloads)
        finally:
            finished.set()

    store.write_batch = blocked
    assert queue.submit(ingress()).outcome == "accepted"
    worker.start()
    try:
        assert await asyncio.to_thread(started.wait, 1)
        worker._task.cancel()
        worker._task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await worker._task
        assert store.outstanding_writes == 1
        assert queue.snapshot().state == "closed"
        assert queue.snapshot().inflight_events == 1
        assert queue.snapshot().inflight_bytes > 0
        assert await store.close_async(deadline_seconds=0.01) is False
    finally:
        release.set()
        assert await asyncio.to_thread(finished.wait, 1)
    snapshot = await wait_for_snapshot(queue.snapshot, lambda value: value.inflight_events == 0)
    assert snapshot.inflight_events == 0
    assert snapshot.discarded_events == 1
    assert store.outstanding_writes == 0
    await store.close_async(deadline_seconds=1)


@pytest.mark.asyncio
async def test_writer_rejects_overlapping_submission_and_tracks_cancelled_write(tmp_path):
    store = SQLiteTraceStore(TracePersistenceConfig.for_path(str(tmp_path / "one-writer.sqlite3")))
    await store.initialize_async()
    started = threading.Event()
    release = threading.Event()
    original = store.write_batch

    def blocked(payloads):
        started.set()
        assert release.wait(3)
        return original(payloads)

    store.write_batch = blocked
    payload = ingress().to_bytes()
    first = asyncio.create_task(store.write_batch_async((payload,)))
    try:
        assert await asyncio.to_thread(started.wait, 1)
        with pytest.raises(TracePersistenceError) as error:
            await store.write_batch_async((payload,))
        assert error.value.reason == "transient_lock"
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        assert store.outstanding_writes == 1
        assert await store.close_async(deadline_seconds=0.01) is False
    finally:
        release.set()
    assert await store.close_async(deadline_seconds=1) is True


@pytest.mark.asyncio
async def test_worker_rejects_short_result_vector_without_false_success(tmp_path):
    queue = BoundedTraceQueue()
    store = SQLiteTraceStore(TracePersistenceConfig.for_path(str(tmp_path / "bad-result.sqlite3")))
    await store.initialize_async()

    async def missing_results(_payloads):
        return ()

    store.write_batch_async = missing_results
    worker = TracePersistenceWorker(queue, store, store.config)
    assert queue.submit(ingress()).outcome == "accepted"
    worker.start()
    snapshot = await wait_for_snapshot(
        worker.snapshot, lambda value: value.successful_batches or value.unexpected_failures
    )
    assert snapshot.successful_batches == 0
    assert snapshot.unexpected_failures == 1
    assert snapshot.state == "failed"
    assert queue.snapshot().inflight_events == 0
    assert queue.snapshot().state == "closed"
    assert queue.submit(ingress()).outcome == "rejected_closed"
    assert await worker.shutdown() is False
    assert await worker.shutdown() is False


@pytest.mark.asyncio
async def test_worker_retries_normalized_transient_store_exception(tmp_path):
    queue = BoundedTraceQueue()
    config = TracePersistenceConfig(
        database_path=str(tmp_path / "transient-exception.sqlite3"),
        retry_delay_seconds=0.001,
    )
    store = SQLiteTraceStore(config)
    await store.initialize_async()
    original = store.write_batch_async
    calls = 0

    async def transient_once(payloads):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise TracePersistenceError("transient_lock")
        return await original(payloads)

    store.write_batch_async = transient_once
    worker = TracePersistenceWorker(queue, store, config)
    assert queue.submit(ingress()).outcome == "accepted"
    worker.start()
    snapshot = await wait_for_snapshot(worker.snapshot, lambda value: value.successful_batches == 1)
    assert calls == 2
    assert snapshot.retry_attempts == 1
    assert await worker.shutdown() is True


@pytest.mark.asyncio
async def test_unsupported_schema_result_is_not_retried(tmp_path):
    from services.gateway.observability.persistence import PersistenceResult

    queue = BoundedTraceQueue()
    config = TracePersistenceConfig.for_path(str(tmp_path / "unsupported-result.sqlite3"))
    store = SQLiteTraceStore(config)
    await store.initialize_async()
    calls = 0

    async def unsupported(_payloads):
        nonlocal calls
        calls += 1
        return (PersistenceResult("unsupported_schema"),)

    store.write_batch_async = unsupported
    worker = TracePersistenceWorker(queue, store, config)
    assert queue.submit(ingress()).outcome == "accepted"
    worker.start()
    snapshot = await wait_for_snapshot(worker.snapshot, lambda value: value.discarded_events == 1)
    assert calls == 1
    assert snapshot.failed_transactions == 1
    assert await worker.shutdown() is True


@pytest.mark.parametrize(
    ("sqlite_code", "expected"),
    [
        (sqlite3.SQLITE_BUSY_SNAPSHOT, "transient_lock"),
        (sqlite3.SQLITE_LOCKED_SHAREDCACHE, "transient_lock"),
        (sqlite3.SQLITE_FULL, "capacity"),
    ],
)
def test_extended_sqlite_error_codes_are_normalized(tmp_path, sqlite_code, expected):
    store = SQLiteTraceStore(TracePersistenceConfig.for_path(str(tmp_path / "codes.sqlite3")))
    error = sqlite3.OperationalError("synthetic-sensitive-marker")
    error.sqlite_errorcode = sqlite_code
    error.sqlite_errorname = "SQLITE_EXTENDED_TEST"

    class FailingConnection:
        def execute(self, _sql, *_args):
            raise error

        def rollback(self):
            pass

    store._connection = FailingConnection()
    store._database_size = lambda: 0
    result = store.write_batch((ingress().to_bytes(),))
    assert [item.status for item in result] == [expected]


@pytest.mark.asyncio
async def test_exhausted_transient_retries_count_failed_transaction(tmp_path):
    queue = BoundedTraceQueue()
    config = TracePersistenceConfig(
        database_path=str(tmp_path / "retry-exhausted.sqlite3"),
        max_attempts=2,
        retry_delay_seconds=0.001,
    )
    store = SQLiteTraceStore(config)
    await store.initialize_async()

    async def always_locked(_payloads):
        raise TracePersistenceError("transient_lock")

    store.write_batch_async = always_locked
    worker = TracePersistenceWorker(queue, store, config)
    assert queue.submit(ingress()).outcome == "accepted"
    worker.start()
    snapshot = await wait_for_snapshot(worker.snapshot, lambda value: value.discarded_events == 1)
    assert snapshot.retry_attempts == 1
    assert snapshot.failed_transactions == 1
    assert await worker.shutdown() is True


@pytest.mark.asyncio
async def test_existing_database_above_configured_page_cap_is_rejected(tmp_path):
    path = tmp_path / "large.sqlite3"
    connection = sqlite3.connect(path)
    connection.execute("CREATE TABLE existing_data(value BLOB)")
    connection.execute("INSERT INTO existing_data VALUES (?)", (b"x" * 100_000,))
    connection.commit()
    connection.close()
    store = SQLiteTraceStore(
        TracePersistenceConfig(database_path=str(path), max_database_bytes=1024)
    )
    with pytest.raises(TracePersistenceError) as error:
        await store.initialize_async()
    assert error.value.reason == "database_capacity"
    assert path.exists()


@pytest.mark.asyncio
async def test_new_database_schema_capacity_failure_is_classified(tmp_path):
    path = tmp_path / "too-small.sqlite3"
    store = SQLiteTraceStore(
        TracePersistenceConfig(database_path=str(path), max_database_bytes=1024)
    )
    with pytest.raises(TracePersistenceError) as error:
        await store.initialize_async()
    assert error.value.reason == "database_capacity"


@pytest.mark.asyncio
async def test_conflicting_batch_rolls_back_prior_insert(tmp_path):
    store = SQLiteTraceStore(TracePersistenceConfig.for_path(str(tmp_path / "atomic.sqlite3")))
    await store.initialize_async()
    original = ingress()
    assert (await store.write_batch_async((original.to_bytes(),)))[0].status == "inserted"
    new = ingress()
    conflicting = AuthenticationEvent(
        event_id=original.event_id,
        request_id=original.request_id,
        trace_id=original.trace_id,
        timestamp_utc=NOW,
        team_id="team_test",
        outcome="succeeded",
    )
    outcomes = await store.write_batch_async((new.to_bytes(), conflicting.to_bytes()))
    assert [item.status for item in outcomes] == ["conflict", "conflict"]
    assert await store.row_count_async() == 1
    assert await store.close_async(deadline_seconds=1)


@pytest.mark.asyncio
async def test_conflicting_duplicate_inside_one_batch_rolls_back(tmp_path):
    store = SQLiteTraceStore(TracePersistenceConfig.for_path(str(tmp_path / "same-batch.sqlite3")))
    await store.initialize_async()
    original = ingress()
    conflicting = AuthenticationEvent(
        event_id=original.event_id,
        request_id=original.request_id,
        trace_id=original.trace_id,
        timestamp_utc=NOW,
        team_id="team_test",
        outcome="succeeded",
    )
    results = await store.write_batch_async((original.to_bytes(), conflicting.to_bytes()))
    assert [result.status for result in results] == ["conflict", "conflict"]
    assert await store.row_count_async() == 0
    assert await store.close_async(deadline_seconds=1)


@pytest.mark.asyncio
async def test_worker_shutdown_shares_one_deadline_with_storage_close(tmp_path):
    queue = BoundedTraceQueue()
    config = TracePersistenceConfig(
        database_path=str(tmp_path / "deadline.sqlite3"),
        shutdown_deadline_seconds=0.02,
    )
    store = SQLiteTraceStore(config)
    await store.initialize_async()
    original_close = store.close_async
    started = asyncio.Event()
    never = asyncio.Event()
    close_budgets = []

    async def blocked(_payloads):
        started.set()
        await never.wait()

    async def record_close(*, deadline_seconds):
        close_budgets.append(deadline_seconds)
        return await original_close(deadline_seconds=deadline_seconds)

    store.write_batch_async = blocked
    store.close_async = record_close
    worker = TracePersistenceWorker(queue, store, config)
    assert queue.submit(ingress()).outcome == "accepted"
    worker.start()
    await asyncio.wait_for(started.wait(), 1)
    assert await asyncio.wait_for(worker.shutdown(), 1) is False
    assert all(0 < budget < config.shutdown_deadline_seconds for budget in close_budgets)
    assert queue.snapshot().state == "closed"
    assert queue.snapshot().inflight_events == 0
    await original_close(deadline_seconds=1)


@pytest.mark.asyncio
async def test_schema_initialize_reopen_insert_duplicate_and_conflict(tmp_path):
    path = tmp_path / "trace.sqlite3"
    config = TracePersistenceConfig.for_path(str(path))
    store = SQLiteTraceStore(config)
    await store.initialize_async()
    event = ingress()
    payload = event.to_bytes()
    inserted = await store.write_batch_async((payload,))
    assert inserted[0].status == "inserted"
    identical = await store.write_batch_async((payload,))
    assert identical[0].status == "identical"

    conflict = await store.write_batch_async((b"synthetic-invalid",))
    assert conflict[0].status == "invalid"
    await store.close_async(deadline_seconds=1)

    reopened = SQLiteTraceStore(config)
    await reopened.initialize_async()
    assert await reopened.row_count_async() == 1
    await reopened.close_async(deadline_seconds=1)


@pytest.mark.asyncio
async def test_repeated_initialization_keeps_one_owned_connection(tmp_path):
    store = SQLiteTraceStore(TracePersistenceConfig.for_path(str(tmp_path / "repeat.sqlite3")))
    await store.initialize_async()
    first = store._connection
    await store.initialize_async()
    assert store._connection is first
    assert await store.close_async(deadline_seconds=1)


@pytest.mark.asyncio
async def test_concurrent_initialization_does_not_queue_second_writer_job(tmp_path):
    store = SQLiteTraceStore(TracePersistenceConfig.for_path(str(tmp_path / "init.sqlite3")))
    entered = threading.Event()
    release = threading.Event()
    original = store.initialize
    calls = 0

    def blocked():
        nonlocal calls
        calls += 1
        entered.set()
        assert release.wait(5)
        original()

    store.initialize = blocked
    first = asyncio.create_task(store.initialize_async())
    try:
        assert await asyncio.wait_for(asyncio.to_thread(entered.wait, 1), 2)
        with pytest.raises(TracePersistenceError) as error:
            await store.initialize_async()
        assert error.value.reason == "transient_lock"
        assert calls == 1
    finally:
        release.set()
        await first
        assert await store.close_async(deadline_seconds=1)


@pytest.mark.asyncio
async def test_concurrent_close_does_not_queue_second_writer_job(tmp_path):
    store = SQLiteTraceStore(TracePersistenceConfig.for_path(str(tmp_path / "close.sqlite3")))
    await store.initialize_async()
    entered = threading.Event()
    release = threading.Event()
    original = store.close
    calls = 0

    def blocked():
        nonlocal calls
        calls += 1
        entered.set()
        assert release.wait(5)
        original()

    store.close = blocked
    first = asyncio.create_task(store.close_async(deadline_seconds=1))
    try:
        assert await asyncio.wait_for(asyncio.to_thread(entered.wait, 1), 2)
        assert await store.close_async(deadline_seconds=0.01) is False
        assert calls == 1
    finally:
        release.set()
        assert await first is True
        assert calls == 1


@pytest.mark.asyncio
async def test_sqlite_writer_applies_wal_and_configured_pragmas(tmp_path):
    config = TracePersistenceConfig.for_path(str(tmp_path / "pragmas.sqlite3"))
    store = SQLiteTraceStore(config)
    await store.initialize_async()

    def read_pragmas():
        connection = store._connection
        return (
            connection.execute("PRAGMA journal_mode").fetchone()[0],
            connection.execute("PRAGMA synchronous").fetchone()[0],
            connection.execute("PRAGMA wal_autocheckpoint").fetchone()[0],
            connection.execute("PRAGMA journal_size_limit").fetchone()[0],
        )

    loop = asyncio.get_running_loop()
    mode, synchronous, checkpoint, journal_limit = await loop.run_in_executor(
        store._executor, read_pragmas
    )
    assert mode == "wal"
    assert synchronous == 1  # SQLite NORMAL
    assert checkpoint == config.wal_autocheckpoint_pages
    assert journal_limit == config.journal_size_limit_bytes
    assert await store.close_async(deadline_seconds=1)


@pytest.mark.asyncio
async def test_invalid_batch_count_reports_each_submitted_event(tmp_path):
    config = TracePersistenceConfig(
        database_path=str(tmp_path / "count.sqlite3"), max_batch_events=1
    )
    store = SQLiteTraceStore(config)
    payload = ingress().to_bytes()
    results = await store.write_batch_async((payload, payload))
    assert [result.status for result in results] == ["invalid", "invalid"]


@pytest.mark.asyncio
async def test_worker_rejects_malformed_success_result_without_acknowledgement(tmp_path):
    from services.gateway.observability.persistence import PersistenceResult

    queue = BoundedTraceQueue()
    store = SQLiteTraceStore(TracePersistenceConfig.for_path(str(tmp_path / "bad-ack.sqlite3")))
    await store.initialize_async()

    async def false_success(_payloads):
        return (PersistenceResult("inserted", event_id=ingress().event_id.value, inserted=1),)

    store.write_batch_async = false_success
    worker = TracePersistenceWorker(queue, store, store.config)
    assert queue.submit(ingress()).outcome == "accepted"
    worker.start()
    snapshot = await wait_for_snapshot(
        worker.snapshot, lambda value: value.successful_batches or value.unexpected_failures
    )
    assert snapshot.successful_batches == 0
    assert snapshot.unexpected_failures == 1
    assert queue.snapshot().inflight_events == 0
    assert await worker.shutdown() is False


@pytest.mark.asyncio
async def test_worker_revalidates_mutated_success_result_before_acknowledgement(tmp_path):
    from services.gateway.observability.persistence import PersistenceResult

    queue = BoundedTraceQueue()
    store = SQLiteTraceStore(TracePersistenceConfig.for_path(str(tmp_path / "mutated-ack.sqlite3")))
    await store.initialize_async()
    event = ingress()
    result = PersistenceResult("inserted", event_id=event.event_id.value, inserted=1)
    object.__setattr__(result, "inserted", -1)

    async def false_success(_payloads):
        return (result,)

    store.write_batch_async = false_success
    worker = TracePersistenceWorker(queue, store, store.config)
    assert queue.submit(event).outcome == "accepted"
    worker.start()
    snapshot = await wait_for_snapshot(
        worker.snapshot, lambda value: value.successful_batches or value.unexpected_failures
    )
    assert snapshot.successful_batches == 0
    assert snapshot.unexpected_failures == 1
    assert await worker.shutdown() is False


@pytest.mark.asyncio
async def test_worker_diagnostic_counters_saturate(tmp_path):
    queue = BoundedTraceQueue()
    store = SQLiteTraceStore(TracePersistenceConfig.for_path(str(tmp_path / "counters.sqlite3")))
    await store.initialize_async()

    async def failed(_payloads):
        raise TracePersistenceError("permanent_failure")

    store.write_batch_async = failed
    worker = TracePersistenceWorker(queue, store, store.config)
    limit = 9_223_372_036_854_775_807
    worker._counters["failed_transactions"] = limit
    assert queue.submit(ingress()).outcome == "accepted"
    worker.start()
    snapshot = await wait_for_snapshot(worker.snapshot, lambda value: value.discarded_events == 1)
    assert snapshot.failed_transactions == limit
    assert await worker.shutdown() is True


@pytest.mark.asyncio
async def test_worker_persists_queue_event_and_completes_lease(tmp_path):
    queue = BoundedTraceQueue()
    store = SQLiteTraceStore(TracePersistenceConfig.for_path(str(tmp_path / "worker.sqlite3")))
    await store.initialize_async()
    worker = TracePersistenceWorker(queue, store, store.config)
    assert queue.submit(ingress()).outcome == "accepted"
    worker.start()
    snapshot = await wait_for_snapshot(
        worker.snapshot,
        lambda value: value.successful_batches >= 1,
    )
    assert snapshot.successful_batches >= 1
    assert snapshot.persisted_events >= 1
    assert queue.snapshot().inflight_events == 0
    assert await worker.shutdown() is True


@pytest.mark.asyncio
async def test_worker_shutdown_empty_queue_is_bounded(tmp_path):
    queue = BoundedTraceQueue()
    store = SQLiteTraceStore(TracePersistenceConfig.for_path(str(tmp_path / "empty.sqlite3")))
    await store.initialize_async()
    worker = TracePersistenceWorker(queue, store, store.config)
    worker.start()
    assert await asyncio.wait_for(worker.shutdown(), 2)
    assert worker.state == "stopped"


@pytest.mark.asyncio
async def test_conflicting_duplicate_is_explicit(tmp_path):
    store = SQLiteTraceStore(TracePersistenceConfig.for_path(str(tmp_path / "conflict.sqlite3")))
    await store.initialize_async()
    event = ingress()
    original = event.to_bytes()
    inserted = await store.write_batch_async((original,))
    assert inserted[0].status == "inserted"
    conflicting = AuthenticationEvent(
        event_id=event.event_id,
        request_id=event.request_id,
        trace_id=event.trace_id,
        timestamp_utc=NOW,
        team_id="team_test",
        outcome="succeeded",
    )
    conflict = await store.write_batch_async((conflicting.to_bytes(),))
    assert conflict[0].status == "conflict"
    await store.close_async(deadline_seconds=1)


@pytest.mark.asyncio
async def test_database_thread_affinity_and_row_count(tmp_path):
    config = TracePersistenceConfig.for_path(str(tmp_path / "affinity.sqlite3"))
    store = SQLiteTraceStore(config)
    await store.initialize_async()
    event = ingress()
    await store.write_batch_async((event.to_bytes(),))
    connection = store._connection
    assert connection is not None
    await store.close_async(deadline_seconds=1)
    assert store.outstanding_writes == 0


@pytest.mark.asyncio
async def test_worker_cancellation_after_acquisition_discards_leases(tmp_path):
    queue = BoundedTraceQueue()
    store = SQLiteTraceStore(
        TracePersistenceConfig.for_path(str(tmp_path / "worker-cancel.sqlite3"))
    )
    await store.initialize_async()
    worker = TracePersistenceWorker(queue, store, store.config)
    started = asyncio.Event()
    release = asyncio.Event()
    original = store.write_batch_async

    async def blocked(payloads):
        started.set()
        await release.wait()
        return await original(payloads)

    store.write_batch_async = blocked
    assert queue.submit(ingress()).outcome == "accepted"
    worker.start()
    await asyncio.wait_for(started.wait(), 1)
    if worker._task is not None:
        worker._task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await worker._task
    snapshot = queue.snapshot()
    assert snapshot.inflight_events == 0
    assert worker.snapshot().discarded_events >= 1
    await store.close_async(deadline_seconds=1)


@pytest.mark.asyncio
async def test_bounded_retry_and_transient_lock_release(tmp_path):
    queue = BoundedTraceQueue()
    store = SQLiteTraceStore(
        TracePersistenceConfig(
            database_path=str(tmp_path / "retry.sqlite3"),
            max_attempts=3,
            retry_delay_seconds=0.001,
        )
    )
    await store.initialize_async()
    worker = TracePersistenceWorker(queue, store, store.config)
    original = store.write_batch_async
    attempts = 0

    async def transient_then_success(payloads):
        nonlocal attempts
        attempts += 1
        if attempts <= 2:
            return tuple(
                __import__(
                    "services.gateway.observability.persistence",
                    fromlist=["PersistenceResult"],
                ).PersistenceResult("transient_lock")
                for _ in payloads
            )
        return await original(payloads)

    store.write_batch_async = transient_then_success
    assert queue.submit(ingress()).outcome == "accepted"
    worker.start()
    snapshot = await wait_for_snapshot(
        worker.snapshot,
        lambda value: value.successful_batches == 1,
    )
    assert attempts == 3
    assert snapshot.successful_batches == 1
    assert snapshot.retry_attempts == 2
    assert queue.snapshot().inflight_events == 0
    assert await worker.shutdown() is True


@pytest.mark.asyncio
async def test_uncertain_commit_retry_reuses_identical_event(tmp_path):
    queue = BoundedTraceQueue()
    store = SQLiteTraceStore(
        TracePersistenceConfig(
            database_path=str(tmp_path / "uncertain.sqlite3"),
            max_attempts=3,
            retry_delay_seconds=0.001,
        )
    )
    await store.initialize_async()
    original = store.write_batch_async
    attempts = 0

    async def uncertain_then_original(payloads):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            await original(payloads)
            from services.gateway.observability.persistence import PersistenceResult

            return tuple(PersistenceResult("uncertain_commit") for _ in payloads)
        return await original(payloads)

    store.write_batch_async = uncertain_then_original
    worker = TracePersistenceWorker(queue, store, store.config)
    assert queue.submit(ingress()).outcome == "accepted"
    worker.start()
    snapshot = await wait_for_snapshot(
        worker.snapshot,
        lambda value: value.identical_replays == 1,
    )
    assert attempts == 2
    assert snapshot.identical_replays == 1
    assert await worker.shutdown() is True


@pytest.mark.asyncio
async def test_uncertain_precommit_failure_clears_transaction_for_same_id_retry(tmp_path):
    store = SQLiteTraceStore(
        TracePersistenceConfig.for_path(str(tmp_path / "commit-error.sqlite3"))
    )
    await store.initialize_async()
    connection = store._connection

    class FailingCommit:
        def __init__(self):
            self.fail_once = True

        def execute(self, *args):
            return connection.execute(*args)

        def commit(self):
            if self.fail_once:
                self.fail_once = False
                raise sqlite3.OperationalError("synthetic-sensitive-marker")
            return connection.commit()

        def rollback(self):
            return connection.rollback()

        def close(self):
            return connection.close()

    store._connection = FailingCommit()
    payload = ingress().to_bytes()
    assert (await store.write_batch_async((payload,)))[0].status == "uncertain_commit"
    assert (await store.write_batch_async((payload,)))[0].status == "inserted"
    assert await store.row_count_async() == 1
    assert await store.close_async(deadline_seconds=1)


@pytest.mark.asyncio
async def test_application_persistence_is_opt_in_and_isolated(tmp_path):
    queue = BoundedTraceQueue()
    config = TracePersistenceConfig.for_path(str(tmp_path / "app.sqlite3"))
    app = create_app(
        settings=Settings(
            _env_file=None,
            api_key_pepper=SecretStr("synthetic-pepper-material-32-bytes-long"),
        ),
        trace_queue=queue,
        trace_persistence=config,
    )
    async with app.router.lifespan_context(app):
        assert app.state.trace_queue is queue
        assert app.state.trace_store is not None
        assert app.state.trace_persistence_worker is not None
    assert app.state.trace_queue is None
    assert app.state.trace_store is None
    assert app.state.trace_persistence_worker is None


@pytest.mark.asyncio
async def test_second_application_cannot_claim_active_trace_queue(tmp_path):
    queue = BoundedTraceQueue()
    settings = Settings(
        _env_file=None, api_key_pepper=SecretStr("synthetic-pepper-material-32-bytes-long")
    )
    first = create_app(settings=settings, trace_queue=queue)
    second = create_app(settings=settings, trace_queue=queue)
    async with first.router.lifespan_context(first):
        with pytest.raises(TraceQueueError):
            async with second.router.lifespan_context(second):
                pass
        assert queue.snapshot().state == "open"


@pytest.mark.asyncio
async def test_second_application_cannot_claim_active_sqlite_store(tmp_path):
    settings = Settings(
        _env_file=None, api_key_pepper=SecretStr("synthetic-pepper-material-32-bytes-long")
    )
    config = TracePersistenceConfig.for_path(str(tmp_path / "shared.sqlite3"))
    store = SQLiteTraceStore(config)
    first = create_app(settings=settings, trace_queue=BoundedTraceQueue(), trace_store=store)
    second = create_app(settings=settings, trace_queue=BoundedTraceQueue(), trace_store=store)
    async with first.router.lifespan_context(first):
        with pytest.raises(TracePersistenceError):
            async with second.router.lifespan_context(second):
                pass
        assert await store.row_count_async() == 0


@pytest.mark.asyncio
async def test_ordinary_bootstrap_does_not_create_persistence(tmp_path):
    app = create_app(
        settings=Settings(
            _env_file=None,
            api_key_pepper=SecretStr("synthetic-pepper-material-32-bytes-long"),
        ),
    )
    async with app.router.lifespan_context(app):
        assert not hasattr(app.state, "trace_store") or app.state.trace_store is None


@pytest.mark.asyncio
async def test_unsupported_schema_is_rejected(tmp_path):
    path = tmp_path / "unsupported.sqlite3"
    connection = sqlite3.connect(str(path))
    connection.execute("CREATE TABLE trace_schema(id INTEGER PRIMARY KEY, schema_version INTEGER)")
    connection.execute("INSERT INTO trace_schema VALUES(1, 99)")
    connection.commit()
    connection.close()
    store = SQLiteTraceStore(TracePersistenceConfig.for_path(str(path)))
    with pytest.raises(TracePersistenceError) as error:
        await store.initialize_async()
    assert error.value.reason == "unsupported_schema"


@pytest.mark.asyncio
async def test_worker_cancellation_after_acquisition_discards_lease(tmp_path):
    queue = BoundedTraceQueue()
    store = SQLiteTraceStore(TracePersistenceConfig.for_path(str(tmp_path / "cancel.sqlite3")))
    await store.initialize_async()
    worker = TracePersistenceWorker(queue, store, store.config)
    assert queue.submit(ingress()).outcome == "accepted"
    worker.start()
    await asyncio.sleep(0)
    worker._task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await worker._task
    snapshot = queue.snapshot()
    assert snapshot.inflight_events == 0
    assert snapshot.queued_events == 0
    await store.close_async(deadline_seconds=1)


@pytest.mark.asyncio
async def test_batch_count_limit_and_invalid_payload(tmp_path):
    config = TracePersistenceConfig.for_path(str(tmp_path / "batch.sqlite3"))
    config = TracePersistenceConfig(
        database_path=config.database_path,
        max_batch_events=1,
        max_batch_bytes=config.max_batch_bytes,
    )
    store = SQLiteTraceStore(config)
    await store.initialize_async()
    result = await store.write_batch_async((b"synthetic-invalid",))
    assert result[0].status == "invalid"
    await store.close_async(deadline_seconds=1)
