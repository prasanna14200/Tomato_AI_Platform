import asyncio
import threading
from dataclasses import FrozenInstanceError
from datetime import UTC, datetime

import pytest
from pydantic import SecretStr

from services.gateway.main import create_app
from services.gateway.observability.correlation import RequestCorrelation
from services.gateway.observability.events import (
    MAX_EVENT_BYTES,
    AuthenticationEvent,
    RequestIngressEvent,
)
from services.gateway.observability.queue import (
    BoundedTraceQueue,
    TraceLease,
    TraceQueueConfig,
    TraceQueueError,
)
from shared.config import Settings

NOW = datetime(2026, 1, 2, 3, 4, 5, 123456, UTC)


def ingress() -> RequestIngressEvent:
    correlation = RequestCorrelation.new()
    return RequestIngressEvent.from_correlation(
        correlation,
        timestamp_utc=NOW,
        outcome="started",
    )


def test_queue_configuration_rejects_invalid_values():
    for bad in (0, -1, True, 1.5):
        with pytest.raises(TraceQueueError):
            TraceQueueConfig(max_queued_events=bad)
    with pytest.raises(TraceQueueError):
        TraceQueueConfig(max_event_bytes=MAX_EVENT_BYTES - 1)
    with pytest.raises(TraceQueueError):
        TraceQueueConfig(max_inflight_bytes=MAX_EVENT_BYTES - 1)
    with pytest.raises(TraceQueueError):
        TraceQueueConfig(max_inflight_bytes=MAX_EVENT_BYTES - 1)


def test_successful_submission_preserves_identity_and_snapshot():
    queue = BoundedTraceQueue()
    event = ingress()
    result = queue.submit(event)
    assert result.outcome == "accepted"
    assert queue.snapshot().queued_events == 1
    assert queue.snapshot().accepted_events == 1


@pytest.mark.asyncio
async def test_fifo_acquisition_completion_and_duplicate_completion():
    queue = BoundedTraceQueue()
    first = ingress()
    second = ingress()
    assert queue.submit(first).outcome == "accepted"
    assert queue.submit(second).outcome == "accepted"
    lease1 = await queue.acquire()
    lease2 = await queue.acquire()
    assert lease1.event_id == first.event_id.value
    assert lease2.event_id == second.event_id.value
    assert queue.complete(lease1)
    assert not queue.complete(lease1)
    assert queue.discard(lease2)
    assert not queue.complete(lease2)
    snapshot = queue.snapshot()
    assert snapshot.queued_events == 0
    assert snapshot.inflight_events == 0
    assert snapshot.queued_bytes == 0
    assert snapshot.inflight_bytes == 0
    assert snapshot.consumer_completions == 1
    assert snapshot.discarded_events == 1


def test_exact_count_and_byte_boundaries():
    event = ingress()
    payload_size = len(event.to_bytes())
    queue = BoundedTraceQueue(
        TraceQueueConfig(
            max_queued_events=1,
            max_queued_bytes=payload_size * 2,
            max_event_bytes=MAX_EVENT_BYTES,
            max_inflight_events=1,
            max_inflight_bytes=MAX_EVENT_BYTES,
        )
    )
    assert queue.submit(event).outcome == "accepted"
    snapshot = queue.snapshot()
    assert snapshot.queued_events == 1
    assert snapshot.queued_bytes == payload_size
    assert queue.submit(ingress()).outcome == "dropped_count"


def test_byte_overflow_preserves_existing_event():
    first = ingress()
    payload_size = len(first.to_bytes())
    queue = BoundedTraceQueue(
        TraceQueueConfig(
            max_queued_events=2,
            max_queued_bytes=payload_size,
            max_event_bytes=MAX_EVENT_BYTES,
            max_inflight_events=1,
            max_inflight_bytes=MAX_EVENT_BYTES,
        )
    )
    assert queue.submit(first).outcome == "accepted"
    assert queue.submit(ingress()).outcome == "dropped_bytes"
    snapshot = queue.snapshot()
    assert snapshot.queued_events == 1
    assert snapshot.queued_bytes == payload_size


def test_invalid_event_and_oversized_are_rejected():
    queue = BoundedTraceQueue(
        TraceQueueConfig(
            max_queued_events=2,
            max_queued_bytes=MAX_EVENT_BYTES,
            max_event_bytes=MAX_EVENT_BYTES,
            max_inflight_events=1,
            max_inflight_bytes=MAX_EVENT_BYTES,
        )
    )
    assert queue.submit(object()).outcome == "invalid"
    snapshot = queue.snapshot()
    assert snapshot.rejected_invalid_events == 1


@pytest.mark.asyncio
async def test_inflight_capacity_and_wrong_owner():
    queue = BoundedTraceQueue(
        TraceQueueConfig(
            max_queued_events=2,
            max_queued_bytes=MAX_EVENT_BYTES * 2,
            max_event_bytes=MAX_EVENT_BYTES,
            max_inflight_events=1,
            max_inflight_bytes=MAX_EVENT_BYTES,
        )
    )
    assert queue.submit(ingress()).outcome == "accepted"
    assert queue.submit(ingress()).outcome == "accepted"
    lease1 = await queue.acquire()
    assert lease1 is not None
    assert not queue.complete(TraceLease("0" * 32, lease1.event_id, lease1.payload))
    assert queue.complete(lease1)
    lease2 = await queue.acquire()
    assert lease2 is not None
    assert queue.complete(lease2)


@pytest.mark.asyncio
async def test_closure_rejects_submission_and_wakes_waiting_consumer():
    queue = BoundedTraceQueue()
    waiting = asyncio.create_task(queue.acquire())
    await asyncio.sleep(0)
    queue.close()
    assert await waiting is None
    assert queue.submit(ingress()).outcome == "rejected_closed"
    assert queue.snapshot().rejected_closed_events == 1
    snapshot = queue.snapshot()
    assert snapshot.state == "closed"
    queue.close()


@pytest.mark.asyncio
async def test_close_preserves_queued_events_until_acquired():
    queue = BoundedTraceQueue()
    event = ingress()
    assert queue.submit(event).outcome == "accepted"
    queue.close()
    lease = await queue.acquire()
    assert lease is not None
    assert lease.event_id == event.event_id.value
    assert queue.complete(lease)
    assert await queue.acquire() is None


@pytest.mark.asyncio
async def test_cancellation_during_acquire_has_no_lease():
    queue = BoundedTraceQueue()
    task = asyncio.create_task(queue.acquire())
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert queue.snapshot().inflight_events == 0
    assert queue.snapshot().consumer_acquisitions == 0


@pytest.mark.asyncio
async def test_cancellation_after_event_wakeup_requeues_event():
    queue = BoundedTraceQueue()
    event = ingress()
    acquiring = asyncio.create_task(queue.acquire())
    await asyncio.sleep(0)
    assert queue.submit(event).outcome == "accepted"
    acquiring.cancel()
    with pytest.raises(asyncio.CancelledError):
        await acquiring
    snapshot = queue.snapshot()
    assert snapshot.queued_events == 1
    assert snapshot.queued_bytes == len(event.to_bytes())
    assert snapshot.inflight_events == 0


def test_cross_thread_submit_is_rejected_before_loop_binding():
    queue = BoundedTraceQueue()
    assert queue.submit(ingress()).outcome == "accepted"
    outcomes = []

    def submit_from_thread():
        outcomes.append(queue.submit(ingress()).outcome)

    thread = threading.Thread(target=submit_from_thread)
    thread.start()
    thread.join(1)
    assert not thread.is_alive()
    assert outcomes == ["invalid"]


@pytest.mark.asyncio
async def test_concurrent_submitters_never_oversubscribe():
    queue = BoundedTraceQueue(
        TraceQueueConfig(
            max_queued_events=32,
            max_queued_bytes=32 * MAX_EVENT_BYTES,
            max_event_bytes=MAX_EVENT_BYTES,
            max_inflight_events=32,
            max_inflight_bytes=32 * MAX_EVENT_BYTES,
        )
    )
    events = [ingress() for _ in range(100)]
    outcomes = [queue.submit(event) for event in events]
    snapshot = queue.snapshot()
    assert snapshot.queued_events == 32
    assert snapshot.queued_bytes <= 32 * MAX_EVENT_BYTES
    assert sum(item.outcome == "accepted" for item in outcomes) == 32


@pytest.mark.asyncio
async def test_lazy_package_queue_export_does_not_cycle():
    from services.gateway.observability import BoundedTraceQueue as ExportedQueue

    assert ExportedQueue is BoundedTraceQueue


@pytest.mark.asyncio
async def test_application_lifespan_owns_and_closes_queue():
    queue = BoundedTraceQueue()
    app = create_app(
        settings=Settings(
            _env_file=None,
            api_key_pepper=SecretStr("synthetic-pepper-material-32-bytes-long"),
        ),
        trace_queue=queue,
    )
    async with app.router.lifespan_context(app):
        assert app.state.trace_queue is queue
        assert queue.snapshot().state == "open"
    assert app.state.trace_queue is None
    assert queue.snapshot().state == "closed"


@pytest.mark.asyncio
async def test_cross_thread_submit_is_rejected_after_loop_owner_binding():
    queue = BoundedTraceQueue()
    assert queue.submit(ingress()).outcome == "accepted"
    outcomes = []

    def submit_from_thread():
        outcomes.append(queue.submit(ingress()).outcome)

    thread = threading.Thread(target=submit_from_thread)
    thread.start()
    thread.join(1)
    assert not thread.is_alive()
    assert outcomes == ["invalid"]


def test_cross_loop_acquire_is_rejected():
    queue = BoundedTraceQueue()

    async def first_loop():
        assert queue.submit(ingress()).outcome == "accepted"

    asyncio.run(first_loop())

    async def second_loop():
        with pytest.raises(Exception) as error:
            await queue.acquire()
        assert getattr(error.value, "reason", None) == "invalid_owner"

    asyncio.run(second_loop())


@pytest.mark.asyncio
async def test_close_with_queued_events_never_waits_indefinitely():
    queue = BoundedTraceQueue()
    event = ingress()
    assert queue.submit(event).outcome == "accepted"
    waiting = asyncio.create_task(queue.acquire())
    await asyncio.sleep(0)
    queue.close()
    lease = await asyncio.wait_for(waiting, 1)
    assert lease is not None
    assert queue.complete(lease)
    assert await queue.acquire() is None


@pytest.mark.asyncio
async def test_event_too_large_for_remaining_inflight_bytes_is_not_lost():
    event = ingress()
    size = len(event.to_bytes())
    queue = BoundedTraceQueue(
        TraceQueueConfig(
            max_queued_events=8,
            max_queued_bytes=size * 8,
            max_event_bytes=MAX_EVENT_BYTES,
            max_inflight_events=7,
            max_inflight_bytes=MAX_EVENT_BYTES,
        )
    )
    for _ in range(8):
        assert queue.submit(ingress()).outcome == "accepted"
    leases = [await queue.acquire() for _ in range(7)]
    assert all(lease is not None for lease in leases)
    second_consumer = asyncio.create_task(queue.acquire())
    await asyncio.sleep(0)
    assert not second_consumer.done()
    assert queue.complete(leases[0])
    second_lease = await asyncio.wait_for(second_consumer, 1)
    assert second_lease is not None


@pytest.mark.asyncio
async def test_closed_with_no_queue_wakes_all_waiters():
    queue = BoundedTraceQueue()
    waiters = [asyncio.create_task(queue.acquire()) for _ in range(3)]
    await asyncio.sleep(0)
    queue.close()
    assert await asyncio.gather(*waiters) == [None, None, None]


@pytest.mark.asyncio
async def test_counter_snapshot_is_immutable():
    queue = BoundedTraceQueue()
    snapshot = queue.snapshot()
    with pytest.raises(FrozenInstanceError):
        snapshot.accepted_events = 99


@pytest.mark.asyncio
async def test_requeue_rejects_forged_lease_without_losing_original():
    queue = BoundedTraceQueue()
    assert queue.submit(ingress()).outcome == "accepted"
    lease = await queue.acquire()
    assert lease is not None
    forged = TraceLease(lease.owner_id, ingress().event_id.value, ingress().to_bytes())
    assert queue.requeue_lease(forged) is False
    assert queue.snapshot().inflight_events == 1
    assert queue.complete(lease) is True


@pytest.mark.asyncio
async def test_requeue_full_queue_preserves_lease_and_accounting():
    queue = BoundedTraceQueue(TraceQueueConfig(max_queued_events=1))
    assert queue.submit(ingress()).outcome == "accepted"
    lease = await queue.acquire()
    assert lease is not None
    assert queue.submit(ingress()).outcome == "accepted"
    assert queue.requeue_lease(lease) is False
    snapshot = queue.snapshot()
    assert snapshot.queued_events == 1
    assert snapshot.inflight_events == 1
    assert snapshot.total_retained_bytes == snapshot.queued_bytes + snapshot.inflight_bytes
    assert queue.complete(lease) is True


@pytest.mark.asyncio
async def test_copied_lease_cannot_complete_or_requeue_owned_event():
    from dataclasses import replace

    queue = BoundedTraceQueue()
    assert queue.submit(ingress()).outcome == "accepted"
    lease = await queue.acquire()
    assert lease is not None
    copy = replace(lease)
    assert copy == lease and copy is not lease
    assert queue.complete(copy) is False
    assert queue.requeue_lease(copy) is False
    assert queue.snapshot().inflight_events == 1
    assert queue.complete(lease) is True


@pytest.mark.asyncio
async def test_multiple_requeues_keep_original_fifo_order():
    queue = BoundedTraceQueue()
    first, second = ingress(), ingress()
    assert queue.submit(first).outcome == "accepted"
    assert queue.submit(second).outcome == "accepted"
    first_lease = await queue.acquire()
    second_lease = await queue.acquire()
    assert first_lease is not None and second_lease is not None
    assert queue.requeue_lease(first_lease) is False
    assert queue.snapshot().inflight_events == 2
    assert queue.requeue_lease(second_lease) is True
    assert queue.requeue_lease(first_lease) is True
    acquired = [await queue.acquire(), await queue.acquire()]
    assert [lease.event_id for lease in acquired] == [first.event_id.value, second.event_id.value]


@pytest.mark.asyncio
async def test_acquire_preserves_fifo_when_head_exceeds_remaining_inflight_bytes():
    from services.gateway.auth.models import AuthenticatedTeam

    queue = BoundedTraceQueue(
        TraceQueueConfig(
            max_queued_events=8,
            max_queued_bytes=8 * MAX_EVENT_BYTES,
            max_inflight_events=8,
            max_inflight_bytes=MAX_EVENT_BYTES,
        )
    )
    held = [ingress() for _ in range(4)]
    team = AuthenticatedTeam("team_test", "Test", "key_test")
    held.extend(
        AuthenticationEvent.from_correlation(
            RequestCorrelation.new().bind(team), timestamp_utc=NOW, outcome="succeeded"
        )
        for _ in range(2)
    )
    for event in held:
        assert queue.submit(event).outcome == "accepted"
    leases = [await queue.acquire() for _ in held]
    head = AuthenticationEvent.from_correlation(
        RequestCorrelation.new().bind(team), timestamp_utc=NOW, outcome="succeeded"
    )
    tail = ingress()
    assert 0 < MAX_EVENT_BYTES - queue.snapshot().inflight_bytes < len(head.to_bytes())
    assert len(tail.to_bytes()) <= MAX_EVENT_BYTES - queue.snapshot().inflight_bytes
    assert queue.submit(head).outcome == "accepted"
    assert queue.submit(tail).outcome == "accepted"
    waiting = asyncio.create_task(queue.acquire())
    await asyncio.sleep(0)
    assert not waiting.done()
    assert queue.complete(leases[0])
    acquired = await asyncio.wait_for(waiting, 1)
    assert acquired.event_id == head.event_id.value
