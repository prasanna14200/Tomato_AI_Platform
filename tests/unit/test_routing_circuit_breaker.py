"""Deterministic in-process circuit breaker and permit lifecycle tests."""

import asyncio
import math
import socket
import time
from dataclasses import FrozenInstanceError, replace

import anyio
import pytest

from services.gateway.providers.base import ProviderAdapter
from services.gateway.providers.errors import (
    ProviderAuthenticationError,
    ProviderCapabilityError,
    ProviderConnectionError,
    ProviderError,
    ProviderInvalidRequestError,
    ProviderProtocolError,
    ProviderRateLimitError,
    ProviderServerError,
    ProviderTimeoutError,
)
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing import (
    CircuitAdmission,
    CircuitBreakerPolicy,
    CircuitPermit,
    CircuitSnapshot,
    CircuitState,
    InMemoryCircuitBreaker,
    RetryClassification,
    classify_failure,
)


class Clock:
    def __init__(self, now=0.0):
        self.now = now

    def __call__(self):
        return self.now


class OfflineAdapter(ProviderAdapter):
    def __init__(self, name):
        self._name = name

    @property
    def name(self):
        return self._name

    @property
    def model_capabilities(self):
        return {}

    async def complete(self, request, *, model):
        raise AssertionError("breaker must not call a provider")

    def stream(self, request, *, model):
        raise AssertionError("breaker must not call a provider")


def make_breaker(*, policy=None, names=("gemini", "groq"), clock=None):
    registry = ProviderRegistry()
    for name in names:
        registry.register(OfflineAdapter(name))
    source = clock or Clock()
    return InMemoryCircuitBreaker(registry, policy, clock=source), source, registry


def test_provider_registry_snapshot_has_a_fixed_size_bound():
    names = tuple(f"provider_{index}" for index in range(128))
    breaker, _, _ = make_breaker(names=names)
    assert len(breaker._records) == 128
    with pytest.raises(ValueError, match="too many registered providers"):
        make_breaker(names=names + ("provider_extra",))


def failure(error_type=ProviderRateLimitError):
    return classify_failure(error_type("gemini"))


async def open_circuit(breaker, *, provider="gemini"):
    permit = (await breaker.acquire(provider)).permit
    assert await breaker.record_failure(permit, failure())


def test_policy_bounds_and_immutable_contracts():
    assert CircuitBreakerPolicy() == CircuitBreakerPolicy(5, 30.0, 1024)
    assert CircuitBreakerPolicy(1, 0.001, 1).failure_threshold == 1
    assert CircuitBreakerPolicy(100, 3600, 10000).cooldown_seconds == 3600
    with pytest.raises(FrozenInstanceError):
        CircuitBreakerPolicy().failure_threshold = 1
    for name, value in (
        ("failure_threshold", 0),
        ("failure_threshold", 101),
        ("failure_threshold", True),
        ("failure_threshold", 10**1000),
        ("cooldown_seconds", 0),
        ("cooldown_seconds", 3601),
        ("cooldown_seconds", True),
        ("cooldown_seconds", float("nan")),
        ("cooldown_seconds", float("inf")),
        ("cooldown_seconds", 10**1000),
        ("max_in_flight", 0),
        ("max_in_flight", 10001),
        ("max_in_flight", False),
    ):
        with pytest.raises(ValueError, match=name):
            CircuitBreakerPolicy(**{name: value})


def test_direct_contracts_reject_inconsistent_and_unsafe_values():
    class MarkedFloat(float):
        def __repr__(self):
            return "synthetic-sensitive-marker"

    class MarkedStr(str):
        def __repr__(self):
            return "synthetic-sensitive-marker"

    for construct in (
        lambda: CircuitBreakerPolicy(cooldown_seconds=MarkedFloat(1)),
        lambda: CircuitPermit("gemini", 0, 1, 1),
        lambda: CircuitPermit(MarkedStr("gemini"), 0, 1, False),
        lambda: CircuitAdmission(False, CircuitPermit("gemini", 0, 1, False), "circuit_open"),
        lambda: CircuitAdmission(True, None, "admitted"),
        lambda: CircuitAdmission(False, None, MarkedStr("circuit_open")),
        lambda: CircuitSnapshot("gemini", CircuitState.OPEN, 1, 0, None, False, 0),
        lambda: CircuitSnapshot("gemini", CircuitState.OPEN, 1, 0, 5.0, False, 1),
        lambda: CircuitSnapshot("gemini", CircuitState.OPEN, 1, 0, 5.0, False, 0),
        lambda: CircuitSnapshot("gemini", CircuitState.CLOSED, 0, 0, None, True, 0),
        lambda: CircuitSnapshot("gemini", CircuitState.HALF_OPEN, 2, 1, None, True, 0),
        lambda: CircuitSnapshot("gemini", CircuitState.HALF_OPEN, 2, 1, None, True, 2),
        lambda: CircuitSnapshot("gemini", CircuitState.HALF_OPEN, 2, 0, None, True, 1),
        lambda: CircuitSnapshot("gemini", CircuitState.OPEN, 1, 0, float("nan"), False, 0),
    ):
        with pytest.raises(ValueError) as exc:
            construct()
        assert "synthetic-sensitive-marker" not in str(exc.value)
    assert "gemini" not in repr(CircuitPermit("gemini", 0, 1, False))


def test_extreme_builtin_identity_counters_have_safe_representations():
    large = 10**5000
    assert "gemini" not in repr(CircuitPermit("gemini", large, large, False))
    assert "gemini" not in repr(
        CircuitSnapshot("gemini", CircuitState.CLOSED, large, large, None, False, large)
    )


@pytest.mark.asyncio
async def test_untrusted_contract_subclasses_cannot_enter_state_or_diagnostics():
    class PermitSubclass(CircuitPermit):
        def __repr__(self):
            return "synthetic-sensitive-marker"

    class ClassificationSubclass(RetryClassification):
        pass

    class PolicySubclass(CircuitBreakerPolicy):
        pass

    breaker, _, registry = make_breaker()
    forged = PermitSubclass("gemini", 0, 1, False)
    with pytest.raises(ValueError) as error:
        CircuitAdmission(True, forged, "admitted")
    assert "synthetic-sensitive-marker" not in str(error.value)
    with pytest.raises(TypeError, match="permit must be CircuitPermit"):
        await breaker.record_success(forged)
    with pytest.raises(TypeError, match="policy must be CircuitBreakerPolicy"):
        InMemoryCircuitBreaker(registry, PolicySubclass())
    permit = (await breaker.acquire("gemini")).permit
    with pytest.raises(TypeError, match="classification must be RetryClassification"):
        await breaker.record_failure(permit, ClassificationSubclass("provider_rate_limited", True))
    assert (await breaker.snapshot("gemini")).in_flight == 1
    assert await breaker.abandon(permit)


@pytest.mark.asyncio
async def test_initial_state_provider_isolation_and_registry_snapshot():
    breaker, _, registry = make_breaker(policy=CircuitBreakerPolicy(1, 10, 2))
    first = await breaker.snapshot("gemini")
    assert first == CircuitSnapshot("gemini", CircuitState.CLOSED, 0, 0, None, False, 0)
    assert await breaker.snapshot("groq") == replace(first, provider="groq")
    with pytest.raises(FrozenInstanceError):
        first.state = CircuitState.OPEN
    await open_circuit(breaker)
    assert (await breaker.acquire("gemini")).reason == "circuit_open"
    assert (await breaker.acquire("groq")).admitted
    registry.register(OfflineAdapter("new_provider"))
    with pytest.raises(LookupError, match="provider is not registered"):
        await breaker.acquire("new_provider")
    with pytest.raises(LookupError, match="provider is not registered") as error:
        await breaker.snapshot("synthetic-sensitive-marker")
    assert "synthetic-sensitive-marker" not in str(error.value)


@pytest.mark.asyncio
async def test_closed_completion_order_success_reset_and_neutral_outcome():
    breaker, _, _ = make_breaker(policy=CircuitBreakerPolicy(3, 10))
    permits = [(await breaker.acquire("gemini")).permit for _ in range(4)]
    assert await breaker.record_failure(permits[1], failure())
    assert (await breaker.snapshot("gemini")).consecutive_failures == 1
    assert await breaker.record_failure(permits[0], failure(ProviderAuthenticationError))
    assert (await breaker.snapshot("gemini")).consecutive_failures == 1
    assert await breaker.record_success(permits[2])
    assert (await breaker.snapshot("gemini")).consecutive_failures == 0
    assert await breaker.record_failure(permits[3], failure())
    assert (await breaker.snapshot("gemini")).consecutive_failures == 1


@pytest.mark.parametrize(
    "error_type,qualifies",
    [
        (ProviderRateLimitError, True),
        (ProviderTimeoutError, True),
        (ProviderConnectionError, True),
        (ProviderServerError, True),
        (ProviderAuthenticationError, False),
        (ProviderInvalidRequestError, False),
        (ProviderCapabilityError, False),
        (ProviderProtocolError, False),
        (ProviderError, False),
    ],
)
@pytest.mark.asyncio
async def test_explicit_health_categories(error_type, qualifies):
    breaker, _, _ = make_breaker(policy=CircuitBreakerPolicy(1, 10))
    permit = (await breaker.acquire("gemini")).permit
    assert await breaker.record_failure(permit, failure(error_type))
    assert (await breaker.snapshot("gemini")).state is (
        CircuitState.OPEN if qualifies else CircuitState.CLOSED
    )


@pytest.mark.asyncio
async def test_threshold_cooldown_boundaries_and_single_probe():
    breaker, clock, _ = make_breaker(policy=CircuitBreakerPolicy(2, 10))
    await open_circuit(breaker)
    assert (await breaker.snapshot("gemini")).consecutive_failures == 1
    await open_circuit(breaker)
    opened = await breaker.snapshot("gemini")
    assert (opened.state, opened.consecutive_failures, opened.cooldown_until) == (
        CircuitState.OPEN,
        2,
        10.0,
    )
    clock.now = math.nextafter(10.0, 0)
    assert (await breaker.acquire("gemini")).reason == "circuit_open"
    assert (await breaker.snapshot("gemini")).state is CircuitState.OPEN
    clock.now = 10.0
    probe = await breaker.acquire("gemini")
    assert probe.admitted and probe.permit.recovery_probe
    assert (await breaker.acquire("gemini")).reason == "probe_in_flight"
    assert (await breaker.snapshot("gemini")).probe_active
    assert await breaker.record_success(probe.permit)
    assert (await breaker.snapshot("gemini")).state is CircuitState.CLOSED
    assert (await breaker.snapshot("gemini")).consecutive_failures == 0


@pytest.mark.asyncio
async def test_concurrent_expiry_grants_one_probe_with_event_barrier():
    breaker, clock, _ = make_breaker(policy=CircuitBreakerPolicy(1, 5))
    await open_circuit(breaker)
    clock.now = 5.0
    gate = asyncio.Event()

    async def contender():
        await gate.wait()
        return await breaker.acquire("gemini")

    tasks = [asyncio.create_task(contender()) for _ in range(20)]
    gate.set()
    admissions = await asyncio.gather(*tasks)
    assert sum(item.admitted for item in admissions) == 1
    assert {item.reason for item in admissions if not item.admitted} == {"probe_in_flight"}
    assert (await breaker.snapshot("gemini")).in_flight == 1


@pytest.mark.parametrize("outcome", ["failure", "neutral", "abandon"])
@pytest.mark.asyncio
async def test_probe_failure_neutral_or_abandon_reopens_with_fresh_cooldown(outcome):
    breaker, clock, _ = make_breaker(policy=CircuitBreakerPolicy(1, 5))
    await open_circuit(breaker)
    clock.now = 5.0
    probe = (await breaker.acquire("gemini")).permit
    clock.now = 7.0
    if outcome == "abandon":
        assert await breaker.abandon(probe)
    else:
        category = ProviderTimeoutError if outcome == "failure" else ProviderProtocolError
        assert await breaker.record_failure(probe, failure(category))
    snapshot = await breaker.snapshot("gemini")
    assert (snapshot.state, snapshot.cooldown_until, snapshot.consecutive_failures) == (
        CircuitState.OPEN,
        12.0,
        1,
    )
    assert not await breaker.abandon(probe)
    clock.now = math.nextafter(12.0, 0)
    assert (await breaker.acquire("gemini")).reason == "circuit_open"
    clock.now = 12.0
    assert (await breaker.acquire("gemini")).permit.recovery_probe


@pytest.mark.parametrize("outcome", ["failure", "neutral", "abandon"])
@pytest.mark.parametrize("invalid", [float("nan"), 1e20])
@pytest.mark.asyncio
async def test_invalid_probe_reopen_clock_preserves_generation_and_permit(outcome, invalid):
    breaker, clock, _ = make_breaker(policy=CircuitBreakerPolicy(1, 5))
    await open_circuit(breaker)
    clock.now = 5.0
    probe = (await breaker.acquire("gemini")).permit
    before = await breaker.snapshot("gemini")
    clock.now = invalid
    with pytest.raises(ValueError):
        if outcome == "abandon":
            await breaker.abandon(probe)
        else:
            error_type = ProviderTimeoutError if outcome == "failure" else ProviderProtocolError
            await breaker.record_failure(probe, failure(error_type))
    assert await breaker.snapshot("gemini") == before
    if math.isnan(invalid):
        clock.now = 7.0
        assert await breaker.abandon(probe)


@pytest.mark.asyncio
async def test_old_probe_cannot_modify_a_new_recovery_cycle():
    breaker, clock, _ = make_breaker(policy=CircuitBreakerPolicy(1, 5))
    await open_circuit(breaker)
    clock.now = 5.0
    old_probe = (await breaker.acquire("gemini")).permit
    assert await breaker.abandon(old_probe)
    clock.now = 10.0
    current_probe = (await breaker.acquire("gemini")).permit
    assert not await breaker.record_success(old_probe)
    assert not await breaker.record_failure(old_probe, failure())
    assert (await breaker.snapshot("gemini")).state is CircuitState.HALF_OPEN
    assert await breaker.record_success(current_probe)


@pytest.mark.asyncio
async def test_repeated_recovery_cycles_do_not_retain_stale_permits():
    breaker, clock, _ = make_breaker(policy=CircuitBreakerPolicy(1, 5, 1))
    await open_circuit(breaker)
    for cycle in range(1, 33):
        clock.now = float(5 * cycle)
        probe = (await breaker.acquire("gemini")).permit
        assert (await breaker.snapshot("gemini")).in_flight == 1
        assert await breaker.record_failure(probe, failure(ProviderProtocolError))
        assert not await breaker.abandon(probe)
        assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_stale_success_and_failure_cannot_change_new_generation():
    breaker, clock, _ = make_breaker(policy=CircuitBreakerPolicy(1, 5))
    stale_success = (await breaker.acquire("gemini")).permit
    stale_failure = (await breaker.acquire("gemini")).permit
    await open_circuit(breaker)
    assert not await breaker.record_success(stale_success)
    clock.now = 5.0
    probe = (await breaker.acquire("gemini")).permit
    assert not await breaker.record_failure(stale_failure, failure())
    assert (await breaker.snapshot("gemini")).state is CircuitState.HALF_OPEN
    assert await breaker.record_success(probe)
    assert not await breaker.record_failure(stale_failure, failure())
    assert (await breaker.snapshot("gemini")).state is CircuitState.CLOSED


@pytest.mark.asyncio
async def test_duplicate_forged_and_cross_breaker_permits_cannot_mutate_state():
    breaker, _, _ = make_breaker()
    other, _, _ = make_breaker()
    permit = (await breaker.acquire("gemini")).permit
    forged = CircuitPermit("gemini", permit.generation, permit.attempt_id, False)
    cross_provider = CircuitPermit("groq", permit.generation, permit.attempt_id, False)
    assert not await breaker.record_success(forged)
    assert not await breaker.record_failure(cross_provider, failure())
    assert not await other.record_success(permit)
    assert await breaker.record_success(permit)
    assert not await breaker.record_success(permit)
    assert not await breaker.abandon(permit)
    assert not await breaker.record_failure(permit, failure())
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_capacity_is_bounded_and_released_by_outcomes_or_generation_change():
    breaker, _, _ = make_breaker(policy=CircuitBreakerPolicy(1, 5, 2))
    old = (await breaker.acquire("gemini")).permit
    current = (await breaker.acquire("gemini")).permit
    assert (await breaker.acquire("gemini")).reason == "capacity_exhausted"
    assert (await breaker.snapshot("gemini")).in_flight == 2
    assert await breaker.record_failure(current, failure())
    assert (await breaker.snapshot("gemini")).in_flight == 0
    assert not await breaker.abandon(old)
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_capacity_is_independent_per_registered_provider():
    breaker, _, _ = make_breaker(policy=CircuitBreakerPolicy(5, 5, 1))
    gemini = (await breaker.acquire("gemini")).permit
    assert (await breaker.acquire("gemini")).reason == "capacity_exhausted"
    groq = (await breaker.acquire("groq")).permit
    assert (await breaker.acquire("groq")).reason == "capacity_exhausted"
    assert await breaker.record_success(gemini)
    assert (await breaker.acquire("gemini")).admitted
    assert (await breaker.snapshot("groq")).in_flight == 1
    assert await breaker.abandon(groq)


@pytest.mark.asyncio
async def test_ordinary_abandon_releases_capacity_without_counting_failure():
    breaker, _, _ = make_breaker(policy=CircuitBreakerPolicy(1, 5, 1))
    permit = (await breaker.acquire("gemini")).permit
    assert (await breaker.acquire("gemini")).reason == "capacity_exhausted"
    assert await breaker.abandon(permit)
    assert not await breaker.abandon(permit)
    assert (await breaker.snapshot("gemini")).consecutive_failures == 0
    assert (await breaker.acquire("gemini")).admitted


@pytest.mark.asyncio
async def test_completed_permits_do_not_accumulate_against_capacity():
    breaker, _, _ = make_breaker(policy=CircuitBreakerPolicy(5, 5, 1))
    ids = set()
    for _ in range(128):
        permit = (await breaker.acquire("gemini")).permit
        ids.add(permit.attempt_id)
        assert (await breaker.acquire("gemini")).reason == "capacity_exhausted"
        assert await breaker.record_success(permit)
        assert (await breaker.snapshot("gemini")).in_flight == 0
    assert len(ids) == 128


@pytest.mark.asyncio
async def test_concurrent_completion_uses_lock_serialized_acceptance_order():
    breaker, _, _ = make_breaker(policy=CircuitBreakerPolicy(2, 5))
    failed = (await breaker.acquire("gemini")).permit
    succeeded = (await breaker.acquire("gemini")).permit
    gate = asyncio.Event()
    failed_done = asyncio.Event()

    async def first():
        await gate.wait()
        assert await breaker.record_failure(failed, failure())
        failed_done.set()

    async def second():
        await gate.wait()
        await failed_done.wait()
        assert await breaker.record_success(succeeded)

    tasks = [asyncio.create_task(first()), asyncio.create_task(second())]
    gate.set()
    await asyncio.gather(*tasks)
    assert (await breaker.snapshot("gemini")).consecutive_failures == 0


@pytest.mark.asyncio
async def test_competing_success_and_abandon_accept_only_one_terminal_outcome():
    breaker, clock, _ = make_breaker(policy=CircuitBreakerPolicy(1, 5))
    await open_circuit(breaker)
    clock.now = 5.0
    probe = (await breaker.acquire("gemini")).permit
    gate = asyncio.Event()

    async def finish(method):
        await gate.wait()
        return await method(probe)

    tasks = [
        asyncio.create_task(finish(breaker.record_success)),
        asyncio.create_task(finish(breaker.abandon)),
    ]
    gate.set()
    results = await asyncio.gather(*tasks)
    assert results.count(True) == 1
    assert (await breaker.snapshot("gemini")).in_flight == 0
    assert (await breaker.snapshot("gemini")).state in (CircuitState.CLOSED, CircuitState.OPEN)


@pytest.mark.asyncio
async def test_clock_must_be_finite_builtin_monotonic_float():
    breaker, clock, _ = make_breaker(policy=CircuitBreakerPolicy(1, 5))
    await open_circuit(breaker)
    for invalid in (True, 1, float("nan"), float("inf"), float("-inf")):
        clock.now = invalid
        with pytest.raises(ValueError, match="clock"):
            await breaker.acquire("gemini")
    clock.now = 10.0
    permit = (await breaker.acquire("gemini")).permit
    clock.now = 9.0
    with pytest.raises(ValueError, match="backwards"):
        await breaker.abandon(permit)
    assert (await breaker.snapshot("gemini")).in_flight == 1
    clock.now = 10.0
    assert await breaker.abandon(permit)


@pytest.mark.asyncio
async def test_invalid_clock_during_opening_preserves_active_permit_and_state():
    breaker, clock, _ = make_breaker(policy=CircuitBreakerPolicy(1, 5))
    permit = (await breaker.acquire("gemini")).permit
    clock.now = float("nan")
    with pytest.raises(ValueError, match="clock"):
        await breaker.record_failure(permit, failure())
    snapshot = await breaker.snapshot("gemini")
    assert (snapshot.state, snapshot.consecutive_failures, snapshot.in_flight) == (
        CircuitState.CLOSED,
        0,
        1,
    )
    clock.now = 1.0
    assert await breaker.record_failure(permit, failure())
    assert (await breaker.snapshot("gemini")).cooldown_until == 6.0


@pytest.mark.asyncio
async def test_closed_admission_capacity_rejection_and_probe_rejection_skip_clock():
    class GuardClock:
        def __init__(self):
            self.now = 0.0
            self.reads = 0
            self.block_reads = True

        def __call__(self):
            self.reads += 1
            if self.block_reads:
                raise RuntimeError("synthetic-sensitive-marker")
            return self.now

    source = GuardClock()
    breaker, _, _ = make_breaker(policy=CircuitBreakerPolicy(1, 5, 1), clock=source)
    permit = (await breaker.acquire("gemini")).permit
    assert (await breaker.acquire("gemini")).reason == "capacity_exhausted"
    assert source.reads == 0
    source.block_reads = False
    assert await breaker.record_failure(permit, failure())
    source.now = 5.0
    assert (await breaker.acquire("gemini")).permit.recovery_probe
    reads = source.reads
    source.block_reads = True
    assert (await breaker.acquire("gemini")).reason == "probe_in_flight"
    assert (await breaker.snapshot("gemini")).state is CircuitState.HALF_OPEN
    assert source.reads == reads


@pytest.mark.asyncio
async def test_clock_exception_is_sanitized_without_consuming_opening_permit():
    class RaisingClock:
        def __call__(self):
            raise RuntimeError("synthetic-sensitive-marker")

    breaker, _, _ = make_breaker(policy=CircuitBreakerPolicy(1, 5), clock=RaisingClock())
    permit = (await breaker.acquire("gemini")).permit
    before = await breaker.snapshot("gemini")
    with pytest.raises(ValueError, match="clock evaluation failed") as error:
        await breaker.record_failure(permit, failure())
    assert "synthetic-sensitive-marker" not in str(error.value)
    assert await breaker.snapshot("gemini") == before


@pytest.mark.parametrize("outcome", ["failure", "neutral", "abandon"])
@pytest.mark.asyncio
async def test_clock_exception_during_probe_reopen_preserves_active_permit(outcome):
    class SwitchClock:
        def __init__(self):
            self.now = 0.0
            self.raise_error = False

        def __call__(self):
            if self.raise_error:
                raise RuntimeError("synthetic-sensitive-marker")
            return self.now

    clock = SwitchClock()
    breaker, _, _ = make_breaker(policy=CircuitBreakerPolicy(1, 5), clock=clock)
    await open_circuit(breaker)
    clock.now = 5.0
    probe = (await breaker.acquire("gemini")).permit
    before = await breaker.snapshot("gemini")
    clock.raise_error = True
    with pytest.raises(ValueError, match="clock evaluation failed") as error:
        if outcome == "abandon":
            await breaker.abandon(probe)
        else:
            error_type = ProviderTimeoutError if outcome == "failure" else ProviderProtocolError
            await breaker.record_failure(probe, failure(error_type))
    assert "synthetic-sensitive-marker" not in str(error.value)
    assert await breaker.snapshot("gemini") == before
    clock.raise_error = False
    clock.now = 7.0
    assert await breaker.abandon(probe)


@pytest.mark.asyncio
async def test_clock_callback_cancellation_propagates_without_mutating_permit():
    class CancellingClock:
        def __call__(self):
            raise asyncio.CancelledError

    breaker, _, _ = make_breaker(policy=CircuitBreakerPolicy(1, 5), clock=CancellingClock())
    permit = (await breaker.acquire("gemini")).permit
    before = await breaker.snapshot("gemini")
    with pytest.raises(asyncio.CancelledError):
        await breaker.record_failure(permit, failure())
    assert await breaker.snapshot("gemini") == before


@pytest.mark.asyncio
async def test_clock_resolution_cannot_erase_positive_cooldown():
    breaker, clock, _ = make_breaker(policy=CircuitBreakerPolicy(1, 5))
    clock.now = 1e20
    permit = (await breaker.acquire("gemini")).permit
    with pytest.raises(ValueError, match="cooldown deadline"):
        await breaker.record_failure(permit, failure())
    assert (await breaker.snapshot("gemini")).state is CircuitState.CLOSED
    assert (await breaker.snapshot("gemini")).in_flight == 1


@pytest.mark.asyncio
async def test_asyncio_cancellation_while_waiting_for_lock_propagates():
    breaker, _, _ = make_breaker()
    entered = asyncio.Event()

    async def waiting_acquire():
        entered.set()
        await breaker.acquire("gemini")

    async with breaker._lock:
        task = asyncio.create_task(waiting_acquire())
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_anyio_cancellation_while_waiting_for_lock_propagates():
    breaker, _, _ = make_breaker()
    entered = anyio.Event()
    cancelled = False

    async def waiting_acquire():
        nonlocal cancelled
        entered.set()
        try:
            await breaker.acquire("gemini")
        except asyncio.CancelledError:
            cancelled = True
            raise

    async with breaker._lock:
        with anyio.CancelScope() as scope:
            async with anyio.create_task_group() as group:
                group.start_soon(waiting_acquire)
                await entered.wait()
                scope.cancel()
    assert cancelled
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_no_sleep_or_network_and_cancellation_is_not_normalized(monkeypatch):
    def forbidden(*_args, **_kwargs):
        raise AssertionError("breaker must not sleep or use the network")

    monkeypatch.setattr(time, "sleep", forbidden)
    monkeypatch.setattr(socket, "create_connection", forbidden)
    breaker, _, _ = make_breaker(policy=CircuitBreakerPolicy(1, 5))
    permit = (await breaker.acquire("gemini")).permit
    with pytest.raises(TypeError, match="RetryClassification"):
        await breaker.record_failure(permit, asyncio.CancelledError())
    assert await breaker.abandon(permit)
    assert (await breaker.snapshot("gemini")).state is CircuitState.CLOSED
