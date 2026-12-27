"""Standalone sequential resilience executor over a trusted ranked plan."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import random
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, TypeVar

import anyio
from pydantic import BaseModel

from services.gateway.accounting.money import AttemptCost
from services.gateway.api.schemas import (
    ChatCompletionChunk,
    ChatCompletionRequest,
    ChatCompletionResponse,
    StreamOptions,
    TokenUsage,
)
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.observability.attempts import ActualAttemptEvidence
from services.gateway.observability.correlation import current_correlation
from services.gateway.observability.metrics import ProviderMetrics
from services.gateway.providers.base import ProviderAdapter
from services.gateway.providers.errors import (
    ProviderCapabilityError,
    ProviderConnectionError,
    ProviderError,
    ProviderProtocolError,
    ProviderTimeoutError,
)
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.providers.transport import build_payload

if TYPE_CHECKING:
    from services.evaluation.receipts import AccountingObservation
    from services.gateway.accounting.budget import BudgetLedgerIdentity, ProviderAttemptAccounting
    from services.gateway.accounting.pricing import PricingSnapshot
    from services.gateway.observability.queue import BoundedTraceQueue

from .backoff import RetryPolicy, schedule_retry
from .chaos import ChaosDirective, ChaosEvidence
from .circuit_breaker import CircuitPermit, InMemoryCircuitBreaker
from .policies import RankedPlan
from .retry import RetryClassification, classify_failure, evaluate_retry

_logger = logging.getLogger("tomato.gateway")
_T = TypeVar("_T")
_USAGE_NOT_SUPPLIED = object()
_CLEANUP_SECONDS = 5.0
_MAX_EXECUTION_EVIDENCE_BYTES = 512 * 1024
_MAX_EXECUTION_EVIDENCE_NODES = 131_072
_MAX_EXECUTION_EVIDENCE_DEPTH = 128
_EXECUTION_RESULT_SEAL = object()
_REQUEST_EVIDENCE_DOMAIN = b"tomato:execution-request:v1\x00"
_RESPONSE_EVIDENCE_DOMAIN = b"tomato:execution-response:v1\x00"
MAX_CANDIDATES = 256


def _accounting_observation_type():
    from services.evaluation.receipts import AccountingObservation

    return AccountingObservation


_OUTCOMES = frozenset(
    {
        "success",
        "abandoned",
        "deadline_exceeded",
        "provider_error",
        "provider_rate_limited",
        "provider_timeout",
        "provider_connection_error",
        "provider_server_error",
        "provider_authentication_error",
        "provider_invalid_request",
        "provider_capability_unsupported",
        "provider_protocol_error",
    }
)


class ExecutionUnavailableError(RuntimeError):
    def __init__(self, synthetic_failures: tuple[ChaosEvidence, ...] = ()) -> None:
        if (
            type(synthetic_failures) is not tuple
            or len(synthetic_failures) > 1
            or any(type(item) is not ChaosEvidence for item in synthetic_failures)
        ):
            raise ValueError("invalid synthetic failure evidence")
        super().__init__("No eligible provider attempt is available.")
        self.synthetic_failures = synthetic_failures


class ExecutionAuthorizationError(RuntimeError):
    def __init__(self) -> None:
        super().__init__("Provider attempt was not authorized.")


class ExecutionDeadlineError(TimeoutError):
    def __init__(self) -> None:
        super().__init__("Overall execution deadline expired.")


class ExecutionCleanupError(RuntimeError):
    def __init__(self) -> None:
        super().__init__("Provider attempt cleanup failed.")


class ExecutionAccountingError(RuntimeError):
    def __init__(self) -> None:
        super().__init__("Provider attempt accounting authorization failed.")


class ExecutionInsufficientBudgetError(ExecutionAccountingError):
    def __init__(self) -> None:
        RuntimeError.__init__(self, "Provider attempt budget is insufficient.")


@dataclass(frozen=True, slots=True)
class ExecutionPolicy:
    retry: RetryPolicy = field(default_factory=RetryPolicy)
    max_total_attempts: int = 4
    overall_timeout_seconds: float = 30.0

    def __post_init__(self) -> None:
        if type(self.retry) is not RetryPolicy:
            raise ValueError("retry must be RetryPolicy")
        if type(self.max_total_attempts) is not int or not 1 <= self.max_total_attempts <= 32:
            raise ValueError("max_total_attempts is outside supported bounds")
        value = self.overall_timeout_seconds
        if (
            type(value) not in (int, float)
            or (type(value) is float and not math.isfinite(value))
            or not 0.001 <= value <= 3600
        ):
            raise ValueError("overall_timeout_seconds is outside supported bounds")


@dataclass(frozen=True, slots=True)
class AttemptRecord:
    provider: str = field(repr=False)
    model: str = field(repr=False)
    sequence: int
    outcome: str
    retry: bool
    fallback: bool
    actual_attempt: ActualAttemptEvidence | None = field(default=None, repr=False, compare=False)

    def __post_init__(self) -> None:
        if (
            type(self.provider) is not str
            or not self.provider
            or type(self.model) is not str
            or not self.model
            or type(self.sequence) is not int
            or not 1 <= self.sequence <= 32
            or type(self.outcome) is not str
            or self.outcome not in _OUTCOMES
            or type(self.retry) is not bool
            or type(self.fallback) is not bool
            or (self.sequence == 1 and (self.retry or self.fallback))
            or (
                self.actual_attempt is not None
                and (
                    type(self.actual_attempt) is not ActualAttemptEvidence
                    or self.actual_attempt.target != ResolvedTarget(self.provider, self.model)
                    or self.actual_attempt.sequence != self.sequence
                    or self.actual_attempt.retry != self.retry
                    or self.actual_attempt.fallback != self.fallback
                )
            )
        ):
            raise ValueError("invalid execution attempt record")


@dataclass(frozen=True, slots=True)
class ExecutionResult:
    response: ChatCompletionResponse = field(repr=False)
    attempts: tuple[AttemptRecord, ...]
    synthetic_failures: tuple[ChaosEvidence, ...] = ()
    _successful_execution_seal: object | None = field(
        default=None, init=False, repr=False, compare=False
    )
    _successful_execution_owner: int | None = field(
        default=None, init=False, repr=False, compare=False
    )
    _successful_team_id: str | None = field(default=None, init=False, repr=False, compare=False)
    _request_fingerprint: str | None = field(default=None, init=False, repr=False, compare=False)
    _response_fingerprint: str | None = field(default=None, init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        if (
            type(self.response) is not ChatCompletionResponse
            or type(self.attempts) is not tuple
            or not self.attempts
            or len(self.attempts) > 32
            or any(type(item) is not AttemptRecord for item in self.attempts)
            or type(self.synthetic_failures) is not tuple
            or len(self.synthetic_failures) > 1
            or any(type(item) is not ChaosEvidence for item in self.synthetic_failures)
        ):
            raise ValueError("invalid execution result")
        if (
            tuple(item.sequence for item in self.attempts)
            != tuple(range(1, len(self.attempts) + 1))
            or [item.outcome for item in self.attempts].count("success") != 1
            or (self.attempts[-1].outcome != "success")
        ):
            raise ValueError("invalid execution result sequence")

    @classmethod
    def _from_executor_success(
        cls,
        *,
        team: AuthenticatedTeam | None,
        request_fingerprint: str | None,
        target: ResolvedTarget,
        response: ChatCompletionResponse,
        attempts: tuple[AttemptRecord, ...],
        synthetic_failures: tuple[ChaosEvidence, ...],
    ) -> ExecutionResult:
        result = cls(response, attempts, synthetic_failures)
        if (
            type(team) is not AuthenticatedTeam
            or type(request_fingerprint) is not str
            or len(request_fingerprint) != 64
            or any(character not in "0123456789abcdef" for character in request_fingerprint)
        ):
            return result
        try:
            team.__post_init__()
            target.__post_init__()
            response_fingerprint = _response_evidence_fingerprint(response)
        except (AttributeError, RecursionError, TypeError, UnicodeError, ValueError):
            return result
        if response_fingerprint is None:
            return result
        object.__setattr__(result, "_successful_execution_seal", _EXECUTION_RESULT_SEAL)
        object.__setattr__(result, "_successful_execution_owner", id(result))
        object.__setattr__(result, "_successful_team_id", team.team_id)
        object.__setattr__(result, "_request_fingerprint", request_fingerprint)
        object.__setattr__(result, "_response_fingerprint", response_fingerprint)
        return result

    def _is_bound_success_for(
        self,
        team: AuthenticatedTeam,
        request: ChatCompletionRequest,
        target: ResolvedTarget,
    ) -> bool:
        if (
            self._successful_execution_seal is not _EXECUTION_RESULT_SEAL
            or self._successful_execution_owner != id(self)
            or type(team) is not AuthenticatedTeam
        ):
            return False
        try:
            team.__post_init__()
            self.__post_init__()
            target.__post_init__()
            if (
                team.team_id != self._successful_team_id
                or self.attempts[-1].provider != target.provider
                or self.attempts[-1].model != target.model
            ):
                return False
            if not _execution_evidence_within_bounds(request):
                return False
            request_fingerprint = _evidence_fingerprint(
                build_payload(request, model=target.model, streaming=False),
                _REQUEST_EVIDENCE_DOMAIN,
            )
        except (AttributeError, RecursionError, TypeError, UnicodeError, ValueError):
            return False
        response_fingerprint = _response_evidence_fingerprint(self.response)
        if response_fingerprint is None:
            return False
        return (
            request_fingerprint == self._request_fingerprint
            and response_fingerprint == self._response_fingerprint
        )

    def _bound_response_snapshot_for(
        self,
        team: AuthenticatedTeam,
        request: ChatCompletionRequest,
        target: ResolvedTarget,
    ) -> ChatCompletionResponse | None:
        if not self._is_bound_success_for(team, request, target):
            return None
        try:
            snapshot = self.response.model_copy(deep=True)
        except (AttributeError, RecursionError, TypeError, ValueError):
            return None
        if _response_evidence_fingerprint(snapshot) != self._response_fingerprint:
            return None
        return snapshot


def _evidence_fingerprint(value: object, domain: bytes) -> str:
    pending: list[tuple[object, int, bool]] = [(value, 0, False)]
    active_containers: set[int] = set()
    node_count = 0
    pending_node_count = 1
    raw_string_bytes = 0
    while pending:
        item, depth, exiting = pending.pop()
        if exiting:
            active_containers.remove(id(item))
            continue
        pending_node_count -= 1
        node_count += 1
        if node_count > _MAX_EXECUTION_EVIDENCE_NODES or depth > _MAX_EXECUTION_EVIDENCE_DEPTH:
            raise ValueError("execution evidence exceeded bounds")
        if type(item) is str:
            for offset in range(0, len(item), 4096):
                raw_string_bytes += len(
                    item[offset : offset + 4096].encode("utf-8", errors="strict")
                )
                if raw_string_bytes > _MAX_EXECUTION_EVIDENCE_BYTES:
                    raise ValueError("execution evidence exceeded bounds")
        elif type(item) is dict or type(item) is list:
            container_id = id(item)
            if container_id in active_containers:
                raise ValueError("cyclic execution evidence")
            active_containers.add(container_id)
            pending.append((item, depth, True))
            if len(item) > _MAX_EXECUTION_EVIDENCE_NODES:
                raise ValueError("execution evidence exceeded bounds")
            if type(item) is dict:
                required = len(item) * 2
                if node_count + pending_node_count + required > _MAX_EXECUTION_EVIDENCE_NODES:
                    raise ValueError("execution evidence exceeded bounds")
                for key, nested in item.items():
                    if type(key) is not str:
                        raise ValueError("invalid execution evidence")
                    pending.append((nested, depth + 1, False))
                    pending.append((key, depth + 1, False))
                    pending_node_count += 2
            else:
                if node_count + pending_node_count + len(item) > _MAX_EXECUTION_EVIDENCE_NODES:
                    raise ValueError("execution evidence exceeded bounds")
                pending.extend((nested, depth + 1, False) for nested in item)
                pending_node_count += len(item)
        elif type(item) is int:
            if item.bit_length() > _MAX_EXECUTION_EVIDENCE_BYTES * 4:
                raise ValueError("execution evidence exceeded bounds")
        elif type(item) is float:
            if not math.isfinite(item):
                raise ValueError("invalid execution evidence")
        elif item is not None and type(item) is not bool:
            raise ValueError("invalid execution evidence")
    encoder = json.JSONEncoder(
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    encoded = bytearray()
    encoded_size = 0
    for chunk in encoder.iterencode(value):
        encoded_chunk = chunk.encode("utf-8", errors="strict")
        encoded_size += len(encoded_chunk)
        if encoded_size > _MAX_EXECUTION_EVIDENCE_BYTES:
            raise ValueError("execution evidence exceeded bounds")
        encoded.extend(encoded_chunk)
    return hashlib.sha256(domain + encoded, usedforsecurity=False).hexdigest()


def _execution_evidence_within_bounds(value: object) -> bool:
    pending: list[tuple[object, int, bool]] = [(value, 0, False)]
    active_containers: set[int] = set()
    node_count = 0
    pending_node_count = 1
    string_bytes = 0
    while pending:
        item, depth, exiting = pending.pop()
        if exiting:
            active_containers.remove(id(item))
            continue
        pending_node_count -= 1
        node_count += 1
        if node_count > _MAX_EXECUTION_EVIDENCE_NODES or depth > _MAX_EXECUTION_EVIDENCE_DEPTH:
            return False
        if type(item) is str:
            try:
                for offset in range(0, len(item), 4096):
                    string_bytes += len(
                        item[offset : offset + 4096].encode("utf-8", errors="strict")
                    )
                    if string_bytes > _MAX_EXECUTION_EVIDENCE_BYTES:
                        return False
            except UnicodeError:
                return False
        elif type(item) in (dict, list, tuple) or isinstance(item, BaseModel):
            container_id = id(item)
            if container_id in active_containers:
                return False
            active_containers.add(container_id)
            pending.append((item, depth, True))
            children = item.__dict__ if isinstance(item, BaseModel) else item
            if (
                type(children) not in (dict, list, tuple)
                or len(children) > _MAX_EXECUTION_EVIDENCE_NODES
            ):
                return False
            if type(children) is dict:
                required = len(children) * 2
                if node_count + pending_node_count + required > _MAX_EXECUTION_EVIDENCE_NODES:
                    return False
                for key, nested in children.items():
                    if type(key) is not str:
                        return False
                    pending.append((nested, depth + 1, False))
                    pending.append((key, depth + 1, False))
                    pending_node_count += 2
            else:
                if node_count + pending_node_count + len(children) > _MAX_EXECUTION_EVIDENCE_NODES:
                    return False
                pending.extend((nested, depth + 1, False) for nested in children)
                pending_node_count += len(children)
        elif type(item) is int:
            if item.bit_length() > _MAX_EXECUTION_EVIDENCE_BYTES * 4:
                return False
        elif type(item) is float:
            if not math.isfinite(item):
                return False
        elif item is not None and type(item) is not bool:
            return False
    return True


def _response_evidence_fingerprint(response: ChatCompletionResponse) -> str | None:
    if type(response) is not ChatCompletionResponse or not _execution_evidence_within_bounds(
        response
    ):
        return None
    try:
        normalized = ChatCompletionResponse.model_validate(response.__dict__)
        return _evidence_fingerprint(
            normalized.model_dump(mode="json", by_alias=True),
            _RESPONSE_EVIDENCE_DOMAIN,
        )
    except (AttributeError, RecursionError, TypeError, UnicodeError, ValueError):
        return None


async def _default_timeout(operation: Callable[[], Awaitable[_T]], remaining: float) -> _T:
    return await asyncio.wait_for(operation(), remaining)


class ExecutionStream:
    """Caller-owned iterator; attempts become available as they finish."""

    def __init__(
        self,
        events_factory: Callable[..., AsyncIterator[ChatCompletionChunk]],
        *,
        include_synthetic: bool = False,
    ) -> None:
        if not callable(events_factory) or type(include_synthetic) is not bool:
            raise ValueError("stream events factory must be callable")
        self._records: list[AttemptRecord] = []
        self._synthetic: list[ChaosEvidence] = []
        events = (
            events_factory(self._records, self._synthetic)
            if include_synthetic
            else events_factory(self._records)
        )
        if not callable(getattr(events, "__anext__", None)) or not callable(
            getattr(events, "aclose", None)
        ):
            raise ValueError("stream events must be a closeable async iterator")
        self._events = events

    @property
    def attempts(self) -> tuple[AttemptRecord, ...]:
        return tuple(self._records)

    @property
    def synthetic_failures(self) -> tuple[ChaosEvidence, ...]:
        evidence = tuple(self._synthetic)
        if len(evidence) > 1 or any(type(item) is not ChaosEvidence for item in evidence):
            raise ValueError("invalid synthetic failure evidence")
        return evidence

    def __aiter__(self) -> ExecutionStream:
        return self

    async def __anext__(self) -> ChatCompletionChunk:
        return await anext(self._events)

    async def aclose(self) -> None:
        await self._events.aclose()


class ResilienceExecutor:
    """Coordinate authorized ranked attempts without changing gateway routing."""

    def __init__(
        self,
        registry: ProviderRegistry,
        breaker: InMemoryCircuitBreaker,
        policy: ExecutionPolicy | None = None,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], Awaitable[None]] = asyncio.sleep,
        jitter: Callable[[], float] = random.random,
        timeout_runner: Callable[
            [Callable[[], Awaitable[_T]], float], Awaitable[_T]
        ] = _default_timeout,
        accounting: ProviderAttemptAccounting | None = None,
        accounting_enforcement_active: bool = False,
        accounting_eligibility: Callable[[ResolvedTarget], bool] | None = None,
        provider_metrics: ProviderMetrics | None = None,
        trace_queue: BoundedTraceQueue | None = None,
    ) -> None:
        if not isinstance(registry, ProviderRegistry) or not isinstance(
            breaker, InMemoryCircuitBreaker
        ):
            raise TypeError("registry and breaker have invalid types")
        if policy is not None and type(policy) is not ExecutionPolicy:
            raise TypeError("policy must be ExecutionPolicy")
        if not all(callable(item) for item in (clock, sleeper, jitter, timeout_runner)):
            raise TypeError("execution dependencies must be callable")
        if accounting is not None and not callable(getattr(accounting, "authorize", None)):
            raise TypeError("accounting must implement ProviderAttemptAccounting")
        if type(accounting_enforcement_active) is not bool:
            raise TypeError("accounting enforcement flag must be boolean")
        if accounting_eligibility is not None and not callable(accounting_eligibility):
            raise TypeError("accounting eligibility must be callable")
        if provider_metrics is not None and type(provider_metrics) is not ProviderMetrics:
            raise TypeError("provider metrics must be application-owned")
        from services.gateway.observability.queue import BoundedTraceQueue

        if trace_queue is not None and type(trace_queue) is not BoundedTraceQueue:
            raise TypeError("trace queue must be application-owned")
        if accounting_enforcement_active and accounting is None:
            raise ExecutionAccountingError
        if accounting_enforcement_active and accounting_eligibility is None:
            raise ExecutionAccountingError
        self._registry = registry
        self._breaker = breaker
        self._policy = policy or ExecutionPolicy()
        self._clock = clock
        self._sleeper = sleeper
        self._jitter = jitter
        self._timeout_runner = timeout_runner
        self._accounting = accounting
        self._accounting_enforcement_active = accounting_enforcement_active
        self._accounting_eligibility = accounting_eligibility
        self._provider_metrics = provider_metrics
        self._trace_queue = trace_queue
        self._last_time: float | None = None

    def _trace_accounting(
        self,
        outcome: str,
        *,
        team: AuthenticatedTeam | None = None,
        evidence: ActualAttemptEvidence | None = None,
        cost: AttemptCost | None = None,
    ) -> None:
        if self._trace_queue is None:
            return
        correlation = current_correlation()
        if correlation is None or correlation.team_id is None:
            return
        if team is not None and (
            type(team) is not AuthenticatedTeam or team.team_id != correlation.team_id
        ):
            return
        if evidence is not None and (
            type(evidence) is not ActualAttemptEvidence
            or evidence.team_id != correlation.team_id
            or evidence.request_id != correlation.request_id
            or evidence.trace_id != correlation.trace_id
        ):
            return
        try:
            from services.gateway.observability.events import AccountingOutcomeEvent

            event = AccountingOutcomeEvent.from_correlation(
                correlation,
                timestamp_utc=datetime.now(UTC),
                outcome=outcome,
                attempt_id=evidence.attempt_id if evidence is not None else None,
                accounted_cost=cost if outcome == "settled" else None,
                held_cost=cost if outcome in {"authorized", "uncertain"} else None,
            )
            self._trace_queue.submit(event)
        except Exception:
            _logger.error("Accounting trace submission failed; internal_error")

    def _trace_circuit(self, provider: str, outcome: str) -> None:
        if self._trace_queue is None:
            return
        correlation = current_correlation()
        if correlation is None or correlation.team_id is None:
            return
        try:
            from services.gateway.observability.events import CircuitDecisionEvent

            event = CircuitDecisionEvent.from_correlation(
                correlation,
                timestamp_utc=datetime.now(UTC),
                provider=provider,
                outcome=outcome,
            )
            self._trace_queue.submit(event)
        except Exception:
            _logger.error("Circuit trace submission failed; internal_error")

    def _metric_begin(self, evidence: ActualAttemptEvidence) -> object | None:
        if self._provider_metrics is None:
            return None
        try:
            return self._provider_metrics.begin(evidence)
        except Exception:
            _logger.error("Provider metrics failed; internal_error")
            return None

    def _metric_finish(
        self,
        token: object | None,
        evidence: ActualAttemptEvidence | None,
        outcome: str,
        *,
        usage: object = _USAGE_NOT_SUPPLIED,
        expenditure_status: str | None = None,
        expenditure_cost: object | None = None,
    ) -> None:
        if self._provider_metrics is None or token is None or evidence is None:
            return
        try:
            kwargs = {}
            if usage is not _USAGE_NOT_SUPPLIED:
                kwargs["usage"] = usage
            if expenditure_status is not None:
                kwargs["expenditure_status"] = expenditure_status
                kwargs["expenditure_cost"] = expenditure_cost
            self._provider_metrics.finish(token, evidence, outcome, **kwargs)
        except Exception:
            _logger.error("Provider metrics failed; internal_error")

    def _observe_usage_expenditure(
        self,
        evidence: ActualAttemptEvidence | None,
        usage: object | None,
        plan: RankedPlan,
        target: ResolvedTarget,
    ) -> tuple[str, object | None]:
        if self._provider_metrics is None or evidence is None:
            return "unavailable", None
        if type(usage) is not TokenUsage:
            return "unavailable", None
        pricing = self._pricing_for(plan, target)
        if pricing is None:
            return "unavailable", None
        try:
            from services.gateway.accounting.pricing import actual_cost

            cost = actual_cost(usage, pricing)
            return "validated", cost
        except Exception:
            return "unavailable", None

    def _metric_first_chunk(
        self, token: object | None, evidence: ActualAttemptEvidence | None
    ) -> None:
        if self._provider_metrics is None or token is None or evidence is None:
            return
        try:
            self._provider_metrics.first_chunk(token, evidence)
        except Exception:
            _logger.error("Provider metrics failed; internal_error")

    def _now(self) -> float:
        try:
            now = self._clock()
        except Exception:
            raise ValueError("execution clock failed") from None
        if type(now) is not float or not math.isfinite(now):
            raise ValueError("execution clock must return a finite built-in float")
        if self._last_time is not None and now < self._last_time:
            raise ValueError("execution clock moved backwards")
        self._last_time = now
        return now

    def _deadline(self) -> float:
        now = self._now()
        deadline = now + self._policy.overall_timeout_seconds
        if not math.isfinite(deadline) or deadline <= now:
            raise ValueError("execution deadline is not representable")
        return deadline

    def _remaining(self, deadline: float) -> float:
        remaining = deadline - self._now()
        if remaining <= 0:
            raise ExecutionDeadlineError
        return remaining

    async def _timed(self, deadline: float, operation: Callable[[], Awaitable[_T]]) -> _T:
        try:
            result = await self._timeout_runner(operation, self._remaining(deadline))
        except TimeoutError:
            raise ExecutionDeadlineError from None
        self._remaining(deadline)
        return result

    async def _cleanup(self, operation: Callable[[], Awaitable[_T]]) -> _T:
        """Join one cooperative cleanup task despite caller cancellation."""
        task = asyncio.create_task(operation())
        interrupted = False
        deadline = asyncio.get_running_loop().time() + _CLEANUP_SECONDS
        with anyio.CancelScope(shield=True):
            while not task.done():
                remaining = deadline - asyncio.get_running_loop().time()
                if remaining <= 0:
                    task.cancel()
                    try:
                        await asyncio.wait_for(task, _CLEANUP_SECONDS)
                    except BaseException:
                        pass
                    raise ExecutionCleanupError
                try:
                    await asyncio.wait_for(asyncio.shield(task), remaining)
                except asyncio.CancelledError:
                    interrupted = True
                    asyncio.current_task().uncancel()
                except TimeoutError:
                    continue
                except Exception:
                    break
        try:
            result = task.result()
        except BaseException:
            raise ExecutionCleanupError from None
        if interrupted:
            raise asyncio.CancelledError
        return result

    async def _settle(
        self,
        permit: CircuitPermit,
        kind: str,
        classification: RetryClassification | None = None,
        *,
        primary: BaseException | None = None,
    ) -> None:
        async def operation() -> bool:
            if kind == "success":
                return await self._breaker.record_success(permit)
            if kind == "failure":
                return await self._breaker.record_failure(permit, classification)
            return await self._breaker.abandon(permit)

        try:
            changed = await self._cleanup(operation)
            if changed:
                self._trace_circuit(
                    permit.provider,
                    "success"
                    if kind == "success"
                    else "failure"
                    if kind == "failure"
                    else "abandoned",
                )
        except asyncio.CancelledError:
            raise
        except BaseException:
            if kind != "abandon":
                try:
                    await self._cleanup(lambda: self._breaker.abandon(permit))
                except BaseException:
                    _logger.error("Execution permit abandonment failed; internal_error")
            if primary is None:
                raise
            _logger.error("Execution permit cleanup failed; internal_error")

    async def _close_stream(
        self, chunks: AsyncIterator[ChatCompletionChunk], *, primary: BaseException | None = None
    ) -> bool:
        try:
            await self._cleanup(chunks.aclose)
        except asyncio.CancelledError:
            if primary is None:
                raise
            return True
        except BaseException:
            if primary is None:
                raise
            _logger.error("Execution stream cleanup failed; internal_error")
        return False

    async def _candidates(
        self, request: ChatCompletionRequest, plan: RankedPlan
    ) -> tuple[tuple[ResolvedTarget, ProviderAdapter], ...]:
        if type(request) is not ChatCompletionRequest or type(plan) is not RankedPlan:
            raise TypeError("request and ranked plan have invalid types")
        if plan.discovery_plan.policy is None:
            raise ValueError("ranked plan requires an authorized routing policy")
        if len(plan.candidates) > MAX_CANDIDATES:
            raise ValueError("ranked plan exceeds candidate bound")
        if not plan.candidates:
            return ()
        if request.model != "auto":
            if len(plan.candidates) != 1:
                raise ValueError("explicit model request requires one trusted target")
            explicit = [
                ResolvedTarget(provider, request.model)
                for provider in self._registry.names()
                if request.model in self._registry.get(provider).supported_models
            ]
            if len(explicit) > 1:
                raise ValueError("registered model identifier is ambiguous")
            if explicit and plan.candidates[0].target != explicit[0]:
                raise ValueError("explicit model request requires its registered target")
        prepared = []
        for item in plan.candidates:
            target = item.target
            allowed = plan.discovery_plan.policy.allowed_providers
            if allowed is not None and target.provider not in allowed:
                raise ValueError("ranked plan violates allowed providers")
            try:
                adapter = self._registry.get(target.provider)
                await self._breaker.snapshot(target.provider)
            except LookupError:
                raise ValueError("ranked plan contains an unregistered provider") from None
            if target.model not in adapter.supported_models:
                raise ValueError("ranked plan contains an unregistered model")
            try:
                adapter.validate_capabilities(request, model=target.model)
            except ProviderCapabilityError:
                raise ValueError("ranked plan contains an incompatible model") from None
            prepared.append((target, adapter))
        return tuple(prepared)

    @staticmethod
    def _committed(callback: Callable[[], bool]) -> bool:
        value = callback()
        if type(value) is not bool:
            raise ValueError("commitment callback must return a boolean")
        return value

    @staticmethod
    def _replay_allowed(source: bool | Callable[[], bool]) -> bool:
        try:
            value = source() if callable(source) else source
        except Exception:
            raise ValueError("replay permission check failed") from None
        if type(value) is not bool:
            raise ValueError("replay permission must be boolean")
        return value

    def _validated_chaos(self, directive: ChaosDirective | None) -> ChaosDirective | None:
        if directive is None:
            return None
        if type(directive) is not ChaosDirective:
            raise ValueError("invalid trusted chaos directive")
        try:
            self._registry.get(directive.provider)
        except LookupError:
            raise ValueError("chaos provider is not registered") from None
        return directive

    @staticmethod
    def _record_synthetic(
        provider: str,
        evidence: list[ChaosEvidence],
        observer: Callable[[ChaosEvidence], None] | None,
    ) -> None:
        event = ChaosEvidence(provider)
        evidence.append(event)
        if observer is not None:
            try:
                observer(event)
            except Exception:
                _logger.error("Chaos evidence observer failed; internal_error")

    @staticmethod
    def _pricing_for(
        plan: RankedPlan,
        target: ResolvedTarget,
    ) -> PricingSnapshot | None:
        from services.gateway.accounting.pricing import PricingSnapshot

        for ranked in plan.candidates:
            if ranked.target == target:
                profile = ranked.candidate.profile
                if (
                    profile.input_inr_per_million_tokens is None
                    or profile.output_inr_per_million_tokens is None
                    or profile.metadata_provenance is None
                ):
                    return None
                try:
                    return PricingSnapshot(
                        target,
                        profile.input_inr_per_million_tokens,
                        profile.output_inr_per_million_tokens,
                        profile.metadata_provenance,
                    )
                except (TypeError, ValueError):
                    return None
        return None

    def _validate_budget_identity(
        self,
        team: AuthenticatedTeam | None,
        identity: BudgetLedgerIdentity | None,
        required: bool,
    ) -> BudgetLedgerIdentity | None:
        if type(required) is not bool:
            raise ValueError("budget requirement must be boolean")
        if identity is None:
            if required:
                raise ExecutionAccountingError
            return None
        from services.gateway.accounting.budget import BudgetLedgerIdentity

        if (
            type(identity) is not BudgetLedgerIdentity
            or type(team) is not AuthenticatedTeam
            or not self._accounting_enforcement_active
            or self._accounting is None
        ):
            raise ExecutionAccountingError
        try:
            identity.__post_init__()
            team.__post_init__()
        except (AttributeError, TypeError, ValueError):
            raise ExecutionAccountingError from None
        if identity.team_id != team.team_id:
            raise ExecutionAccountingError
        return identity

    async def _admit(
        self,
        target: ResolvedTarget,
        deadline: float,
        authorize: Callable[[ResolvedTarget, int], Awaitable[bool]],
        sequence: int,
        *,
        request: ChatCompletionRequest,
        team: AuthenticatedTeam | None,
        plan: RankedPlan,
        committed: Callable[[], bool],
        replay_permitted: bool | Callable[[], bool],
        budget_identity: BudgetLedgerIdentity | None,
        on_accounting_observation: Callable[[AccountingObservation], None] | None = None,
    ) -> tuple[CircuitPermit, object | None] | None:
        allowed = await self._timed(deadline, lambda: authorize(target, sequence))
        if type(allowed) is not bool:
            raise ValueError("authorization must return a boolean")
        if not allowed:
            raise ExecutionAuthorizationError
        try:
            admission = await self._timeout_runner(
                lambda: self._breaker.acquire(target.provider), self._remaining(deadline)
            )
        except TimeoutError:
            raise ExecutionDeadlineError from None
        if not admission.admitted:
            self._trace_circuit(target.provider, "denied")
            return None
        self._trace_circuit(
            target.provider, "probe" if admission.permit.recovery_probe else "admitted"
        )
        accounting_authorization = None
        try:
            self._remaining(deadline)
            if self._accounting_enforcement_active:
                if self._accounting is None or self._accounting_eligibility is None:
                    raise ExecutionAccountingError
                try:
                    eligible = self._accounting_eligibility(target)
                except BaseException as error:
                    if isinstance(error, asyncio.CancelledError):
                        raise
                    raise ExecutionAccountingError from None
                if type(eligible) is not bool or not eligible:
                    raise ExecutionAccountingError
            if self._accounting is not None:
                if type(team) is not AuthenticatedTeam:
                    raise ExecutionAccountingError
                pricing = self._pricing_for(plan, target)
                if pricing is None:
                    raise ExecutionAccountingError
                try:
                    authorize_accounting = self._accounting.authorize

                    async def authorization_call():
                        if budget_identity is None:
                            return await authorize_accounting(team, request, target, pricing)
                        return await authorize_accounting(
                            team,
                            request,
                            target,
                            pricing,
                            expected_limit_units=budget_identity.limit_units,
                            expected_generation=budget_identity.generation,
                        )

                    accounting = await self._timed(
                        deadline,
                        authorization_call,
                    )
                except asyncio.CancelledError:
                    self._observe_accounting(
                        on_accounting_observation,
                        lambda: _accounting_observation_type()(
                            "authorization", "UNAVAILABLE", sequence, target
                        ),
                    )
                    raise
                except ExecutionDeadlineError:
                    self._observe_accounting(
                        on_accounting_observation,
                        lambda: _accounting_observation_type()(
                            "authorization", "UNAVAILABLE", sequence, target
                        ),
                    )
                    raise
                except BaseException:
                    self._observe_accounting(
                        on_accounting_observation,
                        lambda: _accounting_observation_type()(
                            "authorization", "UNAVAILABLE", sequence, target
                        ),
                    )
                    raise ExecutionAccountingError from None
                self._observe_accounting(
                    on_accounting_observation,
                    lambda: _accounting_observation_type().from_authorization(
                        sequence, target, accounting
                    ),
                )
                status = getattr(accounting, "status", None)
                if status == "INSUFFICIENT":
                    self._trace_accounting("denied", team=team)
                    raise ExecutionInsufficientBudgetError
                if status != "AUTHORIZED" or not getattr(accounting, "newly_authorized", False):
                    raise ExecutionAccountingError
                from services.gateway.accounting.budget import AttemptAccountingAuthorization

                authorization = getattr(accounting, "authorization", None)
                if type(authorization) is not AttemptAccountingAuthorization:
                    raise ExecutionAccountingError
                if not authorization.is_owned_by(team, request, target, pricing):
                    raise ExecutionAccountingError
                accounting_authorization = authorization
                if self._committed(committed) or not self._replay_allowed(replay_permitted):
                    raise ExecutionAccountingError
        except BaseException as error:
            cleanup_cancelled, _ = await self._reconcile_uncertain(
                accounting_authorization,
                "cancellation"
                if isinstance(error, asyncio.CancelledError)
                else "accounting_failure",
                sequence=sequence,
                target=target,
                on_accounting_observation=on_accounting_observation,
            )
            await self._settle(admission.permit, "abandon", primary=error)
            if cleanup_cancelled and not isinstance(error, asyncio.CancelledError):
                raise asyncio.CancelledError from None
            raise
        return admission.permit, accounting_authorization

    async def _reconcile_success(
        self,
        accounting_authorization: object | None,
        usage: object | None,
        actual_attempt: ActualAttemptEvidence | None = None,
        on_accounting_observation: Callable[[AccountingObservation], None] | None = None,
    ) -> None:
        if accounting_authorization is None:
            return
        if self._accounting is None:
            return
        from services.gateway.api.schemas import TokenUsage

        try:
            if type(usage) is TokenUsage:
                decision = await self._cleanup(
                    lambda: self._accounting.settle(accounting_authorization, usage)
                )
                accepted = {"SETTLED", "EXISTING"}
            else:
                reason = "missing_usage" if usage is None else "malformed_usage"
                decision = await self._cleanup(
                    lambda: self._accounting.uncertain(accounting_authorization, reason)
                )
                accepted = {"UNCERTAIN", "EXISTING"}
        except asyncio.CancelledError:
            raise
        except BaseException:
            self._observe_accounting(
                on_accounting_observation,
                lambda: (
                    _accounting_observation_type().from_unknown(
                        actual_attempt.sequence,
                        actual_attempt.target,
                        actual_attempt,
                        accounting_authorization,
                    )
                    if actual_attempt is not None
                    else None
                ),
            )
            raise ExecutionAccountingError from None
        status = getattr(decision, "status", None)
        if status not in accepted:
            self._observe_accounting(
                on_accounting_observation,
                lambda: (
                    _accounting_observation_type().from_reconciliation(
                        actual_attempt.sequence,
                        actual_attempt.target,
                        actual_attempt,
                        decision,
                    )
                    if actual_attempt is not None
                    else None
                ),
            )
            raise ExecutionAccountingError
        if actual_attempt is not None:
            self._observe_accounting(
                on_accounting_observation,
                lambda: _accounting_observation_type().from_reconciliation(
                    actual_attempt.sequence,
                    actual_attempt.target,
                    actual_attempt,
                    decision,
                ),
            )
        if status == "SETTLED" and actual_attempt is not None:
            try:
                from services.gateway.accounting.budget import ReservationRecord

                record = decision.record
                if type(record) is ReservationRecord and record.status == "SETTLED":
                    self._trace_accounting(
                        "settled",
                        evidence=actual_attempt,
                        cost=AttemptCost(record.actual_cost_units),
                    )
            except Exception:
                _logger.error("Accounting trace submission failed; internal_error")
        elif status == "UNCERTAIN" and actual_attempt is not None:
            try:
                from services.gateway.accounting.budget import ReservationRecord

                record = decision.record
                if type(record) is ReservationRecord and record.status == "UNCERTAIN":
                    self._trace_accounting(
                        "uncertain", evidence=actual_attempt, cost=record.request.amount
                    )
            except Exception:
                _logger.error("Accounting trace submission failed; internal_error")

    async def _reconcile_uncertain(
        self,
        accounting_authorization: object | None,
        reason: str,
        actual_attempt: ActualAttemptEvidence | None = None,
        *,
        sequence: int | None = None,
        target: ResolvedTarget | None = None,
        on_accounting_observation: Callable[[AccountingObservation], None] | None = None,
    ) -> tuple[bool, bool]:
        if accounting_authorization is None or self._accounting is None:
            return False, True
        reservation = getattr(accounting_authorization, "record", None)
        observed_sequence = actual_attempt.sequence if actual_attempt is not None else sequence
        observed_target = (
            actual_attempt.target
            if actual_attempt is not None
            else target
            if target is not None
            else getattr(getattr(reservation, "request", None), "pricing", None)
        )
        if not isinstance(observed_target, ResolvedTarget):
            observed_target = getattr(observed_target, "target", None)
        can_observe = (
            on_accounting_observation is not None
            and type(observed_sequence) is int
            and type(observed_target) is ResolvedTarget
        )
        try:
            decision = await self._cleanup(
                lambda: self._accounting.uncertain(accounting_authorization, reason)
            )
        except asyncio.CancelledError:
            self._observe_accounting(
                on_accounting_observation,
                lambda: (
                    _accounting_observation_type().from_unknown(
                        observed_sequence,
                        observed_target,
                        actual_attempt,
                        accounting_authorization,
                    )
                    if can_observe
                    else None
                ),
            )
            return True, False
        except BaseException:
            self._observe_accounting(
                on_accounting_observation,
                lambda: (
                    _accounting_observation_type().from_unknown(
                        observed_sequence,
                        observed_target,
                        actual_attempt,
                        accounting_authorization,
                    )
                    if can_observe
                    else None
                ),
            )
            _logger.error("Attempt reconciliation remained uncertain; internal_error")
            return False, False
        status = getattr(decision, "status", None)
        if status not in {"UNCERTAIN", "EXISTING"}:
            self._observe_accounting(
                on_accounting_observation,
                lambda: (
                    _accounting_observation_type().from_reconciliation(
                        observed_sequence,
                        observed_target,
                        actual_attempt,
                        decision,
                    )
                    if can_observe
                    else None
                ),
            )
            _logger.error("Attempt reconciliation remained uncertain; internal_error")
            return False, False
        self._observe_accounting(
            on_accounting_observation,
            lambda: (
                _accounting_observation_type().from_reconciliation(
                    observed_sequence,
                    observed_target,
                    actual_attempt,
                    decision,
                )
                if can_observe
                else None
            ),
        )
        if status == "UNCERTAIN" and actual_attempt is not None:
            try:
                from services.gateway.accounting.budget import ReservationRecord

                record = decision.record
                if type(record) is ReservationRecord and record.status == "UNCERTAIN":
                    self._trace_accounting(
                        "uncertain", evidence=actual_attempt, cost=record.request.amount
                    )
            except Exception:
                _logger.error("Accounting trace submission failed; internal_error")
        return False, True

    @staticmethod
    def _observe_accounting(
        observer: Callable[[AccountingObservation], None] | None,
        observation_factory: Callable[[], AccountingObservation | None],
    ) -> None:
        if observer is None:
            return
        try:
            observation = observation_factory()
            if observation is not None:
                observer(observation)
        except Exception:
            _logger.error("Evaluation accounting observation failed; evidence incomplete")

    async def _retry_wait(
        self,
        classification: RetryClassification,
        local_attempts: int,
        deadline: float,
        committed: Callable[[], bool],
        replay_permitted: bool | Callable[[], bool],
    ) -> bool:
        decision = evaluate_retry(
            classification,
            response_committed=self._committed(committed),
            replay_permitted=self._replay_allowed(replay_permitted),
        )
        if not decision.eligible:
            return False
        schedule = schedule_retry(
            classification,
            decision,
            self._policy.retry,
            attempts_made=local_attempts,
            remaining_seconds=self._remaining(deadline),
            jitter_sample=self._jitter(),
        )
        if not schedule.eligible:
            return False
        await self._timed(deadline, lambda: self._sleeper(schedule.delay_seconds))
        return not self._committed(committed) and self._replay_allowed(replay_permitted)

    async def _after_admission(
        self,
        permit: CircuitPermit,
        *,
        prior_attempt: bool,
        committed: Callable[[], bool],
        replay_permitted: bool | Callable[[], bool],
        last_error: ProviderError | None,
        accounting_authorization: object | None,
        target: ResolvedTarget,
        sequence: int,
        on_accounting_observation: Callable[[AccountingObservation], None] | None = None,
    ) -> None:
        if not prior_attempt:
            return
        try:
            blocked = self._committed(committed) or not self._replay_allowed(replay_permitted)
        except BaseException as error:
            reason = (
                "cancellation"
                if isinstance(error, asyncio.CancelledError)
                else "provider_timeout"
                if isinstance(error, ExecutionDeadlineError)
                else "accounting_failure"
            )
            cleanup_cancelled, _ = await self._reconcile_uncertain(
                accounting_authorization,
                reason,
                sequence=sequence,
                target=target,
                on_accounting_observation=on_accounting_observation,
            )
            await self._settle(permit, "abandon", primary=error)
            if cleanup_cancelled and not isinstance(error, asyncio.CancelledError):
                raise asyncio.CancelledError from None
            raise
        if blocked:
            cleanup_cancelled, _ = await self._reconcile_uncertain(
                accounting_authorization,
                "accounting_failure",
                sequence=sequence,
                target=target,
                on_accounting_observation=on_accounting_observation,
            )
            await self._settle(permit, "abandon", primary=last_error)
            if cleanup_cancelled:
                raise asyncio.CancelledError from None
            if last_error is not None:
                raise last_error
            raise ExecutionUnavailableError

    async def complete(
        self,
        request: ChatCompletionRequest,
        plan: RankedPlan,
        *,
        authorize: Callable[[ResolvedTarget, int], Awaitable[bool]],
        committed: Callable[[], bool],
        replay_permitted: bool | Callable[[], bool],
        team: AuthenticatedTeam | None = None,
        budget_identity: object | None = None,
        budget_required: bool = False,
        chaos: ChaosDirective | None = None,
        on_synthetic: Callable[[ChaosEvidence], None] | None = None,
        on_attempt: Callable[[AttemptRecord], None] | None = None,
        on_actual_attempt: Callable[[ActualAttemptEvidence], None] | None = None,
        on_accounting_observation: Callable[[AccountingObservation], None] | None = None,
    ) -> ExecutionResult:
        """Execute sequential ranked completions with bounded retry and fallback."""
        if (
            type(request) is not ChatCompletionRequest
            or request.stream
            or not callable(authorize)
            or not callable(committed)
        ):
            raise ValueError("invalid completion execution inputs")
        if type(replay_permitted) is not bool and not callable(replay_permitted):
            raise ValueError("replay_permitted must be boolean or callback")
        if on_synthetic is not None and not callable(on_synthetic):
            raise ValueError("chaos evidence observer must be callable")
        if on_attempt is not None and not callable(on_attempt):
            raise ValueError("attempt observer must be callable")
        if on_actual_attempt is not None and not callable(on_actual_attempt):
            raise ValueError("actual attempt observer must be callable")
        if on_accounting_observation is not None and not callable(on_accounting_observation):
            raise ValueError("accounting observer must be callable")
        budget_identity = self._validate_budget_identity(team, budget_identity, budget_required)

        def record(item: AttemptRecord) -> None:
            records.append(item)
            if on_attempt is not None:
                try:
                    on_attempt(item)
                except Exception:
                    _logger.error("Attempt evidence observer failed; internal_error")

        deadline = self._deadline()
        chaos = self._validated_chaos(chaos)
        candidates = await self._timed(deadline, lambda: self._candidates(request, plan))
        if not candidates:
            raise ExecutionUnavailableError
        records: list[AttemptRecord] = []
        synthetic: list[ChaosEvidence] = []
        last_error: ProviderError | None = None
        failed_providers: set[str] = set()
        for target, adapter in candidates:
            if target.provider in failed_providers:
                continue  # Provider-wide quota and health scope; no same-provider fallback.
            if chaos is not None and target.provider == chaos.provider:
                self._remaining(deadline)
                if records and (
                    self._committed(committed) or not self._replay_allowed(replay_permitted)
                ):
                    if last_error is not None:
                        raise last_error
                    raise ExecutionUnavailableError(tuple(synthetic))
                self._record_synthetic(target.provider, synthetic, on_synthetic)
                self._remaining(deadline)
                failed_providers.add(target.provider)
                continue
            for local in range(1, self._policy.retry.max_attempts + 1):
                if records and (
                    self._committed(committed) or not self._replay_allowed(replay_permitted)
                ):
                    if last_error is not None:
                        raise last_error
                    raise ExecutionUnavailableError
                if len(records) >= self._policy.max_total_attempts:
                    if last_error is not None:
                        raise last_error
                    raise ExecutionUnavailableError
                sequence = len(records) + 1
                admission = await self._admit(
                    target,
                    deadline,
                    authorize,
                    sequence,
                    request=request,
                    team=team,
                    plan=plan,
                    committed=committed,
                    replay_permitted=replay_permitted,
                    budget_identity=budget_identity,
                    on_accounting_observation=on_accounting_observation,
                )
                if admission is None:
                    break
                permit, accounting_authorization = admission
                await self._after_admission(
                    permit,
                    prior_attempt=bool(records),
                    committed=committed,
                    replay_permitted=replay_permitted,
                    last_error=last_error,
                    accounting_authorization=accounting_authorization,
                    target=target,
                    sequence=sequence,
                    on_accounting_observation=on_accounting_observation,
                )
                initiated = False
                actual_attempt: ActualAttemptEvidence | None = None
                metric_token: object | None = None

                attempt_request_fingerprint: str | None = None

                async def invoke(
                    adapter: ProviderAdapter = adapter,
                    target: ResolvedTarget = target,
                    attempt_sequence: int = sequence,
                    retry_attempt: bool = local > 1,
                    fallback_attempt: bool = bool(records) and local == 1,
                    authorization: object | None = accounting_authorization,
                ) -> ChatCompletionResponse:
                    nonlocal attempt_request_fingerprint, actual_attempt, initiated, metric_token
                    provider_request = request
                    try:
                        if type(team) is AuthenticatedTeam:
                            team.__post_init__()
                            if _execution_evidence_within_bounds(request):
                                provider_request = request.model_copy(deep=True)
                                attempt_request_fingerprint = _evidence_fingerprint(
                                    build_payload(
                                        provider_request,
                                        model=target.model,
                                        streaming=False,
                                    ),
                                    _REQUEST_EVIDENCE_DOMAIN,
                                )
                    except (AttributeError, RecursionError, TypeError, UnicodeError, ValueError):
                        attempt_request_fingerprint = None
                    actual_attempt = ActualAttemptEvidence.new(
                        target=target,
                        sequence=attempt_sequence,
                        retry=retry_attempt,
                        fallback=fallback_attempt,
                        correlation=current_correlation(),
                        team=team,
                    )
                    initiated = True
                    if authorization is not None:
                        self._trace_accounting(
                            "authorized",
                            evidence=actual_attempt,
                            cost=authorization.record.request.amount,
                        )
                    metric_token = self._metric_begin(actual_attempt)
                    if on_actual_attempt is not None:
                        try:
                            on_actual_attempt(actual_attempt)
                        except Exception:
                            _logger.error(
                                "Evaluation attempt observation failed; evidence incomplete"
                            )
                    try:
                        result = await adapter.complete(provider_request, model=target.model)
                        if type(result) is not ChatCompletionResponse:
                            raise ProviderProtocolError("gateway")
                    except ProviderError as error:
                        self._metric_finish(
                            metric_token,
                            actual_attempt,
                            classify_failure(error).category,
                            usage=None,
                            expenditure_status="unavailable",
                        )
                        raise
                    except asyncio.CancelledError:
                        self._metric_finish(
                            metric_token,
                            actual_attempt,
                            "cancelled",
                            usage=None,
                            expenditure_status="unavailable",
                        )
                        raise
                    except BaseException:
                        self._metric_finish(
                            metric_token,
                            actual_attempt,
                            "unknown",
                            usage=None,
                            expenditure_status="unavailable",
                        )
                        raise
                    return result

                try:
                    response = await self._timed(deadline, invoke)
                    if type(response) is not ChatCompletionResponse:
                        raise ProviderProtocolError("gateway")
                except ProviderError as error:
                    classification = classify_failure(error)
                    reason = (
                        "provider_timeout"
                        if classification.category == "provider_timeout"
                        else "network_disconnection"
                        if classification.category == "provider_connection_error"
                        else "missing_usage"
                        if classification.category == "provider_invalid_request"
                        else "provider_error"
                    )
                    cleanup_cancelled, reconciled = await self._reconcile_uncertain(
                        accounting_authorization,
                        reason,
                        actual_attempt,
                        on_accounting_observation=on_accounting_observation,
                    )
                    await self._settle(permit, "failure", classification, primary=error)
                    if cleanup_cancelled:
                        raise asyncio.CancelledError from None
                    record(
                        AttemptRecord(
                            target.provider,
                            target.model,
                            sequence,
                            classification.category,
                            local > 1,
                            bool(records) and local == 1,
                            actual_attempt,
                        )
                    )
                    last_error = error
                    failed_providers.add(target.provider)
                    if accounting_authorization is not None and not reconciled:
                        raise ExecutionAccountingError from None
                    decision = evaluate_retry(
                        classification,
                        response_committed=self._committed(committed),
                        replay_permitted=self._replay_allowed(replay_permitted),
                    )
                    if not decision.eligible:
                        raise
                    if (
                        local < self._policy.retry.max_attempts
                        and len(records) < self._policy.max_total_attempts
                    ):
                        if await self._retry_wait(
                            classification, local, deadline, committed, replay_permitted
                        ):
                            continue
                    break
                except BaseException as error:
                    cleanup_cancelled, _ = await self._reconcile_uncertain(
                        accounting_authorization,
                        "cancellation"
                        if isinstance(error, asyncio.CancelledError)
                        else "provider_timeout"
                        if isinstance(error, ExecutionDeadlineError)
                        else "accounting_failure",
                        actual_attempt,
                        sequence=sequence,
                        target=target,
                        on_accounting_observation=on_accounting_observation,
                    )
                    await self._settle(permit, "abandon", primary=error)
                    if cleanup_cancelled and not isinstance(error, asyncio.CancelledError):
                        raise asyncio.CancelledError from None
                    if initiated:
                        record(
                            AttemptRecord(
                                target.provider,
                                target.model,
                                sequence,
                                "deadline_exceeded"
                                if isinstance(error, ExecutionDeadlineError)
                                else "abandoned",
                                local > 1,
                                bool(records) and local == 1,
                                actual_attempt,
                            )
                        )
                    raise
                else:
                    try:
                        await self._reconcile_success(
                            accounting_authorization,
                            response.usage,
                            actual_attempt,
                            on_accounting_observation,
                        )
                    except asyncio.CancelledError as cancellation:
                        await self._reconcile_uncertain(
                            accounting_authorization,
                            "cancellation",
                            actual_attempt,
                            on_accounting_observation=on_accounting_observation,
                        )
                        await self._settle(permit, "abandon", primary=cancellation)
                        raise
                    except BaseException as accounting_error:
                        cleanup_cancelled, _ = await self._reconcile_uncertain(
                            accounting_authorization,
                            "accounting_failure",
                            actual_attempt,
                            on_accounting_observation=on_accounting_observation,
                        )
                        await self._settle(permit, "abandon", primary=accounting_error)
                        if cleanup_cancelled:
                            raise asyncio.CancelledError from None
                        raise ExecutionAccountingError from None
                    expenditure_status, expenditure_cost = self._observe_usage_expenditure(
                        actual_attempt,
                        response.usage,
                        plan,
                        target,
                    )
                    self._metric_finish(
                        metric_token,
                        actual_attempt,
                        "success",
                        usage=response.usage,
                        expenditure_status=expenditure_status,
                        expenditure_cost=expenditure_cost,
                    )
                    metric_token = None
                    await self._settle(permit, "success")
                    record(
                        AttemptRecord(
                            target.provider,
                            target.model,
                            sequence,
                            "success",
                            local > 1,
                            bool(records) and local == 1,
                            actual_attempt,
                        )
                    )
                    self._remaining(deadline)
                    return ExecutionResult._from_executor_success(
                        team=team,
                        request_fingerprint=attempt_request_fingerprint,
                        target=target,
                        response=response,
                        attempts=tuple(records),
                        synthetic_failures=tuple(synthetic),
                    )
        if last_error is not None:
            raise last_error
        raise ExecutionUnavailableError(tuple(synthetic))

    def stream(
        self,
        request: ChatCompletionRequest,
        plan: RankedPlan,
        *,
        authorize: Callable[[ResolvedTarget, int], Awaitable[bool]],
        committed: Callable[[], bool],
        replay_permitted: bool | Callable[[], bool],
        team: AuthenticatedTeam | None = None,
        budget_identity: object | None = None,
        budget_required: bool = False,
        chaos: ChaosDirective | None = None,
        on_synthetic: Callable[[ChaosEvidence], None] | None = None,
    ) -> ExecutionStream:
        """Return an owned stream; its first yield ends transparent replay."""
        if (
            type(request) is not ChatCompletionRequest
            or not request.stream
            or not callable(authorize)
            or not callable(committed)
        ):
            raise ValueError("invalid streaming execution inputs")
        if type(replay_permitted) is not bool and not callable(replay_permitted):
            raise ValueError("replay_permitted must be boolean or callback")
        if on_synthetic is not None and not callable(on_synthetic):
            raise ValueError("chaos evidence observer must be callable")
        budget_identity = self._validate_budget_identity(team, budget_identity, budget_required)
        if self._accounting is not None and type(team) is not AuthenticatedTeam:
            raise ExecutionAccountingError
        return ExecutionStream(
            lambda records, synthetic: self._stream_events(
                request,
                plan,
                authorize,
                committed,
                replay_permitted,
                records,
                synthetic,
                chaos,
                on_synthetic,
                team,
                budget_identity,
            ),
            include_synthetic=True,
        )

    async def _stream_events(
        self,
        request: ChatCompletionRequest,
        plan: RankedPlan,
        authorize: Callable[[ResolvedTarget, int], Awaitable[bool]],
        committed: Callable[[], bool],
        replay_permitted: bool | Callable[[], bool],
        records: list[AttemptRecord],
        synthetic: list[ChaosEvidence],
        chaos: ChaosDirective | None,
        on_synthetic: Callable[[ChaosEvidence], None] | None,
        team: AuthenticatedTeam | None,
        budget_identity: BudgetLedgerIdentity | None,
    ) -> AsyncIterator[ChatCompletionChunk]:
        deadline = self._deadline()
        chaos = self._validated_chaos(chaos)
        provider_request = request
        expose_usage = self._accounting is None or bool(
            request.stream_options is not None and request.stream_options.include_usage
        )
        if self._accounting is not None and not expose_usage:
            provider_request = request.model_copy(
                update={"stream_options": StreamOptions(include_usage=True)}
            )
        candidates = await self._timed(deadline, lambda: self._candidates(provider_request, plan))
        if not candidates:
            raise ExecutionUnavailableError
        last_error: ProviderError | None = None
        failed_providers: set[str] = set()
        for target, adapter in candidates:
            if target.provider in failed_providers:
                continue
            if chaos is not None and target.provider == chaos.provider:
                self._remaining(deadline)
                if records and (
                    self._committed(committed) or not self._replay_allowed(replay_permitted)
                ):
                    if last_error is not None:
                        raise last_error
                    raise ExecutionUnavailableError(tuple(synthetic))
                self._record_synthetic(target.provider, synthetic, on_synthetic)
                self._remaining(deadline)
                failed_providers.add(target.provider)
                continue
            for local in range(1, self._policy.retry.max_attempts + 1):
                if records and (
                    self._committed(committed) or not self._replay_allowed(replay_permitted)
                ):
                    if last_error is not None:
                        raise last_error
                    raise ExecutionUnavailableError
                if len(records) >= self._policy.max_total_attempts:
                    if last_error is not None:
                        raise last_error
                    raise ExecutionUnavailableError
                sequence = len(records) + 1
                admission = await self._admit(
                    target,
                    deadline,
                    authorize,
                    sequence,
                    request=request,
                    team=team,
                    plan=plan,
                    committed=committed,
                    replay_permitted=replay_permitted,
                    budget_identity=budget_identity,
                )
                if admission is None:
                    break
                permit, accounting_authorization = admission
                await self._after_admission(
                    permit,
                    prior_attempt=bool(records),
                    committed=committed,
                    replay_permitted=replay_permitted,
                    last_error=last_error,
                    accounting_authorization=accounting_authorization,
                    target=target,
                    sequence=sequence,
                )
                chunks = None
                handed_off = False
                finished = False
                usage = None
                usage_count = 0
                invalid_usage = False
                close_attempted = False
                actual_attempt: ActualAttemptEvidence | None = None
                metric_token: object | None = None
                metric_outcome = "unknown"
                try:
                    chunks = adapter.stream(provider_request, model=target.model)

                    async def first_chunk(
                        chunks: AsyncIterator[ChatCompletionChunk] = chunks,
                        target: ResolvedTarget = target,
                        attempt_sequence: int = sequence,
                        retry_attempt: bool = local > 1,
                        fallback_attempt: bool = bool(records) and local == 1,
                        authorization: object | None = accounting_authorization,
                    ) -> ChatCompletionChunk:
                        nonlocal actual_attempt, metric_token
                        actual_attempt = ActualAttemptEvidence.new(
                            target=target,
                            sequence=attempt_sequence,
                            retry=retry_attempt,
                            fallback=fallback_attempt,
                            correlation=current_correlation(),
                            team=team,
                        )
                        if authorization is not None:
                            self._trace_accounting(
                                "authorized",
                                evidence=actual_attempt,
                                cost=authorization.record.request.amount,
                            )
                        metric_token = self._metric_begin(actual_attempt)
                        return await anext(chunks)

                    try:
                        first = await self._timed(deadline, first_chunk)
                    except StopAsyncIteration:
                        raise ProviderProtocolError("gateway") from None
                    if type(first) is not ChatCompletionChunk:
                        raise ProviderProtocolError("gateway")
                    chunk = first
                    while True:
                        if (
                            type(chunk) is ChatCompletionChunk
                            and chunk.choices
                            and (
                                bool(chunk.choices[0].delta.content)
                                or bool(chunk.choices[0].delta.tool_calls)
                            )
                        ):
                            self._metric_first_chunk(metric_token, actual_attempt)
                        if chunk.choices and chunk.choices[0].finish_reason is not None:
                            finished = True
                        if chunk.usage is not None:
                            usage_count += 1
                            if chunk.choices or not finished or usage_count != 1:
                                invalid_usage = True
                            else:
                                usage = chunk.usage
                        if chunk.choices or expose_usage:
                            handed_off = True
                            yield chunk
                        try:
                            chunk = await self._timed(deadline, lambda chunks=chunks: anext(chunks))
                        except StopAsyncIteration:
                            break
                        if type(chunk) is not ChatCompletionChunk or (finished and chunk.choices):
                            raise ProviderProtocolError("gateway")
                    if not finished:
                        raise ProviderProtocolError("gateway")
                    close_attempted = True
                    await self._close_stream(chunks)
                    expenditure_status, expenditure_cost = self._observe_usage_expenditure(
                        actual_attempt,
                        object() if invalid_usage else usage,
                        plan,
                        target,
                    )
                    self._metric_finish(
                        metric_token,
                        actual_attempt,
                        "success",
                        usage=object() if invalid_usage else usage,
                        expenditure_status=expenditure_status,
                        expenditure_cost=expenditure_cost,
                    )
                    metric_token = None
                    await self._reconcile_success(
                        accounting_authorization,
                        object() if invalid_usage else usage,
                        actual_attempt,
                    )
                    await self._settle(permit, "success")
                    records.append(
                        AttemptRecord(
                            target.provider,
                            target.model,
                            sequence,
                            "success",
                            local > 1,
                            bool(records) and local == 1,
                            actual_attempt,
                        )
                    )
                    metric_outcome = "success"
                    return
                except ProviderError as error:
                    cleanup_cancelled = False
                    if chunks is not None and not close_attempted:
                        cleanup_cancelled = await self._close_stream(chunks, primary=error)
                    classification = classify_failure(error)
                    self._metric_finish(
                        metric_token,
                        actual_attempt,
                        classification.category,
                        usage=None,
                        expenditure_status="unavailable",
                    )
                    metric_token = None
                    reason = (
                        "provider_timeout"
                        if isinstance(error, ProviderTimeoutError)
                        else "network_disconnection"
                        if isinstance(error, ProviderConnectionError)
                        else "provider_error"
                    )
                    reconciliation_cancelled, reconciled = await self._reconcile_uncertain(
                        accounting_authorization, reason, actual_attempt
                    )
                    await self._settle(permit, "failure", classification, primary=error)
                    records.append(
                        AttemptRecord(
                            target.provider,
                            target.model,
                            sequence,
                            classification.category,
                            local > 1,
                            bool(records) and local == 1,
                            actual_attempt,
                        )
                    )
                    last_error = error
                    failed_providers.add(target.provider)
                    if cleanup_cancelled or reconciliation_cancelled:
                        raise asyncio.CancelledError from None
                    if accounting_authorization is not None and not reconciled:
                        raise ExecutionAccountingError from None
                    if handed_off:
                        raise
                    decision = evaluate_retry(
                        classification,
                        response_committed=self._committed(committed),
                        replay_permitted=self._replay_allowed(replay_permitted),
                    )
                    if not decision.eligible:
                        raise
                    if (
                        local < self._policy.retry.max_attempts
                        and len(records) < self._policy.max_total_attempts
                    ):
                        if await self._retry_wait(
                            classification, local, deadline, committed, replay_permitted
                        ):
                            continue
                    break
                except BaseException as error:
                    metric_outcome = (
                        "cancelled"
                        if isinstance(error, (asyncio.CancelledError, GeneratorExit))
                        else "unknown"
                    )
                    cleanup_cancelled = False
                    if chunks is not None and not close_attempted:
                        cleanup_cancelled = await self._close_stream(chunks, primary=error)
                    self._metric_finish(
                        metric_token,
                        actual_attempt,
                        metric_outcome,
                        usage=None,
                        expenditure_status="unavailable",
                    )
                    metric_token = None
                    reason = (
                        "cancellation"
                        if isinstance(error, (asyncio.CancelledError, GeneratorExit))
                        else "provider_timeout"
                        if isinstance(error, ExecutionDeadlineError)
                        else "accounting_failure"
                    )
                    reconciliation_cancelled, _ = await self._reconcile_uncertain(
                        accounting_authorization, reason, actual_attempt
                    )
                    await self._settle(permit, "abandon", primary=error)
                    records.append(
                        AttemptRecord(
                            target.provider,
                            target.model,
                            sequence,
                            "deadline_exceeded"
                            if isinstance(error, ExecutionDeadlineError)
                            else "abandoned",
                            local > 1,
                            bool(records) and local == 1,
                            actual_attempt,
                        )
                    )
                    if cleanup_cancelled or reconciliation_cancelled:
                        raise asyncio.CancelledError from None
                    raise
                finally:
                    self._metric_finish(
                        metric_token,
                        actual_attempt,
                        metric_outcome,
                        usage=None,
                        expenditure_status="unavailable",
                    )
        if last_error is not None:
            raise last_error
        raise ExecutionUnavailableError(tuple(synthetic))
