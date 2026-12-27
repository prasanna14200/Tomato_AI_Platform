"""Restricted, environment-gated organizer evaluation hooks."""

import asyncio
import hmac
import json
import logging
import math
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Annotated, Literal
from uuid import uuid4

import anyio
import httpx
from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, ConfigDict, Field, SecretStr, field_validator
from starlette.types import Receive, Scope, Send

from services.evaluation.contracts import EvaluationRunConfig, RunId
from services.evaluation.datasets import load_dataset_bytes, load_dataset_file
from services.evaluation.integration import adapt_run_result
from services.evaluation.persistence import (
    EvaluationPersistenceError,
    EvaluationPersistenceStore,
    PersistedEvaluationCase,
    PersistedEvaluationRun,
)
from services.evaluation.runner import (
    EvaluationRunCancelled,
    EvaluationRunner,
)
from services.gateway.accounting.budget import BudgetContractError, BudgetReservationService
from services.gateway.auth.dependencies import get_authenticated_team
from services.gateway.auth.errors import AuthenticationUnavailableError, DuplicateRecordError
from services.gateway.auth.models import AuthenticatedTeam, IssuedAPIKey, Team, validate_identifier
from services.gateway.auth.repository import AuthRepository
from services.gateway.auth.service import AuthService
from services.gateway.chat.errors import ChatConfigurationError
from services.gateway.chat.resolver import ModelResolver, ResolvedTarget
from services.gateway.guardrails.cache_identity import PromptIdentity
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.models import RoutingPolicy
from services.gateway.routing.repository import RoutingPolicyRepository
from shared.redis.errors import RedisInfrastructureError

_logger = logging.getLogger("tomato.gateway")
router = APIRouter()
_MAX_BUDGET = Decimal("1000000.00")
_MAX_BUDGET_MINOR = 100_000_000
_BUDGET_UNITS_PER_MINOR = 10**22
_MAX_TEAM_ATTEMPTS = 5


class EvaluationTeamRequest(BaseModel):
    """Proposed bounded organizer input contract; omitted fields use local defaults."""

    model_config = ConfigDict(extra="forbid", strict=True)

    rpm: int = Field(default=60, ge=1, le=10000)
    budget_inr: Decimal = Decimal("1000.00")
    blocked_topics: list[str] = Field(default_factory=list, max_length=32)

    @field_validator("budget_inr", mode="before")
    @classmethod
    def validate_budget(cls, value: object) -> Decimal:
        if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
            raise ValueError("budget_inr must be a non-negative decimal amount")
        if isinstance(value, float) and not math.isfinite(value):
            raise ValueError("budget_inr must be finite")
        try:
            amount = Decimal(str(value))
        except InvalidOperation:
            raise ValueError("budget_inr must be decimal") from None
        if not amount.is_finite() or amount < 0 or amount > _MAX_BUDGET:
            raise ValueError("budget_inr is out of range")
        if amount * 100 != (amount * 100).to_integral_value():
            raise ValueError("budget_inr supports at most two decimal places")
        return amount

    @field_validator("blocked_topics")
    @classmethod
    def validate_topics(cls, topics: list[str]) -> list[str]:
        if any(not topic.strip() or len(topic) > 100 for topic in topics):
            raise ValueError("blocked topics must be 1-100 nonblank characters")
        return topics


@dataclass(frozen=True, slots=True)
class EvaluationPolicy:
    rpm: int
    budget_minor: int
    blocked_topics: tuple[str, ...]
    policy_version: int = 1

    def __post_init__(self) -> None:
        if (
            type(self.rpm) is not int
            or not 1 <= self.rpm <= 10_000
            or type(self.budget_minor) is not int
            or not 0 <= self.budget_minor <= _MAX_BUDGET_MINOR
            or type(self.blocked_topics) is not tuple
            or len(self.blocked_topics) > 32
            or any(
                type(topic) is not str or not topic.strip() or len(topic) > 100
                for topic in self.blocked_topics
            )
            or type(self.policy_version) is not int
            or self.policy_version != 1
        ):
            raise ValueError("invalid evaluation policy")

    @classmethod
    def from_request(cls, request: EvaluationTeamRequest) -> "EvaluationPolicy":
        if type(request) is not EvaluationTeamRequest:
            raise ValueError("invalid evaluation request")
        return cls(
            rpm=request.rpm,
            budget_minor=int(request.budget_inr * 100),
            blocked_topics=tuple(request.blocked_topics),
        )


class EvaluationPolicyStore:
    """Application-local policy records; no enforcement or durability yet."""

    def __init__(self) -> None:
        self._policies: dict[str, EvaluationPolicy] = {}

    def store(self, team_id: str, policy: EvaluationPolicy) -> None:
        try:
            validate_identifier(team_id)
        except ValueError:
            raise ValueError("invalid evaluation team identity") from None
        if type(policy) is not EvaluationPolicy:
            raise ValueError("invalid evaluation policy")
        if team_id in self._policies:
            raise ValueError("evaluation policy already exists")
        self._policies[team_id] = policy

    def get(self, team_id: str) -> EvaluationPolicy | None:
        return self._policies.get(team_id)

    def remove(self, team_id: str) -> None:
        self._policies.pop(team_id, None)


class EvaluationRunRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    dataset: dict[str, object] | None = None
    dataset_path: str | None = Field(default=None, max_length=4096)
    requested_target: dict[str, str] | None = None
    requested_prompt: dict[str, str] | None = None
    concurrency: int = Field(default=1, ge=1, le=2)
    case_deadline_seconds: int = Field(default=60, ge=1, le=300)
    run_deadline_seconds: int = Field(default=1800, ge=1, le=3600)
    cache_mode: Literal["unknown", "normal", "evaluation_bypass"] = "unknown"

    @field_validator("dataset")
    @classmethod
    def validate_dataset(cls, value: dict[str, object] | None) -> dict[str, object] | None:
        if value is not None and len(value) > 16_384:
            raise ValueError("dataset payload is too large")
        return value

    @field_validator("requested_target")
    @classmethod
    def validate_target(cls, value: dict[str, str] | None) -> dict[str, str] | None:
        if value is not None and set(value) != {"provider", "model"}:
            raise ValueError("invalid target")
        return value

    @field_validator("requested_prompt")
    @classmethod
    def validate_prompt(cls, value: dict[str, str] | None) -> dict[str, str] | None:
        if value is not None and set(value) != {"prompt_id", "version"}:
            raise ValueError("invalid prompt")
        return value


@dataclass(frozen=True, slots=True)
class EvaluationActiveRun:
    team_id: str
    task: asyncio.Task


class EvaluationRunRegistry:
    """Bounded process-local ownership for active evaluation tasks."""

    def __init__(self, limit: int = 64) -> None:
        if type(limit) is not int or not 1 <= limit <= 64:
            raise ValueError("invalid active run limit")
        self._limit = limit
        self._runs: dict[str, EvaluationActiveRun] = {}

    def register(self, run_id: str, team_id: str, task: asyncio.Task) -> bool:
        if run_id in self._runs:
            return False
        if len(self._runs) >= self._limit:
            return False
        self._runs[run_id] = EvaluationActiveRun(team_id, task)
        return True

    def get(self, team_id: str, run_id: str) -> asyncio.Task | None:
        record = self._runs.get(run_id)
        if record is None or record.team_id != team_id:
            return None
        return record.task

    def remove(self, team_id: str, run_id: str) -> bool:
        record = self._runs.get(run_id)
        if record is None or record.team_id != team_id:
            return False
        del self._runs[run_id]
        return True

    async def cancel(self, team_id: str, run_id: str) -> bool:
        task = self.get(team_id, run_id)
        if task is None:
            return False
        if not task.done():
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, EvaluationRunCancelled):
                pass
        self.remove(team_id, run_id)
        return True

    async def shutdown(self) -> None:
        tasks = tuple(record.task for record in tuple(self._runs.values()))
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._runs.clear()


async def _compensate_incomplete_team(
    team_id: str,
    issued: IssuedAPIKey | None,
    repository: AuthRepository,
    resolver: ModelResolver,
    policies: EvaluationPolicyStore,
    routing: RoutingPolicyRepository | None = None,
    budget_initialization_attempted: bool = False,
) -> None:
    """Bound compensation; never replace the original failure or cancellation."""
    with anyio.CancelScope(shield=True):
        disabled = False
        try:
            async with asyncio.timeout(5):
                await repository.disable_team(team_id)
            disabled = True
        except BaseException:
            _logger.error("Evaluation team disable failed; internal_error")
        if not disabled and issued is not None:
            try:
                async with asyncio.timeout(5):
                    await repository.revoke_key(issued.record.key_id, datetime.now(UTC))
            except BaseException:
                _logger.error("Evaluation key revocation failed; internal_error")
        for cleanup in (resolver.remove_evaluation_default, policies.remove):
            try:
                cleanup(team_id)
            except Exception:
                _logger.error("Evaluation provisioning rollback failed; internal_error")
        if routing is not None:
            try:
                async with asyncio.timeout(5):
                    await routing.remove(team_id)
            except BaseException:
                _logger.error("Evaluation routing rollback failed; internal_error")
        if budget_initialization_attempted:
            _logger.error(
                "Evaluation budget state retained after incomplete provisioning; "
                "reconciliation_required"
            )


class EvaluationCredentialResponse(JSONResponse):
    """Compensate if ASGI cannot accept the credential response body."""

    def __init__(self, *, on_abort: Callable[[], Awaitable[None]], **kwargs) -> None:
        super().__init__(**kwargs)
        self._on_abort = on_abort

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await super().__call__(scope, receive, send)
        except BaseException:
            await self._on_abort()
            raise


@router.post("/api/eval/team")
async def create_evaluation_team(
    payload: EvaluationTeamRequest, http_request: Request
) -> JSONResponse:
    state = http_request.app.state
    configured_admin_key = getattr(state, "admin_api_key", None)
    authorization = http_request.headers.get("authorization", "")
    scheme, separator, supplied_key = authorization.partition(" ")
    if (
        not isinstance(configured_admin_key, SecretStr)
        or not configured_admin_key.get_secret_value().strip()
        or not separator
        or scheme.casefold() != "bearer"
        or not supplied_key
        or supplied_key != supplied_key.strip()
        or " " in supplied_key
        or not hmac.compare_digest(
            supplied_key.encode("utf-8"),
            configured_admin_key.get_secret_value().encode("utf-8"),
        )
    ):
        return JSONResponse(
            status_code=401,
            content={"error": "unauthorized"},
            headers={"Cache-Control": "no-store", "WWW-Authenticate": "Bearer"},
        )
    repository = getattr(state, "auth_repository", None)
    service = getattr(state, "auth_service", None)
    registry = getattr(state, "provider_registry", None)
    resolver = getattr(state, "model_resolver", None)
    target = getattr(state, "eval_default_target", None)
    policies = getattr(state, "eval_policy_store", None)
    routing = getattr(state, "routing_repository", None)
    budget_service = getattr(state, "budget_reservation_service", None)
    routing_policy = getattr(state, "evaluation_routing_policy", None)
    if routing_policy is None and not getattr(state, "legacy_eval_compat", False):
        raise ChatConfigurationError
    if not (
        isinstance(repository, AuthRepository)
        and isinstance(service, AuthService)
        and isinstance(registry, ProviderRegistry)
        and isinstance(resolver, ModelResolver)
        and isinstance(target, ResolvedTarget)
        and isinstance(policies, EvaluationPolicyStore)
        and type(budget_service) is BudgetReservationService
    ):
        raise ChatConfigurationError
    if routing_policy is not None and (
        not isinstance(routing, RoutingPolicyRepository)
        or type(routing_policy) is not RoutingPolicy
    ):
        raise ChatConfigurationError
    try:
        adapter = registry.get(target.provider)
        if target.model not in adapter.supported_models:
            raise LookupError
    except LookupError:
        raise ChatConfigurationError from None

    policy = EvaluationPolicy.from_request(payload)
    team_id = None
    issued = None
    routing_cleanup_needed = False
    budget_initialization_attempted = False

    async def rollback() -> None:
        if team_id is not None:
            await _compensate_incomplete_team(
                team_id,
                issued,
                repository,
                resolver,
                policies,
                routing if routing_cleanup_needed else None,
                budget_initialization_attempted,
            )

    try:
        for _ in range(_MAX_TEAM_ATTEMPTS):
            team_id = f"eval_{uuid4().hex}"
            try:
                await repository.create_team(Team(team_id, "Evaluation team"))
            except DuplicateRecordError:
                team_id = None  # Never compensate a pre-existing team.
                continue
            except Exception:
                raise ChatConfigurationError from None
            break
        if team_id is None:
            raise ChatConfigurationError
        policies.store(team_id, policy)
        resolver.register_evaluation_default(team_id, target)
        if routing_policy is not None:
            if await routing.get(team_id) is not None:
                raise ChatConfigurationError
            routing_cleanup_needed = True  # Also compensate if set persists before raising.
            await routing.set(team_id, routing_policy)
        budget_initialization_attempted = True
        await budget_service.initialize_new(
            team_id,
            policy.budget_minor * _BUDGET_UNITS_PER_MINOR,
            provisioning_authorized=True,
        )
        issued = await service.issue_key(team_id)
        response = EvaluationCredentialResponse(
            status_code=200,
            content={"api_key": issued.reveal_for_delivery()},
            headers={"Cache-Control": "no-store"},
            on_abort=rollback,
        )
        return response
    except BaseException as exc:
        await rollback()
        if isinstance(exc, (AuthenticationUnavailableError, BudgetContractError)):
            raise ChatConfigurationError from None
        if isinstance(exc, RedisInfrastructureError):
            raise ChatConfigurationError from None
        raise


@router.get("/api/eval/providers")
async def list_evaluation_providers(http_request: Request) -> dict[str, list[str]]:
    registry = getattr(http_request.app.state, "provider_registry", None)
    if not isinstance(registry, ProviderRegistry):
        raise ChatConfigurationError
    return {"providers": list(registry.names())}


class EvaluationRunResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    run_id: str
    status: str


def _safe_evaluation_error(status: int, code: str) -> JSONResponse:
    return JSONResponse(
        status_code=status,
        content={
            "error": {
                "message": "Evaluation run operation unavailable.",
                "type": "invalid_request_error" if status == 404 else "service_unavailable",
                "code": code,
            }
        },
        headers={"Cache-Control": "no-store"},
    )


async def _execute_evaluation_run(
    app,
    team_id: str,
    config: EvaluationRunConfig,
    dataset,
    credential: SecretStr,
    store: EvaluationPersistenceStore,
    registry: EvaluationRunRegistry,
) -> None:
    runner = EvaluationRunner(
        config,
        dataset,
        gateway_origin="http://127.0.0.1:8080",
        credential=credential,
        allow_insecure_local_origin=True,
        transport=httpx.ASGITransport(app=app),
    )
    try:
        run_result = await runner.run()
    except EvaluationRunCancelled as cancellation:
        run_result = cancellation.partial_result
    try:
        results, summary = adapt_run_result(config, dataset, run_result)
        persisted_cases = []
        for order, (case_result, case_execution) in enumerate(
            zip(results, run_result.cases, strict=True),
            1,
        ):
            receipt = case_execution.record.receipt
            financial_status = receipt.financial.status if receipt is not None else "unknown"
            persisted_cases.append(PersistedEvaluationCase(order, case_result, financial_status))
        persisted = PersistedEvaluationRun(
            config.run_id,
            dataset.dataset_id,
            dataset.version,
            dataset.digest,
            run_result.status,
            config.cache_mode,
            tuple(persisted_cases),
            team_id,
            summary,
        )
        await asyncio.to_thread(store.save_run, team_id, persisted, summary)
    except asyncio.CancelledError:
        return
    except BaseException:
        _logger.error("Evaluation run persistence failed; internal_error")
    finally:
        registry.remove(team_id, config.run_id.value)


@router.post("/api/eval/runs", response_model=EvaluationRunResponse)
async def create_evaluation_run(
    payload: EvaluationRunRequest,
    http_request: Request,
    team: Annotated[AuthenticatedTeam, Depends(get_authenticated_team)],
) -> Response:
    state = http_request.app.state
    eval_store = getattr(state, "eval_policy_store", None)
    if (
        not getattr(state, "enable_eval_hooks", False)
        or not isinstance(eval_store, EvaluationPolicyStore)
        or eval_store.get(team.team_id) is None
    ):
        return _safe_evaluation_error(403, "evaluation_forbidden")
    store = getattr(state, "evaluation_store", None)
    registry = getattr(state, "evaluation_runs", None)
    if not isinstance(store, EvaluationPersistenceStore) or not isinstance(
        registry, EvaluationRunRegistry
    ):
        return _safe_evaluation_error(503, "evaluation_unavailable")
    if (payload.dataset is None) == (payload.dataset_path is None):
        return _safe_evaluation_error(400, "invalid_evaluation_run")
    try:
        dataset = (
            load_dataset_bytes(
                json.dumps(
                    payload.dataset,
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=True,
                ).encode("utf-8")
            )
            if payload.dataset is not None
            else load_dataset_file(payload.dataset_path)
        )
    except BaseException:
        return _safe_evaluation_error(400, "invalid_evaluation_dataset")
    requested_target = None
    if payload.requested_target is not None:
        try:
            requested_target = ResolvedTarget(
                payload.requested_target["provider"],
                payload.requested_target["model"],
            )
        except (KeyError, ValueError, TypeError):
            return _safe_evaluation_error(400, "invalid_evaluation_run")
    requested_prompt = None
    if payload.requested_prompt is not None:
        try:
            requested_prompt = PromptIdentity(
                payload.requested_prompt["prompt_id"],
                payload.requested_prompt["version"],
            )
        except (KeyError, ValueError, TypeError):
            return _safe_evaluation_error(400, "invalid_evaluation_run")
    authorization = http_request.headers.getlist("authorization")
    if len(authorization) != 1:
        return _safe_evaluation_error(401, "evaluation_forbidden")
    parts = authorization[0].strip().split(" ")
    if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1]:
        return _safe_evaluation_error(401, "evaluation_forbidden")
    run_id = RunId.new()
    try:
        config = EvaluationRunConfig(
            run_id,
            team,
            dataset.dataset_id,
            dataset.version,
            dataset.digest,
            requested_target=requested_target,
            requested_prompt=requested_prompt,
            concurrency=payload.concurrency,
            case_deadline_seconds=payload.case_deadline_seconds,
            run_deadline_seconds=payload.run_deadline_seconds,
            cache_mode=payload.cache_mode,
        )
    except BaseException:
        return _safe_evaluation_error(400, "invalid_evaluation_run")
    task = asyncio.create_task(
        _execute_evaluation_run(
            http_request.app,
            team.team_id,
            config,
            dataset,
            SecretStr(parts[1]),
            store,
            registry,
        ),
        name=f"evaluation-run-{run_id.value}",
    )
    if not registry.register(run_id.value, team.team_id, task):
        task.cancel()
        return _safe_evaluation_error(503, "evaluation_capacity")
    return JSONResponse(
        status_code=202,
        content={"run_id": run_id.value, "status": "running"},
        headers={"Cache-Control": "no-store"},
    )


@router.get("/api/eval/runs/{run_id}")
async def get_evaluation_run(
    run_id: str,
    http_request: Request,
    team: Annotated[AuthenticatedTeam, Depends(get_authenticated_team)],
) -> Response:
    store = getattr(http_request.app.state, "evaluation_store", None)
    if not isinstance(store, EvaluationPersistenceStore):
        return _safe_evaluation_error(503, "evaluation_unavailable")
    try:
        trusted_run_id = RunId(run_id)
        persisted = await asyncio.to_thread(store.get_run, team.team_id, trusted_run_id)
    except EvaluationPersistenceError as error:
        if error.reason == "not_found":
            return _safe_evaluation_error(404, "evaluation_run_not_found")
        return _safe_evaluation_error(503, "evaluation_unavailable")
    except BaseException:
        return _safe_evaluation_error(404, "evaluation_run_not_found")
    summary = persisted.summary
    content: dict[str, object] = {
        "run_id": persisted.run_id.value,
        "dataset_id": persisted.dataset_id.value,
        "dataset_version": persisted.dataset_version.value,
        "status": persisted.status,
        "case_count": len(persisted.cases),
    }
    if summary is not None:
        content["summary"] = {
            "scheduled_cases": summary.scheduled_cases,
            "executed_cases": summary.executed_cases,
            "passed_cases": summary.passed_cases,
            "failed_cases": summary.failed_cases,
            "infrastructure_errors": summary.infrastructure_errors,
            "evaluation_errors": summary.evaluation_errors,
            "cancelled_cases": summary.cancelled_cases,
            "not_executed_cases": summary.not_executed_cases,
            "pass_rate_basis_points": summary.pass_rate_basis_points,
            "p50_request_latency_ms": summary.p50_request_latency_ms,
            "p95_request_latency_ms": summary.p95_request_latency_ms,
            "financial_evidence_complete": summary.financial_evidence_complete,
            "confirmed_settled_expenditure_units": summary.confirmed_settled_expenditure_units,
            "settled_expenditure_units": summary.settled_expenditure_units,
            "confirmed_pending_liability_units": summary.confirmed_pending_liability_units,
            "pending_liability_units": summary.pending_liability_units,
            "mixed_configuration_revisions": summary.mixed_configuration_revisions,
            "homogeneous_benchmark": summary.homogeneous_benchmark,
        }
    content["cases"] = [
        {
            "case_id": item.result.case_id.value,
            "evaluator": {
                "id": item.result.evaluator_id.value,
                "version": item.result.evaluator_version.value,
            },
            "outcome": item.result.outcome.value,
            "score_basis_points": item.result.score_basis_points,
            "failure_category": item.result.failure_category,
            "financial_status": item.financial_status,
            "metrics": (
                {
                    "request_duration_ms": item.result.metrics.request_duration_ms,
                    "input_tokens": item.result.metrics.input_tokens,
                    "output_tokens": item.result.metrics.output_tokens,
                    "total_tokens": item.result.metrics.total_tokens,
                    "actual_attempt_count": item.result.metrics.actual_attempt_count,
                    "retry_count": item.result.metrics.retry_count,
                    "fallback_count": item.result.metrics.fallback_count,
                    "settled_expenditure_units": item.result.metrics.settled_expenditure_units,
                    "pending_liability_units": item.result.metrics.pending_liability_units,
                    "usage_provenance": item.result.metrics.usage_provenance,
                }
                if item.result.metrics is not None
                else None
            ),
            "evidence": (
                {
                    "actual_successful_target": (
                        {
                            "provider": item.result.evidence.actual_successful_target.provider,
                            "model": item.result.evidence.actual_successful_target.model,
                        }
                        if item.result.evidence.actual_successful_target is not None
                        else None
                    ),
                    "attempts": (
                        [
                            {
                                "provider": attempt.target.provider,
                                "model": attempt.target.model,
                                "sequence": attempt.sequence,
                                "retry": attempt.retry,
                                "fallback": attempt.fallback,
                            }
                            for attempt in item.result.evidence.attempts
                        ]
                        if item.result.evidence.attempts is not None
                        else None
                    ),
                    "prompt": (
                        {
                            "prompt_id": item.result.evidence.resolved_prompt.prompt_id,
                            "version": item.result.evidence.resolved_prompt.version,
                        }
                        if item.result.evidence.resolved_prompt is not None
                        else None
                    ),
                    "request_id": (
                        item.result.evidence.request_id.value
                        if item.result.evidence.request_id is not None
                        else None
                    ),
                    "trace_id": (
                        item.result.evidence.trace_id.value
                        if item.result.evidence.trace_id is not None
                        else None
                    ),
                }
                if item.result.evidence is not None
                else None
            ),
        }
        for item in persisted.cases
    ]
    return JSONResponse(
        status_code=200,
        content=content,
        headers={"Cache-Control": "no-store"},
    )


@router.post("/api/eval/runs/{run_id}/cancel")
async def cancel_evaluation_run(
    run_id: str,
    http_request: Request,
    team: Annotated[AuthenticatedTeam, Depends(get_authenticated_team)],
) -> Response:
    registry = getattr(http_request.app.state, "evaluation_runs", None)
    store = getattr(http_request.app.state, "evaluation_store", None)
    if not isinstance(registry, EvaluationRunRegistry) or not isinstance(
        store, EvaluationPersistenceStore
    ):
        return _safe_evaluation_error(503, "evaluation_unavailable")
    try:
        trusted_run_id = RunId(run_id)
    except BaseException:
        return _safe_evaluation_error(404, "evaluation_run_not_found")
    active = registry.get(team.team_id, trusted_run_id.value)
    if active is None:
        try:
            persisted = await asyncio.to_thread(store.get_run, team.team_id, trusted_run_id)
        except BaseException:
            return _safe_evaluation_error(404, "evaluation_run_not_found")
        if persisted.status == "cancelled":
            return JSONResponse(
                status_code=200,
                content={"run_id": run_id, "status": "cancelled"},
                headers={"Cache-Control": "no-store"},
            )
        return _safe_evaluation_error(409, "evaluation_run_not_active")
    await registry.cancel(team.team_id, trusted_run_id.value)
    return JSONResponse(
        status_code=200,
        content={"run_id": run_id, "status": "cancelled"},
        headers={"Cache-Control": "no-store"},
    )
