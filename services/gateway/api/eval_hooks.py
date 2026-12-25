"""Restricted, environment-gated organizer evaluation hooks."""

import asyncio
import logging
import math
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from uuid import uuid4

import anyio
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, field_validator
from starlette.types import Receive, Scope, Send

from services.gateway.accounting.budget import BudgetContractError, BudgetReservationService
from services.gateway.auth.errors import AuthenticationUnavailableError, DuplicateRecordError
from services.gateway.auth.models import IssuedAPIKey, Team, validate_identifier
from services.gateway.auth.repository import AuthRepository
from services.gateway.auth.service import AuthService
from services.gateway.chat.errors import ChatConfigurationError
from services.gateway.chat.resolver import ModelResolver, ResolvedTarget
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
