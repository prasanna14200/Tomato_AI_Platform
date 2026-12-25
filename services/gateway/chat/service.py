"""Authenticated chat orchestration over static compatibility or trusted routing."""

import logging
from collections.abc import AsyncIterator, Callable
from decimal import Decimal

from services.gateway.api.schemas import (
    ChatCompletionChunk,
    ChatCompletionRequest,
    ChatCompletionResponse,
)
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.auth.repository import AuthRepository
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.chaos import ChaosDirective, ChaosEvidence
from services.gateway.routing.estimator import estimate_tokens
from services.gateway.routing.executor import AttemptRecord, ResilienceExecutor
from services.gateway.routing.policies import (
    RankedCandidate,
    RankedPlan,
    rank_cheapest,
    rank_fastest,
    rank_quality,
)
from services.gateway.routing.repository import RoutingPolicyRepository
from services.gateway.routing.router import CandidateDiscovery

from .errors import ChatConfigurationError, ChatRequestError
from .resolver import ModelResolver, ResolvedTarget

_logger = logging.getLogger("tomato.gateway")
ExecutionObserver = Callable[[tuple[AttemptRecord, ...], tuple[ChaosEvidence, ...]], None]


class ChatService:
    def __init__(
        self,
        registry: ProviderRegistry,
        resolver: ModelResolver,
        *,
        policies: RoutingPolicyRepository | None = None,
        discovery: CandidateDiscovery | None = None,
        executor: ResilienceExecutor | None = None,
        auth_repository: AuthRepository | None = None,
        strict_routing: bool = False,
    ) -> None:
        self._registry = registry
        self._resolver = resolver
        self._policies = policies
        self._discovery = discovery
        self._executor = executor
        self._auth_repository = auth_repository
        self._strict_routing = strict_routing
        if strict_routing and any(
            item is None for item in (policies, discovery, executor, auth_repository)
        ):
            raise ValueError("routed chat requires application-scoped dependencies")

    async def _plan(
        self, request: ChatCompletionRequest, team: AuthenticatedTeam
    ) -> tuple[ChatCompletionRequest, RankedPlan] | None:
        if not self._strict_routing:
            return None
        policy = await self._policies.get(team.team_id)
        if policy is None:
            raise ChatConfigurationError
        registered = {
            model: ResolvedTarget(provider, model)
            for provider in self._registry.names()
            for model in self._registry.get(provider).supported_models
        }
        pinned = registered.get(request.model) if request.model != "auto" else None
        execution_request = (
            request.model_copy(update={"model": "auto"})
            if request.model != "auto" and pinned is None
            else request
        )
        discovered = await self._discovery.plan_for(execution_request, team=team)
        if discovered.policy != policy:
            raise ChatConfigurationError
        estimate = estimate_tokens(execution_request)
        if pinned is not None:
            candidate = next(
                (item for item in discovered.candidates if item.target == pinned), None
            )
            if candidate is None:
                raise ChatConfigurationError
            # A pinned target needs no metric ranking; zero is an ordering placeholder.
            return execution_request, RankedPlan(
                discovered, estimate, (RankedCandidate(candidate, Decimal(0)),)
            )
        ranking = {
            "cheapest": rank_cheapest,
            "fastest": rank_fastest,
            "quality": rank_quality,
        }[policy.strategy]
        return execution_request, ranking(discovered, estimate)

    def _authorize_attempt(self, team: AuthenticatedTeam, plan: RankedPlan):
        allowed = {item.target for item in plan.candidates}
        expected = plan.discovery_plan.policy

        async def authorize(target: ResolvedTarget, _sequence: int) -> bool:
            current = await self._policies.get(team.team_id)
            record = await self._auth_repository.get_team(team.team_id)
            return (
                current == expected and record is not None and record.active and target in allowed
            )

        return authorize

    async def complete(
        self,
        request: ChatCompletionRequest,
        *,
        team: AuthenticatedTeam,
        chaos: ChaosDirective | None = None,
        committed: Callable[[], bool] | None = None,
        replay_permitted: bool | Callable[[], bool] = True,
        on_execution: ExecutionObserver | None = None,
        on_synthetic: Callable[[ChaosEvidence], None] | None = None,
        on_attempt: Callable[[AttemptRecord], None] | None = None,
    ) -> ChatCompletionResponse:
        if request.stream:
            raise ChatRequestError
        prepared = await self._plan(request, team)
        if prepared is not None:
            execution_request, plan = prepared
            result = await self._executor.complete(
                execution_request,
                plan,
                authorize=self._authorize_attempt(team, plan),
                committed=committed or (lambda: False),
                replay_permitted=replay_permitted,
                team=team,
                chaos=chaos,
                on_synthetic=on_synthetic,
                on_attempt=on_attempt,
            )
            if on_execution is not None:
                on_execution(result.attempts, result.synthetic_failures)
            return result.response
        if chaos is not None:
            raise ChatConfigurationError
        target = self._resolver.resolve(request, team=team)
        try:
            adapter = self._registry.get(target.provider)
        except LookupError:
            raise ChatConfigurationError from None
        adapter.validate_capabilities(request, model=target.model)
        return await adapter.complete(request, model=target.model)

    async def stream(
        self,
        request: ChatCompletionRequest,
        *,
        team: AuthenticatedTeam,
        chaos: ChaosDirective | None = None,
        committed: Callable[[], bool] | None = None,
        replay_permitted: bool | Callable[[], bool] = True,
        on_execution: ExecutionObserver | None = None,
        on_synthetic: Callable[[ChaosEvidence], None] | None = None,
    ) -> AsyncIterator[ChatCompletionChunk]:
        """Yield through the existing owned HTTP response and close upstream."""
        prepared = await self._plan(request, team)
        if prepared is not None:
            execution_request, plan = prepared
            upstream = self._executor.stream(
                execution_request,
                plan,
                authorize=self._authorize_attempt(team, plan),
                committed=committed or (lambda: False),
                replay_permitted=replay_permitted,
                team=team,
                chaos=chaos,
                on_synthetic=on_synthetic,
            )
        else:
            if chaos is not None:
                raise ChatConfigurationError
            target = self._resolver.resolve(request, team=team)
            try:
                adapter = self._registry.get(target.provider)
            except LookupError:
                raise ChatConfigurationError from None
            adapter.validate_capabilities(request, model=target.model)
            upstream = adapter.stream(request, model=target.model)
        try:
            async for chunk in upstream:
                yield chunk
        except BaseException:
            try:
                await upstream.aclose()
            except Exception:
                _logger.error("Streaming cleanup failed; internal_error")
            raise
        else:
            await upstream.aclose()
        finally:
            if prepared is not None and on_execution is not None:
                on_execution(upstream.attempts, upstream.synthetic_failures)
