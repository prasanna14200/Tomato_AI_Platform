"""Authenticated chat orchestration over static compatibility or trusted routing."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime
from decimal import Decimal
from typing import TYPE_CHECKING

from services.evaluation.receipts import (
    AccountingObservation,
    AuthorizedEvaluationRequest,
)
from services.gateway.api.schemas import (
    ChatCompletionChunk,
    ChatCompletionRequest,
    ChatCompletionResponse,
)
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.auth.repository import AuthRepository
from services.gateway.chat.control_plane import (
    ControlPlaneRequestContext,
    ControlPlaneRequestError,
    GatewayControlPlane,
)
from services.gateway.guardrails.cache_eligibility import (
    CacheEligibilityError,
    CacheReuseAssessment,
    evaluate_cache_bypass,
    evaluate_cache_request,
    evaluate_cache_response,
    reprotect_cache_candidate,
    store_cache_population,
)
from services.gateway.guardrails.cache_storage import CacheReadOutcome, CacheWriteOutcome
from services.gateway.guardrails.input import evaluate_input_guardrails
from services.gateway.guardrails.integration import GuardrailGatewayIntegration
from services.gateway.guardrails.output import protect_response
from services.gateway.guardrails.pii import StaticPIIProtectionPolicyResolver, protect_request
from services.gateway.guardrails.policy import StaticGuardrailPolicyResolver
from services.gateway.guardrails.streaming_compatibility import evaluate_streaming_compatibility
from services.gateway.observability.attempts import ActualAttemptEvidence
from services.gateway.observability.correlation import current_correlation
from services.gateway.observability.decision_metrics import DecisionMetrics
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

from .errors import (
    ChatConfigurationError,
    ChatRequestError,
    GuardrailBlockedInputError,
    GuardrailPolicyFailureError,
    InputPIIRejectedError,
    OutputPIIRejectedError,
    StreamingProtectionUnsupportedError,
)
from .resolver import ModelResolver, ResolvedTarget

_logger = logging.getLogger("tomato.gateway")
ExecutionObserver = Callable[[tuple[AttemptRecord, ...], tuple[ChaosEvidence, ...]], None]

if TYPE_CHECKING:
    from services.gateway.observability.queue import BoundedTraceQueue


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
        control_plane: GatewayControlPlane | None = None,
        guardrail_integration: GuardrailGatewayIntegration | None = None,
        decision_metrics: DecisionMetrics | None = None,
        trace_queue: BoundedTraceQueue | None = None,
    ) -> None:
        self._registry = registry
        self._resolver = resolver
        self._policies = policies
        self._discovery = discovery
        self._executor = executor
        self._auth_repository = auth_repository
        self._strict_routing = strict_routing
        if control_plane is not None and type(control_plane) is not GatewayControlPlane:
            raise ValueError("invalid control-plane integration")
        self._control_plane = control_plane
        self._guardrail_integration = guardrail_integration
        if decision_metrics is not None and type(decision_metrics) is not DecisionMetrics:
            raise ValueError("invalid decision metrics")
        self._decision_metrics = decision_metrics
        if trace_queue is not None:
            from services.gateway.observability.queue import BoundedTraceQueue

            if type(trace_queue) is not BoundedTraceQueue:
                raise ValueError("invalid request trace queue")
        self._trace_queue = trace_queue
        if strict_routing and any(
            item is None for item in (policies, discovery, executor, auth_repository)
        ):
            raise ValueError("routed chat requires application-scoped dependencies")
        if guardrail_integration is not None:
            if not isinstance(guardrail_integration, GuardrailGatewayIntegration):
                raise ValueError("invalid guardrail integration")

    async def _observe_cache(self, kind: str, operation: Callable[[], Awaitable[object]]):
        metrics = getattr(self, "_decision_metrics", None)
        return await (metrics.run_cache(kind, operation) if metrics is not None else operation())

    async def _observe_guardrail(self, kind: str, operation: Callable[[], Awaitable[object]]):
        metrics = getattr(self, "_decision_metrics", None)
        return await (
            metrics.run_guardrail(kind, operation) if metrics is not None else operation()
        )

    def _cache_bypass(self) -> None:
        if getattr(self, "_decision_metrics", None) is not None:
            try:
                self._decision_metrics.bypass_cache()
            except Exception:
                _logger.error("Cache telemetry failed; internal_error")

    def _guardrail_bypass(self, kind: str) -> None:
        if getattr(self, "_decision_metrics", None) is not None:
            try:
                self._decision_metrics.bypass_guardrail(kind)
            except Exception:
                _logger.error("Guardrail telemetry failed; internal_error")

    async def _prepare_effective_request(
        self,
        request: ChatCompletionRequest,
        team: AuthenticatedTeam,
    ) -> tuple[ChatCompletionRequest, object, object, object, object]:
        integration = self._guardrail_integration
        if integration is None:
            self._guardrail_bypass("input_topic")
            self._guardrail_bypass("input_pii")
            return request, None, None, None, None

        try:
            guardrail_policy = await integration.guardrail_resolver.resolve(team.team_id)
        except asyncio.CancelledError:
            raise
        except BaseException:
            raise GuardrailPolicyFailureError from None
        if guardrail_policy is None:
            raise GuardrailPolicyFailureError
        try:
            guardrail_policy.__post_init__()
        except BaseException:
            raise GuardrailPolicyFailureError from None
        if guardrail_policy.team_id != team.team_id:
            raise GuardrailPolicyFailureError

        try:
            guardrail_decision = await self._observe_guardrail(
                "input_topic",
                lambda: evaluate_input_guardrails(
                    team=team,
                    request=request,
                    resolver=StaticGuardrailPolicyResolver({team.team_id: guardrail_policy}),
                ),
            )
        except asyncio.CancelledError:
            raise
        except BaseException:
            raise GuardrailPolicyFailureError from None
        if not guardrail_decision.allowed:
            raise GuardrailBlockedInputError
        if guardrail_decision.reason not in {"allowed", "blocked_topic"}:
            raise GuardrailPolicyFailureError

        try:
            input_pii_policy = await integration.input_pii_resolver.resolve(team.team_id)
        except asyncio.CancelledError:
            raise
        except BaseException:
            raise GuardrailPolicyFailureError from None
        if input_pii_policy is None:
            raise GuardrailPolicyFailureError
        try:
            input_pii_policy.__post_init__()
        except BaseException:
            raise GuardrailPolicyFailureError from None
        if input_pii_policy.team_id != team.team_id:
            raise GuardrailPolicyFailureError

        try:
            pii_result = await self._observe_guardrail(
                "input_pii",
                lambda: protect_request(
                    team=team,
                    request=request,
                    resolver=StaticPIIProtectionPolicyResolver({team.team_id: input_pii_policy}),
                ),
            )
        except asyncio.CancelledError:
            raise
        except BaseException:
            raise GuardrailPolicyFailureError from None
        if pii_result.status == "rejected":
            raise InputPIIRejectedError
        if pii_result.status == "required_failure":
            if pii_result.reason in {
                "missing_policy",
                "invalid_policy",
                "unavailable_policy",
                "cross_team_policy",
            }:
                raise GuardrailPolicyFailureError
            raise InputPIIRejectedError
        if pii_result.status not in {"clean", "masked"}:
            raise GuardrailPolicyFailureError
        effective = pii_result.protected_request
        if type(effective) is not ChatCompletionRequest:
            raise GuardrailPolicyFailureError

        try:
            output_policy = await integration.output_pii_resolver.resolve(team.team_id)
        except asyncio.CancelledError:
            raise
        except BaseException:
            raise GuardrailPolicyFailureError from None
        if output_policy is None:
            raise GuardrailPolicyFailureError
        try:
            output_policy.__post_init__()
        except BaseException:
            raise GuardrailPolicyFailureError from None
        if output_policy.team_id != team.team_id:
            raise GuardrailPolicyFailureError
        return effective, guardrail_decision, pii_result, output_policy, guardrail_policy

    async def _plan(
        self,
        request: ChatCompletionRequest,
        team: AuthenticatedTeam,
        control_plane_context: ControlPlaneRequestContext | None = None,
    ) -> tuple[ChatCompletionRequest, RankedPlan] | None:
        if control_plane_context is not None:
            if self._control_plane is None:
                raise ChatConfigurationError
            try:
                return self._control_plane.plan(
                    request,
                    control_plane_context,
                    self._registry,
                    accounting_required=bool(
                        getattr(self._executor, "_accounting_enforcement_active", False)
                    ),
                )
            except asyncio.CancelledError:
                raise
            except ControlPlaneRequestError:
                raise
            except BaseException:
                raise ChatConfigurationError from None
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

    def _emit_routing(self, plan: RankedPlan) -> None:
        if self._trace_queue is None:
            return
        correlation = current_correlation()
        if correlation is None or correlation.team_id is None:
            return
        try:
            from services.gateway.observability.events import RoutingDecisionEvent

            first = plan.candidates[0].target if plan.candidates else None
            event = RoutingDecisionEvent.from_correlation(
                correlation,
                timestamp_utc=datetime.now(UTC),
                strategy=plan.discovery_plan.policy.strategy,
                outcome="ranked" if first is not None else "empty",
                estimated_input_tokens=plan.token_estimate.input_tokens,
                output_token_limit=plan.token_estimate.output_token_limit,
                provider=first.provider if first is not None else None,
                model=first.model if first is not None else None,
            )
            self._trace_queue.submit(event)
        except Exception:
            _logger.error("Routing trace submission failed; internal_error")

    def _authorize_attempt(
        self,
        team: AuthenticatedTeam,
        plan: RankedPlan,
        control_plane_context: ControlPlaneRequestContext | None = None,
    ):
        allowed = {item.target for item in plan.candidates}
        if control_plane_context is not None:

            async def authorize_pinned(target: ResolvedTarget, _sequence: int) -> bool:
                record = await self._auth_repository.get_team(team.team_id)
                return record is not None and record.active and target in allowed

            return authorize_pinned
        expected = plan.discovery_plan.policy

        async def authorize(target: ResolvedTarget, _sequence: int) -> bool:
            current = await self._policies.get(team.team_id)
            record = await self._auth_repository.get_team(team.team_id)
            return (
                current == expected and record is not None and record.active and target in allowed
            )

        return authorize

    async def _evaluate_streaming(
        self,
        request: ChatCompletionRequest,
        team: AuthenticatedTeam,
    ) -> object | None:
        integration = self._guardrail_integration
        if integration is None:
            self._guardrail_bypass("streaming")
            return None
        try:
            decision = await self._observe_guardrail(
                "streaming",
                lambda: evaluate_streaming_compatibility(
                    team=team,
                    request=request,
                    resolver=integration.streaming_resolver,
                ),
            )
        except asyncio.CancelledError:
            raise
        except BaseException:
            raise GuardrailPolicyFailureError from None
        if decision.status == "incompatible":
            raise StreamingProtectionUnsupportedError
        if decision.status == "required_failure":
            raise GuardrailPolicyFailureError
        if decision.status != "compatible":
            raise GuardrailPolicyFailureError
        return decision

    async def _cache_context(
        self,
        effective: ChatCompletionRequest,
        team: AuthenticatedTeam,
        control_plane_context: ControlPlaneRequestContext | None = None,
    ) -> tuple[object | None, object | None]:
        integration = self._guardrail_integration
        if integration is None or not integration.cache_enabled:
            return None, None
        try:
            reuse = await integration.cache_reuse_resolver.resolve(team.team_id, effective)
            prompt = (
                control_plane_context.prompt_identity
                if control_plane_context is not None
                and control_plane_context.prompt_identity is not None
                else await integration.prompt_identity_resolver.resolve(team.team_id, effective)
            )
        except asyncio.CancelledError:
            raise
        except BaseException:
            return None, None
        return reuse, prompt

    async def _cache_eligibility(
        self,
        *,
        team: AuthenticatedTeam,
        target: ResolvedTarget,
        plan: RankedPlan,
        effective: ChatCompletionRequest,
        guardrail_decision: object,
        pii_result: object,
        output_policy: object,
        guardrail_policy: object,
        reuse: object,
        prompt: object,
    ) -> object | None:
        integration = self._guardrail_integration
        if integration is None or not integration.cache_enabled:
            return None
        if pii_result.status != "clean":
            return None
        try:
            return await evaluate_cache_request(
                team=team,
                target=target,
                routing_policy=plan.discovery_plan.policy,
                prompt_identity=prompt,
                input_guardrail_policy=guardrail_policy,
                input_guardrail_decision=guardrail_decision,
                input_pii_result=pii_result,
                output_pii_policy=output_policy,
                reuse=reuse,
                resolver=integration.cache_permission_resolver,
            )
        except asyncio.CancelledError:
            raise
        except (CacheEligibilityError, AttributeError, TypeError, ValueError, RecursionError):
            return None

    async def _try_cache_hit(
        self,
        *,
        team: AuthenticatedTeam,
        eligibility: object,
        reuse: object,
        on_cache_observation: Callable[[str, str], None] | None = None,
    ) -> ChatCompletionResponse | None:
        integration = self._guardrail_integration
        if integration is None or not integration.cache_enabled or eligibility is None:
            return None
        try:
            read = await self._observe_cache(
                "lookup",
                lambda: integration.cache.get(
                    team=team,
                    identity=eligibility.identity,
                    target=eligibility.target,
                    output_policy=eligibility.output_policy,
                ),
            )
        except asyncio.CancelledError:
            raise
        except BaseException:
            self._record_evaluation_cache(on_cache_observation, "lookup", "unknown")
            return None
        self._record_evaluation_cache(
            on_cache_observation,
            "lookup",
            read.status if type(read) is CacheReadOutcome else "unknown",
        )
        if type(read) is not CacheReadOutcome or read.status != "hit" or read.entry is None:
            return None
        try:
            protected = await self._observe_guardrail(
                "output_pii",
                lambda: reprotect_cache_candidate(
                    team=team,
                    eligibility=eligibility,
                    reuse=reuse,
                    candidate=read.entry,
                    resolver=integration.cache_permission_resolver,
                ),
            )
        except asyncio.CancelledError:
            raise
        except CacheEligibilityError as exc:
            if exc.reason == "candidate_protection_failed":
                raise GuardrailPolicyFailureError from None
            return None
        except BaseException:
            return None
        if protected.status == "rejected":
            raise OutputPIIRejectedError
        if protected.status == "required_failure":
            raise GuardrailPolicyFailureError
        if protected.status not in {"clean", "masked"}:
            raise GuardrailPolicyFailureError
        return protected.protected_response

    async def _populate_cache(
        self,
        *,
        team: AuthenticatedTeam,
        result: object,
        target: ResolvedTarget,
        plan: RankedPlan,
        effective: ChatCompletionRequest,
        guardrail_decision: object,
        pii_result: object,
        output_policy: object,
        guardrail_policy: object,
        reuse: object,
        prompt: object,
        on_cache_observation: Callable[[str, str], None] | None = None,
    ) -> None:
        integration = self._guardrail_integration
        if integration is None or not integration.cache_enabled or pii_result.status != "clean":
            self._record_evaluation_cache(on_cache_observation, "population", "not_attempted")
            return
        eligibility = await self._cache_eligibility(
            team=team,
            target=target,
            plan=plan,
            effective=effective,
            guardrail_decision=guardrail_decision,
            pii_result=pii_result,
            output_policy=output_policy,
            guardrail_policy=guardrail_policy,
            reuse=reuse,
            prompt=prompt,
        )
        if eligibility is None:
            self._record_evaluation_cache(on_cache_observation, "population", "not_attempted")
            return
        try:
            population = await evaluate_cache_response(
                team=team,
                eligibility=eligibility,
                reuse=reuse,
                execution=result,
                resolver=integration.cache_permission_resolver,
            )
            outcome = await store_cache_population(
                cache=integration.cache,
                team=team,
                population=population,
                reuse=reuse,
                resolver=integration.cache_permission_resolver,
                observer=(
                    (lambda operation: self._observe_cache("write", operation))
                    if getattr(self, "_decision_metrics", None) is not None
                    else None
                ),
            )
            self._record_evaluation_cache(
                on_cache_observation,
                "population",
                outcome.status if type(outcome) is CacheWriteOutcome else "unknown",
            )
        except asyncio.CancelledError:
            raise
        except BaseException:
            self._record_evaluation_cache(on_cache_observation, "population", "unknown")
            _logger.error("Cache population failed; cache bypass")

    @staticmethod
    def _record_evaluation_cache(
        observer: Callable[[str, str], None] | None,
        operation: str,
        outcome: str,
    ) -> None:
        if observer is None:
            return
        try:
            observer(operation, outcome)
        except Exception:
            _logger.error("Evaluation cache observation failed; evidence incomplete")

    async def complete(
        self,
        request: ChatCompletionRequest,
        *,
        team: AuthenticatedTeam,
        control_plane_context: ControlPlaneRequestContext | None = None,
        chaos: ChaosDirective | None = None,
        committed: Callable[[], bool] | None = None,
        replay_permitted: bool | Callable[[], bool] = True,
        on_execution: ExecutionObserver | None = None,
        on_synthetic: Callable[[ChaosEvidence], None] | None = None,
        on_attempt: Callable[[AttemptRecord], None] | None = None,
        evaluation_request: AuthorizedEvaluationRequest | None = None,
        on_actual_attempt: Callable[[ActualAttemptEvidence], None] | None = None,
        on_accounting_observation: Callable[[AccountingObservation], None] | None = None,
        on_cache_observation: Callable[[str, str], None] | None = None,
    ) -> ChatCompletionResponse:
        if request.stream:
            raise ChatRequestError
        if evaluation_request is not None and (
            type(evaluation_request) is not AuthorizedEvaluationRequest
            or not evaluation_request.is_valid_for(team)
            or not self._strict_routing
        ):
            raise ChatConfigurationError
        self._validate_control_plane_context(team, control_plane_context)

        (
            effective,
            guardrail_decision,
            pii_result,
            output_policy,
            guardrail_policy,
        ) = await self._prepare_effective_request(request, team)
        await self._evaluate_streaming(effective, team)
        if (
            evaluation_request is not None
            and evaluation_request.metadata.requested_target is not None
            and effective.model != evaluation_request.metadata.requested_target.model
        ):
            raise ChatConfigurationError
        prepared = await self._plan(effective, team, control_plane_context)
        if prepared is not None:
            self._emit_routing(prepared[1])

        reuse = prompt = None
        eligibility = None
        cache_lookup_attempted = False
        if evaluation_request is not None:
            self._record_evaluation_cache(on_cache_observation, "lookup", "not_attempted")
            self._record_evaluation_cache(on_cache_observation, "population", "not_attempted")
        evaluation_bypass = (
            evaluation_request is not None
            and evaluation_request.metadata.cache_mode == "evaluation_bypass"
        )
        if evaluation_bypass:
            reuse_for_bypass = CacheReuseAssessment(
                team.team_id,
                "evaluation",
                "tomato-evaluation",
                "v1",
            )
            bypass = evaluate_cache_bypass(
                team=team,
                request=effective,
                reuse=reuse_for_bypass,
            )
            if (
                not bypass.bypass_lookup
                or not bypass.bypass_population
                or not bypass.matches(team, effective, reuse_for_bypass)
            ):
                raise ChatConfigurationError
            self._record_evaluation_cache(on_cache_observation, "lookup", "bypass")
            self._record_evaluation_cache(on_cache_observation, "population", "bypass")
            self._cache_bypass()
        if not evaluation_bypass and prepared is not None and pii_result is not None:
            reuse, prompt = await self._cache_context(
                effective,
                team,
                control_plane_context,
            )
            if reuse is not None and prompt is not None:
                _, plan = prepared
                if plan.candidates:
                    eligibility = await self._cache_eligibility(
                        team=team,
                        target=plan.candidates[0].target,
                        plan=plan,
                        effective=effective,
                        guardrail_decision=guardrail_decision,
                        pii_result=pii_result,
                        output_policy=output_policy,
                        guardrail_policy=guardrail_policy,
                        reuse=reuse,
                        prompt=prompt,
                    )
                    if eligibility is not None:
                        cache_lookup_attempted = True
                        cached = await self._try_cache_hit(
                            team=team,
                            eligibility=eligibility,
                            reuse=reuse,
                            on_cache_observation=on_cache_observation
                            if evaluation_request is not None
                            else None,
                        )
                        if cached is not None:
                            return cached

        if (
            self._guardrail_integration is not None
            and self._guardrail_integration.cache_enabled
            and not cache_lookup_attempted
        ):
            self._cache_bypass()

        if prepared is not None:
            execution_request, plan = prepared
            result = await self._executor.complete(
                execution_request,
                plan,
                authorize=self._authorize_attempt(team, plan, control_plane_context),
                committed=committed or (lambda: False),
                replay_permitted=replay_permitted,
                team=team,
                budget_identity=(
                    control_plane_context.budget_identity
                    if control_plane_context is not None
                    else None
                ),
                budget_required=(
                    control_plane_context.requires_budget_authorization
                    if control_plane_context is not None
                    else False
                ),
                chaos=chaos,
                on_synthetic=on_synthetic,
                on_attempt=on_attempt,
                on_actual_attempt=on_actual_attempt,
                on_accounting_observation=on_accounting_observation,
            )
            if on_execution is not None:
                on_execution(result.attempts, result.synthetic_failures)
            try:
                protected = (
                    await self._observe_guardrail(
                        "output_pii",
                        lambda: protect_response(
                            team=team,
                            request=effective,
                            response=result.response,
                            resolver=StaticPIIProtectionPolicyResolver(
                                {team.team_id: output_policy}
                            ),
                        ),
                    )
                    if output_policy is not None
                    else None
                )
            except asyncio.CancelledError:
                raise
            except BaseException:
                raise GuardrailPolicyFailureError from None
            if protected is not None:
                if protected.status == "rejected":
                    raise OutputPIIRejectedError
                if protected.status == "required_failure":
                    raise GuardrailPolicyFailureError
                if protected.status not in {"clean", "masked"}:
                    raise GuardrailPolicyFailureError
                response = protected.protected_response
                if protected.status == "clean" and not evaluation_bypass:
                    last = result.attempts[-1]
                    actual_target = ResolvedTarget(last.provider, last.model)
                    await self._populate_cache(
                        team=team,
                        result=result,
                        target=actual_target,
                        plan=plan,
                        effective=effective,
                        guardrail_decision=guardrail_decision,
                        pii_result=pii_result,
                        output_policy=output_policy,
                        guardrail_policy=guardrail_policy,
                        reuse=reuse,
                        prompt=prompt,
                        on_cache_observation=on_cache_observation
                        if evaluation_request is not None
                        else None,
                    )
            else:
                response = result.response
            return response
        if chaos is not None:
            raise ChatConfigurationError
        target = self._resolver.resolve(effective, team=team)
        try:
            adapter = self._registry.get(target.provider)
        except LookupError:
            raise ChatConfigurationError from None
        adapter.validate_capabilities(effective, model=target.model)
        response = await adapter.complete(effective, model=target.model)
        if output_policy is not None:
            try:
                protected = await self._observe_guardrail(
                    "output_pii",
                    lambda: protect_response(
                        team=team,
                        request=effective,
                        response=response,
                        resolver=StaticPIIProtectionPolicyResolver({team.team_id: output_policy}),
                    ),
                )
            except asyncio.CancelledError:
                raise
            except BaseException:
                raise GuardrailPolicyFailureError from None
            if protected.status == "rejected":
                raise OutputPIIRejectedError
            if protected.status == "required_failure":
                raise GuardrailPolicyFailureError
            if protected.status not in {"clean", "masked"}:
                raise GuardrailPolicyFailureError
            return protected.protected_response
        return response

    async def stream(
        self,
        request: ChatCompletionRequest,
        *,
        team: AuthenticatedTeam,
        control_plane_context: ControlPlaneRequestContext | None = None,
        chaos: ChaosDirective | None = None,
        committed: Callable[[], bool] | None = None,
        replay_permitted: bool | Callable[[], bool] = True,
        on_execution: ExecutionObserver | None = None,
        on_synthetic: Callable[[ChaosEvidence], None] | None = None,
    ) -> AsyncIterator[ChatCompletionChunk]:
        """Yield through the existing owned HTTP response and close upstream."""
        self._validate_control_plane_context(team, control_plane_context)
        (
            effective,
            _guardrail_decision,
            _pii_result,
            _output_policy,
            _guardrail_policy,
        ) = await self._prepare_effective_request(request, team)
        if self._guardrail_integration is not None and self._guardrail_integration.cache_enabled:
            self._cache_bypass()
        self._guardrail_bypass("output_pii")
        await self._evaluate_streaming(effective, team)
        prepared = await self._plan(effective, team, control_plane_context)
        if prepared is not None:
            self._emit_routing(prepared[1])
        if prepared is not None:
            execution_request, plan = prepared
            upstream = self._executor.stream(
                execution_request,
                plan,
                authorize=self._authorize_attempt(team, plan, control_plane_context),
                committed=committed or (lambda: False),
                replay_permitted=replay_permitted,
                team=team,
                budget_identity=(
                    control_plane_context.budget_identity
                    if control_plane_context is not None
                    else None
                ),
                budget_required=(
                    control_plane_context.requires_budget_authorization
                    if control_plane_context is not None
                    else False
                ),
                chaos=chaos,
                on_synthetic=on_synthetic,
            )
        else:
            if chaos is not None:
                raise ChatConfigurationError
            target = self._resolver.resolve(effective, team=team)
            try:
                adapter = self._registry.get(target.provider)
            except LookupError:
                raise ChatConfigurationError from None
            adapter.validate_capabilities(effective, model=target.model)
            upstream = adapter.stream(effective, model=target.model)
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

    def _validate_control_plane_context(
        self,
        team: AuthenticatedTeam,
        context: ControlPlaneRequestContext | None,
    ) -> None:
        if self._control_plane is None:
            if context is not None:
                raise ChatConfigurationError
            return
        if type(context) is not ControlPlaneRequestContext:
            raise ChatConfigurationError
        try:
            context.__post_init__()
            team.__post_init__()
        except (AttributeError, TypeError, ValueError):
            raise ChatConfigurationError from None
        if context.resolved_team.team_id != team.team_id:
            raise ChatConfigurationError
