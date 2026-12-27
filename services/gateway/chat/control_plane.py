"""Request-scoped gateway resolution over one captured control-plane snapshot."""

from __future__ import annotations

from dataclasses import dataclass, field

from services.control_plane.contracts import (
    ControlPlaneSnapshot,
    RevisionDigest,
    validate_snapshot,
)
from services.control_plane.errors import ControlPlaneError
from services.control_plane.prompt_registry import PromptDefinition, PromptRegistry
from services.control_plane.provider_policy import ProviderPolicyResolver, ResolvedProviderPolicy
from services.control_plane.repository import ControlPlaneRepository
from services.control_plane.routing_policy import RoutingPolicyResolver
from services.control_plane.team_resolver import ResolvedTeamConfig, TeamConfigResolver
from services.gateway.accounting.budget import BudgetLedgerIdentity, BudgetReservationService
from services.gateway.api.schemas import ChatCompletionRequest, ChatMessage
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.guardrails.cache_identity import PromptIdentity
from services.gateway.guardrails.input import GuardrailInputError, extract_request_text
from services.gateway.providers.errors import ProviderCapabilityError
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.estimator import TokenEstimate, estimate_tokens
from services.gateway.routing.models import RoutingCandidate, RoutingPlan
from services.gateway.routing.policies import RankedCandidate, RankedPlan, estimate_cost_inr


class ControlPlaneRequestError(ValueError):
    """Fixed diagnostic for invalid effective requests constructed by gateway policy."""

    def __init__(self, reason: str) -> None:
        if type(reason) is not str or reason not in {
            "bound_prompt_system_message",
            "effective_request_invalid",
            "ambiguous_model",
        }:
            reason = "effective_request_invalid"
        self.reason = reason
        super().__init__("Invalid chat completion request.")


class ControlPlaneBudgetError(ValueError):
    """Fixed failure for missing or mismatched request-scoped ledger state."""

    def __init__(self) -> None:
        super().__init__("Control-plane budget authorization is unavailable.")


@dataclass(frozen=True, slots=True)
class ControlPlaneRequestContext:
    """Immutable snapshot, prompt identity, and ledger generation pinned to one request."""

    snapshot: ControlPlaneSnapshot = field(repr=False)
    resolved_team: ResolvedTeamConfig = field(repr=False)
    prompt_identity: PromptIdentity | None = None
    budget_identity: BudgetLedgerIdentity | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        if (
            type(self.snapshot) is not ControlPlaneSnapshot
            or type(self.resolved_team) is not ResolvedTeamConfig
            or self.resolved_team.team_id not in self.snapshot.teams
            or self.snapshot.teams[self.resolved_team.team_id] != self.resolved_team.team
            or self.resolved_team.snapshot_version != self.snapshot.version
            or self.resolved_team.snapshot_digest != self.snapshot.digest
            or type(self.snapshot.digest) is not RevisionDigest
        ):
            raise ControlPlaneError("stale_revision")
        if self.prompt_identity is not None:
            if type(self.prompt_identity) is not PromptIdentity:
                raise ControlPlaneError("invalid_prompt_binding")
            self.prompt_identity.__post_init__()
            binding = self.resolved_team.prompt_binding
            if binding is None or binding.identity != self.prompt_identity:
                raise ControlPlaneError("invalid_prompt_binding")
        if self.budget_identity is not None:
            if type(self.budget_identity) is not BudgetLedgerIdentity:
                raise ControlPlaneError("invalid_budget_policy")
            self.budget_identity.__post_init__()
            policy = self.resolved_team.budget_policy
            if (
                policy is None
                or self.budget_identity.team_id != self.resolved_team.team_id
                or self.budget_identity.limit_units != policy.initial_budget_units
            ):
                raise ControlPlaneError("invalid_budget_policy")
        elif self.resolved_team.budget_policy is not None:
            raise ControlPlaneError("invalid_budget_policy")

    @property
    def snapshot_version(self) -> str:
        return self.snapshot.version

    @property
    def snapshot_digest(self) -> RevisionDigest:
        return self.snapshot.digest

    @property
    def requires_budget_authorization(self) -> bool:
        return self.resolved_team.budget_policy is not None


class GatewayControlPlane:
    """Application-scoped resolver; each request captures the repository once."""

    def __init__(
        self,
        repository: ControlPlaneRepository,
        prompt_registry: PromptRegistry,
    ) -> None:
        if (
            type(repository) is not ControlPlaneRepository
            or type(prompt_registry) is not PromptRegistry
        ):
            raise ControlPlaneError("invalid_configuration")
        self._team_resolver = TeamConfigResolver(repository)
        self._repository = repository
        self._prompt_registry = prompt_registry
        self._provider_resolver = ProviderPolicyResolver()
        self._routing_resolver = RoutingPolicyResolver()

    def validate_startup(self) -> ControlPlaneSnapshot:
        snapshot = self._repository.require_snapshot()
        validate_snapshot(snapshot)
        return snapshot

    def dashboard_configuration(
        self,
        team: AuthenticatedTeam,
    ) -> tuple[ControlPlaneSnapshot, ResolvedTeamConfig, PromptDefinition | None]:
        """Resolve one authenticated team's non-sensitive active configuration."""
        snapshot = self._team_resolver.capture_snapshot()
        resolved = self._team_resolver.resolve_for_snapshot(team, snapshot)
        try:
            prompt = self._prompt_registry.resolve_for_team(
                resolved,
                team,
                snapshot=snapshot,
            )
        except ControlPlaneError as error:
            if resolved.prompt_binding is None or error.reason != "prompt_not_found":
                raise
            prompt = None
        return snapshot, resolved, prompt

    async def resolve_request(
        self,
        team: AuthenticatedTeam,
        request: ChatCompletionRequest,
        *,
        budget_service: BudgetReservationService | None,
    ) -> tuple[ChatCompletionRequest, ControlPlaneRequestContext]:
        if type(team) is not AuthenticatedTeam or type(request) is not ChatCompletionRequest:
            raise ControlPlaneError("invalid_configuration")
        team.__post_init__()
        snapshot = self._team_resolver.capture_snapshot()
        resolved_team = TeamConfigResolver.resolve_for_snapshot(team, snapshot)
        definition = self._prompt_registry.resolve_for_team(
            resolved_team,
            team,
            snapshot=snapshot,
        )
        effective = request
        if definition is not None:
            effective = _with_registered_prompt(request, definition)

        budget_identity = None
        budget_policy = resolved_team.budget_policy
        if budget_policy is not None:
            if (
                budget_policy.team_id != team.team_id
                or type(budget_service) is not BudgetReservationService
            ):
                raise ControlPlaneBudgetError
            try:
                budget_identity = await budget_service.reconcile_limit(
                    team.team_id,
                    budget_policy.initial_budget_units,
                )
            except Exception:
                raise ControlPlaneBudgetError from None

        context = ControlPlaneRequestContext(
            snapshot=snapshot,
            resolved_team=resolved_team,
            prompt_identity=definition.identity if definition is not None else None,
            budget_identity=budget_identity,
        )
        return effective, context

    def plan(
        self,
        request: ChatCompletionRequest,
        context: ControlPlaneRequestContext,
        registry: ProviderRegistry,
        *,
        accounting_required: bool,
    ) -> tuple[ChatCompletionRequest, RankedPlan]:
        if (
            type(request) is not ChatCompletionRequest
            or type(context) is not ControlPlaneRequestContext
            or type(registry) is not ProviderRegistry
            or type(accounting_required) is not bool
        ):
            raise ControlPlaneError("invalid_configuration")
        context.__post_init__()

        explicit_target: ResolvedTarget | None = None
        if request.model != "auto":
            matches = tuple(
                ResolvedTarget(provider, model)
                for provider in registry.names()
                for model in registry.get(provider).supported_models
                if model == request.model
            )
            if len(matches) != 1:
                raise ControlPlaneRequestError("ambiguous_model")
            explicit_target = matches[0]

        provider_policy = self._provider_resolver.resolve(
            context.resolved_team,
            context.snapshot,
            request=request,
            explicit_target=explicit_target,
            accounting_required=accounting_required or context.requires_budget_authorization,
        )
        eligible: list[ResolvedTarget] = []
        for target in provider_policy.candidates:
            try:
                adapter = registry.get(target.provider)
                adapter.validate_capabilities(request, model=target.model)
            except LookupError:
                continue
            except ProviderCapabilityError:
                continue
            eligible.append(target)

        if explicit_target is not None and explicit_target not in eligible:
            raise ControlPlaneError("disallowed_default_target")

        filtered = ResolvedProviderPolicy(
            team_id=provider_policy.team_id,
            snapshot_version=provider_policy.snapshot_version,
            snapshot_digest=provider_policy.snapshot_digest,
            candidates=tuple(sorted(eligible, key=lambda item: (item.provider, item.model))),
            explicit_target=provider_policy.explicit_target,
            accounting_required=provider_policy.accounting_required,
            profiles={target: provider_policy.profiles[target] for target in eligible},
            capabilities={target: provider_policy.capabilities[target] for target in eligible},
            snapshot=context.snapshot,
        )
        policy = context.resolved_team.routing_policy
        if policy is None:
            raise ControlPlaneError("invalid_routing_policy")
        estimate: TokenEstimate = estimate_tokens(request)
        resolved = self._routing_resolver.resolve(
            context.resolved_team,
            filtered,
            estimate,
            explicit_target=explicit_target,
        )
        candidate_map = {
            candidate.target: candidate
            for candidate in (
                RoutingCandidate(filtered.profiles[target], filtered.capabilities[target])
                for target in filtered.candidates
            )
        }
        discovery = RoutingPlan(
            policy,
            tuple(
                candidate_map[target]
                for target in sorted(
                    candidate_map,
                    key=lambda item: (item.provider, item.model),
                )
            ),
        )
        scores = dict(resolved.scores)
        ranked = tuple(
            RankedCandidate(
                candidate_map[target],
                scores[target],
                estimate_cost_inr(estimate, candidate_map[target].profile),
            )
            for target in resolved.candidates
        )
        return request, RankedPlan(discovery, estimate, ranked)


def _with_registered_prompt(
    request: ChatCompletionRequest,
    definition: PromptDefinition,
) -> ChatCompletionRequest:
    if any(message.role == "system" for message in request.messages):
        raise ControlPlaneRequestError("bound_prompt_system_message")
    messages = [ChatMessage(role="system", content=definition.content), *request.messages]
    payload = request.model_dump(mode="python", exclude_unset=True)
    payload["messages"] = [
        message.model_dump(mode="python", exclude_unset=True) for message in messages
    ]
    try:
        effective = ChatCompletionRequest.model_validate(payload)
        extract_request_text(effective)
    except (GuardrailInputError, TypeError, ValueError):
        raise ControlPlaneRequestError("effective_request_invalid") from None
    return effective
