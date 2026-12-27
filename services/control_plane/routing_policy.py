"""Standalone routing preference resolution over prevalidated provider/model eligibility."""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal

from services.control_plane.contracts import ControlPlaneSnapshot, RevisionDigest
from services.control_plane.errors import ControlPlaneError
from services.control_plane.provider_policy import ResolvedProviderPolicy
from services.control_plane.team_resolver import ResolvedTeamConfig
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.routing.estimator import TokenEstimate
from services.gateway.routing.models import (
    ModelProfile,
    RoutingCandidate,
    RoutingPlan,
    RoutingPolicy,
)
from services.gateway.routing.policies import rank_cheapest, rank_fastest, rank_quality


@dataclass(frozen=True, slots=True)
class ResolvedRoutingPolicy:
    """Immutable ranked routing preference without runtime health or financial state."""

    team_id: str
    snapshot_version: str
    snapshot_digest: RevisionDigest
    strategy: str | None
    candidates: tuple[ResolvedTarget, ...]
    scores: tuple[tuple[ResolvedTarget, Decimal], ...]
    provider_policy: object = field(default=None, repr=False, compare=False)
    snapshot: object = field(default=None, repr=False, compare=False)

    def __post_init__(self) -> None:
        if type(self.team_id) is not str or type(self.snapshot_version) is not str:
            raise ControlPlaneError("invalid_configuration")
        if type(self.snapshot_digest) is not RevisionDigest:
            raise ControlPlaneError("invalid_configuration")
        if self.strategy is not None and (
            type(self.strategy) is not str
            or self.strategy
            not in {
                "none",
                "cheapest",
                "fastest",
                "quality",
            }
        ):
            raise ControlPlaneError("invalid_configuration")
        if type(self.candidates) is not tuple or type(self.scores) is not tuple:
            raise ControlPlaneError("invalid_configuration")
        targets = tuple(item for item in self.candidates)
        if any(type(item) is not ResolvedTarget for item in targets):
            raise ControlPlaneError("invalid_configuration")
        if len(set(targets)) != len(targets):
            raise ControlPlaneError("invalid_configuration")
        if len(self.scores) != len(targets):
            raise ControlPlaneError("invalid_configuration")
        score_targets: list[ResolvedTarget] = []
        for score in self.scores:
            if type(score) is not tuple or len(score) != 2:
                raise ControlPlaneError("invalid_configuration")
            target, value = score
            if type(target) is not ResolvedTarget:
                raise ControlPlaneError("invalid_configuration")
            if type(value) is not Decimal or not value.is_finite() or value < 0:
                raise ControlPlaneError("invalid_configuration")
            score_targets.append(target)
        if tuple(score_targets) != targets:
            raise ControlPlaneError("invalid_configuration")
        if self.provider_policy is not None:
            if type(self.provider_policy) is not ResolvedProviderPolicy:
                raise ControlPlaneError("invalid_provider_policy")
            if any(target not in self.provider_policy.candidates for target in targets):
                raise ControlPlaneError("invalid_requested_target")
            if self.team_id != self.provider_policy.team_id:
                raise ControlPlaneError("cross_team_policy")
            if (
                self.snapshot_version != self.provider_policy.snapshot_version
                or self.snapshot_digest != self.provider_policy.snapshot_digest
            ):
                raise ControlPlaneError("stale_revision")
        if self.snapshot is not None:
            if type(self.snapshot) is not ControlPlaneSnapshot:
                raise ControlPlaneError("invalid_configuration")
            if (
                self.snapshot.version != self.snapshot_version
                or self.snapshot.digest != self.snapshot_digest
            ):
                raise ControlPlaneError("stale_revision")
            team = self.snapshot.teams.get(self.team_id)
            if team is None or team.team_id != self.team_id:
                raise ControlPlaneError("cross_team_policy")


class RoutingPolicyResolver:
    """Resolve preference over a provider eligibility decision."""

    def resolve(
        self,
        resolved_team: ResolvedTeamConfig,
        provider_policy: ResolvedProviderPolicy,
        estimate: TokenEstimate,
        *,
        explicit_target: ResolvedTarget | None = None,
    ) -> ResolvedRoutingPolicy:
        if type(resolved_team) is not ResolvedTeamConfig:
            raise ControlPlaneError("invalid_configuration")
        if type(provider_policy) is not ResolvedProviderPolicy:
            raise ControlPlaneError("invalid_configuration")
        if type(estimate) is not TokenEstimate:
            raise ControlPlaneError("invalid_configuration")
        if resolved_team.team_id != provider_policy.team_id:
            raise ControlPlaneError("cross_team_policy")
        if resolved_team.snapshot_version != provider_policy.snapshot_version:
            raise ControlPlaneError("stale_revision")
        if resolved_team.snapshot_digest != provider_policy.snapshot_digest:
            raise ControlPlaneError("stale_revision")

        team_policy = resolved_team.routing_policy
        if team_policy is None:
            return ResolvedRoutingPolicy(
                team_id=resolved_team.team_id,
                snapshot_version=resolved_team.snapshot_version,
                snapshot_digest=resolved_team.snapshot_digest,
                strategy=None,
                candidates=(),
                scores=(),
                provider_policy=provider_policy,
                snapshot=provider_policy.snapshot,
            )
        strategy = team_policy.strategy
        allowed = team_policy.allowed_providers

        if explicit_target is not None:
            if type(explicit_target) is not ResolvedTarget:
                raise ControlPlaneError("invalid_configuration")
            if explicit_target not in provider_policy.candidates:
                raise ControlPlaneError("disallowed_default_target")
            ordered = (explicit_target,)
        else:
            ordered = provider_policy.candidates

        if not ordered:
            return ResolvedRoutingPolicy(
                team_id=resolved_team.team_id,
                snapshot_version=resolved_team.snapshot_version,
                snapshot_digest=resolved_team.snapshot_digest,
                strategy=strategy,
                candidates=(),
                scores=(),
                provider_policy=provider_policy,
                snapshot=provider_policy.snapshot,
            )

        profiles: dict[ResolvedTarget, ModelProfile] = dict(provider_policy.profiles)

        # Eligibility is supplied by ProviderPolicyResolver. Ranking uses existing
        # policy/profile contracts and does not infer health or financial authority.
        for target in ordered:
            profiles.setdefault(target, ModelProfile(target))

        routing_policy = RoutingPolicy(strategy, allowed)
        discovery = RoutingPlan(
            routing_policy,
            tuple(
                RoutingCandidate(
                    profiles[target],
                    provider_policy.capabilities[target],
                )
                for target in ordered
            ),
        )
        try:
            if strategy == "cheapest":
                ranked = rank_cheapest(discovery, estimate)
            elif strategy == "fastest":
                ranked = rank_fastest(discovery, estimate)
            elif strategy == "quality":
                ranked = rank_quality(discovery, estimate)
            else:
                raise ControlPlaneError("unsupported_routing_strategy")
        except ControlPlaneError:
            raise
        except (TypeError, ValueError):
            raise ControlPlaneError("invalid_configuration") from None

        ranked_targets = tuple(item.target for item in ranked.candidates)
        scored = tuple((item.target, item.score) for item in ranked.candidates)
        return ResolvedRoutingPolicy(
            team_id=resolved_team.team_id,
            snapshot_version=resolved_team.snapshot_version,
            snapshot_digest=resolved_team.snapshot_digest,
            strategy=strategy,
            candidates=ranked_targets,
            scores=scored,
            provider_policy=provider_policy,
            snapshot=provider_policy.snapshot,
        )


def resolve_routing_policy(
    resolved_team: ResolvedTeamConfig,
    provider_policy: ResolvedProviderPolicy,
    estimate: TokenEstimate,
    *,
    explicit_target: ResolvedTarget | None = None,
) -> ResolvedRoutingPolicy:
    return RoutingPolicyResolver().resolve(
        resolved_team,
        provider_policy,
        estimate,
        explicit_target=explicit_target,
    )
