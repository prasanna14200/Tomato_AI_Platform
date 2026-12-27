"""Read-only tenant-isolated team configuration resolution over immutable snapshots."""

from __future__ import annotations

from dataclasses import dataclass

from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.guardrails.cache_eligibility import CachePermissionPolicy
from services.gateway.guardrails.pii import PIIProtectionPolicy
from services.gateway.guardrails.policy import GuardrailPolicySnapshot
from services.gateway.guardrails.streaming_compatibility import StreamingProtectionRequirement
from services.gateway.routing.models import RoutingPolicy

from .contracts import (
    BudgetPolicySpec,
    ControlPlaneSnapshot,
    ModelAccessPolicy,
    PromptBinding,
    RevisionDigest,
    TeamConfigRecord,
    validate_snapshot,
)
from .errors import ControlPlaneError
from .repository import ControlPlaneRepository


@dataclass(frozen=True, slots=True)
class ResolvedTeamConfig:
    """Immutable team configuration view bound to one exact snapshot revision."""

    team: TeamConfigRecord
    snapshot_version: str
    snapshot_digest: RevisionDigest

    @property
    def team_id(self) -> str:
        return self.team.team_id

    @property
    def default_target(self) -> ResolvedTarget | None:
        return self.team.default_target

    @property
    def routing_policy(self) -> RoutingPolicy | None:
        return self.team.routing_policy

    @property
    def model_access(self) -> ModelAccessPolicy | None:
        return self.team.model_access

    @property
    def budget_policy(self) -> BudgetPolicySpec | None:
        return self.team.budget_policy

    @property
    def guardrail_policy(self) -> GuardrailPolicySnapshot | None:
        return self.team.guardrail_policy

    @property
    def input_pii_policy(self) -> PIIProtectionPolicy | None:
        return self.team.input_pii_policy

    @property
    def output_pii_policy(self) -> PIIProtectionPolicy | None:
        return self.team.output_pii_policy

    @property
    def streaming_requirement(self) -> StreamingProtectionRequirement | None:
        return self.team.streaming_requirement

    @property
    def cache_permission(self) -> CachePermissionPolicy | None:
        return self.team.cache_permission

    @property
    def prompt_binding(self) -> PromptBinding | None:
        return self.team.prompt_binding


def _validate_authenticated_team(team: object) -> AuthenticatedTeam:
    if type(team) is not AuthenticatedTeam:
        raise ControlPlaneError("invalid_identifier")
    try:
        team.__post_init__()
    except (AttributeError, TypeError, ValueError):
        raise ControlPlaneError("invalid_identifier") from None
    return team


class TeamConfigResolver:
    """Resolve active team configuration solely from trusted ``AuthenticatedTeam`` identity."""

    def __init__(self, repository: ControlPlaneRepository) -> None:
        if type(repository) is not ControlPlaneRepository:
            raise ControlPlaneError("invalid_configuration")
        self._repository = repository

    def capture_snapshot(self) -> ControlPlaneSnapshot:
        """Capture one immutable active snapshot for consistent request-scoped reads."""
        return self._repository.require_snapshot()

    @staticmethod
    def resolve_for_snapshot(
        team: AuthenticatedTeam,
        snapshot: ControlPlaneSnapshot,
    ) -> ResolvedTeamConfig:
        """Resolve an active team strictly from an explicitly captured snapshot."""
        authenticated = _validate_authenticated_team(team)
        validate_snapshot(snapshot)
        record = snapshot.teams.get(authenticated.team_id)
        if record is None:
            raise ControlPlaneError("team_not_found")
        if record.team_id != authenticated.team_id:
            raise ControlPlaneError("cross_team_policy")
        if not record.active:
            raise ControlPlaneError("team_inactive")
        return ResolvedTeamConfig(
            team=record,
            snapshot_version=snapshot.version,
            snapshot_digest=snapshot.digest,
        )

    def resolve(
        self,
        team: AuthenticatedTeam,
        *,
        snapshot: ControlPlaneSnapshot | None = None,
    ) -> ResolvedTeamConfig:
        """Resolve from a pinned snapshot if supplied, or capture the active snapshot once."""
        pinned = snapshot if snapshot is not None else self.capture_snapshot()
        return self.resolve_for_snapshot(team, pinned)
