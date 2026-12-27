"""Standalone provider/model eligibility resolution for control-plane snapshots."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType

from services.gateway.api.schemas import (
    ChatCompletionRequest,
    JSONObjectResponseFormat,
    JSONSchemaResponseFormat,
)
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.providers.base import ModelCapabilities
from services.gateway.routing.models import ModelProfile

from .contracts import ControlPlaneSnapshot, ProviderModelRecord, RevisionDigest
from .errors import ControlPlaneError
from .team_resolver import ResolvedTeamConfig


@dataclass(frozen=True, slots=True)
class ResolvedProviderPolicy:
    """Immutable provider/model eligibility decision for one pinned team snapshot."""

    team_id: str
    snapshot_version: str
    snapshot_digest: RevisionDigest
    candidates: tuple[ResolvedTarget, ...]
    explicit_target: ResolvedTarget | None
    accounting_required: bool
    profiles: Mapping[ResolvedTarget, ModelProfile] = field(default_factory=dict, repr=False)
    capabilities: Mapping[ResolvedTarget, ModelCapabilities] = field(
        default_factory=dict, repr=False
    )
    snapshot: object = field(default=None, repr=False, compare=False)

    def __post_init__(self) -> None:
        if type(self.team_id) is not str or type(self.snapshot_version) is not str:
            raise ControlPlaneError("invalid_configuration")
        if type(self.snapshot_digest) is not RevisionDigest:
            raise ControlPlaneError("invalid_configuration")
        if self.explicit_target is not None and type(self.explicit_target) is not ResolvedTarget:
            raise ControlPlaneError("invalid_configuration")
        if type(self.candidates) is not tuple:
            raise ControlPlaneError("invalid_configuration")
        targets = tuple(item for item in self.candidates)
        if any(type(item) is not ResolvedTarget for item in targets):
            raise ControlPlaneError("invalid_configuration")
        if len(set(targets)) != len(targets):
            raise ControlPlaneError("invalid_configuration")
        if targets != tuple(sorted(targets, key=lambda item: (item.provider, item.model))):
            raise ControlPlaneError("invalid_configuration")
        if self.explicit_target is not None and self.explicit_target not in targets:
            raise ControlPlaneError("disallowed_default_target")
        if type(self.accounting_required) is not bool:
            raise ControlPlaneError("invalid_configuration")
        if not isinstance(self.profiles, Mapping):
            raise ControlPlaneError("invalid_configuration")
        if not isinstance(self.capabilities, Mapping):
            raise ControlPlaneError("invalid_configuration")
        if self.snapshot is not None and type(self.snapshot) is not ControlPlaneSnapshot:
            raise ControlPlaneError("invalid_configuration")
        profile_map = dict(self.profiles)
        capability_map = dict(self.capabilities)
        if set(profile_map) != set(targets) or set(capability_map) != set(targets):
            raise ControlPlaneError("invalid_provider_policy")
        for target in targets:
            profile = profile_map[target]
            if type(profile) is not ModelProfile or profile.target != target:
                raise ControlPlaneError("invalid_provider_policy")
            if type(capability_map[target]) is not ModelCapabilities:
                raise ControlPlaneError("invalid_provider_policy")
        object.__setattr__(self, "profiles", MappingProxyType(profile_map))
        object.__setattr__(self, "capabilities", MappingProxyType(capability_map))
        if self.snapshot is not None:
            snapshot = self.snapshot
            if snapshot.version != self.snapshot_version or snapshot.digest != self.snapshot_digest:
                raise ControlPlaneError("stale_revision")
            team = snapshot.teams.get(self.team_id)
            if team is None or team.team_id != self.team_id:
                raise ControlPlaneError("cross_team_policy")


class ProviderPolicyResolver:
    """Resolve provider/model eligibility without provider I/O or accounting effects.

    Accounting precedence: mandatory team accounting remains mandatory and cannot
    be disabled by a caller override. A caller may set accounting to True for an
    otherwise optional policy, while None preserves the team setting.
    """

    def __init__(self) -> None:
        pass

    def resolve(
        self,
        resolved_team: ResolvedTeamConfig,
        snapshot: ControlPlaneSnapshot,
        *,
        request: ChatCompletionRequest | None = None,
        explicit_target: ResolvedTarget | None = None,
        accounting_required: bool | None = None,
    ) -> ResolvedProviderPolicy:
        if type(resolved_team) is not ResolvedTeamConfig:
            raise ControlPlaneError("invalid_configuration")
        if type(snapshot) is not ControlPlaneSnapshot:
            raise ControlPlaneError("invalid_configuration")
        if resolved_team.snapshot_digest != snapshot.digest:
            raise ControlPlaneError("stale_revision")
        if resolved_team.team.team_id not in snapshot.teams:
            raise ControlPlaneError("team_not_found")

        team = resolved_team.team
        if not team.active:
            raise ControlPlaneError("team_inactive")

        mandatory_accounting = (
            team.budget_policy is not None and team.budget_policy.accounting_required
        )
        accounting = mandatory_accounting
        if accounting_required is not None:
            if type(accounting_required) is not bool:
                raise ControlPlaneError("invalid_accounting_configuration")
            if not mandatory_accounting:
                accounting = accounting_required

        access = team.model_access
        targets: list[ResolvedTarget] = []
        profiles: dict[ResolvedTarget, ModelProfile] = {}
        capabilities: dict[ResolvedTarget, ModelCapabilities] = {}
        for target, record in snapshot.providers.items():
            if type(target) is not ResolvedTarget or type(record) is not ProviderModelRecord:
                raise ControlPlaneError("invalid_provider_model")
            if not record.enabled:
                continue
            if accounting and not record.accounting_eligible:
                continue
            if access is not None and not access.allows(target):
                continue
            if team.routing_policy is not None:
                allowed = team.routing_policy.allowed_providers
                if allowed is not None and target.provider not in allowed:
                    continue
            if explicit_target is not None and target != explicit_target:
                continue
            if request is not None:
                if not self._supports_request(record.capabilities, request):
                    continue
            targets.append(target)
            profiles[target] = (
                record.profile if record.profile is not None else ModelProfile(target)
            )
            capabilities[target] = record.capabilities

        targets = sorted(set(targets), key=lambda item: (item.provider, item.model))

        if explicit_target is not None:
            if explicit_target not in targets:
                raise ControlPlaneError("disallowed_default_target")

        if explicit_target is None and team.default_target is not None:
            if team.default_target not in targets:
                raise ControlPlaneError("disallowed_default_target")

        return ResolvedProviderPolicy(
            team_id=team.team_id,
            snapshot_version=snapshot.version,
            snapshot_digest=snapshot.digest,
            candidates=tuple(targets),
            explicit_target=explicit_target,
            accounting_required=accounting,
            profiles=MappingProxyType(dict(profiles)),
            capabilities=MappingProxyType(dict(capabilities)),
            snapshot=snapshot,
        )

    @staticmethod
    def _supports_request(
        capabilities: ModelCapabilities,
        request: ChatCompletionRequest,
    ) -> bool:
        if type(capabilities) is not ModelCapabilities:
            return False
        if not capabilities.text_chat:
            return False
        if request.stream and not capabilities.streaming:
            return False
        if request.tools and not capabilities.function_tools:
            return False
        if request.stream and request.tools and not capabilities.streamed_tool_calls:
            return False
        if request.response_format is not None:
            if (
                isinstance(request.response_format, JSONObjectResponseFormat)
                and not capabilities.json_object_output
            ):
                return False
            if (
                isinstance(request.response_format, JSONSchemaResponseFormat)
                and not capabilities.json_schema_output
            ):
                return False
        if request.stream_options is not None and request.stream_options.include_usage:
            if not capabilities.token_usage_reporting:
                return False
            if not capabilities.streaming_usage_reporting:
                return False
        return True


def resolve_provider_policy(
    resolved_team: ResolvedTeamConfig,
    snapshot: ControlPlaneSnapshot,
    *,
    request: ChatCompletionRequest | None = None,
    explicit_target: ResolvedTarget | None = None,
    accounting_required: bool | None = None,
) -> ResolvedProviderPolicy:
    return ProviderPolicyResolver().resolve(
        resolved_team,
        snapshot,
        request=request,
        explicit_target=explicit_target,
        accounting_required=accounting_required,
    )
