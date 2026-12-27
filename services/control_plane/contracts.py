"""Immutable Stage 7.2 control plane configuration contracts and snapshot validation."""

from __future__ import annotations

import hashlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, fields
from datetime import datetime
from decimal import Decimal
from types import MappingProxyType

from services.gateway.accounting.pricing import PricingSnapshot
from services.gateway.accounting.rate_limit import RatePolicy
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.guardrails.cache_eligibility import CachePermissionPolicy
from services.gateway.guardrails.cache_identity import PromptIdentity
from services.gateway.guardrails.pii import PIIProtectionPolicy
from services.gateway.guardrails.policy import GuardrailPolicySnapshot
from services.gateway.guardrails.streaming_compatibility import StreamingProtectionRequirement
from services.gateway.providers.base import ModelCapabilities
from services.gateway.routing.models import ModelProfile, RoutingPolicy

from .errors import ControlPlaneError
from .validation import (
    BUDGET_UNITS_PER_MINOR,
    MAX_ALLOWED_PROVIDERS,
    MAX_BUDGET_MINOR_INR,
    MAX_MODEL_ACCESS_TARGETS,
    MAX_PROVIDERS,
    MAX_SNAPSHOT_CANONICAL_BYTES,
    MAX_TEAMS,
    canonical_decimal_string,
    canonical_json_bytes,
    parse_inr_to_minor,
    require_bool,
    require_digest_value,
    require_provider_name,
    require_strict_int,
    require_target,
    require_team_id,
    require_team_name,
    require_utc_datetime,
    require_version,
)

SNAPSHOT_SCHEMA_VERSION = 1
SNAPSHOT_DIGEST_DOMAIN = b"tomato-ai-platform:control-plane-snapshot:v1\x00"
DIGEST_PARTICIPATING_FIELDS: tuple[str, ...] = (
    "schema_version",
    "version",
    "providers",
    "teams",
)
DIGEST_EXCLUDED_FIELDS: tuple[str, ...] = ("created_at_utc",)

_CAPABILITY_FIELD_NAMES = tuple(item.name for item in fields(ModelCapabilities))
_ALLOWED_COLLECTION_TYPES = (frozenset, set, tuple, list)


def _snapshot_provider_set(value: object) -> frozenset[str] | None:
    if value is None:
        return None
    if type(value) not in _ALLOWED_COLLECTION_TYPES:
        raise ControlPlaneError("invalid_access_policy")
    if len(value) > MAX_ALLOWED_PROVIDERS:
        raise ControlPlaneError("invalid_access_policy")
    items = [require_provider_name(item, reason="invalid_access_policy") for item in value]
    return frozenset(items)


def _snapshot_target_set(value: object, *, allow_none: bool) -> frozenset[ResolvedTarget] | None:
    if value is None:
        if allow_none:
            return None
        raise ControlPlaneError("invalid_access_policy")
    if type(value) not in _ALLOWED_COLLECTION_TYPES:
        raise ControlPlaneError("invalid_access_policy")
    if len(value) > MAX_MODEL_ACCESS_TARGETS:
        raise ControlPlaneError("invalid_access_policy")
    items = [require_target(item, reason="invalid_access_policy") for item in value]
    return frozenset(items)


def _sorted_targets(values: frozenset[ResolvedTarget]) -> list[dict[str, str]]:
    return [
        {"provider": target.provider, "model": target.model}
        for target in sorted(values, key=lambda item: (item.provider, item.model))
    ]


def _validate_capabilities(value: object) -> ModelCapabilities:
    if type(value) is not ModelCapabilities:
        raise ControlPlaneError("invalid_provider_model")
    for field_name in _CAPABILITY_FIELD_NAMES:
        require_bool(getattr(value, field_name), reason="invalid_provider_model")
    return value


def _revalidate_contract(value: object, expected_type: type, *, reason: str) -> None:
    if type(value) is not expected_type:
        raise ControlPlaneError(reason)
    try:
        value.__post_init__()
    except (AttributeError, TypeError, ValueError):
        raise ControlPlaneError(reason) from None


def _canonical_profile(profile: ModelProfile | None) -> dict[str, object] | None:
    if profile is None:
        return None
    return {
        "target": {"provider": profile.target.provider, "model": profile.target.model},
        "input_inr_per_million_tokens": (
            canonical_decimal_string(profile.input_inr_per_million_tokens)
            if profile.input_inr_per_million_tokens is not None
            else None
        ),
        "output_inr_per_million_tokens": (
            canonical_decimal_string(profile.output_inr_per_million_tokens)
            if profile.output_inr_per_million_tokens is not None
            else None
        ),
        "latency_estimate_ms": (
            canonical_decimal_string(profile.latency_estimate_ms)
            if profile.latency_estimate_ms is not None
            else None
        ),
        "quality_score": (
            canonical_decimal_string(profile.quality_score)
            if profile.quality_score is not None
            else None
        ),
        "metadata_provenance": profile.metadata_provenance,
    }


def _canonical_pii_policy(policy: PIIProtectionPolicy | None) -> dict[str, object] | None:
    if policy is None:
        return None
    return {
        "team_id": policy.team_id,
        "mode": policy.mode.value,
        "source_version": policy.source_version,
        "categories": sorted(category.value for category in policy.categories),
        "protection_identity": policy.protection_identity.value,
    }


@dataclass(frozen=True, slots=True)
class RevisionDigest:
    """Deterministic SHA-256 content identity; not a signature or authentication proof."""

    value: str

    def __post_init__(self) -> None:
        require_digest_value(self.value)

    @property
    def hex_digest(self) -> str:
        return self.value.split(":", 1)[1]

    @classmethod
    def from_canonical_bytes(
        cls,
        content: bytes,
        *,
        domain: bytes = SNAPSHOT_DIGEST_DOMAIN,
    ) -> RevisionDigest:
        if type(content) is not bytes or type(domain) is not bytes:
            raise ControlPlaneError("invalid_digest")
        digest = hashlib.sha256(domain + content, usedforsecurity=False).hexdigest()
        return cls(f"sha256:{digest}")

    @classmethod
    def from_canonical_value(
        cls,
        value: object,
        *,
        domain: bytes = SNAPSHOT_DIGEST_DOMAIN,
    ) -> RevisionDigest:
        if type(domain) is not bytes:
            raise ControlPlaneError("invalid_digest")
        payload = canonical_json_bytes(value)
        return cls.from_canonical_bytes(payload, domain=domain)


@dataclass(frozen=True, slots=True)
class ModelAccessPolicy:
    """Conservative provider/model access filter; denied targets always take precedence."""

    allowed_providers: frozenset[str] | None = None
    allowed_models: frozenset[ResolvedTarget] | None = None
    denied_models: frozenset[ResolvedTarget] = frozenset()

    def __post_init__(self) -> None:
        providers = _snapshot_provider_set(self.allowed_providers)
        models = _snapshot_target_set(self.allowed_models, allow_none=True)
        denied = _snapshot_target_set(self.denied_models, allow_none=False)
        assert denied is not None
        object.__setattr__(self, "allowed_providers", providers)
        object.__setattr__(self, "allowed_models", models)
        object.__setattr__(self, "denied_models", denied)

    def allows(self, target: ResolvedTarget) -> bool:
        validated = require_target(target, reason="invalid_access_policy")
        if validated in self.denied_models:
            return False
        if self.allowed_providers is not None and validated.provider not in self.allowed_providers:
            return False
        if self.allowed_models is not None and validated not in self.allowed_models:
            return False
        return True

    def canonical_dict(self) -> dict[str, object]:
        return {
            "allowed_providers": (
                sorted(self.allowed_providers) if self.allowed_providers is not None else None
            ),
            "allowed_models": (
                _sorted_targets(self.allowed_models) if self.allowed_models is not None else None
            ),
            "denied_models": _sorted_targets(self.denied_models),
        }


@dataclass(frozen=True, slots=True)
class BudgetPolicySpec:
    """Declarative budget/RPM policy definition; never represents a live Redis balance."""

    team_id: str
    rate_policy: RatePolicy
    budget_minor_inr: int
    version: str
    accounting_required: bool = False

    def __post_init__(self) -> None:
        require_team_id(self.team_id, reason="invalid_budget_policy")
        _revalidate_contract(self.rate_policy, RatePolicy, reason="invalid_budget_policy")
        require_strict_int(
            self.budget_minor_inr,
            minimum=0,
            maximum=MAX_BUDGET_MINOR_INR,
            reason="invalid_budget_policy",
        )
        require_version(self.version, reason="invalid_budget_policy")
        require_bool(self.accounting_required, reason="invalid_budget_policy")

    @property
    def rpm(self) -> int:
        return self.rate_policy.rpm

    @property
    def initial_budget_units(self) -> int:
        """Exact ``10^-24`` INR units matching the existing Redis budget ledger scale."""
        return self.budget_minor_inr * BUDGET_UNITS_PER_MINOR

    @classmethod
    def from_inr(
        cls,
        *,
        team_id: str,
        rpm: int,
        budget_inr: Decimal | str | int,
        version: str,
        accounting_required: bool = False,
    ) -> BudgetPolicySpec:
        if type(rpm) is not int:
            raise ControlPlaneError("invalid_budget_policy")
        try:
            rate = RatePolicy(rpm)
        except ValueError:
            raise ControlPlaneError("invalid_budget_policy") from None
        minor = parse_inr_to_minor(budget_inr)
        return cls(
            team_id=team_id,
            rate_policy=rate,
            budget_minor_inr=minor,
            version=version,
            accounting_required=accounting_required,
        )

    def canonical_dict(self) -> dict[str, object]:
        return {
            "team_id": self.team_id,
            "rpm": self.rate_policy.rpm,
            "budget_minor_inr": self.budget_minor_inr,
            "version": self.version,
            "accounting_required": self.accounting_required,
        }


@dataclass(frozen=True, slots=True)
class PromptBinding:
    """Structural prompt reference and ownership metadata; registry check is Stage 7.5/7.6."""

    identity: PromptIdentity
    owner_team_id: str | None = None

    def __post_init__(self) -> None:
        _revalidate_contract(self.identity, PromptIdentity, reason="invalid_prompt_binding")
        if self.owner_team_id is not None:
            require_team_id(self.owner_team_id, reason="invalid_prompt_binding")

    def canonical_dict(self) -> dict[str, object]:
        return {
            "prompt_id": self.identity.prompt_id,
            "version": self.identity.version,
            "owner_team_id": self.owner_team_id,
        }


@dataclass(frozen=True, slots=True)
class ProviderModelRecord:
    """Immutable configuration metadata for one concrete provider/model target."""

    target: ResolvedTarget
    capabilities: ModelCapabilities
    profile: ModelProfile | None = None
    enabled: bool = True
    accounting_eligible: bool = False
    version: str = "v1"

    def __post_init__(self) -> None:
        require_target(self.target, reason="invalid_provider_model")
        _validate_capabilities(self.capabilities)
        require_bool(self.enabled, reason="invalid_provider_model")
        require_bool(self.accounting_eligible, reason="invalid_provider_model")
        require_version(self.version, reason="invalid_provider_model")
        if self.profile is not None:
            _revalidate_contract(self.profile, ModelProfile, reason="invalid_provider_model")
            if self.profile.target != self.target:
                raise ControlPlaneError("target_mismatch")
        if self.accounting_eligible:
            if self.profile is None:
                raise ControlPlaneError("invalid_accounting_configuration")
            try:
                PricingSnapshot.from_profile(self.profile)
            except ValueError:
                raise ControlPlaneError("invalid_accounting_configuration") from None

    def canonical_dict(self) -> dict[str, object]:
        return {
            "target": {"provider": self.target.provider, "model": self.target.model},
            "capabilities": {
                field_name: getattr(self.capabilities, field_name)
                for field_name in _CAPABILITY_FIELD_NAMES
            },
            "profile": _canonical_profile(self.profile),
            "enabled": self.enabled,
            "accounting_eligible": self.accounting_eligible,
            "version": self.version,
        }


@dataclass(frozen=True, slots=True)
class TeamConfigRecord:
    """Immutable per-team policy bundle reusing existing gateway domain contracts."""

    team_id: str
    name: str
    active: bool
    version: str
    default_target: ResolvedTarget | None = None
    routing_policy: RoutingPolicy | None = None
    model_access: ModelAccessPolicy | None = None
    budget_policy: BudgetPolicySpec | None = None
    guardrail_policy: GuardrailPolicySnapshot | None = None
    input_pii_policy: PIIProtectionPolicy | None = None
    output_pii_policy: PIIProtectionPolicy | None = None
    streaming_requirement: StreamingProtectionRequirement | None = None
    cache_permission: CachePermissionPolicy | None = None
    prompt_binding: PromptBinding | None = None

    def __post_init__(self) -> None:
        require_team_id(self.team_id, reason="invalid_team_config")
        require_team_name(self.name, reason="invalid_team_config")
        require_bool(self.active, reason="invalid_team_config")
        require_version(self.version, reason="invalid_team_config")
        if self.default_target is not None:
            require_target(self.default_target, reason="invalid_team_config")
        if self.routing_policy is not None:
            _revalidate_contract(self.routing_policy, RoutingPolicy, reason="invalid_team_config")
            if self.routing_policy.allowed_providers is not None:
                for provider in self.routing_policy.allowed_providers:
                    require_provider_name(provider, reason="invalid_team_config")
        if self.model_access is not None:
            _revalidate_contract(
                self.model_access, ModelAccessPolicy, reason="invalid_access_policy"
            )
        if self.budget_policy is not None:
            _revalidate_contract(
                self.budget_policy, BudgetPolicySpec, reason="invalid_budget_policy"
            )
            if self.budget_policy.team_id != self.team_id:
                raise ControlPlaneError("cross_team_policy")
        if self.guardrail_policy is not None:
            _revalidate_contract(
                self.guardrail_policy, GuardrailPolicySnapshot, reason="invalid_team_config"
            )
            if self.guardrail_policy.team_id != self.team_id:
                raise ControlPlaneError("cross_team_policy")
        if self.input_pii_policy is not None:
            _revalidate_contract(
                self.input_pii_policy, PIIProtectionPolicy, reason="invalid_team_config"
            )
            if self.input_pii_policy.team_id != self.team_id:
                raise ControlPlaneError("cross_team_policy")
        if self.output_pii_policy is not None:
            _revalidate_contract(
                self.output_pii_policy, PIIProtectionPolicy, reason="invalid_team_config"
            )
            if self.output_pii_policy.team_id != self.team_id:
                raise ControlPlaneError("cross_team_policy")
        if self.streaming_requirement is not None:
            _revalidate_contract(
                self.streaming_requirement,
                StreamingProtectionRequirement,
                reason="invalid_team_config",
            )
            if self.streaming_requirement.team_id != self.team_id:
                raise ControlPlaneError("cross_team_policy")
        if self.cache_permission is not None:
            _revalidate_contract(
                self.cache_permission, CachePermissionPolicy, reason="invalid_team_config"
            )
            if self.cache_permission.team_id != self.team_id:
                raise ControlPlaneError("cross_team_policy")
        if self.prompt_binding is not None:
            _revalidate_contract(
                self.prompt_binding, PromptBinding, reason="invalid_prompt_binding"
            )
            if (
                self.prompt_binding.owner_team_id is not None
                and self.prompt_binding.owner_team_id != self.team_id
            ):
                raise ControlPlaneError("cross_team_policy")

    def canonical_dict(self) -> dict[str, object]:
        routing = (
            {
                "strategy": self.routing_policy.strategy,
                "allowed_providers": (
                    sorted(self.routing_policy.allowed_providers)
                    if self.routing_policy.allowed_providers is not None
                    else None
                ),
            }
            if self.routing_policy is not None
            else None
        )
        guardrail = (
            {
                "team_id": self.guardrail_policy.team_id,
                "source_version": self.guardrail_policy.source_version,
                "policy_version": self.guardrail_policy.policy_version.value,
                "blocked_topics": list(self.guardrail_policy.blocked_topics),
            }
            if self.guardrail_policy is not None
            else None
        )
        streaming = (
            {
                "team_id": self.streaming_requirement.team_id,
                "output_protection": self.streaming_requirement.output_protection,
                "authority": self.streaming_requirement.authority,
                "version": self.streaming_requirement.version,
                "pii_policy": _canonical_pii_policy(self.streaming_requirement.pii_policy),
            }
            if self.streaming_requirement is not None
            else None
        )
        cache_perm = (
            {
                "team_id": self.cache_permission.team_id,
                "enabled": self.cache_permission.enabled,
                "version": self.cache_permission.version,
            }
            if self.cache_permission is not None
            else None
        )
        return {
            "team_id": self.team_id,
            "name": self.name,
            "active": self.active,
            "version": self.version,
            "default_target": (
                {"provider": self.default_target.provider, "model": self.default_target.model}
                if self.default_target is not None
                else None
            ),
            "routing_policy": routing,
            "model_access": (
                self.model_access.canonical_dict() if self.model_access is not None else None
            ),
            "budget_policy": (
                self.budget_policy.canonical_dict() if self.budget_policy is not None else None
            ),
            "guardrail_policy": guardrail,
            "input_pii_policy": _canonical_pii_policy(self.input_pii_policy),
            "output_pii_policy": _canonical_pii_policy(self.output_pii_policy),
            "streaming_requirement": streaming,
            "cache_permission": cache_perm,
            "prompt_binding": (
                self.prompt_binding.canonical_dict() if self.prompt_binding is not None else None
            ),
        }


def _snapshot_canonical_payload(
    *,
    version: str,
    providers: Mapping[ResolvedTarget, ProviderModelRecord],
    teams: Mapping[str, TeamConfigRecord],
) -> dict[str, object]:
    ordered_providers = [
        providers[target].canonical_dict()
        for target in sorted(providers, key=lambda item: (item.provider, item.model))
    ]
    ordered_teams = [teams[team_id].canonical_dict() for team_id in sorted(teams)]
    return {
        "schema_version": SNAPSHOT_SCHEMA_VERSION,
        "version": version,
        "providers": ordered_providers,
        "teams": ordered_teams,
    }


def _validate_team_access_consistency(team: TeamConfigRecord) -> None:
    routing_providers = (
        team.routing_policy.allowed_providers if team.routing_policy is not None else None
    )
    access = team.model_access
    if access is None:
        return
    if (
        routing_providers
        and access.allowed_providers
        and routing_providers.isdisjoint(access.allowed_providers)
    ):
        raise ControlPlaneError("inconsistent_access_policy")
    if access.allowed_models:
        if access.allowed_providers and any(
            target.provider not in access.allowed_providers for target in access.allowed_models
        ):
            raise ControlPlaneError("inconsistent_access_policy")
        if routing_providers and any(
            target.provider not in routing_providers for target in access.allowed_models
        ):
            raise ControlPlaneError("inconsistent_access_policy")


def validate_snapshot(snapshot: ControlPlaneSnapshot) -> None:
    """Validate structural, ownership, cross-domain, and digest invariants on a snapshot.

    Note: Accounting eligibility is statically checked against ``default_target`` only.
    Runtime fallback candidate eligibility depends on request-level discovery and
    capabilities, remains enforced by ``ResilienceExecutor`` (Stage 4.10), and is
    deferred for broader static policy checks to Stages 7.4/7.7.
    """
    if type(snapshot) is not ControlPlaneSnapshot:
        raise ControlPlaneError("invalid_configuration")
    require_version(snapshot.version)
    if not isinstance(snapshot.teams, Mapping) or not isinstance(snapshot.providers, Mapping):
        raise ControlPlaneError("invalid_configuration")
    if len(snapshot.teams) > MAX_TEAMS or len(snapshot.providers) > MAX_PROVIDERS:
        raise ControlPlaneError("configuration_too_large")
    if snapshot.created_at_utc is not None:
        require_utc_datetime(snapshot.created_at_utc, reason="invalid_configuration")
    _revalidate_contract(snapshot.digest, RevisionDigest, reason="invalid_digest")

    for target, provider_record in snapshot.providers.items():
        require_target(target, reason="invalid_provider_model")
        _revalidate_contract(provider_record, ProviderModelRecord, reason="invalid_provider_model")
        if target != provider_record.target:
            raise ControlPlaneError("mapping_key_mismatch")

    for team_id, team_record in snapshot.teams.items():
        require_team_id(team_id, reason="invalid_team_config")
        _revalidate_contract(team_record, TeamConfigRecord, reason="invalid_team_config")
        if team_id != team_record.team_id:
            raise ControlPlaneError("mapping_key_mismatch")
        _validate_team_access_consistency(team_record)
        default_target = team_record.default_target
        if default_target is not None:
            provider_record = snapshot.providers.get(default_target)
            if provider_record is None:
                raise ControlPlaneError("missing_default_target")
            if not provider_record.enabled:
                raise ControlPlaneError("disabled_default_target")
            if (
                team_record.routing_policy is not None
                and team_record.routing_policy.allowed_providers is not None
                and default_target.provider not in team_record.routing_policy.allowed_providers
            ):
                raise ControlPlaneError("disallowed_default_target")
            if team_record.model_access is not None and not team_record.model_access.allows(
                default_target
            ):
                raise ControlPlaneError("disallowed_default_target")
            if (
                team_record.budget_policy is not None
                and team_record.budget_policy.accounting_required
                and not provider_record.accounting_eligible
            ):
                raise ControlPlaneError("invalid_accounting_configuration")

    payload_bytes = canonical_json_bytes(
        _snapshot_canonical_payload(
            version=snapshot.version,
            providers=snapshot.providers,
            teams=snapshot.teams,
        )
    )
    if len(payload_bytes) > MAX_SNAPSHOT_CANONICAL_BYTES:
        raise ControlPlaneError("configuration_too_large")
    expected = RevisionDigest.from_canonical_bytes(payload_bytes)
    if snapshot.digest != expected:
        raise ControlPlaneError("digest_mismatch")


@dataclass(frozen=True, slots=True)
class ControlPlaneSnapshot:
    """Coherent, immutable control plane configuration snapshot with content digest."""

    version: str
    teams: Mapping[str, TeamConfigRecord]
    providers: Mapping[ResolvedTarget, ProviderModelRecord]
    digest: RevisionDigest | None = None
    created_at_utc: datetime | None = field(default=None)

    def __post_init__(self) -> None:
        require_version(self.version)
        if not isinstance(self.teams, Mapping) or not isinstance(self.providers, Mapping):
            raise ControlPlaneError("invalid_configuration")
        if self.created_at_utc is not None:
            require_utc_datetime(self.created_at_utc, reason="invalid_configuration")

        if len(self.providers) > MAX_PROVIDERS or len(self.teams) > MAX_TEAMS:
            raise ControlPlaneError("configuration_too_large")

        copied_providers: dict[ResolvedTarget, ProviderModelRecord] = {}
        for target, record in self.providers.items():
            require_target(target, reason="invalid_provider_model")
            _revalidate_contract(record, ProviderModelRecord, reason="invalid_provider_model")
            if target != record.target:
                raise ControlPlaneError("mapping_key_mismatch")
            copied_providers[target] = record

        copied_teams: dict[str, TeamConfigRecord] = {}
        for team_id, record in self.teams.items():
            require_team_id(team_id, reason="invalid_team_config")
            _revalidate_contract(record, TeamConfigRecord, reason="invalid_team_config")
            if team_id != record.team_id:
                raise ControlPlaneError("mapping_key_mismatch")
            copied_teams[team_id] = record

        ordered_providers = {
            target: copied_providers[target]
            for target in sorted(copied_providers, key=lambda item: (item.provider, item.model))
        }
        ordered_teams = {team_id: copied_teams[team_id] for team_id in sorted(copied_teams)}

        object.__setattr__(self, "providers", MappingProxyType(ordered_providers))
        object.__setattr__(self, "teams", MappingProxyType(ordered_teams))

        payload_bytes = canonical_json_bytes(
            _snapshot_canonical_payload(
                version=self.version,
                providers=self.providers,
                teams=self.teams,
            )
        )
        if len(payload_bytes) > MAX_SNAPSHOT_CANONICAL_BYTES:
            raise ControlPlaneError("configuration_too_large")
        computed = RevisionDigest.from_canonical_bytes(payload_bytes)
        if self.digest is None:
            object.__setattr__(self, "digest", computed)
        else:
            _revalidate_contract(self.digest, RevisionDigest, reason="invalid_digest")
            if self.digest != computed:
                raise ControlPlaneError("digest_mismatch")

        validate_snapshot(self)

    @classmethod
    def from_records(
        cls,
        *,
        version: str,
        teams: Sequence[TeamConfigRecord],
        providers: Sequence[ProviderModelRecord],
        digest: RevisionDigest | None = None,
        created_at_utc: datetime | None = None,
    ) -> ControlPlaneSnapshot:
        """Build a snapshot from sequences, rejecting duplicates before dict construction."""
        if type(teams) not in (tuple, list) or type(providers) not in (tuple, list):
            raise ControlPlaneError("invalid_configuration")
        if len(teams) > MAX_TEAMS or len(providers) > MAX_PROVIDERS:
            raise ControlPlaneError("configuration_too_large")

        provider_map: dict[ResolvedTarget, ProviderModelRecord] = {}
        for record in providers:
            _revalidate_contract(record, ProviderModelRecord, reason="invalid_provider_model")
            if record.target in provider_map:
                raise ControlPlaneError("duplicate_provider_model")
            provider_map[record.target] = record

        team_map: dict[str, TeamConfigRecord] = {}
        for record in teams:
            _revalidate_contract(record, TeamConfigRecord, reason="invalid_team_config")
            if record.team_id in team_map:
                raise ControlPlaneError("duplicate_team")
            team_map[record.team_id] = record

        return cls(
            version=version,
            teams=team_map,
            providers=provider_map,
            digest=digest,
            created_at_utc=created_at_utc,
        )

    def canonical_bytes(self) -> bytes:
        return canonical_json_bytes(
            _snapshot_canonical_payload(
                version=self.version,
                providers=self.providers,
                teams=self.teams,
            )
        )

    def compute_digest(self) -> RevisionDigest:
        return RevisionDigest.from_canonical_bytes(self.canonical_bytes())
