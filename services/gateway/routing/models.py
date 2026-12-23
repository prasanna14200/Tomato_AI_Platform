"""Immutable routing contracts; no ranking or provider execution."""

import re
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Literal

from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.providers.base import ModelCapabilities

RoutingStrategy = Literal["cheapest", "fastest", "quality"]
_STRATEGIES = frozenset(("cheapest", "fastest", "quality"))
_PROVIDER_NAME = re.compile(r"[a-z][a-z0-9_-]*\Z")


@dataclass(frozen=True, slots=True)
class RoutingPolicy:
    """Trusted team policy; empty allowed_providers deliberately excludes all."""

    strategy: RoutingStrategy
    allowed_providers: frozenset[str] | None = None

    def __post_init__(self) -> None:
        if type(self.strategy) is not str or self.strategy not in _STRATEGIES:
            raise ValueError("invalid routing strategy")
        allowed = self.allowed_providers
        if allowed is None:
            return
        if isinstance(allowed, (str, bytes)):
            raise ValueError("allowed providers must be a collection")
        try:
            snapshot = frozenset(allowed)
        except TypeError:
            raise ValueError("allowed providers must be a collection") from None
        if any(type(name) is not str or not _PROVIDER_NAME.fullmatch(name) for name in snapshot):
            raise ValueError("invalid allowed provider")
        object.__setattr__(self, "allowed_providers", snapshot)


def _decimal(value: Decimal | None, label: str, *, maximum: Decimal | None = None) -> None:
    if value is None:
        return
    if not isinstance(value, Decimal) or not value.is_finite() or value < 0:
        raise ValueError(f"{label} must be a finite, non-negative Decimal")
    if maximum is not None and value > maximum:
        raise ValueError(f"{label} exceeds its maximum")


@dataclass(frozen=True, slots=True)
class ModelProfile:
    """Optional trusted metrics; prices are INR per million tokens, latency in ms."""

    target: ResolvedTarget
    input_inr_per_million_tokens: Decimal | None = None
    output_inr_per_million_tokens: Decimal | None = None
    latency_estimate_ms: Decimal | None = None
    quality_score: Decimal | None = None  # Inclusive 0-100 scale; no score is inferred.
    metadata_provenance: str | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        if not isinstance(self.target, ResolvedTarget):
            raise ValueError("profile target must be a ResolvedTarget")
        _decimal(self.input_inr_per_million_tokens, "input price")
        _decimal(self.output_inr_per_million_tokens, "output price")
        _decimal(self.latency_estimate_ms, "latency estimate")
        _decimal(self.quality_score, "quality score", maximum=Decimal(100))
        provenance = self.metadata_provenance
        if provenance is not None and (
            not isinstance(provenance, str) or not provenance.strip() or len(provenance) > 200
        ):
            raise ValueError("metadata provenance must be 1-200 nonblank characters")
        if (
            any(
                value is not None
                for value in (
                    self.input_inr_per_million_tokens,
                    self.output_inr_per_million_tokens,
                    self.latency_estimate_ms,
                    self.quality_score,
                )
            )
            and provenance is None
        ):
            raise ValueError("metric provenance is required")


@dataclass(frozen=True, slots=True)
class RoutingCandidate:
    """One registered, capability-eligible model and its optional metrics."""

    profile: ModelProfile
    capabilities: ModelCapabilities = field(repr=False)

    def __post_init__(self) -> None:
        if not isinstance(self.profile, ModelProfile) or not isinstance(
            self.capabilities, ModelCapabilities
        ):
            raise ValueError("candidate requires a model profile and capabilities")

    @property
    def target(self) -> ResolvedTarget:
        return self.profile.target


@dataclass(frozen=True, slots=True)
class RoutingPlan:
    """Lexically ordered eligible candidates; empty means no eligible target."""

    policy: RoutingPolicy | None
    candidates: tuple[RoutingCandidate, ...]

    def __post_init__(self) -> None:
        if self.policy is not None and not isinstance(self.policy, RoutingPolicy):
            raise ValueError("plan policy must be RoutingPolicy or None")
        if not isinstance(self.candidates, tuple) or any(
            not isinstance(candidate, RoutingCandidate) for candidate in self.candidates
        ):
            raise ValueError("plan candidates must be a tuple of RoutingCandidate")
        if self.policy is None and self.candidates:
            raise ValueError("plan without policy must be empty")
        targets = tuple((item.target.provider, item.target.model) for item in self.candidates)
        if len(set(targets)) != len(targets):
            raise ValueError("plan contains duplicate targets")
        if targets != tuple(sorted(targets)):
            raise ValueError("plan candidates must have deterministic lexical order")
