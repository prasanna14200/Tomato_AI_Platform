"""Foundational routing contracts, separate from the current chat execution path."""

from .estimator import TokenEstimate, estimate_tokens
from .models import ModelProfile, RoutingCandidate, RoutingPlan, RoutingPolicy
from .policies import (
    RankedCandidate,
    RankedPlan,
    estimate_cost_inr,
    rank_cheapest,
    rank_fastest,
    rank_quality,
)
from .repository import InMemoryRoutingPolicyRepository, RoutingPolicyRepository
from .router import CandidateDiscovery

__all__ = [
    "CandidateDiscovery",
    "InMemoryRoutingPolicyRepository",
    "ModelProfile",
    "RankedCandidate",
    "RankedPlan",
    "RoutingCandidate",
    "RoutingPlan",
    "RoutingPolicy",
    "RoutingPolicyRepository",
    "TokenEstimate",
    "estimate_cost_inr",
    "estimate_tokens",
    "rank_cheapest",
    "rank_fastest",
    "rank_quality",
]
