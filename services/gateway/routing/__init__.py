"""Foundational routing contracts, separate from the current chat execution path."""

from .backoff import RetryPolicy, RetrySchedule, calculate_backoff_delay, schedule_retry
from .chaos import ChaosDirective, ChaosDirectiveError, ChaosEvidence, parse_chaos_header
from .circuit_breaker import (
    CircuitAdmission,
    CircuitBreakerPolicy,
    CircuitPermit,
    CircuitSnapshot,
    CircuitState,
    InMemoryCircuitBreaker,
)
from .estimator import TokenEstimate, estimate_tokens
from .executor import (
    AttemptRecord,
    ExecutionAccountingError,
    ExecutionAuthorizationError,
    ExecutionCleanupError,
    ExecutionDeadlineError,
    ExecutionInsufficientBudgetError,
    ExecutionPolicy,
    ExecutionResult,
    ExecutionStream,
    ExecutionUnavailableError,
    ResilienceExecutor,
)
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
from .retry import RetryClassification, RetryDecision, classify_failure, evaluate_retry
from .router import CandidateDiscovery

__all__ = [
    "AttemptRecord",
    "ChaosDirective",
    "ChaosDirectiveError",
    "ChaosEvidence",
    "CandidateDiscovery",
    "CircuitAdmission",
    "CircuitBreakerPolicy",
    "CircuitPermit",
    "CircuitSnapshot",
    "CircuitState",
    "ExecutionAccountingError",
    "ExecutionAuthorizationError",
    "ExecutionCleanupError",
    "ExecutionDeadlineError",
    "ExecutionInsufficientBudgetError",
    "ExecutionPolicy",
    "ExecutionResult",
    "ExecutionStream",
    "ExecutionUnavailableError",
    "InMemoryRoutingPolicyRepository",
    "InMemoryCircuitBreaker",
    "ModelProfile",
    "RankedCandidate",
    "RankedPlan",
    "RoutingCandidate",
    "RoutingPlan",
    "RoutingPolicy",
    "RoutingPolicyRepository",
    "RetryClassification",
    "RetryDecision",
    "RetryPolicy",
    "RetrySchedule",
    "ResilienceExecutor",
    "TokenEstimate",
    "classify_failure",
    "calculate_backoff_delay",
    "estimate_cost_inr",
    "estimate_tokens",
    "evaluate_retry",
    "rank_cheapest",
    "rank_fastest",
    "rank_quality",
    "parse_chaos_header",
    "schedule_retry",
]
