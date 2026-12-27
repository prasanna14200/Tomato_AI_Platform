"""Request correlation and actual provider-attempt identity contracts."""

from .attempts import ActualAttemptEvidence, ActualAttemptId, AttemptIdentityError
from .correlation import (
    CORRELATION_STATE_KEY,
    CorrelationError,
    RequestCorrelation,
    RequestId,
    TraceId,
    bind_authenticated_team,
    current_correlation,
    enter_correlation,
    exit_correlation,
)

__all__ = [
    "CORRELATION_STATE_KEY",
    "ActualAttemptEvidence",
    "ActualAttemptId",
    "AttemptIdentityError",
    "CorrelationError",
    "RequestCorrelation",
    "RequestId",
    "TraceId",
    "bind_authenticated_team",
    "current_correlation",
    "enter_correlation",
    "exit_correlation",
    "BoundedTraceQueue",
    "QueuedTraceEvent",
    "TraceLease",
    "TraceQueueConfig",
    "TraceQueueError",
    "TraceQueueLease",
    "TraceQueueSnapshot",
    "TraceQueueSubmission",
    "TraceSnapshot",
    "TraceSubmission",
    "TraceSubmitter",
    "SQLiteTraceStore",
    "TracePersistenceConfig",
    "TracePersistenceError",
    "TracePersistenceWorker",
    "PersistenceResult",
    "WorkerSnapshot",
    "ProviderMetricConfig",
    "ProviderMetricError",
    "ProviderMetricSeries",
    "ProviderMetricSnapshot",
    "ProviderMetrics",
    "DecisionMetricConfig",
    "DecisionMetricError",
    "DecisionMetricSnapshot",
    "DecisionMetrics",
    "OperationLatencySnapshot",
    "SQLiteTraceReader",
    "TracePage",
    "TraceRetrievalConfig",
    "TraceRetrievalError",
    "UsageExpenditureSeries",
    "UsageExpenditureSnapshot",
    "UsageExpenditureSeries",
    "UsageExpenditureSnapshot",
]


def __getattr__(name: str):
    if name in {
        "BoundedTraceQueue",
        "QueuedTraceEvent",
        "TraceLease",
        "TraceQueueConfig",
        "TraceQueueError",
        "TraceQueueLease",
        "TraceQueueSnapshot",
        "TraceQueueSubmission",
        "TraceSnapshot",
        "TraceSubmission",
        "TraceSubmitter",
    }:
        from . import queue

        return getattr(queue, name)
    if name in {
        "DecisionMetricConfig",
        "DecisionMetricError",
        "DecisionMetricSnapshot",
        "DecisionMetrics",
        "OperationLatencySnapshot",
    }:
        from . import decision_metrics

        return getattr(decision_metrics, name)
    if name in {
        "SQLiteTraceReader",
        "TracePage",
        "TraceRetrievalConfig",
        "TraceRetrievalError",
    }:
        from . import retrieval

        return getattr(retrieval, name)
    if name in {
        "ProviderMetricConfig",
        "ProviderMetricError",
        "ProviderMetricSeries",
        "ProviderMetricSnapshot",
        "ProviderMetrics",
    }:
        from . import metrics

        return getattr(metrics, name)
    if name in {
        "SQLiteTraceStore",
        "TracePersistenceConfig",
        "TracePersistenceError",
        "TracePersistenceWorker",
        "PersistenceResult",
        "WorkerSnapshot",
    }:
        from . import persistence

        return getattr(persistence, name)
    raise AttributeError(name)
