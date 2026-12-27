# Stage 6.10 observability acceptance evidence

This matrix records source and test evidence for the 60 requested scenarios. DIRECT means the named test exercises the stated behavior; INDIRECT means the behavior follows from a narrower test plus the cited source path. Evidence is local, mocked or real Redis as stated by the test; it is not live provider or production evidence.

Test-module abbreviations: `GW` = `tests/integration/test_observability_gateway.py`; `ER` = `tests/integration/test_eval_provisioning_real.py`; `GR` = `tests/integration/test_guardrail_gateway_real.py`; `EX` = `tests/unit/test_routing_executor.py`; `PE` = `tests/unit/test_provider_metrics.py`; `DM` = `tests/unit/test_decision_metrics.py`; `EV` = `tests/unit/test_observability_events.py`; `TR` = `tests/unit/test_trace_retrieval.py`; `TP` = `tests/unit/test_trace_persistence.py`; `Q` = `tests/unit/test_observability_queue.py`; `RC` = `tests/unit/test_request_correlation.py`. Each `test_...` below is the exact function name in that module. Source references use repository-relative `path::function` notation; additional paths identify supporting code.

| # | Scenario | Coverage | Test function | Source evidence |
|---:|---|---|---|---|
| 1 | Authenticated successful request | DIRECT | GW:test_gateway_request_persists_and_retrieves_correlated_attempt | `services/gateway/auth/dependencies.py::get_authenticated_team`, `services/gateway/main.py` |
| 2 | Consistent request ID | DIRECT | GW:test_gateway_request_persists_and_retrieves_correlated_attempt | `services/gateway/observability/correlation.py::enter_correlation` |
| 3 | Consistent trace ID | DIRECT | GW:test_gateway_request_persists_and_retrieves_correlated_attempt | `services/gateway/observability/correlation.py::enter_correlation` |
| 4 | Trusted tenant binding | DIRECT | GW:test_gateway_request_persists_and_retrieves_correlated_attempt | `services/gateway/auth/dependencies.py::get_authenticated_team` |
| 5 | Independent simultaneous requests | DIRECT | RC:test_concurrent_gateway_requests_bind_only_their_authenticated_teams | `services/gateway/observability/correlation.py::enter_correlation`, `services/gateway/main.py` |
| 6 | Request validation failure | DIRECT | GW:test_failed_chat_requests_have_one_terminal_event_without_provider_attempt | `services/gateway/main.py::GatewayApplication.__call__`, `services/gateway/api/chat.py` |
| 7 | Authentication failure | DIRECT | GW:test_failed_chat_requests_have_one_terminal_event_without_provider_attempt | `services/gateway/auth/dependencies.py::auth_http_error_handler` |
| 8 | Correct terminal request outcome | DIRECT | GW:test_stream_terminal_trace_distinguishes_complete_and_partial_failure | `services/gateway/main.py::GatewayApplication.__call__`, `services/gateway/api/streaming.py` |
| 9 | No duplicate terminal evidence | DIRECT | GW:test_failed_chat_requests_have_one_terminal_event_without_provider_attempt | `services/gateway/main.py::GatewayApplication.__call__` |
| 10 | No fabricated operation evidence | DIRECT | GW:test_failed_chat_requests_have_one_terminal_event_without_provider_attempt | `services/gateway/main.py::GatewayApplication.__call__`, `services/gateway/routing/executor.py` |
| 11 | JSON provider success | DIRECT | GW:test_gateway_request_persists_and_retrieves_correlated_attempt | `services/gateway/routing/executor.py::ResilienceExecutor.complete` |
| 12 | Streaming provider success | DIRECT | GW:test_stream_terminal_trace_distinguishes_complete_and_partial_failure | `services/gateway/api/streaming.py::OwnedStreamingResponse._events` |
| 13 | Retry success | DIRECT | PE:test_retry_and_fallback_count_only_actual_invocations | `services/gateway/routing/executor.py::ResilienceExecutor.complete` |
| 14 | Fallback success | DIRECT | ER:test_real_redis_http_retry_fallback_one_rpm_and_independent_accounting | `services/gateway/routing/executor.py::ResilienceExecutor.complete` |
| 15 | Exhausted candidates | DIRECT | EX:test_open_circuit_skips_primary_and_all_unavailable_fails_safely | `services/gateway/routing/executor.py::ResilienceExecutor.complete` |
| 16 | Unique actual-attempt identifiers | DIRECT | PE:test_retry_and_fallback_count_only_actual_invocations | `services/gateway/observability/attempts.py::ActualAttemptEvidence.new`, `services/gateway/routing/executor.py` |
| 17 | Circuit-open synthetic skip | DIRECT | EX:test_circuit_open_trace_skips_provider_without_actual_attempt_identity | `services/gateway/routing/executor.py::ResilienceExecutor._admit` |
| 18 | Financial denial without provider invocation | DIRECT | EX:test_accounting_trace_preserves_uncertain_and_pre_invocation_denial | `services/gateway/routing/executor.py::ResilienceExecutor._admit` |
| 19 | Partial streaming failure | DIRECT | GW:test_stream_terminal_trace_distinguishes_complete_and_partial_failure | `services/gateway/api/streaming.py::OwnedStreamingResponse._events` |
| 20 | Cancellation during provider execution | DIRECT | PE:test_stream_cancellation_finalizes_active_measurement_once | `services/gateway/routing/executor.py::ResilienceExecutor.stream` |
| 21 | Estimated usage | DIRECT | EV:test_routing_plan_event_does_not_claim_actual_provider_execution | `services/gateway/chat/service.py::ChatService._emit_routing`, `services/gateway/observability/events.py` |
| 22 | Validated usage | DIRECT | ER:test_real_redis_http_exact_settlement_before_provider_mutation | `services/gateway/observability/metrics.py::ProviderMetrics.finish` |
| 23 | Known zero usage | DIRECT | EX:test_accounting_stream_preserves_explicit_usage_request_and_zero_usage | `services/gateway/routing/executor.py::ResilienceExecutor.stream` |
| 24 | Unavailable usage | DIRECT | PE:test_failed_and_cancelled_terminal_usage_is_unknown_and_expenditure_unavailable | `services/gateway/observability/metrics.py::ProviderMetrics.finish` |
| 25 | Reservation evidence | DIRECT | EX:test_accounting_trace_uses_confirmed_authorization_and_settlement_evidence | `services/gateway/routing/executor.py::ResilienceExecutor._trace_accounting` |
| 26 | Settlement evidence | DIRECT | ER:test_real_redis_http_exact_settlement_before_provider_mutation | `services/gateway/routing/executor.py::ResilienceExecutor._trace_accounting` |
| 27 | Uncertain liability evidence | DIRECT | EX:test_accounting_trace_preserves_uncertain_and_pre_invocation_denial | `services/gateway/routing/executor.py::ResilienceExecutor._trace_accounting` |
| 28 | Exact monetary representation | DIRECT | ER:test_real_redis_http_exact_settlement_before_provider_mutation | `services/gateway/observability/events.py::AccountingOutcomeEvent.__post_init__`, `services/gateway/accounting/budget.py` |
| 29 | Financial telemetry failure isolation | DIRECT | ER:test_real_redis_http_exact_settlement_before_provider_mutation | `services/gateway/routing/executor.py::ResilienceExecutor._trace_accounting` |
| 30 | Redis remains authoritative | DIRECT | ER:test_real_redis_http_exact_settlement_before_provider_mutation | `services/gateway/accounting/budget.py::BudgetReservationService.settle` |
| 31 | Cache hit without provider attempt | DIRECT | GR:test_actual_redis_guardrail_cache_miss_then_hit | `services/gateway/chat/service.py::ChatService._try_cache_hit` |
| 32 | Cache miss with provider execution | DIRECT | GR:test_actual_redis_miss_hit_rpm_and_settlement | `services/gateway/chat/service.py::ChatService._try_cache_hit` |
| 33 | Cache bypass | DIRECT | DM:test_bypass_decisions_do_not_fabricate_operation_latency | `services/gateway/observability/decision_metrics.py::DecisionMetrics.bypass_cache` |
| 34 | Cache backend unavailable | DIRECT | DM:test_unsafe_cache_lookup_and_backend_failure_have_distinct_trace_outcomes | `services/gateway/observability/decision_metrics.py::DecisionMetrics._emit` |
| 35 | Unsafe cached evidence | DIRECT | DM:test_unsafe_cache_lookup_and_backend_failure_have_distinct_trace_outcomes | `services/gateway/observability/decision_metrics.py::DecisionMetrics._emit` |
| 36 | Cache write success | DIRECT | DM:test_cache_write_and_guardrail_cancellation_have_sanitized_trace_outcomes | `services/gateway/observability/decision_metrics.py::DecisionMetrics._emit` |
| 37 | Cache write failure | DIRECT | DM:test_cache_write_and_guardrail_cancellation_have_sanitized_trace_outcomes | `services/gateway/observability/decision_metrics.py::DecisionMetrics._emit` |
| 38 | Guardrail allow | DIRECT | DM:test_guardrail_phases_and_evaluation_error_are_separate | `services/gateway/observability/decision_metrics.py::DecisionMetrics.run_guardrail` |
| 39 | Guardrail block | DIRECT | DM:test_guardrail_block_and_failure_trace_outcomes_are_fixed | `services/gateway/observability/decision_metrics.py::DecisionMetrics._emit` |
| 40 | Sanitized redaction or guardrail failure evidence | DIRECT | DM:test_guardrail_redaction_event_serializes_with_fixed_sanitized_fields | `services/gateway/observability/decision_metrics.py::DecisionMetrics._emit` |
| 41 | Actual gateway request produces persisted trace | DIRECT | GW:test_gateway_request_persists_and_retrieves_correlated_attempt | `services/gateway/observability/persistence.py::TracePersistenceWorker._persist` |
| 42 | Correlated provider-attempt evidence retrieved | DIRECT | GW:test_gateway_request_persists_and_retrieves_correlated_attempt | `services/gateway/observability/retrieval.py::SQLiteTraceReader.fetch_page` |
| 43 | Financial and usage evidence represented accurately | DIRECT | ER:test_real_redis_http_exact_settlement_before_provider_mutation | `services/gateway/observability/events.py::AccountingOutcomeEvent.__post_init__` |
| 44 | Cache and guardrail evidence represented accurately | DIRECT | GW:test_http_cache_and_guardrail_decisions_persist_and_retrieve | `services/gateway/observability/decision_metrics.py::DecisionMetrics._emit`, `services/gateway/observability/persistence.py` |
| 45 | Tenant-isolated retrieval | DIRECT | TR:test_authenticated_api_is_tenant_scoped_and_disabled_by_default | `services/gateway/observability/retrieval.py::SQLiteTraceReader.fetch_page` |
| 46 | Stable pagination | DIRECT | TR:test_tenant_scoped_ordered_pages_and_read_only_database | `services/gateway/observability/retrieval.py::SQLiteTraceReader.fetch_page` |
| 47 | Existing persisted event compatibility | DIRECT | GW:test_pre_stage_610_canonical_events_remain_retrievable | `services/gateway/observability/events.py::parse_event`, `services/gateway/observability/retrieval.py` |
| 48 | Corrupted evidence rejected safely | DIRECT | TR:test_corrupted_stored_evidence_fails_closed | `services/gateway/observability/retrieval.py::SQLiteTraceReader._read` |
| 49 | Queue saturation and dropped evidence | DIRECT | DM:test_trace_events_use_bound_team_and_queue_overflow_is_independent | `services/gateway/observability/queue.py::BoundedTraceQueue.submit` |
| 50 | Persistence failure isolation | DIRECT | ER:test_real_redis_http_exact_settlement_before_provider_mutation | `services/gateway/observability/persistence.py::TracePersistenceWorker._persist`, `services/gateway/accounting/budget.py` |
| 51 | Bounded metrics cardinality | DIRECT | PE:test_usage_expenditure_capacity_and_monetary_saturation | `services/gateway/observability/metrics.py::ProviderMetrics.begin` |
| 52 | Bounded asynchronous work | DIRECT | Q:test_exact_count_and_byte_boundaries | `services/gateway/observability/queue.py::BoundedTraceQueue.submit`, `services/gateway/observability/persistence.py` |
| 53 | Observer failure isolation | DIRECT | GW:test_trace_submission_failure_does_not_change_gateway_success | `services/gateway/observability/submission.py::submit_request_event` |
| 54 | Retrieval unavailable without chat disruption | DIRECT | GW:test_trace_read_unavailability_does_not_disrupt_chat | `services/gateway/api/traces.py::get_trace` |
| 55 | Partial startup failure cleanup | DIRECT | TR:test_partial_startup_failure_releases_claimed_queue_store_and_client | `services/gateway/main.py::create_app.lifespan` |
| 56 | Shutdown cancellation | DIRECT | TR:test_application_shutdown_cancellation_retains_active_read_and_propagates | `services/gateway/main.py::create_app.lifespan` |
| 57 | Separate application instances | DIRECT | TR:test_separate_application_readers_keep_database_configuration_isolated | `services/gateway/main.py::create_app` |
| 58 | Privacy and sensitive-data exclusion | DIRECT | GW:test_gateway_request_persists_and_retrieves_correlated_attempt | `services/gateway/observability/events.py::serialize_event` |
| 59 | Redis accounting regression | DIRECT | ER:test_real_redis_http_exact_settlement_before_provider_mutation | `services/gateway/accounting/budget.py::BudgetReservationService.settle` |
| 60 | Full gateway and streaming regression | DIRECT | GW:test_stream_terminal_trace_distinguishes_complete_and_partial_failure | `services/gateway/api/streaming.py::OwnedStreamingResponse._events` |

Totals: 60 DIRECT, 0 INDIRECT, 0 MISSING, 0 DEFERRED for the stated local and synthetic scenarios. The cache/guardrail test uses real Redis and an offline adapter; the persistence failure test injects a permanent store result while real Redis settlement remains authoritative. Queue loss, process failure, and SQLite failure can still leave trace gaps.
