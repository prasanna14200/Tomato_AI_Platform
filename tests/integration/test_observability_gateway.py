"""Gateway-owned trace production through the queue, SQLite worker and retrieval API."""

import os
import sqlite3
import uuid
from decimal import Decimal
from types import SimpleNamespace

import httpx
import pytest
from pydantic import SecretStr

from services.gateway.accounting.budget import BudgetAttemptAccounting, BudgetReservationService
from services.gateway.accounting.rate_limit import RateLimitService, RatePolicy
from services.gateway.api.schemas import ChatCompletionChunk, ChatCompletionResponse
from services.gateway.auth.models import AuthenticatedTeam, Team
from services.gateway.auth.repository import InMemoryAuthRepository
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.guardrails.cache_eligibility import (
    CachePermissionPolicy,
    CacheReuseAssessment,
    StaticCachePermissionResolver,
)
from services.gateway.guardrails.cache_identity import PromptIdentity
from services.gateway.guardrails.cache_storage import RedisCompletionCache
from services.gateway.guardrails.integration import (
    GuardrailGatewayIntegration,
    StaticCacheReuseResolver,
    StaticPromptIdentityResolver,
)
from services.gateway.guardrails.pii import (
    PIIProtectionMode,
    PIIProtectionPolicy,
    StaticPIIProtectionPolicyResolver,
)
from services.gateway.guardrails.policy import (
    GuardrailPolicySnapshot,
    StaticGuardrailPolicyResolver,
)
from services.gateway.guardrails.streaming_compatibility import (
    StaticStreamingProtectionRequirementResolver,
    StreamingProtectionRequirement,
)
from services.gateway.main import create_app
from services.gateway.observability.correlation import (
    TraceId,
    bind_authenticated_team,
    enter_correlation,
    exit_correlation,
)
from services.gateway.observability.decision_metrics import DecisionMetrics
from services.gateway.observability.events import RequestCompletionEvent, parse_event
from services.gateway.observability.metrics import ProviderMetricConfig, ProviderMetrics
from services.gateway.observability.persistence import TracePersistenceConfig
from services.gateway.observability.queue import BoundedTraceQueue
from services.gateway.observability.retrieval import TraceRetrievalConfig, TraceRetrievalError
from services.gateway.observability.submission import submit_request_event
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.errors import ProviderTimeoutError
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.models import ModelProfile, RoutingPolicy
from shared.config import Settings
from shared.redis.client import RedisFoundation, RedisOptions

TARGET = ResolvedTarget("gemini", "synthetic-model")
HISTORICAL_V1 = (
    b'{"event_id":"00000000000040008000000000000001","event_type":"authentication",'
    b'"outcome":"succeeded","request_id":"00000000000040008000000000000002",'
    b'"schema_version":1,"scope":"request","team_id":"team_a",'
    b'"timestamp_utc":"2026-01-02T03:04:05.123456Z",'
    b'"trace_id":"00000000000040008000000000000003"}',
    b'{"event_id":"00000000000040008000000000000004","event_type":"cache_decision",'
    b'"outcome":"miss","request_id":"00000000000040008000000000000002",'
    b'"schema_version":1,"scope":"request","team_id":"team_a",'
    b'"timestamp_utc":"2026-01-02T03:04:05.123456Z",'
    b'"trace_id":"00000000000040008000000000000003"}',
)


class SyntheticAdapter(ProviderAdapter):
    def __init__(self) -> None:
        self.calls = 0
        self.stream_failure = False

    @property
    def name(self) -> str:
        return "gemini"

    @property
    def model_capabilities(self):
        return {
            TARGET.model: ModelCapabilities(
                text_chat=True,
                streaming=True,
                function_tools=True,
                streamed_tool_calls=True,
                json_object_output=True,
                json_schema_output=True,
                token_usage_reporting=True,
                streaming_usage_reporting=True,
            )
        }

    async def complete(self, request, *, model):
        self.calls += 1
        return ChatCompletionResponse.model_validate(
            {
                "id": "synthetic",
                "object": "chat.completion",
                "created": 1,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": "safe"},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {"prompt_tokens": 2, "completion_tokens": 1, "total_tokens": 3},
            }
        )

    async def stream(self, request, *, model):
        self.calls += 1
        yield ChatCompletionChunk.model_validate(
            {
                "id": "synthetic",
                "object": "chat.completion.chunk",
                "created": 1,
                "model": model,
                "choices": [{"index": 0, "delta": {"content": "safe"}, "finish_reason": None}],
            }
        )
        if self.stream_failure:
            raise ProviderTimeoutError("gemini")
        yield ChatCompletionChunk.model_validate(
            {
                "id": "synthetic",
                "object": "chat.completion.chunk",
                "created": 1,
                "model": model,
                "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
            }
        )


async def configured_app(tmp_path, *, queue=None, guardrail_integration=None, **app_options):
    repository = InMemoryAuthRepository()
    await repository.create_team(Team("team_a", "Team A"))
    adapter = SyntheticAdapter()
    registry = ProviderRegistry()
    registry.register(adapter)
    queue = queue or BoundedTraceQueue()
    database = str(tmp_path / "traces.sqlite3")
    app = create_app(
        settings=app_options.pop(
            "settings",
            Settings(
                _env_file=None,
                api_key_pepper=SecretStr("synthetic-test-pepper-32-bytes-long"),
            ),
        ),
        auth_repository=repository,
        provider_registry=registry,
        routing_policies={"team_a": RoutingPolicy("cheapest", frozenset({"gemini"}))},
        model_profiles={
            TARGET: ModelProfile(
                TARGET, Decimal("1"), Decimal("1"), Decimal("20"), Decimal("80"), "test"
            )
        },
        trace_queue=queue,
        trace_persistence=TracePersistenceConfig.for_path(database),
        trace_retrieval=TraceRetrievalConfig(database),
        provider_metrics=ProviderMetrics(ProviderMetricConfig((TARGET,)), trace_queue=queue),
        decision_metrics=DecisionMetrics(trace_queue=queue),
        guardrail_integration=guardrail_integration,
        **app_options,
    )
    return app, adapter, queue, database


@pytest.mark.asyncio
async def test_gateway_request_persists_and_retrieves_correlated_attempt(tmp_path):
    app, adapter, queue, database = await configured_app(tmp_path)
    async with app.router.lifespan_context(app):
        issued = await app.state.auth_service.issue_key("team_a")
        headers = {"Authorization": f"Bearer {issued.reveal_for_delivery()}"}
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            result = await client.post(
                "/v1/chat/completions",
                headers=headers,
                json={"model": "auto", "messages": [{"role": "user", "content": "secret"}]},
            )
            assert result.status_code == 200, result.text
            assert adapter.calls == 1
            assert await app.state.trace_persistence_worker.shutdown()
            with sqlite3.connect(database) as connection:
                persisted = [
                    parse_event(row[0])
                    for row in connection.execute("SELECT payload FROM trace_events")
                ]
                trace_ids = {
                    row[0]
                    for row in connection.execute(
                        "SELECT DISTINCT trace_id FROM trace_events WHERE team_id='team_a'"
                    )
                }
            assert len(trace_ids) == 1
            trace_id = trace_ids.pop()
            ingress = [event for event in persisted if event.event_type == "request_ingress"]
            assert len(ingress) == 1
            assert ingress[0].trace_id.value == trace_id
            retrieved = await client.get(f"/v1/traces/{trace_id}", headers=headers)
            assert retrieved.status_code == 200
            events = retrieved.json()["events"]
            assert {row["event_type"] for row in events} >= {
                "authentication",
                "routing_decision",
                "actual_attempt",
                "request_finished",
            }
            ranked = next(row for row in events if row["event_type"] == "routing_decision")
            assert ranked["estimated_input_tokens"] > 0
            assert ranked["output_token_limit"] > 0
            assert (ranked["outcome"], ranked["provider"], ranked["model"]) == (
                "ranked",
                "gemini",
                "synthetic-model",
            )
            assert {row["request_id"] for row in events} == {events[0]["request_id"]}
            assert {row["trace_id"] for row in events} == {trace_id}
            assert all(row["team_id"] == "team_a" for row in events)
            assert b"secret" not in retrieved.content


@pytest.mark.asyncio
async def test_failed_chat_requests_have_one_terminal_event_without_provider_attempt(tmp_path):
    app, adapter, _, database = await configured_app(tmp_path)
    async with app.router.lifespan_context(app):
        issued = await app.state.auth_service.issue_key("team_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            unauthenticated = await client.post(
                "/v1/chat/completions",
                json={"model": "auto", "messages": [{"role": "user", "content": "secret"}]},
            )
            invalid = await client.post(
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                json={"model": "auto", "messages": []},
            )
        assert unauthenticated.status_code == 401
        assert invalid.status_code == 400
        assert adapter.calls == 0
        assert await app.state.trace_persistence_worker.shutdown()
        with sqlite3.connect(database) as connection:
            events = [
                parse_event(row[0])
                for row in connection.execute("SELECT payload FROM trace_events")
            ]
        terminal = [event for event in events if event.event_type == "request_finished"]
        assert len(terminal) == 2
        assert {event.outcome for event in terminal} == {"failed"}
        assert len({event.trace_id for event in terminal}) == 2
        assert not any(event.event_type == "actual_attempt" for event in events)
        assert any(
            event.event_type == "authentication" and event.outcome == "failed" for event in events
        )


@pytest.mark.asyncio
async def test_unexpected_provider_exception_has_one_sanitized_failed_request_terminal(
    tmp_path, caplog
):
    app, adapter, _, database = await configured_app(tmp_path)

    async def broken_complete(_request, *, model):
        raise RuntimeError("synthetic-sensitive-marker")

    adapter.complete = broken_complete
    async with app.router.lifespan_context(app):
        issued = await app.state.auth_service.issue_key("team_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            result = await client.post(
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                json={"model": "auto", "messages": [{"role": "user", "content": "secret"}]},
            )
        assert result.status_code == 500
        assert "synthetic-sensitive-marker" not in result.text + caplog.text
        assert await app.state.trace_persistence_worker.shutdown()
        with sqlite3.connect(database) as connection:
            events = [
                parse_event(row[0])
                for row in connection.execute("SELECT payload FROM trace_events")
            ]
        terminal = [event for event in events if event.event_type == "request_finished"]
        assert len(terminal) == 1
        assert terminal[0].outcome == "failed"
        assert not any(
            event.event_type == "actual_attempt" and event.outcome == "success" for event in events
        )


@pytest.mark.asyncio
async def test_trace_submission_failure_does_not_change_gateway_success(tmp_path):
    app, adapter, queue, _ = await configured_app(tmp_path)
    async with app.router.lifespan_context(app):
        issued = await app.state.auth_service.issue_key("team_a")

        def failed_submit(_event):
            raise ValueError("synthetic-sensitive-marker")

        queue.submit = failed_submit
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            result = await client.post(
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                json={"model": "auto", "messages": [{"role": "user", "content": "secret"}]},
            )
        assert result.status_code == 200
        assert adapter.calls == 1
        assert queue.snapshot().accepted_events == 0
        assert app.state.provider_metrics.snapshot().trace_submission_failures > 0


@pytest.mark.asyncio
async def test_stream_terminal_trace_distinguishes_complete_and_partial_failure(tmp_path):
    app, adapter, _, database = await configured_app(tmp_path)
    async with app.router.lifespan_context(app):
        issued = await app.state.auth_service.issue_key("team_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            headers = {"Authorization": f"Bearer {issued.reveal_for_delivery()}"}
            payload = {
                "model": "auto",
                "messages": [{"role": "user", "content": "secret"}],
                "stream": True,
            }
            complete = await client.post("/v1/chat/completions", headers=headers, json=payload)
            adapter.stream_failure = True
            partial = await client.post("/v1/chat/completions", headers=headers, json=payload)
        assert complete.status_code == partial.status_code == 200
        assert "[DONE]" in complete.text
        assert "[DONE]" not in partial.text
        assert "event: error" in partial.text
        assert adapter.calls == 2
        assert await app.state.trace_persistence_worker.shutdown()
        with sqlite3.connect(database) as connection:
            events = [
                parse_event(row[0])
                for row in connection.execute("SELECT payload FROM trace_events")
            ]
        by_trace = {}
        for event in events:
            if event.team_id == "team_a":
                by_trace.setdefault(event.trace_id, []).append(event)
        assert len(by_trace) == 2
        outcomes = {
            (
                next(e.outcome for e in trace if e.event_type == "stream_lifecycle"),
                next(e.outcome for e in trace if e.event_type == "request_finished"),
            )
            for trace in by_trace.values()
        }
        assert outcomes == {("complete", "success"), ("failed", "failed")}


@pytest.mark.asyncio
async def test_trace_read_unavailability_does_not_disrupt_chat(tmp_path):
    app, adapter, _, _ = await configured_app(tmp_path)
    async with app.router.lifespan_context(app):
        issued = await app.state.auth_service.issue_key("team_a")

        async def unavailable(*_args, **_kwargs):
            raise TraceRetrievalError("unavailable")

        app.state.trace_reader.fetch_page = unavailable
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            headers = {"Authorization": f"Bearer {issued.reveal_for_delivery()}"}
            read = await client.get(f"/v1/traces/{TraceId.new().value}", headers=headers)
            chat = await client.post(
                "/v1/chat/completions",
                headers=headers,
                json={"model": "auto", "messages": [{"role": "user", "content": "safe"}]},
            )
        assert read.status_code == 503
        assert read.json()["error"]["code"] == "trace_unavailable"
        assert chat.status_code == 200
        assert adapter.calls == 1


@pytest.mark.asyncio
async def test_pre_stage_610_canonical_events_remain_retrievable(tmp_path):
    app, _, _, _ = await configured_app(tmp_path)
    async with app.router.lifespan_context(app):
        issued = await app.state.auth_service.issue_key("team_a")
        results = await app.state.trace_store.write_batch_async(HISTORICAL_V1)
        assert [result.status for result in results] == ["inserted", "inserted"]
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            read = await client.get(
                "/v1/traces/00000000000040008000000000000003",
                headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
            )
        assert read.status_code == 200
        events = read.json()["events"]
        assert [event["event_type"] for event in events] == ["authentication", "cache_decision"]
        assert [parse_event(raw).to_bytes() for raw in HISTORICAL_V1] == list(HISTORICAL_V1)


def test_request_submission_requires_matching_scope_state_and_rejects_identity_override(caplog):
    queue = BoundedTraceQueue()
    application = SimpleNamespace(
        state=SimpleNamespace(trace_request_events=True, trace_queue=queue)
    )
    scope = {
        "type": "http",
        "method": "POST",
        "path": "/v1/chat/completions",
        "app": application,
        "state": {},
    }
    token = enter_correlation(scope)
    try:
        bind_authenticated_team(scope, AuthenticatedTeam("team_a", "Team A", "key_a"))
        foreign_scope = dict(scope, state={})
        submit_request_event(foreign_scope, RequestCompletionEvent, outcome="success", elapsed_ms=0)
        assert queue.snapshot().accepted_events == 0
        submit_request_event(
            scope,
            RequestCompletionEvent,
            outcome="success",
            elapsed_ms=0,
            team_id="synthetic-sensitive-marker",
        )
        assert queue.snapshot().accepted_events == 0
        assert "synthetic-sensitive-marker" not in caplog.text
    finally:
        exit_correlation(scope, token)


@pytest.mark.asyncio
async def test_http_cache_and_guardrail_decisions_persist_and_retrieve(tmp_path):
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis cache integration requires RUN_REDIS_INTEGRATION=1")
    url = os.getenv("REDIS_TEST_URL")
    if not url:
        pytest.fail("REDIS_TEST_URL must be set for real Redis integration")
    settings = Settings(
        _env_file=None,
        enable_redis_foundation=True,
        redis_url=SecretStr(url),
        redis_accounting_namespace=f"tomato:test:v1:obs_{uuid.uuid4().hex}",
        api_key_pepper=SecretStr("synthetic-test-pepper-32-bytes-long"),
    )
    options = RedisOptions.from_settings(settings)
    foundation = RedisFoundation.create(options)
    await foundation.check_connectivity()
    budget = BudgetReservationService(foundation)
    await budget.initialize("team_a", 10**30, provisioning_authorized=True)
    team_id = "team_a"
    pii = PIIProtectionPolicy.create(team_id=team_id, mode=PIIProtectionMode.MASK)
    integration = GuardrailGatewayIntegration(
        guardrail_resolver=StaticGuardrailPolicyResolver(
            {
                team_id: GuardrailPolicySnapshot.create(
                    team_id=team_id, source_version=1, blocked_topics=()
                )
            }
        ),
        input_pii_resolver=StaticPIIProtectionPolicyResolver({team_id: pii}),
        output_pii_resolver=StaticPIIProtectionPolicyResolver({team_id: pii}),
        streaming_resolver=StaticStreamingProtectionRequirementResolver(
            {
                team_id: StreamingProtectionRequirement(
                    team_id=team_id,
                    output_protection="not_required",
                    authority="synthetic-test",
                    version=1,
                    pii_policy=None,
                )
            }
        ),
        cache_permission_resolver=StaticCachePermissionResolver(
            {team_id: CachePermissionPolicy(team_id, True, "v1")}
        ),
        cache_reuse_resolver=StaticCacheReuseResolver(
            {team_id: CacheReuseAssessment(team_id, "reusable", "synthetic-test", "v1")}
        ),
        prompt_identity_resolver=StaticPromptIdentityResolver(
            {team_id: PromptIdentity("synthetic-prompt", "v1")}
        ),
        cache=RedisCompletionCache(foundation),
        cache_enabled=True,
    )
    try:
        app, adapter, _, database = await configured_app(
            tmp_path,
            guardrail_integration=integration,
            settings=settings,
            redis_client=foundation._client,
            rate_limit_service=RateLimitService(foundation),
            rpm_policy_resolver=lambda _team: RatePolicy(10),
            accounting=BudgetAttemptAccounting(budget),
            accounting_enforcement_active=True,
            accounting_eligibility=lambda target: target == TARGET,
        )
        async with app.router.lifespan_context(app):
            issued = await app.state.auth_service.issue_key(team_id)
            headers = {"Authorization": f"Bearer {issued.reveal_for_delivery()}"}
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                first_settlement = None
                for sequence in range(2):
                    response = await client.post(
                        "/v1/chat/completions",
                        headers=headers,
                        json={
                            "model": "auto",
                            "messages": [{"role": "user", "content": "clean request"}],
                        },
                    )
                    assert response.status_code == 200, response.text
                    balance = await budget._read(team_id)
                    assert balance is not None and balance[0].held_units == 0
                    if sequence == 0:
                        assert balance[0].settled_units > 0
                        first_settlement = balance[0].settled_units
                    else:
                        assert balance[0].settled_units == first_settlement
                        assert balance[0].reservation_count == 1
                assert adapter.calls == 1
                assert await app.state.trace_persistence_worker.shutdown()
                with sqlite3.connect(database) as connection:
                    traces = {
                        row[0]
                        for row in connection.execute(
                            "SELECT DISTINCT trace_id FROM trace_events WHERE team_id=?",
                            (team_id,),
                        )
                    }
                assert len(traces) == 2
                retrieved = []
                for trace_id in traces:
                    page = await client.get(f"/v1/traces/{trace_id}?limit=50", headers=headers)
                    assert page.status_code == 200
                    assert not page.json()["has_more"]
                    events = page.json()["events"]
                    assert {event["team_id"] for event in events} == {team_id}
                    assert {event["trace_id"] for event in events} == {trace_id}
                    assert len({event["request_id"] for event in events}) == 1
                    assert any(event["event_type"] == "guardrail_decision" for event in events)
                    retrieved.append(events)
                cache_outcomes = [
                    {
                        event["outcome"]
                        for event in events
                        if event["event_type"] == "cache_decision"
                    }
                    for events in retrieved
                ]
                assert {frozenset(outcomes) for outcomes in cache_outcomes} == {
                    frozenset({"miss", "write_stored"}),
                    frozenset({"hit"}),
                }
                for events, outcomes in zip(retrieved, cache_outcomes, strict=True):
                    actual = [event for event in events if event["event_type"] == "actual_attempt"]
                    assert bool(actual) == ("miss" in outcomes)
                assert b"clean request" not in repr(retrieved).encode()
    finally:
        await foundation.aclose()
