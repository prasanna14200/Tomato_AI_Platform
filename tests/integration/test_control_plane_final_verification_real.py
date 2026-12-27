"""Real-Redis multi-tenant control-plane verification using synthetic providers."""

from __future__ import annotations

import asyncio
import os
import uuid
from dataclasses import replace
from decimal import Decimal

import httpx
import pytest
from pydantic import SecretStr

from services.control_plane.contracts import (
    BudgetPolicySpec,
    ControlPlaneSnapshot,
    ModelAccessPolicy,
    PromptBinding,
    ProviderModelRecord,
    TeamConfigRecord,
)
from services.control_plane.prompt_registry import PromptDefinition, PromptRegistry
from services.control_plane.repository import ControlPlaneRepository
from services.gateway.accounting.budget import BudgetAttemptAccounting, BudgetReservationService
from services.gateway.api.schemas import ChatCompletionResponse
from services.gateway.auth.models import Team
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
from services.gateway.observability.events import ControlPlaneResolutionEvent, RoutingDecisionEvent
from services.gateway.observability.persistence import TracePersistenceConfig
from services.gateway.observability.queue import BoundedTraceQueue
from services.gateway.observability.retrieval import TraceRetrievalConfig
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.errors import ProviderTimeoutError
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.backoff import RetryPolicy
from services.gateway.routing.executor import ExecutionPolicy
from services.gateway.routing.models import ModelProfile, RoutingPolicy
from shared.config import Settings
from shared.redis.client import RedisFoundation, RedisOptions

_PEPPER = SecretStr("synthetic-control-plane-final-pepper-32-bytes")
_CAPABILITIES = ModelCapabilities(
    text_chat=True,
    streaming=True,
    function_tools=False,
    streamed_tool_calls=False,
    json_object_output=True,
    json_schema_output=True,
    token_usage_reporting=True,
    streaming_usage_reporting=True,
)


class _SyntheticAdapter(ProviderAdapter):
    def __init__(
        self,
        name: str,
        model: str,
        *,
        price: str,
        latency_ms: str,
        pause_then_fail: bool = False,
    ) -> None:
        self._name = name
        self._model = model
        self.price = Decimal(price)
        self.latency_ms = Decimal(latency_ms)
        self.calls = []
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.pause_then_fail = pause_then_fail
        self._failed_once = False

    @property
    def name(self) -> str:
        return self._name

    @property
    def model_capabilities(self) -> dict[str, ModelCapabilities]:
        return {self._model: _CAPABILITIES}

    async def complete(self, request, *, model):
        self.calls.append(request)
        if self.pause_then_fail and not self._failed_once:
            self._failed_once = True
            self.started.set()
            await self.release.wait()
            raise ProviderTimeoutError(self.name)
        return ChatCompletionResponse.model_validate(
            {
                "id": f"synthetic-{self.name}",
                "object": "chat.completion",
                "created": 1,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": f"reply-{self.name}"},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {
                    "prompt_tokens": 3,
                    "completion_tokens": 2,
                    "total_tokens": 5,
                },
            }
        )

    async def stream(self, request, *, model):
        raise AssertionError("this integration scenario uses completion requests")
        yield


def _foundation() -> tuple[RedisFoundation, str]:
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("actual Redis integration requires RUN_REDIS_INTEGRATION=1")
    url = os.getenv("REDIS_TEST_URL")
    if not url:
        pytest.fail("REDIS_TEST_URL must be set for actual Redis integration")
    namespace = f"tomato:test:v1:cpfinal_{uuid.uuid4().hex}"
    options = RedisOptions.from_settings(
        Settings(
            _env_file=None,
            enable_redis_foundation=True,
            redis_url=SecretStr(url),
            redis_accounting_namespace=namespace,
        )
    )
    return RedisFoundation.create(options), namespace


def _budget(team_id: str) -> BudgetPolicySpec:
    return BudgetPolicySpec.from_inr(
        team_id=team_id,
        rpm=100,
        budget_inr="100.00",
        version="budget-v1",
        accounting_required=True,
    )


def _team_record(
    team: Team,
    target: ResolvedTarget,
    *,
    providers: frozenset[str],
    strategy: str,
    prompt: PromptIdentity,
) -> TeamConfigRecord:
    return TeamConfigRecord(
        team_id=team.team_id,
        name=team.name,
        active=True,
        version="team-v1",
        default_target=target,
        routing_policy=RoutingPolicy(strategy),
        model_access=ModelAccessPolicy(allowed_providers=providers),
        budget_policy=_budget(team.team_id),
        cache_permission=CachePermissionPolicy(team.team_id, True, "cache-v1"),
        prompt_binding=PromptBinding(prompt),
    )


def _guardrail_integration(
    foundation: RedisFoundation,
    teams: tuple[Team, Team],
    prompt_ids: tuple[PromptIdentity, PromptIdentity],
) -> GuardrailGatewayIntegration:
    ids = tuple(team.team_id for team in teams)
    policies = {
        team_id: GuardrailPolicySnapshot.create(
            team_id=team_id,
            source_version=1,
            blocked_topics=(),
        )
        for team_id in ids
    }
    pii = {
        team_id: PIIProtectionPolicy.create(
            team_id=team_id,
            mode=PIIProtectionMode.MASK,
        )
        for team_id in ids
    }
    streaming = {
        team_id: StreamingProtectionRequirement(
            team_id=team_id,
            output_protection="not_required",
            authority="synthetic-final-verification",
            version=1,
            pii_policy=None,
        )
        for team_id in ids
    }
    permissions = {team_id: CachePermissionPolicy(team_id, True, "cache-v1") for team_id in ids}
    reuse = {
        team_id: CacheReuseAssessment(
            team_id,
            "reusable",
            "synthetic-final-verification",
            "reuse-v1",
        )
        for team_id in ids
    }
    identities = dict(zip(ids, prompt_ids, strict=True))
    return GuardrailGatewayIntegration(
        guardrail_resolver=StaticGuardrailPolicyResolver(policies),
        input_pii_resolver=StaticPIIProtectionPolicyResolver(pii),
        output_pii_resolver=StaticPIIProtectionPolicyResolver(pii),
        streaming_resolver=StaticStreamingProtectionRequirementResolver(streaming),
        cache_permission_resolver=StaticCachePermissionResolver(permissions),
        cache_reuse_resolver=StaticCacheReuseResolver(reuse),
        prompt_identity_resolver=StaticPromptIdentityResolver(identities),
        cache=RedisCompletionCache(foundation),
        cache_enabled=True,
    )


async def _wait_for_trace_queue(queue: BoundedTraceQueue) -> None:
    deadline = asyncio.get_running_loop().time() + 5.0
    while True:
        snapshot = queue.snapshot()
        if snapshot.queued_events == 0 and snapshot.inflight_events == 0:
            return
        if asyncio.get_running_loop().time() >= deadline:
            pytest.fail("trace queue did not drain before the bounded deadline")
        await asyncio.sleep(0.005)


@pytest.mark.asyncio
async def test_two_tenant_control_plane_activation_fallback_cache_and_trace_isolation(
    tmp_path,
):
    foundation, namespace = _foundation()
    await foundation.check_connectivity()
    team_a = Team(f"team_a_{uuid.uuid4().hex}", "Synthetic Team A")
    team_b = Team(f"team_b_{uuid.uuid4().hex}", "Synthetic Team B")
    target_gemini = ResolvedTarget("gemini", "synthetic-gemini")
    target_groq = ResolvedTarget("groq", "synthetic-groq")
    target_disabled = ResolvedTarget("openai", "synthetic-disabled")
    prompt_a_v1 = PromptIdentity("assistant-a", "v1")
    prompt_a_v2 = PromptIdentity("assistant-a", "v2")
    prompt_b_v1 = PromptIdentity("assistant-b", "v1")
    gemini = _SyntheticAdapter(
        "gemini",
        target_gemini.model,
        price="1",
        latency_ms="20",
        pause_then_fail=True,
    )
    groq = _SyntheticAdapter(
        "groq",
        target_groq.model,
        price="2",
        latency_ms="5",
    )
    disabled = _SyntheticAdapter(
        "openai",
        target_disabled.model,
        price="3",
        latency_ms="10",
    )
    profile_gemini = ModelProfile(
        target_gemini,
        input_inr_per_million_tokens=Decimal("1"),
        output_inr_per_million_tokens=Decimal("1"),
        latency_estimate_ms=Decimal("20"),
        metadata_provenance="synthetic-final-verification",
    )
    profile_groq = ModelProfile(
        target_groq,
        input_inr_per_million_tokens=Decimal("2"),
        output_inr_per_million_tokens=Decimal("2"),
        latency_estimate_ms=Decimal("5"),
        metadata_provenance="synthetic-final-verification",
    )
    provider_records = [
        ProviderModelRecord(
            target_gemini,
            _CAPABILITIES,
            profile=profile_gemini,
            accounting_eligible=True,
        ),
        ProviderModelRecord(
            target_groq,
            _CAPABILITIES,
            profile=profile_groq,
            accounting_eligible=True,
        ),
        ProviderModelRecord(
            target_disabled,
            _CAPABILITIES,
            profile=ModelProfile(
                target_disabled,
                input_inr_per_million_tokens=Decimal("3"),
                output_inr_per_million_tokens=Decimal("3"),
                latency_estimate_ms=Decimal("10"),
                metadata_provenance="synthetic-final-verification",
            ),
            enabled=False,
            accounting_eligible=False,
        ),
    ]
    team_a_record = _team_record(
        team_a,
        target_gemini,
        providers=frozenset({"gemini", "groq", "openai"}),
        strategy="cheapest",
        prompt=prompt_a_v1,
    )
    team_b_record = _team_record(
        team_b,
        target_groq,
        providers=frozenset({"gemini", "groq"}),
        strategy="fastest",
        prompt=prompt_b_v1,
    )
    initial = ControlPlaneSnapshot.from_records(
        version="multi-tenant-v1",
        teams=[team_a_record, team_b_record],
        providers=provider_records,
    )
    activated_team_a = replace(
        team_a_record,
        version="team-v2",
        prompt_binding=PromptBinding(prompt_a_v2),
    )
    activated = ControlPlaneSnapshot.from_records(
        version="multi-tenant-v2",
        teams=[activated_team_a, team_b_record],
        providers=provider_records,
    )
    prompt_registry = PromptRegistry()
    prompt_contents = {
        prompt_a_v1: "synthetic Team A prompt version one",
        prompt_a_v2: "synthetic Team A prompt version two",
        prompt_b_v1: "synthetic Team B prompt version one",
    }
    for identity, content in prompt_contents.items():
        prompt_registry.register(PromptDefinition(identity, content))

    auth_repository = InMemoryAuthRepository()
    await auth_repository.create_team(team_a)
    await auth_repository.create_team(team_b)
    providers = ProviderRegistry()
    providers.register(gemini)
    providers.register(groq)
    providers.register(disabled)
    queue = BoundedTraceQueue()
    submitted_events = []
    original_submit = queue.submit

    def capture_submit(event):
        submitted_events.append(event)
        return original_submit(event)

    queue.submit = capture_submit
    database_path = str(tmp_path / "control-plane-final-verification.sqlite3")
    persistence = TracePersistenceConfig(database_path)
    cache_prompts = (prompt_a_v1, prompt_b_v1)
    guardrails = _guardrail_integration(foundation, (team_a, team_b), cache_prompts)
    repository = ControlPlaneRepository(initial)
    accounting_service = BudgetReservationService(foundation)
    app = create_app(
        settings=Settings(
            _env_file=None,
            api_key_pepper=_PEPPER,
            enable_redis_foundation=True,
            redis_url=foundation.options.url,
            redis_accounting_namespace=namespace,
        ),
        auth_repository=auth_repository,
        provider_registry=providers,
        control_plane_repository=repository,
        prompt_registry=prompt_registry,
        accounting=BudgetAttemptAccounting(accounting_service),
        accounting_enforcement_active=True,
        accounting_eligibility=lambda _target: True,
        execution_policy=ExecutionPolicy(
            retry=RetryPolicy(
                max_attempts=1,
                base_delay_seconds=0.001,
                max_backoff_seconds=0.001,
            ),
            max_total_attempts=4,
        ),
        redis_client=foundation._client,
        guardrail_integration=guardrails,
        trace_queue=queue,
        trace_persistence=persistence,
        trace_retrieval=TraceRetrievalConfig(database_path),
    )
    ledger_service = BudgetReservationService(foundation)
    budget_a = await ledger_service.initialize_new(
        team_a.team_id,
        _budget(team_a.team_id).initial_budget_units,
        provisioning_authorized=True,
    )
    budget_b = await ledger_service.initialize_new(
        team_b.team_id,
        _budget(team_b.team_id).initial_budget_units,
        provisioning_authorized=True,
    )
    issued = {}
    observed_identities = []
    execution_attempts = []
    captured_snapshots = []
    try:
        async with app.router.lifespan_context(app):
            team_resolver = app.state.gateway_control_plane._team_resolver
            original_capture_snapshot = team_resolver.capture_snapshot

            def capture_snapshot():
                snapshot = original_capture_snapshot()
                captured_snapshots.append(snapshot)
                return snapshot

            team_resolver.capture_snapshot = capture_snapshot
            app_service = app.state.budget_reservation_service
            original_reconcile = app_service.reconcile_limit

            async def capture_identity(team_id, expected_limit_units):
                identity = await original_reconcile(team_id, expected_limit_units)
                observed_identities.append(identity)
                return identity

            app_service.reconcile_limit = capture_identity
            issued[team_a.team_id] = await app.state.auth_service.issue_key(team_a.team_id)
            issued[team_b.team_id] = await app.state.auth_service.issue_key(team_b.team_id)
            headers_a = {"Authorization": f"Bearer {issued[team_a.team_id].reveal_for_delivery()}"}
            headers_b = {"Authorization": f"Bearer {issued[team_b.team_id].reveal_for_delivery()}"}

            async def capture_execution_evidence(scope, receive, send):
                try:
                    await app(scope, receive, send)
                finally:
                    state = scope.get("state", {})
                    evidence = state.get("_tomato_execution_evidence")
                    if isinstance(evidence, dict):
                        execution_attempts.extend(evidence.get("attempts", ()))

            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=capture_execution_evidence),
                base_url="http://test",
            ) as client:
                pending_a = asyncio.create_task(
                    client.post(
                        "/v1/chat/completions",
                        headers=headers_a,
                        json={
                            "model": "auto",
                            "messages": [{"role": "user", "content": "request-A-v1"}],
                        },
                    )
                )
                await asyncio.wait_for(gemini.started.wait(), timeout=3.0)
                change = repository.activate_snapshot(
                    activated,
                    expected_version=initial.version,
                    expected_digest=initial.digest,
                )
                response_b = await client.post(
                    "/v1/chat/completions",
                    headers=headers_b,
                    json={
                        "model": "auto",
                        "messages": [{"role": "user", "content": "request-B"}],
                    },
                )
                gemini.release.set()
                response_a = await asyncio.wait_for(pending_a, timeout=5.0)
                response_a_v2 = await client.post(
                    "/v1/chat/completions",
                    headers=headers_a,
                    json={
                        "model": "auto",
                        "messages": [{"role": "user", "content": "request-A-v2"}],
                    },
                )
                gemini_calls_after_v2 = len(gemini.calls)
                groq_calls_after_v2 = len(groq.calls)
                response_a_cache_hit = await client.post(
                    "/v1/chat/completions",
                    headers=headers_a,
                    json={
                        "model": "auto",
                        "messages": [{"role": "user", "content": "request-A-v2"}],
                    },
                )
                response_b_cache_hit = await client.post(
                    "/v1/chat/completions",
                    headers=headers_b,
                    json={
                        "model": "auto",
                        "messages": [{"role": "user", "content": "request-B"}],
                    },
                )
                await _wait_for_trace_queue(queue)

                control_plane_events = [
                    event
                    for event in submitted_events
                    if type(event) is ControlPlaneResolutionEvent
                ]
                routing_events = [
                    event for event in submitted_events if type(event) is RoutingDecisionEvent
                ]
                trace_a_v1 = next(
                    event.trace_id.value
                    for event in control_plane_events
                    if event.team_id == team_a.team_id and event.prompt_version == "v1"
                )
                trace_a_v2 = next(
                    event.trace_id.value
                    for event in control_plane_events
                    if event.team_id == team_a.team_id and event.prompt_version == "v2"
                )
                trace_b = next(
                    event.trace_id.value
                    for event in control_plane_events
                    if event.team_id == team_b.team_id
                )
                own_trace = await client.get(f"/v1/traces/{trace_a_v1}", headers=headers_a)
                foreign_trace = await client.get(f"/v1/traces/{trace_b}", headers=headers_a)
                own_trace_b = await client.get(f"/v1/traces/{trace_b}", headers=headers_b)

        state_a = await ledger_service._read(team_a.team_id)
        state_b = await ledger_service._read(team_b.team_id)
        assert change.status == "activated"
        assert response_a.status_code == response_b.status_code == 200
        assert response_a_v2.status_code == response_a_cache_hit.status_code == 200
        assert response_b_cache_hit.status_code == 200
        assert budget_a.generation != budget_b.generation
        assert any(
            event.team_id == team_a.team_id
            and event.strategy == "cheapest"
            and event.provider == "gemini"
            for event in routing_events
        )
        assert any(
            event.team_id == team_b.team_id
            and event.strategy == "fastest"
            and event.provider == "groq"
            for event in routing_events
        )
        assert [
            [(message.role, message.content) for message in request.messages]
            for request in gemini.calls
        ] == [
            [
                ("system", prompt_contents[prompt_a_v1]),
                ("user", "request-A-v1"),
            ],
            [
                ("system", prompt_contents[prompt_a_v2]),
                ("user", "request-A-v2"),
            ],
        ]
        assert [
            [(message.role, message.content) for message in request.messages]
            for request in groq.calls
        ] == [
            [
                ("system", prompt_contents[prompt_b_v1]),
                ("user", "request-B"),
            ],
            [
                ("system", prompt_contents[prompt_a_v1]),
                ("user", "request-A-v1"),
            ],
        ]
        assert disabled.calls == []
        assert len(gemini.calls) == gemini_calls_after_v2 == 2
        assert len(groq.calls) == groq_calls_after_v2 == 2
        assert {identity.team_id for identity in observed_identities} == {
            team_a.team_id,
            team_b.team_id,
        }
        generations_by_team = {
            team_id: {item.generation for item in observed_identities if item.team_id == team_id}
            for team_id in (team_a.team_id, team_b.team_id)
        }
        assert generations_by_team == {
            team_a.team_id: {budget_a.generation},
            team_b.team_id: {budget_b.generation},
        }
        assert state_a is not None and state_a[0].settled_units > 0 and state_a[0].held_units > 0
        assert state_b is not None and state_b[0].settled_units > 0 and state_b[0].held_units == 0
        assert state_a[0].reservation_count == 3
        assert state_b[0].reservation_count == 1
        request_ids = {event.request_id for event in control_plane_events}
        assert len(request_ids) == len(control_plane_events)
        assert len(captured_snapshots) == len(control_plane_events) == 5
        assert [snapshot.version for snapshot in captured_snapshots].count(initial.version) == 1
        assert [snapshot.version for snapshot in captured_snapshots].count(activated.version) == 4
        assert {
            (event.team_id, event.snapshot_version, event.prompt_version)
            for event in control_plane_events
        } >= {
            (team_a.team_id, initial.version, "v1"),
            (team_a.team_id, activated.version, "v2"),
            (team_b.team_id, activated.version, "v1"),
        }
        actual_attempt_evidence = [
            attempt.actual_attempt
            for attempt in execution_attempts
            if attempt.actual_attempt is not None
        ]
        assert len(actual_attempt_evidence) == 4
        assert len({item.attempt_id for item in actual_attempt_evidence}) == 4
        request_correlations = {
            (event.request_id, event.trace_id, event.team_id) for event in control_plane_events
        }
        assert all(
            (
                item.request_id,
                item.trace_id,
                item.team_id,
            )
            in request_correlations
            for item in actual_attempt_evidence
        )
        assert own_trace.status_code == own_trace_b.status_code == 200
        assert foreign_trace.status_code == 404
        assert foreign_trace.json()["error"]["message"] == "Trace not found."
        assert foreign_trace.json()["error"]["type"] == "invalid_request_error"
        assert foreign_trace.json()["error"]["code"] == "trace_not_found"
        assert own_trace.json()["trace_id"] == trace_a_v1
        assert own_trace_b.json()["trace_id"] == trace_b
        assert any(
            event["event_type"] == "control_plane_resolution"
            and event["team_id"] == team_a.team_id
            and event["prompt_version"] == "v1"
            for event in own_trace.json()["events"]
        )
        assert trace_a_v2 != trace_a_v1
    finally:
        gemini.release.set()
        async for key in foundation._client.scan_iter(match=f"{namespace}:*"):
            await foundation._client.delete(key)
        await foundation.aclose()
