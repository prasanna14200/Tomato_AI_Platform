"""HTTP, provider, and trace integration for request-scoped prompt resolution."""

import asyncio
import json
import sqlite3
from dataclasses import replace
from decimal import Decimal

import httpx
import pytest
from pydantic import SecretStr

from services.control_plane.contracts import (
    ControlPlaneSnapshot,
    PromptBinding,
    ProviderModelRecord,
    TeamConfigRecord,
)
from services.control_plane.errors import ControlPlaneError
from services.control_plane.prompt_registry import PromptDefinition, PromptRegistry
from services.control_plane.repository import ControlPlaneRepository
from services.gateway.api.schemas import ChatCompletionChunk, ChatCompletionResponse
from services.gateway.auth.models import Team
from services.gateway.auth.repository import InMemoryAuthRepository
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.guardrails.cache_identity import PromptIdentity
from services.gateway.guardrails.integration import GuardrailGatewayIntegration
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

TEAM_A = Team("team_a", "Team A")
TEAM_B = Team("team_b", "Team B")
TARGET = ResolvedTarget("gemini", "gemini-model")
PEPPER = SecretStr("synthetic-pepper-material-32-bytes-long")
PROMPT_MARKER = "synthetic-registered-system-marker"
REQUEST_MARKER = "synthetic-client-request-marker"


class RecordingAdapter(ProviderAdapter):
    def __init__(self):
        self.calls = []

    @property
    def name(self):
        return TARGET.provider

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
        self.calls.append(("complete", request, model))
        return ChatCompletionResponse.model_validate(
            {
                "id": "synthetic-completion",
                "object": "chat.completion",
                "created": 1,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": "ok"},
                        "finish_reason": "stop",
                    }
                ],
            }
        )

    async def stream(self, request, *, model):
        self.calls.append(("stream", request, model))
        yield ChatCompletionChunk.model_validate(
            {
                "id": "synthetic-stream",
                "object": "chat.completion.chunk",
                "created": 1,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "delta": {"role": "assistant", "content": "ok"},
                        "finish_reason": "stop",
                    }
                ],
            }
        )


def _prompt_registry(
    content: str = PROMPT_MARKER,
    *,
    owner_team_id: str | None = None,
    metadata=None,
) -> PromptRegistry:
    registry = PromptRegistry()
    registry.register(
        PromptDefinition(
            PromptIdentity("assistant", "v1"),
            content,
            owner_team_id=owner_team_id,
            metadata=(
                {"private-note": "synthetic prompt metadata marker"}
                if metadata is None
                else metadata
            ),
        )
    )
    return registry


def _snapshot(*, binding: bool = True) -> ControlPlaneSnapshot:
    profile = ModelProfile(
        TARGET,
        latency_estimate_ms=Decimal(10),
        metadata_provenance="synthetic-http-test",
    )
    provider = ProviderModelRecord(TARGET, _capabilities(), profile=profile)
    team = TeamConfigRecord(
        team_id=TEAM_A.team_id,
        name=TEAM_A.name,
        active=True,
        version="team-v1",
        default_target=TARGET,
        routing_policy=RoutingPolicy("fastest"),
        prompt_binding=PromptBinding(PromptIdentity("assistant", "v1")) if binding else None,
    )
    return ControlPlaneSnapshot.from_records(
        version="snapshot-v1",
        teams=[team],
        providers=[provider],
    )


def _capabilities() -> ModelCapabilities:
    return ModelCapabilities(
        text_chat=True,
        streaming=True,
        function_tools=True,
        streamed_tool_calls=True,
        json_object_output=True,
        json_schema_output=True,
        token_usage_reporting=True,
        streaming_usage_reporting=True,
    )


def _guardrails(blocked_topic: str) -> GuardrailGatewayIntegration:
    pii = PIIProtectionPolicy.create(team_id=TEAM_A.team_id, mode=PIIProtectionMode.MASK)
    return GuardrailGatewayIntegration(
        guardrail_resolver=StaticGuardrailPolicyResolver(
            {
                TEAM_A.team_id: GuardrailPolicySnapshot.create(
                    team_id=TEAM_A.team_id,
                    source_version=1,
                    blocked_topics=(blocked_topic,),
                )
            }
        ),
        input_pii_resolver=StaticPIIProtectionPolicyResolver({TEAM_A.team_id: pii}),
        output_pii_resolver=StaticPIIProtectionPolicyResolver({TEAM_A.team_id: pii}),
        streaming_resolver=StaticStreamingProtectionRequirementResolver(
            {
                TEAM_A.team_id: StreamingProtectionRequirement(
                    team_id=TEAM_A.team_id,
                    output_protection="not_required",
                    authority="synthetic-http-test",
                    version=1,
                    pii_policy=None,
                )
            }
        ),
        cache_enabled=False,
    )


async def _build_app(
    *,
    binding: bool = True,
    prompt_content: str = PROMPT_MARKER,
    guardrail_integration=None,
    trace_queue=None,
    trace_persistence=None,
    trace_retrieval=None,
    adapter=None,
    snapshot=None,
    prompt_registry=None,
    control_plane: bool = True,
    execution_policy=None,
    team_defaults=None,
):
    auth = InMemoryAuthRepository()
    await auth.create_team(TEAM_A)
    await auth.create_team(TEAM_B)
    adapter = adapter or RecordingAdapter()
    providers = ProviderRegistry()
    providers.register(adapter)
    control_plane_options = (
        {
            "control_plane_repository": ControlPlaneRepository(
                snapshot if snapshot is not None else _snapshot(binding=binding)
            ),
            "prompt_registry": (
                prompt_registry if prompt_registry is not None else _prompt_registry(prompt_content)
            ),
        }
        if control_plane
        else {}
    )
    app = create_app(
        settings=Settings(_env_file=None, api_key_pepper=PEPPER),
        auth_repository=auth,
        provider_registry=providers,
        team_defaults=team_defaults,
        execution_policy=execution_policy,
        guardrail_integration=guardrail_integration,
        trace_queue=trace_queue,
        trace_persistence=trace_persistence,
        trace_retrieval=trace_retrieval,
        **control_plane_options,
    )
    return app, adapter


async def _keys(app):
    team_a = await app.state.auth_service.issue_key(TEAM_A.team_id)
    team_b = await app.state.auth_service.issue_key(TEAM_B.team_id)
    return team_a.reveal_for_delivery(), team_b.reveal_for_delivery()


def _bearer(key):
    return {"Authorization": f"Bearer {key}"}


@pytest.mark.asyncio
async def test_registered_prompt_reaches_completion_and_stream_provider_calls():
    app, adapter = await _build_app()
    async with app.router.lifespan_context(app):
        key, _ = await _keys(app)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            complete = await client.post(
                "/v1/chat/completions",
                headers=_bearer(key),
                json={"model": "auto", "messages": [{"role": "user", "content": REQUEST_MARKER}]},
            )
            stream = await client.post(
                "/v1/chat/completions",
                headers=_bearer(key),
                json={
                    "model": "auto",
                    "stream": True,
                    "messages": [{"role": "user", "content": REQUEST_MARKER}],
                },
            )

    assert complete.status_code == 200
    assert stream.status_code == 200
    assert stream.text.rstrip().endswith("data: [DONE]")
    assert len(adapter.calls) == 2
    for _, effective, _ in adapter.calls:
        assert [(message.role, message.content) for message in effective.messages] == [
            ("system", PROMPT_MARKER),
            ("user", REQUEST_MARKER),
        ]


@pytest.mark.asyncio
async def test_application_instances_keep_prompt_registries_and_requests_isolated():
    app_a, adapter_a = await _build_app(prompt_content="synthetic app A prompt")
    app_b, adapter_b = await _build_app(prompt_content="synthetic app B prompt")
    async with app_a.router.lifespan_context(app_a):
        async with app_b.router.lifespan_context(app_b):
            control_plane_a = app_a.state.gateway_control_plane
            control_plane_b = app_b.state.gateway_control_plane
            key_a, _ = await _keys(app_a)
            key_b, _ = await _keys(app_b)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app_a), base_url="http://app-a"
            ) as client_a:
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app_b), base_url="http://app-b"
                ) as client_b:
                    response_a, response_b = await asyncio.gather(
                        client_a.post(
                            "/v1/chat/completions",
                            headers=_bearer(key_a),
                            json={
                                "model": "auto",
                                "messages": [{"role": "user", "content": "hello"}],
                            },
                        ),
                        client_b.post(
                            "/v1/chat/completions",
                            headers=_bearer(key_b),
                            json={
                                "model": "auto",
                                "messages": [{"role": "user", "content": "hello"}],
                            },
                        ),
                    )

    assert control_plane_a is not control_plane_b
    assert response_a.status_code == response_b.status_code == 200
    assert adapter_a.calls[0][1].messages[0].content == "synthetic app A prompt"
    assert adapter_b.calls[0][1].messages[0].content == "synthetic app B prompt"


@pytest.mark.asyncio
async def test_concurrent_http_requests_keep_tenant_prompt_context_request_scoped():
    identity_a = PromptIdentity("assistant-a", "v1")
    identity_b = PromptIdentity("assistant-b", "v1")
    prompt_a = "synthetic tenant A prompt"
    prompt_b = "synthetic tenant B prompt"
    registry = PromptRegistry()
    registry.register(PromptDefinition(identity_a, prompt_a))
    registry.register(PromptDefinition(identity_b, prompt_b))
    base = _snapshot(binding=False)
    team_a = replace(
        base.teams[TEAM_A.team_id],
        prompt_binding=PromptBinding(identity_a),
    )
    team_b = replace(
        base.teams[TEAM_A.team_id],
        team_id=TEAM_B.team_id,
        name=TEAM_B.name,
        version="team-b-v1",
        prompt_binding=PromptBinding(identity_b),
    )
    snapshot = ControlPlaneSnapshot.from_records(
        version="concurrent-tenant-snapshot",
        teams=[team_a, team_b],
        providers=list(base.providers.values()),
    )
    app, adapter = await _build_app(snapshot=snapshot, prompt_registry=registry)
    async with app.router.lifespan_context(app):
        key_a, key_b = await _keys(app)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response_a, response_b = await asyncio.gather(
                client.post(
                    "/v1/chat/completions",
                    headers=_bearer(key_a),
                    json={
                        "model": "auto",
                        "messages": [{"role": "user", "content": "synthetic request A"}],
                    },
                ),
                client.post(
                    "/v1/chat/completions",
                    headers=_bearer(key_b),
                    json={
                        "model": "auto",
                        "messages": [{"role": "user", "content": "synthetic request B"}],
                    },
                ),
            )

    captured = {
        request.messages[1].content: request.messages[0].content for _, request, _ in adapter.calls
    }
    assert response_a.status_code == response_b.status_code == 200
    assert captured == {
        "synthetic request A": prompt_a,
        "synthetic request B": prompt_b,
    }


@pytest.mark.asyncio
async def test_bound_system_message_and_effective_size_rejections_never_reach_provider():
    app, adapter = await _build_app()
    async with app.router.lifespan_context(app):
        key, _ = await _keys(app)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            conflict = await client.post(
                "/v1/chat/completions",
                headers=_bearer(key),
                json={
                    "model": "auto",
                    "messages": [
                        {"role": "system", "content": "synthetic-client-system-marker"},
                        {"role": "user", "content": "hello"},
                    ],
                },
            )
            oversized_app, oversized_adapter = await _build_app(prompt_content="p" * 65_536)
            async with oversized_app.router.lifespan_context(oversized_app):
                oversized_key, _ = await _keys(oversized_app)
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=oversized_app),
                    base_url="http://test",
                ) as oversized_client:
                    oversized = await oversized_client.post(
                        "/v1/chat/completions",
                        headers=_bearer(oversized_key),
                        json={
                            "model": "auto",
                            "messages": [{"role": "user", "content": "x"}],
                        },
                    )

    assert conflict.status_code == 400
    assert conflict.json()["error"]["code"] == "invalid_request"
    assert "synthetic-client-system-marker" not in conflict.text
    assert adapter.calls == []
    assert oversized.status_code == 400
    assert oversized.json()["error"]["code"] == "invalid_request"
    assert oversized_adapter.calls == []


@pytest.mark.asyncio
async def test_bound_prompt_is_checked_by_input_guardrail_before_provider_invocation():
    app, adapter = await _build_app(
        prompt_content="blocked synthetic prompt marker",
        guardrail_integration=_guardrails("blocked synthetic prompt marker"),
    )
    async with app.router.lifespan_context(app):
        key, _ = await _keys(app)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/chat/completions",
                headers=_bearer(key),
                json={"model": "auto", "messages": [{"role": "user", "content": "hello"}]},
            )

    assert response.status_code == 400
    assert response.json()["error"]["code"] == "blocked_topic"
    assert "blocked synthetic prompt marker" not in response.text
    assert adapter.calls == []


@pytest.mark.asyncio
async def test_request_supplied_team_identity_is_rejected_before_control_plane_resolution():
    app, adapter = await _build_app()
    async with app.router.lifespan_context(app):
        key, _ = await _keys(app)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/chat/completions",
                headers=_bearer(key),
                json={
                    "model": "auto",
                    "team_id": TEAM_B.team_id,
                    "messages": [{"role": "user", "content": "hello"}],
                },
            )

    assert response.status_code == 400
    assert response.json()["error"]["code"] == "invalid_request"
    assert adapter.calls == []


@pytest.mark.asyncio
async def test_control_plane_disabled_preserves_legacy_client_system_messages():
    app, adapter = await _build_app(
        control_plane=False,
        team_defaults={TEAM_A.team_id: TARGET},
    )
    async with app.router.lifespan_context(app):
        key, _ = await _keys(app)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/chat/completions",
                headers=_bearer(key),
                json={
                    "model": "auto",
                    "messages": [
                        {"role": "system", "content": "synthetic legacy system prompt"},
                        {"role": "user", "content": "hello"},
                    ],
                },
            )

    assert response.status_code == 200, response.text
    assert len(adapter.calls) == 1
    assert [(message.role, message.content) for message in adapter.calls[0][1].messages] == [
        ("system", "synthetic legacy system prompt"),
        ("user", "hello"),
    ]


@pytest.mark.asyncio
async def test_authentication_precedes_control_plane_resolution(monkeypatch):
    app, adapter = await _build_app()
    async with app.router.lifespan_context(app):

        async def unexpected_resolution(*_args, **_kwargs):
            pytest.fail("control-plane resolution ran before authentication")

        monkeypatch.setattr(
            app.state.gateway_control_plane,
            "resolve_request",
            unexpected_resolution,
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/chat/completions",
                json={
                    "model": "auto",
                    "messages": [{"role": "user", "content": "valid synthetic request"}],
                },
            )

    assert response.status_code == 401
    assert adapter.calls == []


@pytest.mark.asyncio
async def test_active_authentication_is_rechecked_before_retry_invocation():
    class DeactivateOnFirstAttemptAdapter(RecordingAdapter):
        repository = None

        async def complete(self, request, *, model):
            self.calls.append(("complete", request, model))
            await self.repository.disable_team(TEAM_A.team_id)
            raise ProviderTimeoutError(self.name)

    adapter = DeactivateOnFirstAttemptAdapter()
    policy = ExecutionPolicy(
        retry=RetryPolicy(max_attempts=2, base_delay_seconds=0.001, max_backoff_seconds=0.001),
        max_total_attempts=2,
    )
    app, adapter = await _build_app(adapter=adapter, execution_policy=policy)
    async with app.router.lifespan_context(app):
        adapter.repository = app.state.auth_repository
        key, _ = await _keys(app)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/chat/completions",
                headers=_bearer(key),
                json={"model": "auto", "messages": [{"role": "user", "content": "hello"}]},
            )

    assert response.status_code == 403
    assert len(adapter.calls) == 1


@pytest.mark.asyncio
async def test_private_prompt_is_resolved_for_owner_and_concealed_from_other_team():
    identity = PromptIdentity("assistant", "private-v1")
    content = "synthetic private prompt content"
    metadata = "synthetic private prompt metadata"
    definition = PromptDefinition(
        identity,
        content,
        owner_team_id=TEAM_A.team_id,
        metadata={"note": metadata},
    )
    base = _snapshot(binding=False)
    team_a = replace(
        base.teams[TEAM_A.team_id],
        prompt_binding=PromptBinding(identity, owner_team_id=TEAM_A.team_id),
    )
    team_b = replace(
        base.teams[TEAM_A.team_id],
        team_id=TEAM_B.team_id,
        name=TEAM_B.name,
        version="team-b-v1",
        prompt_binding=PromptBinding(identity, owner_team_id=TEAM_B.team_id),
    )
    snapshot = ControlPlaneSnapshot.from_records(
        version="private-prompt-snapshot",
        teams=[team_a, team_b],
        providers=list(base.providers.values()),
    )
    registry = PromptRegistry()
    registry.register(definition)
    app, adapter = await _build_app(snapshot=snapshot, prompt_registry=registry)
    async with app.router.lifespan_context(app):
        key_a, key_b = await _keys(app)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            owner_response = await client.post(
                "/v1/chat/completions",
                headers=_bearer(key_a),
                json={"model": "auto", "messages": [{"role": "user", "content": "hello"}]},
            )
            foreign_response = await client.post(
                "/v1/chat/completions",
                headers=_bearer(key_b),
                json={"model": "auto", "messages": [{"role": "user", "content": "hello"}]},
            )

    assert owner_response.status_code == 200
    assert adapter.calls[0][1].messages[0].content == content
    assert foreign_response.status_code == 503
    assert foreign_response.json()["error"]["code"] == "chat_unavailable"
    assert content not in foreign_response.text
    assert metadata not in foreign_response.text
    assert len(adapter.calls) == 1


@pytest.mark.asyncio
async def test_missing_pinned_prompt_fails_without_disclosing_prompt_identity():
    app, adapter = await _build_app(prompt_registry=PromptRegistry())
    async with app.router.lifespan_context(app):
        key, _ = await _keys(app)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/chat/completions",
                headers=_bearer(key),
                json={"model": "auto", "messages": [{"role": "user", "content": "hello"}]},
            )

    assert response.status_code == 503
    assert response.json()["error"]["code"] == "chat_unavailable"
    assert "assistant" not in response.text
    assert adapter.calls == []


@pytest.mark.asyncio
async def test_streaming_request_retains_its_captured_snapshot_during_activation():
    class PausingAdapter(RecordingAdapter):
        def __init__(self):
            super().__init__()
            self.started = asyncio.Event()
            self.release = asyncio.Event()

        async def stream(self, request, *, model):
            self.calls.append(("stream", request, model))
            self.started.set()
            await self.release.wait()
            yield ChatCompletionChunk.model_validate(
                {
                    "id": "synthetic-pinned-stream",
                    "object": "chat.completion.chunk",
                    "created": 1,
                    "model": model,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {"role": "assistant", "content": "ok"},
                            "finish_reason": "stop",
                        }
                    ],
                }
            )

    identity_v1 = PromptIdentity("assistant", "v1")
    identity_v2 = PromptIdentity("assistant", "v2")
    prompt_v1 = "synthetic stream prompt version one"
    prompt_v2 = "synthetic stream prompt version two"
    registry = PromptRegistry()
    registry.register(PromptDefinition(identity_v1, prompt_v1))
    registry.register(PromptDefinition(identity_v2, prompt_v2))
    snapshot_v1 = _snapshot()
    team_v2 = replace(
        snapshot_v1.teams[TEAM_A.team_id],
        version="team-v2",
        prompt_binding=PromptBinding(identity_v2),
    )
    snapshot_v2 = ControlPlaneSnapshot.from_records(
        version="snapshot-v2",
        teams=[team_v2],
        providers=list(snapshot_v1.providers.values()),
    )
    adapter = PausingAdapter()
    app, adapter = await _build_app(
        adapter=adapter,
        snapshot=snapshot_v1,
        prompt_registry=registry,
    )
    task = None
    try:
        async with app.router.lifespan_context(app):
            key, _ = await _keys(app)
            repository = app.state.gateway_control_plane._repository
            resolver = app.state.gateway_control_plane._team_resolver
            original_capture = resolver.capture_snapshot
            captured_versions = []

            def capture_snapshot():
                snapshot = original_capture()
                captured_versions.append(snapshot.version)
                return snapshot

            resolver.capture_snapshot = capture_snapshot
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                task = asyncio.create_task(
                    client.post(
                        "/v1/chat/completions",
                        headers=_bearer(key),
                        json={
                            "model": "auto",
                            "stream": True,
                            "messages": [{"role": "user", "content": "hello"}],
                        },
                    )
                )
                await asyncio.wait_for(adapter.started.wait(), timeout=2)
                outcome = repository.activate_snapshot(
                    snapshot_v2,
                    expected_version="snapshot-v1",
                )
                adapter.release.set()
                first_response = await task
                task = None
                second_response = await client.post(
                    "/v1/chat/completions",
                    headers=_bearer(key),
                    json={
                        "model": "auto",
                        "stream": True,
                        "messages": [{"role": "user", "content": "hello"}],
                    },
                )

        assert outcome.status == "activated"
        assert first_response.status_code == second_response.status_code == 200
        assert captured_versions == ["snapshot-v1", "snapshot-v2"]
        assert adapter.calls[0][1].messages[0].content == prompt_v1
        assert adapter.calls[1][1].messages[0].content == prompt_v2
    finally:
        adapter.release.set()
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass


@pytest.mark.asyncio
async def test_control_plane_trace_is_persisted_without_prompt_content_and_tenant_scoped(
    tmp_path,
):
    database_path = str(tmp_path / "gateway-traces.db")
    persistence = TracePersistenceConfig(
        database_path,
        collection_interval_seconds=0.01,
        busy_timeout_seconds=0.1,
        retry_delay_seconds=0.01,
        shutdown_deadline_seconds=2.0,
    )
    retrieval = TraceRetrievalConfig(
        database_path,
        busy_timeout_seconds=0.1,
        read_timeout_seconds=1.0,
        shutdown_deadline_seconds=1.0,
    )
    queue = BoundedTraceQueue()
    app, _ = await _build_app(
        trace_queue=queue,
        trace_persistence=persistence,
        trace_retrieval=retrieval,
    )
    async with app.router.lifespan_context(app):
        key_a, key_b = await _keys(app)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/chat/completions",
                headers=_bearer(key_a),
                json={"model": "auto", "messages": [{"role": "user", "content": REQUEST_MARKER}]},
            )
            assert response.status_code == 200

            deadline = asyncio.get_running_loop().time() + 2.0
            trace_id = None
            while asyncio.get_running_loop().time() < deadline:
                with sqlite3.connect(database_path) as connection:
                    row = connection.execute(
                        "SELECT trace_id FROM trace_events "
                        "WHERE event_type = 'control_plane_resolution' LIMIT 1"
                    ).fetchone()
                if row is not None:
                    trace_id = row[0]
                    break
                await asyncio.sleep(0.01)
            assert trace_id is not None

            own = await client.get(f"/v1/traces/{trace_id}", headers=_bearer(key_a))
            foreign = await client.get(f"/v1/traces/{trace_id}", headers=_bearer(key_b))

    assert own.status_code == 200
    assert foreign.status_code == 404
    event_payloads = [json.dumps(event, sort_keys=True) for event in own.json()["events"]]
    matching = [
        text for text in event_payloads if '"event_type": "control_plane_resolution"' in text
    ]
    assert len(matching) == 1
    assert '"prompt_id": "assistant"' in matching[0]
    assert '"prompt_version": "v1"' in matching[0]
    assert PROMPT_MARKER not in own.text
    assert "synthetic prompt metadata marker" not in own.text
    assert REQUEST_MARKER not in own.text
    assert "trace_not_found" in foreign.text
    assert queue.snapshot().accepted_events > 0


def test_application_factory_requires_control_plane_dependencies_as_a_pair():
    repository = ControlPlaneRepository(_snapshot())
    prompt_registry = PromptRegistry()

    with pytest.raises(ValueError, match="must be configured together"):
        create_app(control_plane_repository=repository)
    with pytest.raises(ValueError, match="must be configured together"):
        create_app(prompt_registry=prompt_registry)


@pytest.mark.asyncio
async def test_uninitialized_control_plane_fails_during_startup():
    app = create_app(
        settings=Settings(_env_file=None, api_key_pepper=PEPPER),
        control_plane_repository=ControlPlaneRepository(),
        prompt_registry=PromptRegistry(),
    )

    with pytest.raises(ControlPlaneError) as caught:
        async with app.router.lifespan_context(app):
            pass

    assert caught.value.reason == "snapshot_not_initialized"
