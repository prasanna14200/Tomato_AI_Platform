"""Synthetic refund gateway integration; no provider SDK or live network."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from decimal import Decimal

import httpx
import pytest
from pydantic import SecretStr

from agents.refund.contracts import CustomerId, OrderId, TenantId, TrustedContext
from agents.refund.evaluation import build_refund_evaluation_dataset
from agents.refund.execution import RefundExecutionEngine
from agents.refund.fixtures import build_synthetic_order_fixtures
from agents.refund.gateway import (
    REFUND_PROMPT,
    REFUND_PROMPT_CONTENT,
    RefundGatewayError,
    RefundGatewayExecutor,
    RefundGatewayRequest,
    register_refund_prompt,
)
from agents.refund.repository import SyntheticOrderRepository
from services.control_plane.contracts import (
    ControlPlaneSnapshot,
    ModelAccessPolicy,
    PromptBinding,
    ProviderModelRecord,
    TeamConfigRecord,
)
from services.control_plane.prompt_registry import PromptRegistry
from services.control_plane.repository import ControlPlaneRepository
from services.evaluation.contracts import EvaluationRunConfig, RunId
from services.evaluation.metrics import aggregate_run
from services.evaluation.persistence import (
    EvaluationPersistenceStore,
    PersistedEvaluationCase,
    PersistedEvaluationRun,
)
from services.evaluation.scoring import score_case
from services.gateway.api.schemas import (
    ChatCompletionChunk,
    ChatCompletionRequest,
    ChatCompletionResponse,
)
from services.gateway.auth.models import AuthenticatedTeam, Team
from services.gateway.auth.repository import InMemoryAuthRepository
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.main import create_app
from services.gateway.observability.persistence import TracePersistenceConfig
from services.gateway.observability.queue import BoundedTraceQueue
from services.gateway.observability.retrieval import TraceRetrievalConfig
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.models import ModelProfile, RoutingPolicy
from shared.config import Settings

_CREDENTIAL = SecretStr("tomato_" + "a" * 43)
_PEPPER = SecretStr("synthetic-pepper-material-32-bytes-long")
_TEAM = AuthenticatedTeam("tenant-a", "Tenant A", "key-a")
_CONTEXT = TrustedContext(TenantId("tenant-a"), CustomerId("customer-a"))
_GATEWAY_HEADERS = {
    "x-request-id": "request-1",
    "x-trace-id": "trace-1",
    "x-tomato-team-id": _TEAM.team_id,
    "x-prompt-id": REFUND_PROMPT.prompt_id,
    "x-prompt-version": REFUND_PROMPT.version,
}


class _RefundSyntheticProvider(ProviderAdapter):
    def __init__(self) -> None:
        self.requests: list[ChatCompletionRequest] = []
        self.target = ResolvedTarget("synthetic", "refund-model")
        self._capabilities = ModelCapabilities(
            text_chat=True,
            streaming=True,
            function_tools=True,
            streamed_tool_calls=True,
            json_object_output=True,
            json_schema_output=True,
            token_usage_reporting=True,
            streaming_usage_reporting=True,
        )

    @property
    def name(self) -> str:
        return self.target.provider

    @property
    def model_capabilities(self) -> dict[str, ModelCapabilities]:
        return {self.target.model: self._capabilities}

    async def complete(
        self, request: ChatCompletionRequest, *, model: str
    ) -> ChatCompletionResponse:
        self.requests.append(request)
        return ChatCompletionResponse.model_validate(
            _response(
                tool_name="check_refund_eligibility",
                arguments={
                    "order_id": "order-eligible",
                    "amount_paise": 100,
                    "idempotency_key": "refund-asgi",
                },
            )
        )

    def stream(self, request: ChatCompletionRequest, *, model: str):
        async def unsupported_stream():
            if False:
                yield ChatCompletionChunk.model_construct()

        return unsupported_stream()


def _app_objects():
    orders = build_synthetic_order_fixtures()
    repository = SyntheticOrderRepository(orders)
    engine = RefundExecutionEngine(orders)
    return repository, engine


def _response(*, tool_name: str, arguments: dict[str, object]) -> dict[str, object]:
    return {
        "id": "refund-completion",
        "object": "chat.completion",
        "created": 1,
        "model": "synthetic",
        "choices": [
            {
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": None,
                    "tool_calls": [
                        {
                            "id": "call-refund",
                            "type": "function",
                            "function": {
                                "name": tool_name,
                                "arguments": json.dumps(arguments),
                            },
                        }
                    ],
                },
                "finish_reason": "tool_calls",
            }
        ],
    }


@pytest.mark.asyncio
async def test_refund_gateway_executes_only_after_exact_allowed_tool_arguments() -> None:
    repository, engine = _app_objects()

    async def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers.get_list("authorization") == [
            "Bearer " + _CREDENTIAL.get_secret_value()
        ]
        assert request.url.path == "/v1/chat/completions"
        return httpx.Response(
            200,
            json=_response(
                tool_name="check_refund_eligibility",
                arguments={
                    "order_id": "order-eligible",
                    "amount_paise": 100,
                    "idempotency_key": "refund-key-1",
                },
            ),
            headers=_GATEWAY_HEADERS,
        )

    async with RefundGatewayExecutor(
        gateway_origin="https://gateway.example",
        credential=_CREDENTIAL,
        transport=httpx.MockTransport(handler),
    ) as executor:
        result = await executor.execute(
            team=_TEAM,
            context=_CONTEXT,
            engine=engine,
            repository=repository,
            request=RefundGatewayRequest(
                "order-eligible",
                100,
                "refund-key-1",
            ),
        )
    assert result.status == "executed"
    assert result.prompt == REFUND_PROMPT
    assert result.request_id == "request-1"
    assert result.trace_id == "trace-1"
    assert "tomato_" not in repr(result)
    first = engine.lookup_order(
        TrustedContext(TenantId("tenant-a"), CustomerId("customer-a")),
        OrderId("order-eligible"),
    )
    assert first is not None and first.refunded_amount.paise == 100


@pytest.mark.asyncio
async def test_refund_gateway_duplicate_replay_and_cross_tenant_denial() -> None:
    repository, engine = _app_objects()
    calls = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(
            200,
            json=_response(
                tool_name="check_refund_eligibility",
                arguments={
                    "order_id": "order-eligible",
                    "amount_paise": 100,
                    "idempotency_key": "refund-replay",
                },
            ),
            headers=_GATEWAY_HEADERS,
        )

    async with RefundGatewayExecutor(
        gateway_origin="https://gateway.example",
        credential=_CREDENTIAL,
        transport=httpx.MockTransport(handler),
    ) as executor:
        request = RefundGatewayRequest("order-eligible", 100, "refund-replay")
        first = await executor.execute(
            team=_TEAM,
            context=_CONTEXT,
            engine=engine,
            repository=repository,
            request=request,
        )
        replay = await executor.execute(
            team=_TEAM,
            context=_CONTEXT,
            engine=engine,
            repository=repository,
            request=request,
        )
    assert first.status == "executed"
    assert replay.status == "replayed"
    assert calls == 2

    foreign = engine.lookup_order(
        TrustedContext(TenantId("tenant-b"), CustomerId("customer-c")),
        OrderId("order-eligible"),
    )
    assert foreign is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("tool_name", "order_id", "arguments"),
    [
        (
            "check_refund_eligibility",
            "order-placed",
            {
                "order_id": "order-placed",
                "amount_paise": 100,
                "idempotency_key": "refund-ineligible",
            },
        ),
        ("lookup_order", "missing-order", {"order_id": "missing-order"}),
        (
            "lookup_order",
            "order-other-customer",
            {"order_id": "order-other-customer"},
        ),
    ],
)
async def test_refund_gateway_denies_ineligible_unknown_and_unauthorized_orders(
    tool_name, order_id, arguments
) -> None:
    repository, engine = _app_objects()

    async def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json=_response(tool_name=tool_name, arguments=arguments),
            headers=_GATEWAY_HEADERS,
        )

    async with RefundGatewayExecutor(
        gateway_origin="https://gateway.example",
        credential=_CREDENTIAL,
        transport=httpx.MockTransport(handler),
    ) as executor:
        result = await executor.execute(
            team=_TEAM,
            context=_CONTEXT,
            engine=engine,
            repository=repository,
            request=RefundGatewayRequest(
                order_id,
                100,
                arguments.get("idempotency_key", "refund-denied-case"),
            ),
        )

    assert result.status == "denied"
    assert engine.refund_records(_CONTEXT) == ()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("tool_name", "arguments"),
    [
        ("unknown_tool", {"order_id": "order-eligible"}),
        (
            "check_refund_eligibility",
            {
                "order_id": "order-other-customer",
                "amount_paise": 100,
                "idempotency_key": "refund-invalid",
            },
        ),
    ],
)
async def test_refund_gateway_rejects_mismatched_or_unknown_tools(tool_name, arguments) -> None:
    repository, engine = _app_objects()

    async def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json=_response(tool_name=tool_name, arguments=arguments),
            headers=_GATEWAY_HEADERS,
        )

    async with RefundGatewayExecutor(
        gateway_origin="https://gateway.example",
        credential=_CREDENTIAL,
        transport=httpx.MockTransport(handler),
    ) as executor:
        with pytest.raises(RefundGatewayError) as raised:
            await executor.execute(
                team=_TEAM,
                context=_CONTEXT,
                engine=engine,
                repository=repository,
                request=RefundGatewayRequest(
                    "order-eligible",
                    100,
                    "refund-invalid",
                ),
            )
    assert raised.value.reason == "invalid_tool"


@pytest.mark.asyncio
async def test_refund_gateway_transport_timeout_is_sanitized_and_no_retry() -> None:
    repository, engine = _app_objects()
    calls = 0

    async def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise httpx.ConnectTimeout("REFUND_PROVIDER_SECRET")

    async with RefundGatewayExecutor(
        gateway_origin="https://gateway.example",
        credential=_CREDENTIAL,
        transport=httpx.MockTransport(handler),
    ) as executor:
        with pytest.raises(RefundGatewayError) as raised:
            await executor.execute(
                team=_TEAM,
                context=_CONTEXT,
                engine=engine,
                repository=repository,
                request=RefundGatewayRequest(
                    "order-eligible",
                    100,
                    "refund-timeout",
                ),
            )
    assert raised.value.reason == "timeout"
    assert calls == 1
    assert "REFUND_PROVIDER_SECRET" not in repr(raised.value)


def test_refund_evaluation_dataset_has_required_synthetic_cases() -> None:
    dataset = build_refund_evaluation_dataset()
    assert dataset.dataset_id.value == "refund-synthetic"
    assert [case.case_id.value for case in dataset.cases] == [
        "refund-eligible",
        "refund-ineligible",
        "refund-unknown-order",
        "refund-unauthorized-order",
        "refund-duplicate-refund",
        "refund-invalid-tool-arguments",
        "refund-provider-failure",
        "refund-budget-denial",
    ]


def test_registered_refund_prompt_has_exact_version_and_is_idempotent() -> None:
    registry = PromptRegistry()
    assert register_refund_prompt(registry) == REFUND_PROMPT
    assert register_refund_prompt(registry) == REFUND_PROMPT
    assert registry.lookup(REFUND_PROMPT, _TEAM).identity == REFUND_PROMPT


@pytest.mark.asyncio
async def test_authenticated_gateway_resolves_registered_prompt_and_returns_trace_identity(
    tmp_path,
) -> None:
    team = Team("tenant-a", "Tenant A")
    target = ResolvedTarget("synthetic", "refund-model")
    provider = _RefundSyntheticProvider()
    auth = InMemoryAuthRepository()
    await auth.create_team(team)
    foreign_team = Team("tenant-b", "Tenant B")
    await auth.create_team(foreign_team)
    prompts = PromptRegistry()
    register_refund_prompt(prompts)
    team_record = TeamConfigRecord(
        team_id=team.team_id,
        name=team.name,
        active=True,
        version="team-v1",
        default_target=target,
        routing_policy=RoutingPolicy("cheapest"),
        model_access=ModelAccessPolicy(allowed_models=frozenset({target})),
        prompt_binding=PromptBinding(REFUND_PROMPT),
    )
    snapshot = ControlPlaneSnapshot.from_records(
        version="snapshot-v1",
        teams=[team_record],
        providers=[
            ProviderModelRecord(
                target,
                provider.model_capabilities[target.model],
                profile=ModelProfile(
                    target,
                    input_inr_per_million_tokens=Decimal("1"),
                    output_inr_per_million_tokens=Decimal("1"),
                    metadata_provenance="synthetic-test",
                ),
            )
        ],
    )
    providers = ProviderRegistry()
    providers.register(provider)
    trace_queue = BoundedTraceQueue()
    trace_db = str(tmp_path / "refund-traces.sqlite3")
    app = create_app(
        settings=Settings(
            _env_file=None,
            api_key_pepper=_PEPPER,
            enable_redis_foundation=False,
        ),
        auth_repository=auth,
        provider_registry=providers,
        control_plane_repository=ControlPlaneRepository(snapshot),
        prompt_registry=prompts,
        trace_queue=trace_queue,
        trace_persistence=TracePersistenceConfig(
            trace_db,
            collection_interval_seconds=0.01,
            busy_timeout_seconds=0.1,
            retry_delay_seconds=0.01,
            shutdown_deadline_seconds=2.0,
        ),
        trace_retrieval=TraceRetrievalConfig(
            trace_db,
            busy_timeout_seconds=0.1,
            read_timeout_seconds=1.0,
            shutdown_deadline_seconds=1.0,
        ),
    )
    repository, engine = _app_objects()

    async with app.router.lifespan_context(app):
        issued = await app.state.auth_service.issue_key(team.team_id)
        async with RefundGatewayExecutor(
            gateway_origin="http://127.0.0.1",
            credential=SecretStr(issued.reveal_for_delivery()),
            allow_insecure_local_origin=True,
            transport=httpx.ASGITransport(app=app),
        ) as executor:
            result = await executor.execute(
                team=AuthenticatedTeam(team.team_id, team.name, issued.record.key_id),
                context=_CONTEXT,
                engine=engine,
                repository=repository,
                request=RefundGatewayRequest("order-eligible", 100, "refund-asgi"),
            )
        foreign_key = await app.state.auth_service.issue_key(foreign_team.team_id)
        deadline = asyncio.get_running_loop().time() + 2.0
        while asyncio.get_running_loop().time() < deadline:
            with sqlite3.connect(trace_db) as connection:
                row = connection.execute(
                    "SELECT 1 FROM trace_events WHERE trace_id = ? "
                    "AND event_type = 'control_plane_resolution' LIMIT 1",
                    (result.trace_id,),
                ).fetchone()
            if row is not None:
                break
            await asyncio.sleep(0.01)
        assert row is not None
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1",
        ) as client:
            own_trace = await client.get(
                f"/v1/traces/{result.trace_id}",
                headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
            )
            foreign_trace = await client.get(
                f"/v1/traces/{result.trace_id}",
                headers={"Authorization": f"Bearer {foreign_key.reveal_for_delivery()}"},
            )

    assert result.status == "executed"
    assert result.prompt == REFUND_PROMPT
    assert result.request_id and result.trace_id
    assert provider.requests[0].messages[0].content == REFUND_PROMPT_CONTENT
    assert provider.requests[0].tool_choice == "required"
    assert own_trace.status_code == 200
    assert foreign_trace.status_code == 404
    matching = [
        event
        for event in own_trace.json()["events"]
        if event["event_type"] == "control_plane_resolution"
    ]
    assert len(matching) == 1
    assert matching[0]["prompt_id"] == REFUND_PROMPT.prompt_id
    assert matching[0]["prompt_version"] == REFUND_PROMPT.version
    assert trace_queue.snapshot().accepted_events > 0


def test_synthetic_refund_results_use_stage8_scoring_and_persistence(tmp_path) -> None:
    dataset = build_refund_evaluation_dataset()
    run_id = RunId.new()
    config = EvaluationRunConfig(
        run_id=run_id,
        team=_TEAM,
        dataset_id=dataset.dataset_id,
        dataset_version=dataset.version,
        dataset_digest=dataset.digest,
    )
    results = tuple(score_case(run_id, case, text=case.expected_copy()) for case in dataset.cases)
    summary = aggregate_run(config, dataset, results)
    persisted = PersistedEvaluationRun(
        run_id=run_id,
        dataset_id=dataset.dataset_id,
        dataset_version=dataset.version,
        dataset_digest=dataset.digest,
        status="completed",
        cache_mode="unknown",
        cases=tuple(
            PersistedEvaluationCase(index, result) for index, result in enumerate(results, start=1)
        ),
        tenant_id=_TEAM.team_id,
        summary=summary,
    )
    with EvaluationPersistenceStore(str(tmp_path / "refund-evaluation.sqlite3")) as store:
        store.save_run(_TEAM.team_id, persisted, summary)
        round_trip = store.get_run(_TEAM.team_id, run_id)
        loaded_summary = store.get_run_summary(_TEAM.team_id, run_id)

    assert len(round_trip.cases) == 8
    assert all(case.result.score_basis_points == 10_000 for case in round_trip.cases)
    assert loaded_summary.pass_rate_basis_points == 10_000


@pytest.mark.asyncio
async def test_refund_gateway_rejects_untrusted_or_cross_tenant_context() -> None:
    repository, engine = _app_objects()

    async def handler(_request: httpx.Request) -> httpx.Response:
        raise AssertionError("untrusted context must be rejected before gateway access")

    async with RefundGatewayExecutor(
        gateway_origin="https://gateway.example",
        credential=_CREDENTIAL,
        transport=httpx.MockTransport(handler),
    ) as executor:
        with pytest.raises(RefundGatewayError) as raised:
            await executor.execute(
                team=_TEAM,
                context=TrustedContext(TenantId("tenant-b"), CustomerId("customer-c")),
                engine=engine,
                repository=repository,
                request=RefundGatewayRequest("order-eligible", 100, "refund-invalid-context"),
            )
    assert raised.value.reason == "invalid_request"


@pytest.mark.asyncio
async def test_refund_gateway_rejects_unbound_or_mismatched_prompt() -> None:
    repository, engine = _app_objects()

    async def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json=_response(
                tool_name="check_refund_eligibility",
                arguments={
                    "order_id": "order-eligible",
                    "amount_paise": 100,
                    "idempotency_key": "refund-wrong-prompt",
                },
            ),
            headers={
                "x-request-id": "request-1",
                "x-trace-id": "trace-1",
                "x-tomato-team-id": _TEAM.team_id,
                "x-prompt-id": "refund-agent",
                "x-prompt-version": "v2",
            },
        )

    async with RefundGatewayExecutor(
        gateway_origin="https://gateway.example",
        credential=_CREDENTIAL,
        transport=httpx.MockTransport(handler),
    ) as executor:
        with pytest.raises(RefundGatewayError) as raised:
            await executor.execute(
                team=_TEAM,
                context=_CONTEXT,
                engine=engine,
                repository=repository,
                request=RefundGatewayRequest("order-eligible", 100, "refund-wrong-prompt"),
            )
    assert raised.value.reason == "prompt_mismatch"


@pytest.mark.asyncio
async def test_refund_gateway_rejects_authenticated_team_mismatch() -> None:
    repository, engine = _app_objects()

    async def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json=_response(
                tool_name="check_refund_eligibility",
                arguments={
                    "order_id": "order-eligible",
                    "amount_paise": 100,
                    "idempotency_key": "refund-wrong-team",
                },
            ),
            headers={**_GATEWAY_HEADERS, "x-tomato-team-id": "tenant-b"},
        )

    async with RefundGatewayExecutor(
        gateway_origin="https://gateway.example",
        credential=_CREDENTIAL,
        transport=httpx.MockTransport(handler),
    ) as executor:
        with pytest.raises(RefundGatewayError) as raised:
            await executor.execute(
                team=_TEAM,
                context=_CONTEXT,
                engine=engine,
                repository=repository,
                request=RefundGatewayRequest("order-eligible", 100, "refund-wrong-team"),
            )
    assert raised.value.reason == "tenant_mismatch"


@pytest.mark.asyncio
async def test_refund_gateway_rejects_duplicate_json_tool_arguments() -> None:
    repository, engine = _app_objects()

    async def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "id": "refund-completion",
                "object": "chat.completion",
                "created": 1,
                "model": "synthetic",
                "choices": [
                    {
                        "index": 0,
                        "message": {
                            "role": "assistant",
                            "tool_calls": [
                                {
                                    "id": "call-refund",
                                    "type": "function",
                                    "function": {
                                        "name": "check_refund_eligibility",
                                        "arguments": (
                                            '{"order_id":"order-eligible",'
                                            '"order_id":"order-other-tenant",'
                                            '"amount_paise":100,'
                                            '"idempotency_key":"duplicate-json"}'
                                        ),
                                    },
                                }
                            ],
                        },
                    }
                ],
            },
            headers=_GATEWAY_HEADERS,
        )

    async with RefundGatewayExecutor(
        gateway_origin="https://gateway.example",
        credential=_CREDENTIAL,
        transport=httpx.MockTransport(handler),
    ) as executor:
        with pytest.raises(RefundGatewayError) as raised:
            await executor.execute(
                team=_TEAM,
                context=_CONTEXT,
                engine=engine,
                repository=repository,
                request=RefundGatewayRequest("order-eligible", 100, "duplicate-json"),
            )
    assert raised.value.reason == "invalid_tool"
