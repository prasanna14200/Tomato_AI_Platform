"""Authenticated, in-process synthetic refund demonstration composition."""

from __future__ import annotations

import asyncio
import json
import secrets
import tempfile
from dataclasses import dataclass, replace
from decimal import Decimal
from pathlib import Path

import httpx
from pydantic import SecretStr

from agents.refund.contracts import CustomerId, TenantId, TrustedContext
from agents.refund.execution import RefundExecutionEngine
from agents.refund.fixtures import build_synthetic_order_fixtures
from agents.refund.gateway import (
    REFUND_PROMPT,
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
from services.gateway.api.schemas import (
    ChatCompletionChunk,
    ChatCompletionRequest,
    ChatCompletionResponse,
)
from services.gateway.auth.models import AuthenticatedTeam, Team
from services.gateway.auth.repository import InMemoryAuthRepository
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.observability.events import TraceEventV1, parse_event
from services.gateway.observability.metrics import ProviderMetricConfig, ProviderMetrics
from services.gateway.observability.persistence import TracePersistenceConfig
from services.gateway.observability.queue import BoundedTraceQueue
from services.gateway.observability.retrieval import TraceRetrievalConfig
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.models import ModelProfile, RoutingPolicy
from shared.config import Settings

_TARGET = ResolvedTarget("synthetic", "refund-demo-model")
_DEMO_CUSTOMER_ID = CustomerId("refund-demo-customer")
_DEMO_ORDER_ID = "order-eligible"
_DEMO_AMOUNT_PAISE = 100
_DEMO_IDEMPOTENCY_KEY = "dashboard-refund-demo-v1"
_DEMO_PEPPER = SecretStr("refund-demo-" + secrets.token_urlsafe(32))


class _SyntheticRefundProvider(ProviderAdapter):
    @property
    def name(self) -> str:
        return _TARGET.provider

    @property
    def model_capabilities(self) -> dict[str, ModelCapabilities]:
        return {
            _TARGET.model: ModelCapabilities(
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

    async def complete(
        self, request: ChatCompletionRequest, *, model: str
    ) -> ChatCompletionResponse:
        return ChatCompletionResponse.model_validate(
            {
                "id": "synthetic-refund-completion",
                "object": "chat.completion",
                "created": 1,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": {
                            "role": "assistant",
                            "tool_calls": [
                                {
                                    "id": "synthetic-refund-call",
                                    "type": "function",
                                    "function": {
                                        "name": "check_refund_eligibility",
                                        "arguments": (
                                            '{"order_id":"order-eligible",'
                                            '"amount_paise":100,'
                                            '"idempotency_key":"dashboard-refund-demo-v1"}'
                                        ),
                                    },
                                }
                            ],
                        },
                        "finish_reason": "tool_calls",
                    }
                ],
            }
        )

    def stream(self, request: ChatCompletionRequest, *, model: str):
        async def unsupported_stream():
            if False:
                yield ChatCompletionChunk.model_construct()

        return unsupported_stream()


@dataclass(frozen=True, slots=True)
class RefundDemoResult:
    team_id: str
    first_status: str
    replay_status: str
    prompt_id: str
    prompt_version: str
    request_id: str
    trace_id: str
    replay_request_id: str
    replay_trace_id: str
    trace_prompt_verified: bool
    replay_trace_prompt_verified: bool
    trace_events: tuple[TraceEventV1, ...]


def _reject_external_request(request: httpx.Request) -> httpx.Response:
    raise httpx.ConnectError(
        "Synthetic demo transport does not permit external requests.", request=request
    )


def _build_demo_app(trace_database: str, team: Team):
    from services.gateway.main import create_app

    provider = _SyntheticRefundProvider()
    auth = InMemoryAuthRepository()
    prompts = PromptRegistry()
    register_refund_prompt(prompts)
    team_record = TeamConfigRecord(
        team_id=team.team_id,
        name=team.name,
        active=True,
        version="refund-demo-v1",
        default_target=_TARGET,
        routing_policy=RoutingPolicy("cheapest"),
        model_access=ModelAccessPolicy(allowed_models=frozenset({_TARGET})),
        prompt_binding=PromptBinding(REFUND_PROMPT),
    )
    snapshot = ControlPlaneSnapshot.from_records(
        version="refund-demo-v1",
        teams=[team_record],
        providers=[
            ProviderModelRecord(
                _TARGET,
                provider.model_capabilities[_TARGET.model],
                profile=ModelProfile(
                    _TARGET,
                    input_inr_per_million_tokens=Decimal("1"),
                    output_inr_per_million_tokens=Decimal("1"),
                    metadata_provenance="synthetic-refund-demo",
                ),
            )
        ],
    )
    providers = ProviderRegistry()
    providers.register(provider)
    trace_queue = BoundedTraceQueue()
    app = create_app(
        settings=Settings(
            _env_file=None,
            api_key_pepper=_DEMO_PEPPER,
            enable_redis_foundation=False,
        ),
        auth_repository=auth,
        provider_registry=providers,
        control_plane_repository=ControlPlaneRepository(snapshot),
        prompt_registry=prompts,
        client_factory=lambda: httpx.AsyncClient(
            transport=httpx.MockTransport(_reject_external_request)
        ),
        provider_metrics=ProviderMetrics(
            ProviderMetricConfig((_TARGET,)),
            trace_queue=trace_queue,
        ),
        trace_queue=trace_queue,
        trace_persistence=TracePersistenceConfig.for_path(trace_database),
        trace_retrieval=TraceRetrievalConfig(trace_database),
    )
    return app, auth


async def _verify_trace_prompt(
    client: httpx.AsyncClient,
    trace_id: str,
    team: Team,
    credential: str,
) -> tuple[bool, tuple[TraceEventV1, ...]]:
    deadline = asyncio.get_running_loop().time() + 5.0
    while asyncio.get_running_loop().time() < deadline:
        response = await client.get(
            f"/v1/traces/{trace_id}?limit=50",
            headers={"Authorization": f"Bearer {credential}"},
        )
        if response.status_code == 200:
            page = response.json()
            events = page.get("events")
            if page.get("trace_id") != trace_id or not isinstance(events, list):
                raise RefundGatewayError("prompt_mismatch")
            try:
                parsed_events = tuple(
                    parse_event(
                        json.dumps(
                            event,
                            ensure_ascii=False,
                            sort_keys=True,
                            separators=(",", ":"),
                            allow_nan=False,
                        ).encode("utf-8")
                    )
                    for event in events
                    if type(event) is dict
                )
            except (TypeError, ValueError, UnicodeError) as exc:
                raise RefundGatewayError("prompt_mismatch") from exc
            if len(parsed_events) != len(events):
                raise RefundGatewayError("prompt_mismatch")
            if any(event.team_id != team.team_id for event in parsed_events):
                raise RefundGatewayError("tenant_mismatch")
            prompt_verified = any(
                event.event_type == "control_plane_resolution"
                and event.prompt_id == REFUND_PROMPT.prompt_id
                and event.prompt_version == REFUND_PROMPT.version
                for event in parsed_events
            )
            started_attempts: set[str] = set()
            completed_attempts: set[str] = set()
            for event in parsed_events:
                if event.event_type == "actual_attempt":
                    attempt_id = event.attempt_id.value
                    if event.outcome == "started":
                        started_attempts.add(attempt_id)
                    else:
                        completed_attempts.add(attempt_id)
            complete = (
                not page.get("has_more")
                and any(event.event_type == "request_finished" for event in parsed_events)
                and started_attempts.issubset(completed_attempts)
            )
            if complete:
                return prompt_verified, parsed_events
        if response.status_code not in {200, 404}:
            raise RefundGatewayError("tenant_mismatch")
        await asyncio.sleep(0.01)
    raise RefundGatewayError("trace_unavailable")


async def run_synthetic_refund_demo(team: Team) -> RefundDemoResult:
    """Run one fixed synthetic refund and same-key replay for an authenticated team."""
    if type(team) is not Team:
        raise RefundGatewayError("invalid_request")
    order_template = next(
        order
        for order in build_synthetic_order_fixtures()
        if order.order_id.value == _DEMO_ORDER_ID
    )
    order = replace(
        order_template,
        tenant_id=TenantId(team.team_id),
        customer_id=_DEMO_CUSTOMER_ID,
    )
    orders = (order,)
    repository = SyntheticOrderRepository(orders)
    engine = RefundExecutionEngine(orders)
    context = TrustedContext(TenantId(team.team_id), _DEMO_CUSTOMER_ID)

    with tempfile.TemporaryDirectory(prefix="tomato-refund-demo-") as directory:
        trace_database = str(Path(directory) / "gateway-traces.sqlite3")
        app, auth = _build_demo_app(trace_database, team)
        await auth.create_team(team)

        async with app.router.lifespan_context(app):
            issued = await app.state.auth_service.issue_key(team.team_id)
            trusted_team = AuthenticatedTeam(team.team_id, team.name, issued.record.key_id)
            credential = issued.reveal_for_delivery()
            async with RefundGatewayExecutor(
                gateway_origin="http://127.0.0.1",
                credential=SecretStr(credential),
                allow_insecure_local_origin=True,
                transport=httpx.ASGITransport(app=app),
            ) as executor:
                request = RefundGatewayRequest(
                    _DEMO_ORDER_ID,
                    _DEMO_AMOUNT_PAISE,
                    _DEMO_IDEMPOTENCY_KEY,
                )
                first = await executor.execute(
                    team=trusted_team,
                    context=context,
                    engine=engine,
                    repository=repository,
                    request=request,
                )
                replay = await executor.execute(
                    team=trusted_team,
                    context=context,
                    engine=engine,
                    repository=repository,
                    request=request,
                )

            if first.status != "executed" or replay.status != "replayed":
                raise RefundGatewayError("invalid_request")
            if first.prompt != REFUND_PROMPT or replay.prompt != REFUND_PROMPT:
                raise RefundGatewayError("prompt_mismatch")
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://127.0.0.1",
            ) as client:
                trace_prompt_verified, first_trace_events = await _verify_trace_prompt(
                    client, first.trace_id, team, credential
                )
                replay_trace_prompt_verified, replay_trace_events = await _verify_trace_prompt(
                    client, replay.trace_id, team, credential
                )

    if not trace_prompt_verified or not replay_trace_prompt_verified:
        raise RefundGatewayError("prompt_mismatch")
    return RefundDemoResult(
        team_id=team.team_id,
        first_status=first.status,
        replay_status=replay.status,
        prompt_id=first.prompt.prompt_id,
        prompt_version=first.prompt.version,
        request_id=first.request_id,
        trace_id=first.trace_id,
        replay_request_id=replay.request_id,
        replay_trace_id=replay.trace_id,
        trace_prompt_verified=trace_prompt_verified,
        replay_trace_prompt_verified=replay_trace_prompt_verified,
        trace_events=first_trace_events + replay_trace_events,
    )
