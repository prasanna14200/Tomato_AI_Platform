"""Run an authenticated, in-process synthetic refund through the gateway."""

from __future__ import annotations

import asyncio
import json
import tempfile
from decimal import Decimal
from pathlib import Path

import httpx
from pydantic import SecretStr

from agents.refund.contracts import CustomerId, TenantId, TrustedContext
from agents.refund.execution import RefundExecutionEngine
from agents.refund.fixtures import build_synthetic_order_fixtures
from agents.refund.gateway import (
    REFUND_PROMPT,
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
from services.gateway.main import create_app
from services.gateway.observability.persistence import TracePersistenceConfig
from services.gateway.observability.queue import BoundedTraceQueue
from services.gateway.observability.retrieval import TraceRetrievalConfig
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.models import ModelProfile, RoutingPolicy
from shared.config import Settings

_TEAM = Team("tenant-a", "Synthetic Refund Demo")
_TARGET = ResolvedTarget("synthetic", "refund-model")
_PEPPER = SecretStr("synthetic-pepper-material-32-bytes-long")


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
        user_message = next(message for message in request.messages if message.role == "user")
        order_id = (
            "order-eligible" if "order-eligible" in (user_message.content or "") else "order-placed"
        )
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
                                        "arguments": json.dumps(
                                            {
                                                "order_id": order_id,
                                                "amount_paise": 100,
                                                "idempotency_key": "demo-refund",
                                            }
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


def _app(trace_database: str):
    provider = _SyntheticRefundProvider()
    auth = InMemoryAuthRepository()
    registry = PromptRegistry()
    register_refund_prompt(registry)
    team_record = TeamConfigRecord(
        team_id=_TEAM.team_id,
        name=_TEAM.name,
        active=True,
        version="team-v1",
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
            api_key_pepper=_PEPPER,
            enable_redis_foundation=False,
        ),
        auth_repository=auth,
        provider_registry=providers,
        control_plane_repository=ControlPlaneRepository(snapshot),
        prompt_registry=registry,
        trace_queue=trace_queue,
        trace_persistence=TracePersistenceConfig.for_path(trace_database),
        trace_retrieval=TraceRetrievalConfig(trace_database),
    )
    return app, auth


async def main() -> None:
    with tempfile.TemporaryDirectory(prefix="tomato-refund-demo-") as directory:
        trace_database = str(Path(directory) / "gateway-traces.sqlite3")
        app, auth = _app(trace_database)
        await auth.create_team(_TEAM)
        orders = build_synthetic_order_fixtures()
        repository = SyntheticOrderRepository(orders)
        engine = RefundExecutionEngine(orders)
        context = TrustedContext(TenantId(_TEAM.team_id), CustomerId("customer-a"))

        async with app.router.lifespan_context(app):
            issued = await app.state.auth_service.issue_key(_TEAM.team_id)
            trusted_team = AuthenticatedTeam(
                _TEAM.team_id,
                _TEAM.name,
                issued.record.key_id,
            )
            async with RefundGatewayExecutor(
                gateway_origin="http://127.0.0.1",
                credential=SecretStr(issued.reveal_for_delivery()),
                allow_insecure_local_origin=True,
                transport=httpx.ASGITransport(app=app),
            ) as executor:
                first = await executor.execute(
                    team=trusted_team,
                    context=context,
                    engine=engine,
                    repository=repository,
                    request=RefundGatewayRequest("order-eligible", 100, "demo-refund"),
                )
                replay = await executor.execute(
                    team=trusted_team,
                    context=context,
                    engine=engine,
                    repository=repository,
                    request=RefundGatewayRequest("order-eligible", 100, "demo-refund"),
                )

            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://127.0.0.1",
            ) as client:
                trace_prompt_verified = False
                for _ in range(100):
                    response = await client.get(
                        f"/v1/traces/{first.trace_id}",
                        headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                    )
                    if response.status_code == 200:
                        trace = response.json()
                        trace_prompt_verified = any(
                            event["event_type"] == "control_plane_resolution"
                            for event in trace["events"]
                        )
                        if trace_prompt_verified:
                            break
                    await asyncio.sleep(0.01)
        print(
            json.dumps(
                {
                    "first": first.status,
                    "replay": replay.status,
                    "prompt": f"{first.prompt.prompt_id}:{first.prompt.version}",
                    "request_id": first.request_id,
                    "trace_id": first.trace_id,
                    "trace_prompt_verified": trace_prompt_verified,
                },
                sort_keys=True,
            )
        )


if __name__ == "__main__":
    asyncio.run(main())
