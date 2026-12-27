"""Evaluation provisioning initializes financial state in isolated real Redis."""

import asyncio
import json
import os
import sqlite3
import uuid
from decimal import Decimal

import httpx
import pytest
from pydantic import SecretStr

from services.gateway.accounting.budget import (
    BudgetAttemptAccounting,
    BudgetContractError,
    BudgetReservationService,
)
from services.gateway.accounting.rate_limit import RateLimitService, RatePolicy
from services.gateway.api.schemas import (
    ChatCompletionChunk,
    ChatCompletionResponse,
)
from services.gateway.auth.models import Team
from services.gateway.auth.repository import InMemoryAuthRepository
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.main import create_app
from services.gateway.observability.metrics import ProviderMetricConfig, ProviderMetrics
from services.gateway.observability.persistence import PersistenceResult, TracePersistenceConfig
from services.gateway.observability.queue import BoundedTraceQueue
from services.gateway.observability.retrieval import TraceRetrievalConfig
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.errors import ProviderServerError
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.models import ModelProfile, RoutingPolicy
from shared.config import Settings
from shared.redis.client import RedisFoundation, RedisOptions
from shared.redis.keys import RedisKeys


class ProvisioningAdapter(ProviderAdapter):
    @property
    def name(self) -> str:
        return "gemini"

    @property
    def model_capabilities(self):
        return {
            "gemini-model": ModelCapabilities(
                text_chat=True,
                streaming=True,
                function_tools=False,
                streamed_tool_calls=False,
                json_object_output=False,
                json_schema_output=False,
                token_usage_reporting=False,
                streaming_usage_reporting=False,
            )
        }

    async def complete(self, request, *, model):
        raise AssertionError("provisioning must not invoke a provider")

    async def stream(self, request, *, model):
        if False:
            yield None


class SourceAccounting:
    async def authorize(self, team, request, target, pricing):
        raise AssertionError("this synthetic accounting must not be reached")

    async def settle(self, authorization, usage):
        raise AssertionError("not used")

    async def uncertain(self, authorization, reason):
        raise AssertionError("not used")


class FailingReconciliation(BudgetAttemptAccounting):
    async def settle(self, authorization, usage):
        raise RuntimeError("synthetic reconciliation failure")

    async def uncertain(self, authorization, reason):
        raise RuntimeError("synthetic reconciliation failure")


class SettlementAdapter(ProviderAdapter):
    def __init__(self):
        self.calls = []

    @property
    def name(self) -> str:
        return "gemini"

    @property
    def model_capabilities(self):
        return {
            "gemini-model": ModelCapabilities(
                text_chat=True,
                streaming=False,
                function_tools=False,
                streamed_tool_calls=False,
                json_object_output=False,
                json_schema_output=False,
                token_usage_reporting=True,
                streaming_usage_reporting=False,
            )
        }

    async def complete(self, request, *, model):
        self.calls.append((request, model))
        return ChatCompletionResponse.model_validate(
            {
                "id": "settled_completion",
                "object": "chat.completion",
                "created": 1,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": "OK"},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {
                    "prompt_tokens": 2,
                    "completion_tokens": 1,
                    "total_tokens": 3,
                },
            }
        )

    async def stream(self, request, *, model):
        if False:
            yield None


class StreamingSettlementAdapter(ProviderAdapter):
    def __init__(self):
        self.calls = []

    @property
    def name(self) -> str:
        return "gemini"

    @property
    def model_capabilities(self):
        return {
            "gemini-model": ModelCapabilities(
                text_chat=True,
                streaming=True,
                function_tools=False,
                streamed_tool_calls=False,
                json_object_output=False,
                json_schema_output=False,
                token_usage_reporting=True,
                streaming_usage_reporting=True,
            )
        }

    async def complete(self, request, *, model):
        raise AssertionError("streaming test must not call complete")

    async def stream(self, request, *, model):
        self.calls.append((request, model))
        yield ChatCompletionChunk.model_validate(
            {
                "id": "stream",
                "object": "chat.completion.chunk",
                "created": 1,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "delta": {"content": "OK"},
                        "finish_reason": "stop",
                    }
                ],
            }
        )
        yield ChatCompletionChunk.model_validate(
            {
                "id": "stream",
                "object": "chat.completion.chunk",
                "created": 1,
                "model": model,
                "choices": [],
                "usage": {
                    "prompt_tokens": 2,
                    "completion_tokens": 1,
                    "total_tokens": 3,
                },
            }
        )


class MissingUsageStreamingAdapter(StreamingSettlementAdapter):
    async def stream(self, request, *, model):
        self.calls.append((request, model))
        yield ChatCompletionChunk.model_validate(
            {
                "id": "stream",
                "object": "chat.completion.chunk",
                "created": 1,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "delta": {"content": "OK"},
                        "finish_reason": "stop",
                    }
                ],
            }
        )


class CancellableStreamingAdapter(StreamingSettlementAdapter):
    def __init__(self):
        super().__init__()
        self.started = asyncio.Event()
        self.closed = asyncio.Event()

    async def stream(self, request, *, model):
        self.calls.append((request, model))
        try:
            self.started.set()
            yield ChatCompletionChunk.model_validate(
                {
                    "id": "cancel-stream",
                    "object": "chat.completion.chunk",
                    "created": 1,
                    "model": model,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {"content": "partial"},
                            "finish_reason": None,
                        }
                    ],
                }
            )
            await asyncio.Event().wait()
        finally:
            self.closed.set()


class RetryingAdapter(ProviderAdapter):
    def __init__(self, name, model, fail=False):
        self._name = name
        self._model = model
        self.fail = fail
        self.calls = []

    @property
    def name(self) -> str:
        return self._name

    @property
    def model_capabilities(self):
        return {
            self._model: ModelCapabilities(
                text_chat=True,
                streaming=False,
                function_tools=False,
                streamed_tool_calls=False,
                json_object_output=False,
                json_schema_output=False,
                token_usage_reporting=True,
                streaming_usage_reporting=False,
            )
        }

    async def complete(self, request, *, model):
        self.calls.append((request, model))
        if self.fail:
            raise ProviderServerError(self._name)
        return ChatCompletionResponse.model_validate(
            {
                "id": "fallback",
                "object": "chat.completion",
                "created": 1,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": "OK"},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {
                    "prompt_tokens": 1,
                    "completion_tokens": 1,
                    "total_tokens": 2,
                },
            }
        )

    async def stream(self, request, *, model):
        if False:
            yield None


@pytest.mark.asyncio
async def test_real_redis_evaluation_budget_exists_before_credential_delivery():
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    url = os.getenv("REDIS_TEST_URL")
    if not url:
        pytest.fail("REDIS_TEST_URL must be set for real Redis integration")

    namespace = f"tomato:test:v1:eval_{uuid.uuid4().hex}"
    settings = Settings(
        _env_file=None,
        enable_eval_hooks=True,
        enable_redis_foundation=True,
        redis_url=SecretStr(url),
        redis_accounting_namespace=namespace,
        api_key_pepper=SecretStr("synthetic-evaluation-pepper-32-bytes"),
        admin_api_key=SecretStr("synthetic-admin-provisioning-key"),
    )
    registry = ProviderRegistry()
    registry.register(ProvisioningAdapter())
    target = ResolvedTarget("gemini", "gemini-model")
    profile = ModelProfile(
        target,
        Decimal("1"),
        Decimal("1"),
        metadata_provenance="synthetic-evaluation-admission-test",
    )
    app = create_app(
        settings=settings,
        auth_repository=InMemoryAuthRepository(),
        provider_registry=registry,
        eval_default_target=target,
        routing_policies={},
        model_profiles={target: profile},
        evaluation_routing_policy=RoutingPolicy("cheapest"),
    )

    async with app.router.lifespan_context(app):
        foundation = app.state.redis_foundation
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.post(
                "/api/eval/team",
                json={"budget_inr": "12.34"},
                headers={"Authorization": "Bearer synthetic-admin-provisioning-key"},
            )
        assert response.status_code == 200
        credential = response.json()["api_key"]
        identity = await app.state.auth_service.authenticate(credential)
        state = await app.state.budget_reservation_service._read(identity.team_id)
        assert state is not None
        assert state[0].limit_units == 1234 * 10**22
        key = app.state.budget_reservation_service._keys.team_accounting(identity.team_id)
        assert await foundation._client.ttl(key.value) == -1
        with pytest.raises(BudgetContractError):
            await app.state.budget_reservation_service.initialize_new(
                identity.team_id,
                1234 * 10**22,
                provisioning_authorized=True,
            )
        unchanged = await app.state.budget_reservation_service._read(identity.team_id)
        assert unchanged is not None and unchanged[0] == state[0]
        await foundation._client.delete(key.value)


@pytest.mark.asyncio
async def test_real_redis_create_only_collision_preserves_existing_state():
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    url = os.getenv("REDIS_TEST_URL")
    if not url:
        pytest.fail("REDIS_TEST_URL must be set for real Redis integration")

    namespace = f"tomato:test:v1:eval_{uuid.uuid4().hex}"
    options = RedisOptions.from_settings(
        Settings(
            _env_file=None,
            enable_redis_foundation=True,
            redis_url=SecretStr(url),
            redis_accounting_namespace=namespace,
        )
    )
    foundation = RedisFoundation.create(options)
    service = BudgetReservationService(foundation)
    team_id = "eval_" + uuid.uuid4().hex
    accounting_key = RedisKeys(namespace).team_accounting(team_id)
    try:
        await foundation.check_connectivity()
        existing = await service.initialize(
            team_id,
            1234 * 10**22,
            provisioning_authorized=True,
        )
        for attempted_limit in (1234 * 10**22, 5678 * 10**22):
            with pytest.raises(BudgetContractError):
                await service.initialize_new(
                    team_id,
                    attempted_limit,
                    provisioning_authorized=True,
                )
        retained = await service._read(team_id)
        assert retained is not None
        assert retained[0] == existing
        assert retained[0].limit_units == 1234 * 10**22
    finally:
        await foundation._client.delete(accounting_key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_real_redis_create_only_concurrent_initialization_has_one_winner():
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    url = os.getenv("REDIS_TEST_URL")
    if not url:
        pytest.fail("REDIS_TEST_URL must be set for real Redis integration")

    namespace = f"tomato:test:v1:eval_{uuid.uuid4().hex}"
    options = RedisOptions.from_settings(
        Settings(
            _env_file=None,
            enable_redis_foundation=True,
            redis_url=SecretStr(url),
            redis_accounting_namespace=namespace,
        )
    )
    foundation = RedisFoundation.create(options)
    service = BudgetReservationService(foundation)
    team_id = "eval_" + uuid.uuid4().hex
    accounting_key = RedisKeys(namespace).team_accounting(team_id)
    try:
        await foundation.check_connectivity()
        results = await asyncio.gather(
            *(
                service.initialize_new(
                    team_id,
                    0 if index == 0 else 10**22,
                    provisioning_authorized=True,
                )
                for index in range(8)
            ),
            return_exceptions=True,
        )
        successes = [result for result in results if not isinstance(result, BaseException)]
        failures = [result for result in results if isinstance(result, BaseException)]
        assert len(successes) == 1
        assert len(failures) == 7
        assert all(isinstance(result, BudgetContractError) for result in failures)
        retained = await service._read(team_id)
        assert retained is not None
        assert retained[0].limit_units in (0, 10**22)
    finally:
        await foundation._client.delete(accounting_key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_real_redis_evaluation_admission_precedes_provider_and_denies_second_request():
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    url = os.getenv("REDIS_TEST_URL")
    if not url:
        pytest.fail("REDIS_TEST_URL must be set for real Redis integration")

    namespace = f"tomato:test:v1:eval_gate_{uuid.uuid4().hex}"
    settings = Settings(
        _env_file=None,
        enable_eval_hooks=True,
        enable_redis_foundation=True,
        redis_url=SecretStr(url),
        redis_accounting_namespace=namespace,
        api_key_pepper=SecretStr("synthetic-evaluation-pepper-32-bytes"),
        admin_api_key=SecretStr("synthetic-admin-provisioning-key"),
    )
    registry = ProviderRegistry()
    registry.register(ProvisioningAdapter())
    target = ResolvedTarget("gemini", "gemini-model")
    profile = ModelProfile(
        target,
        Decimal("1"),
        Decimal("1"),
        metadata_provenance="synthetic-evaluation-admission-test",
    )
    app = create_app(
        settings=settings,
        auth_repository=InMemoryAuthRepository(),
        provider_registry=registry,
        eval_default_target=target,
        model_profiles={target: profile},
        evaluation_routing_policy=RoutingPolicy("cheapest"),
        rpm_policy_resolver=lambda team: RatePolicy(1),
        accounting=SourceAccounting(),
        accounting_enforcement_active=True,
        accounting_eligibility=lambda target: True,
    )

    async with app.router.lifespan_context(app):
        foundation = app.state.redis_foundation
        rate_service = RateLimitService(foundation)
        app.state.rate_limit_service = rate_service
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            provisioned = await client.post(
                "/api/eval/team",
                json={"rpm": 1, "budget_inr": "12.34"},
                headers={"Authorization": "Bearer synthetic-admin-provisioning-key"},
            )
            assert provisioned.status_code == 200
            credential = provisioned.json()["api_key"]
            headers = {"Authorization": f"Bearer {credential}"}
            first = await client.post(
                "/v1/chat/completions",
                json={
                    "model": "gemini-model",
                    "messages": [{"role": "user", "content": "Hi"}],
                },
                headers=headers,
            )
            second = await client.post(
                "/v1/chat/completions",
                json={
                    "model": "gemini-model",
                    "messages": [{"role": "user", "content": "Hi"}],
                },
                headers=headers,
            )
        assert first.status_code == 503
        assert first.json()["error"]["code"] == "accounting_unavailable"
        assert second.status_code == 429
        assert second.json()["error"]["code"] == "rpm_exceeded"


@pytest.mark.asyncio
async def test_real_redis_http_reconciliation_failure_blocks_replay_and_retains_liability():
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    url = os.getenv("REDIS_TEST_URL")
    if not url:
        pytest.fail("REDIS_TEST_URL must be set for real Redis integration")

    namespace = f"tomato:test:v1:reconcilefail{uuid.uuid4().hex}"
    options = RedisOptions.from_settings(
        Settings(
            _env_file=None,
            enable_redis_foundation=True,
            redis_url=SecretStr(url),
            redis_accounting_namespace=namespace,
        )
    )
    foundation = RedisFoundation.create(options)
    budget = BudgetReservationService(foundation)
    accounting = FailingReconciliation(budget)
    rate_service = RateLimitService(foundation)
    repository = InMemoryAuthRepository()
    await repository.create_team(Team("team_a", "Team A"))
    registry = ProviderRegistry()
    adapter = SettlementAdapter()
    registry.register(adapter)
    target = ResolvedTarget("gemini", "gemini-model")
    profile = ModelProfile(
        target,
        Decimal("1"),
        Decimal("1"),
        metadata_provenance="synthetic-reconciliation-failure",
    )
    app = create_app(
        settings=Settings(
            _env_file=None,
            enable_redis_foundation=True,
            redis_url=SecretStr(url),
            redis_accounting_namespace=namespace,
            api_key_pepper=SecretStr("synthetic-evaluation-pepper-32-bytes"),
        ),
        auth_repository=repository,
        provider_registry=registry,
        redis_client=foundation._client,
        routing_policies={"team_a": RoutingPolicy("cheapest")},
        model_profiles={target: profile},
        rate_limit_service=rate_service,
        rpm_policy_resolver=lambda team: RatePolicy(10),
        accounting=accounting,
        accounting_enforcement_active=True,
        accounting_eligibility=lambda resolved: resolved == target,
    )
    try:
        async with app.router.lifespan_context(app):
            await budget.initialize("team_a", 10**30, provisioning_authorized=True)
            issued = await app.state.auth_service.issue_key("team_a")
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={
                        "model": "gemini-model",
                        "messages": [{"role": "user", "content": "Hi"}],
                    },
                    headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                )
            assert response.status_code == 503
            assert response.json()["error"]["code"] == "accounting_unavailable"
            assert len(adapter.calls) == 1
            state = await budget._read("team_a")
            assert state is not None
            assert state[0].held_units > 0
            assert state[0].settled_units == 0
            assert state[0].reservation_count == 1
    finally:
        key = RedisKeys(namespace).team_accounting("team_a")
        await foundation._client.delete(key.value)
        await foundation.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("persistence_failure", [False, True])
async def test_real_redis_http_exact_settlement_before_provider_mutation(
    tmp_path, persistence_failure
):
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    url = os.getenv("REDIS_TEST_URL")
    if not url:
        pytest.fail("REDIS_TEST_URL must be set for real Redis integration")

    namespace = f"tomato:test:v1:http_gate_{uuid.uuid4().hex}"
    options = RedisOptions.from_settings(
        Settings(
            _env_file=None,
            enable_redis_foundation=True,
            redis_url=SecretStr(url),
            redis_accounting_namespace=namespace,
        )
    )
    foundation = RedisFoundation.create(options)
    budget = BudgetReservationService(foundation)
    accounting = BudgetAttemptAccounting(budget)
    rate_service = RateLimitService(foundation)
    repository = InMemoryAuthRepository()
    await repository.create_team(Team("team_a", "Team A"))
    registry = ProviderRegistry()
    adapter = SettlementAdapter()
    registry.register(adapter)
    target = ResolvedTarget("gemini", "gemini-model")
    profile = ModelProfile(
        target,
        Decimal("1"),
        Decimal("1"),
        metadata_provenance="synthetic-http-test",
    )
    queue = BoundedTraceQueue()
    database = str(tmp_path / "traces.sqlite3")

    settings = Settings(
        _env_file=None,
        enable_redis_foundation=True,
        redis_url=SecretStr(url),
        redis_accounting_namespace=namespace,
        api_key_pepper=SecretStr("synthetic-evaluation-pepper-32-bytes"),
    )
    app = create_app(
        settings=settings,
        auth_repository=repository,
        provider_registry=registry,
        http_client=None,
        redis_client=foundation._client,
        routing_policies={"team_a": RoutingPolicy("cheapest")},
        model_profiles={target: profile},
        rate_limit_service=rate_service,
        rpm_policy_resolver=lambda team: RatePolicy(10),
        accounting=accounting,
        accounting_enforcement_active=True,
        accounting_eligibility=lambda resolved: resolved == target,
        trace_queue=queue,
        trace_persistence=TracePersistenceConfig.for_path(database),
        trace_retrieval=TraceRetrievalConfig(database),
        provider_metrics=ProviderMetrics(ProviderMetricConfig((target,)), trace_queue=queue),
    )

    try:
        async with app.router.lifespan_context(app):
            if persistence_failure:

                async def failed_sqlite_write(payloads):
                    return tuple(PersistenceResult("permanent") for _ in payloads)

                app.state.trace_store.write_batch_async = failed_sqlite_write
            await budget.initialize("team_a", 10**30, provisioning_authorized=True)
            issued = await app.state.auth_service.issue_key("team_a")
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={
                        "model": "gemini-model",
                        "messages": [{"role": "user", "content": "Hi"}],
                    },
                    headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                )
            assert response.status_code == 200
            assert len(adapter.calls) == 1
            state = await budget._read("team_a")
            assert state is not None
            assert state[0].held_units == 0
            assert state[0].settled_units > 0
            assert state[0].reservation_count == 1

            def failed_trace_submission(_event):
                raise ValueError("synthetic-sensitive-marker")

            queue.submit = failed_trace_submission
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                repeated = await client.post(
                    "/v1/chat/completions",
                    json={
                        "model": "gemini-model",
                        "messages": [{"role": "user", "content": "Hi"}],
                    },
                    headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                )
            assert repeated.status_code == 200
            assert len(adapter.calls) == 2
            later = await budget._read("team_a")
            assert later is not None
            assert later[0].settled_units > state[0].settled_units
            assert later[0].held_units == 0
            assert await asyncio.wait_for(app.state.trace_persistence_worker.shutdown(), timeout=3)
            if persistence_failure:
                worker = app.state.trace_persistence_worker.snapshot()
                leases = queue.snapshot()
                assert worker.failed_transactions > 0
                assert worker.persisted_events == 0
                assert worker.discarded_events > 0
                assert leases.inflight_events == leases.queued_events == 0
                assert worker.outstanding_writes == 0
                with sqlite3.connect(database) as connection:
                    assert connection.execute("SELECT COUNT(*) FROM trace_events").fetchone() == (
                        0,
                    )
                return
            with sqlite3.connect(database) as connection:
                trace_ids = {
                    row[0]
                    for row in connection.execute(
                        "SELECT DISTINCT trace_id FROM trace_events WHERE team_id='team_a'"
                    )
                }
            assert len(trace_ids) == 1
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                retrieved = await client.get(
                    f"/v1/traces/{trace_ids.pop()}?limit=50",
                    headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                )
            assert retrieved.status_code == 200
            events = retrieved.json()["events"]
            outcomes = [
                event["outcome"] for event in events if event["event_type"] == "accounting_outcome"
            ]
            assert outcomes == ["authorized", "settled"]
            assert {event["event_type"] for event in events} >= {
                "authentication",
                "rpm_admission",
                "actual_attempt",
                "request_finished",
            }
            settled = next(event for event in events if event.get("outcome") == "settled")
            assert int(settled["accounted_cost"]) == state[0].settled_units
            actual = [
                event
                for event in events
                if event["event_type"] == "actual_attempt" and event["outcome"] == "success"
            ]
            assert len(actual) == 1
            assert actual[0]["usage"] == {
                "prompt_tokens": 2,
                "completion_tokens": 1,
                "total_tokens": 3,
            }
    finally:
        key = RedisKeys(namespace).team_accounting("team_a")
        await foundation._client.delete(key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_real_redis_http_retry_fallback_one_rpm_and_independent_accounting():
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    url = os.getenv("REDIS_TEST_URL")
    if not url:
        pytest.fail("REDIS_TEST_URL must be set for real Redis integration")

    namespace = f"tomato:test:v1:retry{uuid.uuid4().hex}"
    options = RedisOptions.from_settings(
        Settings(
            _env_file=None,
            enable_redis_foundation=True,
            redis_url=SecretStr(url),
            redis_accounting_namespace=namespace,
        )
    )
    foundation = RedisFoundation.create(options)
    budget = BudgetReservationService(foundation)
    accounting = BudgetAttemptAccounting(budget)
    rate_service = RateLimitService(foundation)
    repository = InMemoryAuthRepository()
    await repository.create_team(Team("team_a", "Team A"))
    registry = ProviderRegistry()
    gemini = RetryingAdapter("gemini", "gemini-model", fail=True)
    groq = RetryingAdapter("groq", "groq-model", fail=False)
    registry.register(gemini)
    registry.register(groq)
    gemini_target = ResolvedTarget("gemini", "gemini-model")
    groq_target = ResolvedTarget("groq", "groq-model")
    profiles = {
        gemini_target: ModelProfile(
            gemini_target,
            Decimal("1"),
            Decimal("1"),
            metadata_provenance="synthetic-gemini",
        ),
        groq_target: ModelProfile(
            groq_target,
            Decimal("2"),
            Decimal("2"),
            metadata_provenance="synthetic-groq",
        ),
    }
    settings = Settings(
        _env_file=None,
        enable_redis_foundation=True,
        redis_url=SecretStr(url),
        redis_accounting_namespace=namespace,
        api_key_pepper=SecretStr("synthetic-evaluation-pepper-32-bytes"),
    )
    app = create_app(
        settings=settings,
        auth_repository=repository,
        provider_registry=registry,
        redis_client=foundation._client,
        routing_policies={"team_a": RoutingPolicy("cheapest")},
        model_profiles=profiles,
        rate_limit_service=rate_service,
        rpm_policy_resolver=lambda team: RatePolicy(10),
        accounting=accounting,
        accounting_enforcement_active=True,
        accounting_eligibility=lambda resolved: resolved in profiles,
    )
    try:
        async with app.router.lifespan_context(app):
            await budget.initialize("team_a", 10**30, provisioning_authorized=True)
            issued = await app.state.auth_service.issue_key("team_a")
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={
                        "model": "auto",
                        "messages": [{"role": "user", "content": "Hi"}],
                    },
                    headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                )
            assert response.status_code == 200
            assert response.json()["model"] == "groq-model"
            assert len(gemini.calls) == 3
            assert len(groq.calls) == 1
            state = await budget._read("team_a")
            assert state is not None
            assert state[0].reservation_count == 4
            assert state[0].held_units > 0
            assert state[0].settled_units > 0
            rpm_key = RedisKeys(namespace).rate_history(
                (await app.state.auth_service.authenticate(issued.reveal_for_delivery())).key_id
            )
            assert await foundation._client.zcard(rpm_key.value) == 1
    finally:
        key = RedisKeys(namespace).team_accounting("team_a")
        await foundation._client.delete(key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_real_redis_http_streaming_missing_usage_retains_uncertain_liability():
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    url = os.getenv("REDIS_TEST_URL")
    if not url:
        pytest.fail("REDIS_TEST_URL must be set for real Redis integration")

    namespace = f"tomato:test:v1:streamuncertain{uuid.uuid4().hex}"
    options = RedisOptions.from_settings(
        Settings(
            _env_file=None,
            enable_redis_foundation=True,
            redis_url=SecretStr(url),
            redis_accounting_namespace=namespace,
        )
    )
    foundation = RedisFoundation.create(options)
    budget = BudgetReservationService(foundation)
    accounting = BudgetAttemptAccounting(budget)
    rate_service = RateLimitService(foundation)
    repository = InMemoryAuthRepository()
    await repository.create_team(Team("team_a", "Team A"))
    registry = ProviderRegistry()
    adapter = MissingUsageStreamingAdapter()
    registry.register(adapter)
    target = ResolvedTarget("gemini", "gemini-model")
    profile = ModelProfile(
        target,
        Decimal("1"),
        Decimal("1"),
        metadata_provenance="synthetic-missing-stream-usage",
    )
    app = create_app(
        settings=Settings(
            _env_file=None,
            enable_redis_foundation=True,
            redis_url=SecretStr(url),
            redis_accounting_namespace=namespace,
            api_key_pepper=SecretStr("synthetic-evaluation-pepper-32-bytes"),
        ),
        auth_repository=repository,
        provider_registry=registry,
        redis_client=foundation._client,
        routing_policies={"team_a": RoutingPolicy("cheapest")},
        model_profiles={target: profile},
        rate_limit_service=rate_service,
        rpm_policy_resolver=lambda team: RatePolicy(10),
        accounting=accounting,
        accounting_enforcement_active=True,
        accounting_eligibility=lambda resolved: resolved == target,
    )
    try:
        async with app.router.lifespan_context(app):
            await budget.initialize("team_a", 10**30, provisioning_authorized=True)
            issued = await app.state.auth_service.issue_key("team_a")
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={
                        "model": "gemini-model",
                        "messages": [{"role": "user", "content": "Hi"}],
                        "stream": True,
                    },
                    headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                )
            assert response.status_code == 200
            assert "[DONE]" in response.text
            state = await budget._read("team_a")
            assert state is not None
            assert state[0].held_units > 0
            assert state[0].settled_units == 0
            assert state[0].reservation_count == 1
    finally:
        key = RedisKeys(namespace).team_accounting("team_a")
        await foundation._client.delete(key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_real_redis_http_stream_cancellation_preserves_in_flight_liability():
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    url = os.getenv("REDIS_TEST_URL")
    if not url:
        pytest.fail("REDIS_TEST_URL must be set for real Redis integration")

    namespace = f"tomato:test:v1:streamcancel{uuid.uuid4().hex}"
    options = RedisOptions.from_settings(
        Settings(
            _env_file=None,
            enable_redis_foundation=True,
            redis_url=SecretStr(url),
            redis_accounting_namespace=namespace,
        )
    )
    foundation = RedisFoundation.create(options)
    budget = BudgetReservationService(foundation)
    accounting = BudgetAttemptAccounting(budget)
    rate_service = RateLimitService(foundation)
    repository = InMemoryAuthRepository()
    await repository.create_team(Team("team_a", "Team A"))
    registry = ProviderRegistry()
    adapter = CancellableStreamingAdapter()
    registry.register(adapter)
    target = ResolvedTarget("gemini", "gemini-model")
    profile = ModelProfile(
        target,
        Decimal("1"),
        Decimal("1"),
        metadata_provenance="synthetic-cancel-stream",
    )
    app = create_app(
        settings=Settings(
            _env_file=None,
            enable_redis_foundation=True,
            redis_url=SecretStr(url),
            redis_accounting_namespace=namespace,
            api_key_pepper=SecretStr("synthetic-evaluation-pepper-32-bytes"),
        ),
        auth_repository=repository,
        provider_registry=registry,
        redis_client=foundation._client,
        routing_policies={"team_a": RoutingPolicy("cheapest")},
        model_profiles={target: profile},
        rate_limit_service=rate_service,
        rpm_policy_resolver=lambda team: RatePolicy(10),
        accounting=accounting,
        accounting_enforcement_active=True,
        accounting_eligibility=lambda resolved: resolved == target,
    )

    try:
        async with app.router.lifespan_context(app):
            await budget.initialize("team_a", 10**30, provisioning_authorized=True)
            issued = await app.state.auth_service.issue_key("team_a")
            body = json.dumps(
                {
                    "model": "gemini-model",
                    "messages": [{"role": "user", "content": "Hi"}],
                    "stream": True,
                }
            ).encode("utf-8")
            sent = []
            consumed = False
            disconnect_waiter = asyncio.Event()

            async def receive():
                nonlocal consumed
                if not consumed:
                    consumed = True
                    return {
                        "type": "http.request",
                        "body": body,
                        "more_body": False,
                    }
                await disconnect_waiter.wait()
                return {"type": "http.disconnect"}

            async def send(message):
                sent.append(message["type"])
                if message["type"] == "http.response.body":
                    raise asyncio.CancelledError

            scope = {
                "type": "http",
                "asgi": {"version": "3.0", "spec_version": "2.4"},
                "http_version": "1.1",
                "method": "POST",
                "scheme": "http",
                "path": "/v1/chat/completions",
                "raw_path": b"/v1/chat/completions",
                "query_string": b"",
                "root_path": "",
                "headers": [
                    (b"content-type", b"application/json"),
                    (
                        b"authorization",
                        f"Bearer {issued.reveal_for_delivery()}".encode("ascii"),
                    ),
                ],
                "server": ("test", 80),
                "client": ("test", 123),
            }
            with pytest.raises(asyncio.CancelledError):
                await app(scope, receive, send)

            assert adapter.started.is_set()
            assert adapter.closed.is_set()
            assert len(adapter.calls) == 1
            assert sent[0] == "http.response.start"
            assert sent.count("http.response.body") >= 1
            state = await budget._read("team_a")
            assert state is not None
            assert state[0].held_units > 0
            assert state[0].settled_units == 0
            assert state[0].reservation_count == 1
            identity = await app.state.auth_service.authenticate(issued.reveal_for_delivery())
            rpm_key = RedisKeys(namespace).rate_history(identity.key_id)
            assert await foundation._client.zcard(rpm_key.value) == 1
            breaker = await app.state.circuit_breaker.snapshot("gemini")
            assert breaker.in_flight == 0
    finally:
        key = RedisKeys(namespace).team_accounting("team_a")
        await foundation._client.delete(key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_real_redis_http_streaming_usage_settlement_and_hidden_usage():
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    url = os.getenv("REDIS_TEST_URL")
    if not url:
        pytest.fail("REDIS_TEST_URL must be set for real Redis integration")

    namespace = f"tomato:test:v1:stream{uuid.uuid4().hex}"
    options = RedisOptions.from_settings(
        Settings(
            _env_file=None,
            enable_redis_foundation=True,
            redis_url=SecretStr(url),
            redis_accounting_namespace=namespace,
        )
    )
    foundation = RedisFoundation.create(options)
    budget = BudgetReservationService(foundation)
    accounting = BudgetAttemptAccounting(budget)
    rate_service = RateLimitService(foundation)
    repository = InMemoryAuthRepository()
    await repository.create_team(Team("team_a", "Team A"))
    registry = ProviderRegistry()
    adapter = StreamingSettlementAdapter()
    registry.register(adapter)
    target = ResolvedTarget("gemini", "gemini-model")
    profile = ModelProfile(
        target,
        Decimal("1"),
        Decimal("1"),
        metadata_provenance="synthetic-stream-test",
    )
    settings = Settings(
        _env_file=None,
        enable_redis_foundation=True,
        redis_url=SecretStr(url),
        redis_accounting_namespace=namespace,
        api_key_pepper=SecretStr("synthetic-evaluation-pepper-32-bytes"),
    )
    app = create_app(
        settings=settings,
        auth_repository=repository,
        provider_registry=registry,
        redis_client=foundation._client,
        routing_policies={"team_a": RoutingPolicy("cheapest")},
        model_profiles={target: profile},
        rate_limit_service=rate_service,
        rpm_policy_resolver=lambda team: RatePolicy(10),
        accounting=accounting,
        accounting_enforcement_active=True,
        accounting_eligibility=lambda resolved: resolved == target,
    )
    try:
        async with app.router.lifespan_context(app):
            await budget.initialize("team_a", 10**30, provisioning_authorized=True)
            issued = await app.state.auth_service.issue_key("team_a")
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={
                        "model": "gemini-model",
                        "messages": [{"role": "user", "content": "Hi"}],
                        "stream": True,
                    },
                    headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                )
            assert response.status_code == 200
            text = response.text
            assert "[DONE]" in text
            assert '"usage"' not in text
            assert len(adapter.calls) == 1
            state = await budget._read("team_a")
            assert state is not None
            assert state[0].held_units == 0
            assert state[0].settled_units > 0
            assert state[0].reservation_count == 1
    finally:
        key = RedisKeys(namespace).team_accounting("team_a")
        await foundation._client.delete(key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_real_redis_http_insufficient_budget_preserves_balance_and_no_provider():
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    url = os.getenv("REDIS_TEST_URL")
    if not url:
        pytest.fail("REDIS_TEST_URL must be set for real Redis integration")

    namespace = f"tomato:test:v1:insufficient{uuid.uuid4().hex}"
    options = RedisOptions.from_settings(
        Settings(
            _env_file=None,
            enable_redis_foundation=True,
            redis_url=SecretStr(url),
            redis_accounting_namespace=namespace,
        )
    )
    foundation = RedisFoundation.create(options)
    budget = BudgetReservationService(foundation)
    accounting = BudgetAttemptAccounting(budget)
    rate_service = RateLimitService(foundation)
    repository = InMemoryAuthRepository()
    await repository.create_team(Team("team_a", "Team A"))
    registry = ProviderRegistry()
    adapter = SettlementAdapter()
    registry.register(adapter)
    target = ResolvedTarget("gemini", "gemini-model")
    profile = ModelProfile(
        target,
        Decimal("1"),
        Decimal("1"),
        metadata_provenance="synthetic-insufficient-test",
    )
    settings = Settings(
        _env_file=None,
        enable_redis_foundation=True,
        redis_url=SecretStr(url),
        redis_accounting_namespace=namespace,
        api_key_pepper=SecretStr("synthetic-evaluation-pepper-32-bytes"),
    )
    app = create_app(
        settings=settings,
        auth_repository=repository,
        provider_registry=registry,
        redis_client=foundation._client,
        routing_policies={"team_a": RoutingPolicy("cheapest")},
        model_profiles={target: profile},
        rate_limit_service=rate_service,
        rpm_policy_resolver=lambda team: RatePolicy(10),
        accounting=accounting,
        accounting_enforcement_active=True,
        accounting_eligibility=lambda resolved: resolved == target,
    )
    try:
        async with app.router.lifespan_context(app):
            await budget.initialize("team_a", 0, provisioning_authorized=True)
            issued = await app.state.auth_service.issue_key("team_a")
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={
                        "model": "gemini-model",
                        "messages": [{"role": "user", "content": "Hi"}],
                    },
                    headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                )
            assert response.status_code == 503
            assert response.json()["error"]["code"] == "accounting_unavailable"
            assert adapter.calls == []
            state = await budget._read("team_a")
            assert state is not None
            assert state[0].held_units == 0
            assert state[0].settled_units == 0
            assert state[0].reservation_count == 0
    finally:
        key = RedisKeys(namespace).team_accounting("team_a")
        await foundation._client.delete(key.value)
        await foundation.aclose()
