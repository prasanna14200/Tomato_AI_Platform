"""Evaluation provisioning initializes financial state in isolated real Redis."""

import asyncio
import os
import uuid

import httpx
import pytest
from pydantic import SecretStr

from services.gateway.accounting.budget import BudgetContractError, BudgetReservationService
from services.gateway.auth.repository import InMemoryAuthRepository
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.main import create_app
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.registry import ProviderRegistry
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
    )
    registry = ProviderRegistry()
    registry.register(ProvisioningAdapter())
    app = create_app(
        settings=settings,
        auth_repository=InMemoryAuthRepository(),
        provider_registry=registry,
        eval_default_target=ResolvedTarget("gemini", "gemini-model"),
        legacy_eval_compat=True,
    )

    async with app.router.lifespan_context(app):
        foundation = app.state.redis_foundation
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.post("/api/eval/team", json={"budget_inr": "12.34"})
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
