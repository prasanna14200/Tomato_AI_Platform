"""Optional Redis startup must preserve existing application resource ownership."""

import httpx
import pytest
from pydantic import SecretStr
from redis.exceptions import ConnectionError as RedisConnectionError

from services.gateway.main import create_app
from shared.config import Settings
from shared.redis.client import RedisFoundation
from shared.redis.errors import RedisConfigurationError, RedisConnectivityError


class FakeRedis:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.closes = 0
        self.pings = 0

    async def ping(self) -> bool:
        self.pings += 1
        if self.fail:
            raise RedisConnectionError("synthetic-secret")
        return True

    async def aclose(self) -> None:
        self.closes += 1


def enabled_settings() -> Settings:
    return Settings(
        _env_file=None,
        enable_redis_foundation=True,
        redis_url=SecretStr("redis://synthetic-secret@127.0.0.1:6379/0"),
    )


@pytest.mark.asyncio
async def test_disabled_bootstrap_has_no_redis_dependency() -> None:
    app = create_app(settings=Settings(_env_file=None, enable_redis_foundation=False))
    async with app.router.lifespan_context(app):
        assert app.state.redis_foundation is None
        assert app.state.accounting_enforcement_active is False


@pytest.mark.asyncio
async def test_external_redis_is_checked_but_not_closed() -> None:
    fake = FakeRedis()
    http_client = httpx.AsyncClient()
    try:
        app = create_app(settings=enabled_settings(), redis_client=fake, http_client=http_client)
        async with app.router.lifespan_context(app):
            assert app.state.redis_foundation is not None
            assert app.state.accounting_enforcement_active is False
        assert fake.pings == 1
        assert fake.closes == 0
        assert not http_client.is_closed
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
async def test_failed_redis_startup_closes_owned_httpx_and_hides_secret() -> None:
    fake = FakeRedis(fail=True)
    clients: list[httpx.AsyncClient] = []

    def client_factory() -> httpx.AsyncClient:
        client = httpx.AsyncClient()
        clients.append(client)
        return client

    app = create_app(settings=enabled_settings(), redis_client=fake, client_factory=client_factory)
    with pytest.raises(RedisConnectivityError) as caught:
        async with app.router.lifespan_context(app):
            pytest.fail("startup should fail")
    assert "synthetic-secret" not in repr(caught.value)
    assert clients[0].is_closed
    assert fake.closes == 0


def test_disabled_app_rejects_injected_redis() -> None:
    with pytest.raises(ValueError):
        create_app(
            settings=Settings(_env_file=None, enable_redis_foundation=False),
            redis_client=FakeRedis(),
        )


def test_enabled_app_rejects_missing_configuration() -> None:
    with pytest.raises(RedisConfigurationError):
        create_app(settings=Settings(_env_file=None, enable_redis_foundation=True))


@pytest.mark.asyncio
async def test_owned_redis_closes_on_normal_and_failed_startup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clients: list[FakeRedis] = []

    def factory(options):
        fake = FakeRedis(fail=len(clients) == 1)
        clients.append(fake)
        return RedisFoundation(options, fake, owns_client=True)

    monkeypatch.setattr(RedisFoundation, "create", factory)
    first = create_app(settings=enabled_settings())
    async with first.router.lifespan_context(first):
        assert first.state.redis_foundation is not None
    assert clients[0].closes == 1

    second = create_app(settings=enabled_settings())
    with pytest.raises(RedisConnectivityError):
        async with second.router.lifespan_context(second):
            pytest.fail("startup should fail")
    assert clients[1].closes == 1


@pytest.mark.asyncio
async def test_cleanup_failure_does_not_mask_startup_error_or_log_secret(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    class FailingCleanup(FakeRedis):
        async def aclose(self) -> None:
            self.closes += 1
            raise RedisConnectionError("synthetic-secret")

    fake = FailingCleanup(fail=True)
    monkeypatch.setattr(
        RedisFoundation,
        "create",
        lambda options: RedisFoundation(options, fake, owns_client=True),
    )
    app = create_app(settings=enabled_settings())
    with pytest.raises(RedisConnectivityError):
        async with app.router.lifespan_context(app):
            pytest.fail("startup should fail")
    assert fake.closes == 1
    assert "synthetic-secret" not in caplog.text
