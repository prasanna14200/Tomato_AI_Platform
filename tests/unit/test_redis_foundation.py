"""Deterministic Redis foundation tests; no server is contacted."""

import asyncio

import pytest
from pydantic import SecretStr
from pydantic import ValidationError as PydanticValidationError
from redis.asyncio.retry import Retry as AsyncRetry
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import NoScriptError
from redis.exceptions import TimeoutError as RedisTimeoutError

from shared.config import Settings
from shared.redis.client import RedisFoundation, RedisOptions
from shared.redis.errors import (
    RedisConfigurationError,
    RedisConnectivityError,
    RedisInvalidResponse,
    RedisOperationTimeout,
)
from shared.redis.keys import RedisKey, RedisKeys, validate_namespace
from shared.redis.scripts import TrustedScript


class FakeRedis:
    def __init__(self) -> None:
        self.ping_result = True
        self.eval_results: list[object] = [1]
        self.load_result: object = None
        self.eval_count = 0
        self.load_count = 0
        self.close_count = 0

    async def ping(self) -> object:
        if isinstance(self.ping_result, BaseException):
            raise self.ping_result
        return self.ping_result

    async def evalsha(self, sha: str, numkeys: int, *values: object) -> object:
        self.eval_count += 1
        result = self.eval_results.pop(0)
        if isinstance(result, BaseException):
            raise result
        return result

    async def script_load(self, source: str) -> object:
        self.load_count += 1
        return self.load_result

    async def aclose(self) -> None:
        self.close_count += 1


def settings(**overrides: object) -> Settings:
    return Settings(
        _env_file=None,
        enable_redis_foundation=True,
        redis_url=SecretStr("redis://user:synthetic-secret@127.0.0.1:6379/0"),
        **overrides,
    )


def options() -> RedisOptions:
    return RedisOptions.from_settings(settings())


def script() -> TrustedScript:
    def validate(result: object) -> int:
        if type(result) is not int or result not in (0, 1):
            raise ValueError("invalid result")
        return result

    return TrustedScript("cas_probe", "return 1", validate)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("redis_url", None),
        ("redis_url", SecretStr("http://synthetic-secret@localhost:6379")),
        ("redis_url", SecretStr("redis://localhost:6379/1")),
        ("redis_url", SecretStr("redis://localhost:6379/0?socket_timeout=100")),
        ("redis_connect_timeout_seconds", "nan"),
        ("redis_connect_timeout_seconds", "0"),
        ("redis_operation_timeout_seconds", "11"),
        ("redis_max_connections", "0"),
        ("redis_max_connections", "129"),
        ("redis_max_connections", "true"),
        ("redis_accounting_namespace", "tomato:{team}:v1"),
    ],
)
def test_configuration_rejects_invalid_values_without_secret(field: str, value: object) -> None:
    configured = settings().model_copy(update={field: value})
    with pytest.raises(RedisConfigurationError) as caught:
        RedisOptions.from_settings(configured)
    assert "synthetic-secret" not in repr(caught.value)
    assert "synthetic-secret" not in str(caught.value)


def test_configuration_hides_secret_and_has_bounds() -> None:
    configured = options()
    assert configured.max_connections == 16
    assert configured.operation_timeout_seconds == 2
    assert "synthetic-secret" not in repr(configured)
    with pytest.raises(RedisConfigurationError):
        RedisOptions.from_settings(settings().model_copy(update={"enable_redis_foundation": False}))


@pytest.mark.parametrize(
    "field,value",
    [
        ("url", "redis://synthetic-secret@127.0.0.1:6379/0"),
        ("url", SecretStr("redis://127.0.0.1:6379/0?socket_timeout=100")),
        ("connect_timeout_seconds", float("nan")),
        ("operation_timeout_seconds", float("inf")),
        ("max_connections", True),
        ("max_connections", 129),
        ("namespace", "tomato:invalid"),
    ],
)
def test_invalid_direct_options_are_rejected_without_secret(field: str, value: object) -> None:
    values = {
        "url": SecretStr("redis://synthetic-secret@127.0.0.1:6379/0"),
        "connect_timeout_seconds": 2.0,
        "operation_timeout_seconds": 2.0,
        "max_connections": 16,
        "namespace": "tomato:m3:v1",
    }
    values[field] = value
    with pytest.raises(RedisConfigurationError) as caught:
        RedisOptions(**values)
    assert "synthetic-secret" not in repr(caught.value)


def test_malformed_environment_activation_hides_input(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ENABLE_REDIS_FOUNDATION", "synthetic-secret")
    with pytest.raises(PydanticValidationError) as caught:
        Settings(_env_file=None)
    assert "synthetic-secret" not in str(caught.value)


@pytest.mark.asyncio
async def test_installed_async_retry_policy_does_not_replay_ambiguous_failure() -> None:
    foundation = RedisFoundation.create(options())
    try:
        connection = foundation._client.connection_pool.make_connection()
        assert isinstance(connection.retry, AsyncRetry)
        assert connection.retry._retries == 0
        calls = 0

        async def fail() -> None:
            nonlocal calls
            calls += 1
            raise RedisConnectionError("synthetic-secret")

        async def on_failure(error: Exception) -> None:
            assert "synthetic-secret" in str(error)

        with pytest.raises(RedisConnectionError):
            await connection.retry.call_with_retry(fail, on_failure)
        assert calls == 1
    finally:
        await foundation.aclose()


def test_keys_validate_identifiers_and_isolate_slots() -> None:
    keys = RedisKeys("tomato:m3:v1")
    team = keys.team_accounting("team-A")
    attempt = keys.attempt_reservation("team-A", "attempt_1")
    liability = keys.outstanding_liability("team-A", "attempt_1")
    operation = keys.operation_idempotency("team-A", "op_1")
    cache = keys.cache_completion("team-A", "a" * 64)
    assert "{team:team-A}" in team.value
    assert all("{team:team-A}" in key.value for key in (attempt, liability, operation))
    assert cache.value == ("tomato:m3:v1:cache:{team:team-A}:completion:" + "a" * 64)
    assert "{team:team-B}" in keys.team_accounting("team-B").value
    assert "{key:key-A}" in keys.rate_history("key-A").value
    assert "synthetic-secret" not in repr(team)
    for invalid in ("", "a:b", "a}", "{a", "a/b", "a b"):
        with pytest.raises(ValueError):
            keys.team_accounting(invalid)
    for invalid in ("", "tomato", "tomato:m3", "tomato:{team}:v1", "Tomato:m3:v1"):
        with pytest.raises(ValueError):
            validate_namespace(invalid)
    with pytest.raises(ValueError):
        RedisKey("tomato:m3:v1", "other:m3:v1:budget:{team:a}")


@pytest.mark.parametrize("identifier", ["x" * 65, "é", "a\n", "a\x00", "a:b", "a{b}"])
def test_all_key_builders_reject_untrusted_identifiers(identifier: str) -> None:
    keys = RedisKeys("tomato:m3:v1")
    for build in (
        lambda: keys.rate_history(identifier),
        lambda: keys.team_accounting(identifier),
        lambda: keys.attempt_reservation("team", identifier),
        lambda: keys.outstanding_liability("team", identifier),
        lambda: keys.operation_idempotency("team", identifier),
        lambda: keys.cache_completion(identifier, "a" * 64),
    ):
        with pytest.raises(ValueError):
            build()
    with pytest.raises(ValueError):
        keys.cache_completion("team", identifier)
    with pytest.raises(ValueError):
        RedisKey("tomato:m3:v1", f"tomato:m3:v1:budget:{{team:{identifier}}}:state")


def test_key_resources_and_teams_do_not_collide() -> None:
    keys = RedisKeys("tomato:m3:v1")
    values = {
        keys.rate_history("same").value,
        keys.team_accounting("same").value,
        keys.attempt_reservation("same", "same").value,
        keys.outstanding_liability("same", "same").value,
        keys.operation_idempotency("same", "same").value,
        keys.cache_completion("same", "a" * 64).value,
        keys.team_accounting("different").value,
    }
    assert len(values) == 7


@pytest.mark.parametrize(
    "value",
    [
        "tomato:m3:v1:unexpected:{team:A}:state",
        "tomato:m3:v1:rpm:{team:A}:history",
        "tomato:m3:v1:budget:{key:A}:state",
        "tomato:m3:v1:budget:{team:A}:unknown:x",
        "tomato:m3:v1:cache:{team:A}:completion:bad-digest",
    ],
)
def test_direct_key_construction_rejects_unknown_resources(value: str) -> None:
    with pytest.raises(ValueError, match="invalid Redis key"):
        RedisKey("tomato:m3:v1", value)


@pytest.mark.asyncio
async def test_connectivity_and_ownership() -> None:
    external = FakeRedis()
    foundation = RedisFoundation(options(), external, owns_client=False)
    await foundation.check_connectivity()
    await foundation.aclose()
    await foundation.aclose()
    assert external.close_count == 0
    with pytest.raises(RedisConnectivityError):
        await foundation.check_connectivity()

    owned = FakeRedis()
    foundation = RedisFoundation(options(), owned, owns_client=True)
    await foundation.aclose()
    await foundation.aclose()
    assert owned.close_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("result", "error"),
    [
        (False, RedisInvalidResponse),
        (RedisConnectionError("synthetic-secret"), RedisConnectivityError),
        (RedisTimeoutError("synthetic-secret"), RedisOperationTimeout),
    ],
)
async def test_connectivity_safe_errors(result: object, error: type[Exception]) -> None:
    fake = FakeRedis()
    fake.ping_result = result
    with pytest.raises(error) as caught:
        await RedisFoundation(options(), fake, owns_client=False).check_connectivity()
    assert "synthetic-secret" not in repr(caught.value)


@pytest.mark.asyncio
async def test_connectivity_cancellation_propagates() -> None:
    entered = asyncio.Event()
    blocker = asyncio.Event()

    class BlockingPing(FakeRedis):
        async def ping(self) -> object:
            entered.set()
            await blocker.wait()
            return True

    task = asyncio.create_task(
        RedisFoundation(options(), BlockingPing(), owns_client=False).check_connectivity()
    )
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.asyncio
async def test_definite_noscript_recovers_once_and_validates_response() -> None:
    fake = FakeRedis()
    trusted = script()
    fake.eval_results = [NoScriptError("synthetic-secret"), 1]
    fake.load_result = trusted.sha1.encode("ascii")
    foundation = RedisFoundation(options(), fake, owns_client=False)
    assert await foundation.execute_script(trusted, (), ()) == 1
    assert (fake.eval_count, fake.load_count) == (2, 1)

    fake.eval_results = [NoScriptError("synthetic-secret"), 1]
    fake.load_result = b"0" * 40
    with pytest.raises(RedisInvalidResponse):
        await foundation.execute_script(trusted, (), ())
    assert fake.eval_count == 3


@pytest.mark.asyncio
async def test_second_noscript_and_script_load_failure_stop_recovery() -> None:
    trusted = script()
    fake = FakeRedis()
    fake.eval_results = [NoScriptError("synthetic-secret"), NoScriptError("synthetic-secret")]
    fake.load_result = trusted.sha1
    with pytest.raises(RedisInvalidResponse):
        await RedisFoundation(options(), fake, owns_client=False).execute_script(trusted, (), ())
    assert (fake.eval_count, fake.load_count) == (2, 1)

    class FailingLoad(FakeRedis):
        async def script_load(self, source: str) -> object:
            self.load_count += 1
            raise RedisConnectionError("synthetic-secret")

    fake = FailingLoad()
    fake.eval_results = [NoScriptError("synthetic-secret")]
    with pytest.raises(RedisConnectivityError):
        await RedisFoundation(options(), fake, owns_client=False).execute_script(trusted, (), ())
    assert (fake.eval_count, fake.load_count) == (1, 1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("failure", "error"),
    [
        (RedisTimeoutError("synthetic-secret"), RedisOperationTimeout),
        (RedisConnectionError("synthetic-secret"), RedisConnectivityError),
    ],
)
async def test_ambiguous_failure_never_replays(failure: Exception, error: type[Exception]) -> None:
    fake = FakeRedis()
    fake.eval_results = [failure]
    with pytest.raises(error) as caught:
        await RedisFoundation(options(), fake, owns_client=False).execute_script(script(), (), ())
    assert (fake.eval_count, fake.load_count) == (1, 0)
    assert "synthetic-secret" not in repr(caught.value)


@pytest.mark.asyncio
async def test_cancelled_close_can_be_retried_without_detached_task() -> None:
    entered = asyncio.Event()
    release = asyncio.Event()

    class BlockingClose(FakeRedis):
        async def aclose(self) -> None:
            self.close_count += 1
            if self.close_count == 1:
                entered.set()
                await release.wait()

    fake = BlockingClose()
    foundation = RedisFoundation(options(), fake, owns_client=True)
    task = asyncio.create_task(foundation.aclose())
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await foundation.aclose()
    assert fake.close_count == 2


@pytest.mark.asyncio
async def test_concurrent_close_calls_close_owned_client_once() -> None:
    entered = asyncio.Event()
    release = asyncio.Event()

    class BlockingClose(FakeRedis):
        async def aclose(self) -> None:
            self.close_count += 1
            entered.set()
            await release.wait()

    fake = BlockingClose()
    foundation = RedisFoundation(options(), fake, owns_client=True)
    first = asyncio.create_task(foundation.aclose())
    await entered.wait()
    second = asyncio.create_task(foundation.aclose())
    release.set()
    await asyncio.gather(first, second)
    assert fake.close_count == 1


@pytest.mark.asyncio
async def test_script_validation_and_bad_arguments() -> None:
    fake = FakeRedis()
    fake.eval_results = [b"synthetic-secret"]
    foundation = RedisFoundation(options(), fake, owns_client=False)
    with pytest.raises(RedisInvalidResponse) as caught:
        await foundation.execute_script(script(), (), ())
    assert "synthetic-secret" not in repr(caught.value)
    with pytest.raises(RedisConfigurationError):
        await foundation.execute_script(script(), (), (True,))  # type: ignore[arg-type]
    with pytest.raises(RedisConfigurationError):
        await foundation.execute_script(
            script(), (RedisKeys("other:m3:v1").team_accounting("t"),), ()
        )


@pytest.mark.asyncio
async def test_script_argument_byte_bound_and_invalid_unicode() -> None:
    foundation = RedisFoundation(options(), FakeRedis(), owns_client=False)
    with pytest.raises(RedisConfigurationError):
        await foundation.execute_script(script(), (), ("é" * 4096,))
    with pytest.raises(RedisConfigurationError):
        await foundation.execute_script(script(), (), ("\ud800",))
    with pytest.raises(ValueError, match="invalid trusted Redis script"):
        TrustedScript("bad", "\ud800", lambda result: result)


@pytest.mark.asyncio
async def test_script_custom_argument_and_aggregate_byte_bounds() -> None:
    fake = FakeRedis()
    foundation = RedisFoundation(options(), fake, owns_client=False)
    bounded = TrustedScript(
        "bounded_probe",
        "return 1",
        lambda result: result,
        max_argument_bytes=8,
        max_arguments_bytes=10,
    )

    assert await foundation.execute_script(bounded, (), ("é" * 4, "ab")) == 1
    with pytest.raises(RedisConfigurationError):
        await foundation.execute_script(bounded, (), ("é" * 5,))
    with pytest.raises(RedisConfigurationError):
        await foundation.execute_script(bounded, (), ("é" * 4, "abc"))


@pytest.mark.asyncio
async def test_cancellation_propagates_without_replay() -> None:
    entered = asyncio.Event()
    blocker = asyncio.Event()

    class BlockingRedis(FakeRedis):
        async def evalsha(self, sha: str, numkeys: int, *values: object) -> object:
            self.eval_count += 1
            entered.set()
            await blocker.wait()
            return 1

    fake = BlockingRedis()
    task = asyncio.create_task(
        RedisFoundation(options(), fake, owns_client=False).execute_script(script(), (), ())
    )
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert (fake.eval_count, fake.load_count) == (1, 0)
