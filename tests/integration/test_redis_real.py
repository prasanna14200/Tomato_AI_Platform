"""Explicitly opted-in checks against an isolated local Redis database key."""

import os
import uuid

import pytest
from pydantic import SecretStr

from shared.config import Settings
from shared.redis.client import RedisFoundation, RedisOptions
from shared.redis.keys import RedisKeys
from shared.redis.scripts import TrustedScript


@pytest.mark.asyncio
async def test_real_redis_script_and_cleanup() -> None:
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    url = os.getenv("REDIS_TEST_URL")
    if not url:
        pytest.fail("REDIS_TEST_URL must be set for real Redis integration")
    namespace = f"tomato:test:v1:run_{uuid.uuid4().hex}"
    options = RedisOptions.from_settings(
        Settings(
            _env_file=None,
            enable_redis_foundation=True,
            redis_url=SecretStr(url),
            redis_accounting_namespace=namespace,
        )
    )
    foundation = RedisFoundation.create(options)
    key = RedisKeys(namespace).team_accounting("isolated")

    def validate(result: object) -> bytes:
        if result != b"OK":
            raise ValueError
        return result

    trusted = TrustedScript(
        "isolated_set", "return redis.call('SET', KEYS[1], ARGV[1], 'EX', 10)", validate
    )
    try:
        await foundation.check_connectivity()
        assert await foundation.execute_script(trusted, (key,), ("test",)) == b"OK"
        assert await foundation._client.get(key.value) == b"test"  # type: ignore[attr-defined]
    finally:
        await foundation._client.delete(key.value)  # type: ignore[attr-defined]
        await foundation.aclose()
