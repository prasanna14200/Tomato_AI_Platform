"""Application-owned Redis connection and bounded trusted script execution."""

import asyncio
import math
import re
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from typing import Protocol
from urllib.parse import urlsplit

import redis.asyncio as redis
from pydantic import SecretStr
from redis import exceptions as redis_errors
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

from shared.config import Settings
from shared.redis.errors import (
    RedisConfigurationError,
    RedisConnectivityError,
    RedisInvalidResponse,
    RedisOperationTimeout,
)
from shared.redis.keys import RedisKey, validate_namespace
from shared.redis.scripts import TrustedScript

_INTEGER = re.compile(r"[1-9][0-9]{0,2}\Z")
_SHA = re.compile(r"[a-f0-9]{40}\Z")


def _valid_url(url: str) -> bool:
    try:
        parsed = urlsplit(url)
        return (
            parsed.scheme in {"redis", "rediss"}
            and bool(parsed.hostname)
            and parsed.port is not None
            and 1 <= parsed.port <= 65535
            and parsed.path in {"", "/0"}
            and not parsed.query
            and not parsed.fragment
            and not any(ch.isspace() for ch in url)
        )
    except ValueError:
        return False


class RedisClientProtocol(Protocol):
    async def ping(self) -> object: ...

    async def evalsha(self, sha: str, numkeys: int, *values: object) -> object: ...

    async def script_load(self, source: str) -> object: ...

    async def aclose(self) -> None: ...


def _seconds(raw: str) -> float:
    if type(raw) is not str or len(raw) > 24:
        raise RedisConfigurationError from None
    try:
        value = Decimal(raw)
    except InvalidOperation:
        raise RedisConfigurationError from None
    if not value.is_finite() or not Decimal("0.05") <= value <= Decimal("10"):
        raise RedisConfigurationError from None
    return float(value)


@dataclass(frozen=True, slots=True)
class RedisOptions:
    url: SecretStr = field(repr=False)
    connect_timeout_seconds: float
    operation_timeout_seconds: float
    max_connections: int
    namespace: str

    def __post_init__(self) -> None:
        if type(self.url) is not SecretStr or not _valid_url(self.url.get_secret_value()):
            raise RedisConfigurationError from None
        for value in (self.connect_timeout_seconds, self.operation_timeout_seconds):
            if type(value) is not float or not math.isfinite(value) or not 0.05 <= value <= 10:
                raise RedisConfigurationError from None
        if type(self.max_connections) is not int or not 1 <= self.max_connections <= 128:
            raise RedisConfigurationError from None
        try:
            validate_namespace(self.namespace)
        except ValueError:
            raise RedisConfigurationError from None

    @classmethod
    def from_settings(cls, settings: Settings) -> "RedisOptions":
        if (
            type(settings.enable_redis_foundation) is not bool
            or not settings.enable_redis_foundation
        ):
            raise RedisConfigurationError from None
        secret = settings.redis_url
        if not isinstance(secret, SecretStr):
            raise RedisConfigurationError from None
        pool = settings.redis_max_connections
        if type(pool) is not str or not _INTEGER.fullmatch(pool) or not 1 <= int(pool) <= 128:
            raise RedisConfigurationError from None
        try:
            namespace = validate_namespace(settings.redis_accounting_namespace)
        except ValueError:
            raise RedisConfigurationError from None
        return cls(
            secret,
            _seconds(settings.redis_connect_timeout_seconds),
            _seconds(settings.redis_operation_timeout_seconds),
            int(pool),
            namespace,
        )


class RedisFoundation:
    """One shared client; EVALSHA is replayed only after a definite NOSCRIPT."""

    def __init__(
        self, options: RedisOptions, client: RedisClientProtocol, *, owns_client: bool
    ) -> None:
        if type(options) is not RedisOptions or type(owns_client) is not bool:
            raise RedisConfigurationError from None
        self.options = options
        self._client = client
        self._owns_client = owns_client
        self._closed = False
        self._close_lock = asyncio.Lock()

    @classmethod
    def create(cls, options: RedisOptions) -> "RedisFoundation":
        try:
            client = redis.Redis.from_url(
                options.url.get_secret_value(),
                socket_connect_timeout=options.connect_timeout_seconds,
                socket_timeout=options.operation_timeout_seconds,
                max_connections=options.max_connections,
                decode_responses=False,
                retry_on_timeout=False,
                retry=Retry(NoBackoff(), 0),
                protocol=2,
            )
        except (TypeError, ValueError):
            raise RedisConfigurationError from None
        return cls(options, client, owns_client=True)

    async def _run(self, awaitable: object) -> object:
        try:
            return await asyncio.wait_for(awaitable, timeout=self.options.operation_timeout_seconds)  # type: ignore[arg-type]
        except asyncio.CancelledError:
            raise
        except (TimeoutError, redis_errors.TimeoutError):
            raise RedisOperationTimeout from None
        except redis_errors.NoScriptError:
            raise
        except redis_errors.RedisError:
            raise RedisConnectivityError from None

    async def check_connectivity(self) -> None:
        if self._closed:
            raise RedisConnectivityError from None
        result = await self._run(self._client.ping())
        if result is not True:
            raise RedisInvalidResponse from None

    async def execute_script(
        self, script: TrustedScript, keys: tuple[RedisKey, ...], args: tuple[str | bytes | int, ...]
    ) -> object:
        if self._closed:
            raise RedisConnectivityError from None
        if type(script) is not TrustedScript or type(keys) is not tuple or type(args) is not tuple:
            raise RedisConfigurationError from None
        if (
            len(keys) > 16
            or len(args) > 32
            or any(
                type(key) is not RedisKey or key.namespace != self.options.namespace for key in keys
            )
        ):
            raise RedisConfigurationError from None
        if (
            type(script.max_argument_bytes) is not int
            or not 1 <= script.max_argument_bytes <= 65536
            or type(script.max_arguments_bytes) is not int
            or not script.max_argument_bytes <= script.max_arguments_bytes <= 131072
        ):
            raise RedisConfigurationError from None
        values: list[object] = [key.value for key in keys]
        argument_bytes = 0
        for arg in args:
            if type(arg) is int and -(2**63) <= arg < 2**63:
                argument_bytes += len(str(arg))
                if argument_bytes > script.max_arguments_bytes:
                    raise RedisConfigurationError from None
                values.append(arg)
            elif type(arg) is str:
                try:
                    size = len(arg.encode("utf-8"))
                except UnicodeEncodeError:
                    raise RedisConfigurationError from None
                argument_bytes += size
                if size > script.max_argument_bytes or argument_bytes > script.max_arguments_bytes:
                    raise RedisConfigurationError from None
                values.append(arg)
            elif type(arg) is bytes:
                argument_bytes += len(arg)
                if (
                    len(arg) > script.max_argument_bytes
                    or argument_bytes > script.max_arguments_bytes
                ):
                    raise RedisConfigurationError from None
                values.append(arg)
            else:
                raise RedisConfigurationError from None
        try:
            result = await self._run(self._client.evalsha(script.sha1, len(keys), *values))
        except redis_errors.NoScriptError:
            try:
                loaded = await self._run(self._client.script_load(script.source))
            except redis_errors.NoScriptError:
                raise RedisInvalidResponse from None
            if isinstance(loaded, bytes):
                try:
                    loaded = loaded.decode("ascii")
                except UnicodeDecodeError:
                    raise RedisInvalidResponse from None
            if type(loaded) is not str or not _SHA.fullmatch(loaded) or loaded != script.sha1:
                raise RedisInvalidResponse from None
            try:
                result = await self._run(self._client.evalsha(script.sha1, len(keys), *values))
            except redis_errors.NoScriptError:
                raise RedisInvalidResponse from None
        try:
            return script.validate_response(result)
        except asyncio.CancelledError:
            raise
        except Exception:
            raise RedisInvalidResponse from None

    async def aclose(self) -> None:
        if not self._owns_client:
            self._closed = True
            return
        async with self._close_lock:
            if self._closed:
                return
            await self._run(self._client.aclose())
            self._closed = True
