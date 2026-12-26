"""Standalone tenant-bound Redis storage for protected completion candidates."""

from __future__ import annotations

import asyncio
import json
import math
import re
import uuid
from dataclasses import dataclass, field
from typing import Literal

from pydantic import ValidationError

from services.gateway.api.schemas import ChatCompletionResponse
from services.gateway.auth.models import AuthenticatedTeam, validate_identifier
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.guardrails.cache_identity import CacheIdentity
from services.gateway.guardrails.output import (
    OutputProtectionIdentity,
    OutputProtectionResult,
)
from services.gateway.guardrails.pii import PIIProtectionPolicy
from shared.redis.client import RedisFoundation
from shared.redis.errors import (
    RedisConfigurationError,
    RedisConnectivityError,
    RedisInvalidResponse,
    RedisOperationTimeout,
)
from shared.redis.keys import RedisKey, RedisKeys
from shared.redis.scripts import TrustedScript

CACHE_ENTRY_VERSION = 1
CACHE_TTL_SECONDS = 300
MAX_CACHE_TTL_SECONDS = 300
MAX_CACHE_ENTRY_BYTES = 64 * 1024
MAX_CACHE_ENTRY_DEPTH = 64
MAX_CACHE_ENTRY_NODES = 16_384

_OUTPUT_PROTECTION_SEAL = object()
_GENERATION = re.compile(r"[0-9a-f]{32}\Z")
_PROVIDER = re.compile(r"[a-z][a-z0-9_-]*\Z")
_OUTPUT_IDENTITY = re.compile(r"output-pii:v1:[0-9a-f]{64}\Z")
_ENTRY_FIELDS = frozenset(
    {
        "schema_version",
        "tenant_id",
        "identity",
        "identity_version",
        "generation",
        "provider",
        "model",
        "output_protection_status",
        "output_protection_identity",
        "response",
    }
)


class CacheStorageError(ValueError):
    """Fixed, sanitized error for invalid cache storage inputs or envelopes."""

    def __init__(self, reason: str) -> None:
        if type(reason) is not str or reason not in {
            "invalid_context",
            "cross_team",
            "invalid_entry",
            "unsupported_version",
            "invalid_identity",
            "invalid_response",
            "output_protection_required",
            "invalid_json",
            "entry_too_large",
            "invalid_ttl",
            "invalid_serialization",
        }:
            reason = "invalid_entry"
        self.reason = reason
        super().__init__("Cache storage operation failed.")


@dataclass(frozen=True, slots=True, init=False, repr=False)
class CacheEntry:
    """Validated envelope whose response is retained as an immutable JSON snapshot."""

    schema_version: int
    tenant_id: str
    identity: CacheIdentity
    generation: str
    provider: str
    model: str
    output_protection_status: Literal["clean"]
    output_protection_identity: OutputProtectionIdentity
    _response_json: bytes = field(repr=False)
    _output_protection_seal: object = field(repr=False, compare=False)

    def __init__(
        self,
        *,
        team: AuthenticatedTeam,
        identity: CacheIdentity,
        target: ResolvedTarget,
        output: OutputProtectionResult,
    ) -> None:
        _validate_context(team, identity, target)
        if type(output) is not OutputProtectionResult:
            raise CacheStorageError("output_protection_required")
        policy = output.policy
        if type(policy) is not PIIProtectionPolicy:
            raise CacheStorageError("output_protection_required")
        try:
            policy.__post_init__()
        except (AttributeError, TypeError, ValueError):
            raise CacheStorageError("output_protection_required") from None
        if policy.team_id != team.team_id:
            raise CacheStorageError("cross_team")
        if (
            output.status != "clean"
            or output.reason != "clean"
            or type(output.findings) is not tuple
            or output.findings
            or type(output._protected_response_json) is not bytes
        ):
            raise CacheStorageError("output_protection_required")
        if len(output._protected_response_json) > MAX_CACHE_ENTRY_BYTES:
            raise CacheStorageError("entry_too_large")
        try:
            response = output.protected_response
            if type(response) is not ChatCompletionResponse:
                raise CacheStorageError("invalid_response")
            response_json = _dump_json(
                response.model_dump(mode="json", by_alias=True),
                max_bytes=MAX_CACHE_ENTRY_BYTES,
            )
            output_identity = OutputProtectionIdentity.derive(policy)
        except CacheStorageError:
            raise
        except (AttributeError, TypeError, ValueError, RecursionError, UnicodeError):
            raise CacheStorageError("invalid_response") from None

        self._initialize(
            schema_version=CACHE_ENTRY_VERSION,
            tenant_id=team.team_id,
            identity=identity,
            generation=uuid.uuid4().hex,
            provider=target.provider,
            model=target.model,
            output_protection_status="clean",
            output_protection_identity=output_identity,
            response_json=response_json,
            output_protection_seal=_OUTPUT_PROTECTION_SEAL,
        )

    def _initialize(
        self,
        *,
        schema_version: int,
        tenant_id: str,
        identity: CacheIdentity,
        generation: str,
        provider: str,
        model: str,
        output_protection_status: str,
        output_protection_identity: OutputProtectionIdentity,
        response_json: bytes,
        output_protection_seal: object | None,
    ) -> None:
        object.__setattr__(self, "schema_version", schema_version)
        object.__setattr__(self, "tenant_id", tenant_id)
        object.__setattr__(self, "identity", identity)
        object.__setattr__(self, "generation", generation)
        object.__setattr__(self, "provider", provider)
        object.__setattr__(self, "model", model)
        object.__setattr__(self, "output_protection_status", output_protection_status)
        object.__setattr__(self, "output_protection_identity", output_protection_identity)
        object.__setattr__(self, "_response_json", response_json)
        object.__setattr__(self, "_output_protection_seal", output_protection_seal)
        self.__post_init__()

    def __post_init__(self) -> None:
        if type(self.schema_version) is not int or self.schema_version != CACHE_ENTRY_VERSION:
            raise CacheStorageError("unsupported_version")
        try:
            validate_identifier(self.tenant_id)
        except (TypeError, ValueError):
            raise CacheStorageError("invalid_entry") from None
        if type(self.identity) is not CacheIdentity:
            raise CacheStorageError("invalid_identity")
        try:
            self.identity.__post_init__()
        except (AttributeError, TypeError, ValueError):
            raise CacheStorageError("invalid_identity") from None
        if self.identity.team_id != self.tenant_id:
            raise CacheStorageError("cross_team")
        if (
            type(self.generation) is not str
            or not _GENERATION.fullmatch(self.generation)
            or type(self.provider) is not str
            or not _PROVIDER.fullmatch(self.provider)
            or type(self.model) is not str
            or not self.model
            or self.model != self.model.strip()
            or self.model == "auto"
            or any(char.isspace() or not char.isprintable() for char in self.model)
            or type(self.output_protection_status) is not str
            or self.output_protection_status != "clean"
        ):
            raise CacheStorageError("invalid_entry")
        if type(self.output_protection_identity) is not OutputProtectionIdentity:
            raise CacheStorageError("invalid_entry")
        try:
            self.output_protection_identity.__post_init__()
        except (AttributeError, TypeError, ValueError):
            raise CacheStorageError("invalid_entry") from None
        if (
            type(self._response_json) is not bytes
            or len(self._response_json) > MAX_CACHE_ENTRY_BYTES
        ):
            raise CacheStorageError("entry_too_large")
        if self._output_protection_seal not in (None, _OUTPUT_PROTECTION_SEAL):
            raise CacheStorageError("output_protection_required")
        response_payload = _load_json(self._response_json)
        if type(response_payload) is not dict:
            raise CacheStorageError("invalid_response")
        try:
            response = ChatCompletionResponse.model_validate(response_payload)
            canonical = _dump_json(response.model_dump(mode="json", by_alias=True))
        except CacheStorageError:
            raise
        except (AttributeError, TypeError, ValueError, RecursionError, UnicodeError):
            raise CacheStorageError("invalid_response") from None
        if canonical != self._response_json:
            raise CacheStorageError("invalid_serialization")

    @property
    def response(self) -> ChatCompletionResponse:
        self.__post_init__()
        try:
            return ChatCompletionResponse.model_validate_json(self._response_json)
        except (TypeError, ValueError, ValidationError, RecursionError):
            raise CacheStorageError("invalid_response") from None

    def to_bytes(self) -> bytes:
        self.__post_init__()
        response = _load_json(self._response_json)
        envelope = {
            "schema_version": self.schema_version,
            "tenant_id": self.tenant_id,
            "identity": self.identity.value,
            "identity_version": self.identity.version,
            "generation": self.generation,
            "provider": self.provider,
            "model": self.model,
            "output_protection_status": self.output_protection_status,
            "output_protection_identity": self.output_protection_identity.value,
            "response": response,
        }
        return _dump_json(envelope)

    @classmethod
    def from_bytes(cls, encoded: bytes) -> CacheEntry:
        payload = _load_json(encoded)
        if type(payload) is not dict or set(payload) != _ENTRY_FIELDS:
            raise CacheStorageError("invalid_entry")
        if type(payload["schema_version"]) is not int:
            raise CacheStorageError("unsupported_version")
        if payload["schema_version"] != CACHE_ENTRY_VERSION:
            raise CacheStorageError("unsupported_version")
        tenant_id = payload["tenant_id"]
        identity_value = payload["identity"]
        identity_version = payload["identity_version"]
        if (
            type(tenant_id) is not str
            or type(identity_value) is not str
            or type(identity_version) is not int
        ):
            raise CacheStorageError("invalid_identity")
        try:
            identity = CacheIdentity(tenant_id, identity_value, identity_version)
            output_identity = OutputProtectionIdentity(payload["output_protection_identity"])
            response = ChatCompletionResponse.model_validate(payload["response"])
            response_json = _dump_json(response.model_dump(mode="json", by_alias=True))
            entry = cls._from_fields(
                schema_version=payload["schema_version"],
                tenant_id=tenant_id,
                identity=identity,
                generation=payload["generation"],
                provider=payload["provider"],
                model=payload["model"],
                output_protection_status=payload["output_protection_status"],
                output_protection_identity=output_identity,
                response_json=response_json,
            )
        except CacheStorageError:
            raise
        except (AttributeError, TypeError, ValueError, RecursionError, UnicodeError):
            raise CacheStorageError("invalid_entry") from None
        if entry.to_bytes() != encoded:
            raise CacheStorageError("invalid_serialization")
        return entry

    @classmethod
    def _from_fields(
        cls,
        *,
        schema_version: int,
        tenant_id: str,
        identity: CacheIdentity,
        generation: str,
        provider: str,
        model: str,
        output_protection_status: str,
        output_protection_identity: OutputProtectionIdentity,
        response_json: bytes,
        output_protection_seal: object | None = None,
    ) -> CacheEntry:
        entry = object.__new__(cls)
        entry._initialize(
            schema_version=schema_version,
            tenant_id=tenant_id,
            identity=identity,
            generation=generation,
            provider=provider,
            model=model,
            output_protection_status=output_protection_status,
            output_protection_identity=output_protection_identity,
            response_json=response_json,
            output_protection_seal=output_protection_seal,
        )
        return entry

    def _new_generation(self) -> CacheEntry:
        return self._from_fields(
            schema_version=self.schema_version,
            tenant_id=self.tenant_id,
            identity=self.identity,
            generation=uuid.uuid4().hex,
            provider=self.provider,
            model=self.model,
            output_protection_status=self.output_protection_status,
            output_protection_identity=self.output_protection_identity,
            response_json=self._response_json,
            output_protection_seal=self._output_protection_seal,
        )

    def __repr__(self) -> str:
        return (
            f"CacheEntry(schema_version={self.schema_version}, "
            f"tenant_bound=True, generation_present={bool(self.generation)})"
        )


@dataclass(frozen=True, slots=True, repr=False)
class CacheWriteOutcome:
    status: Literal["stored", "uncertain"]
    reason: Literal["stored", "redis_unavailable", "redis_timeout", "invalid_response"]

    def __post_init__(self) -> None:
        if type(self.status) is not str or type(self.reason) is not str:
            raise CacheStorageError("invalid_entry")
        if (self.status, self.reason) not in {
            ("stored", "stored"),
            ("uncertain", "redis_unavailable"),
            ("uncertain", "redis_timeout"),
            ("uncertain", "invalid_response"),
        }:
            raise CacheStorageError("invalid_entry")

    def __repr__(self) -> str:
        return f"CacheWriteOutcome(status={self.status!r}, reason={self.reason!r})"


@dataclass(frozen=True, slots=True, repr=False)
class CacheReadOutcome:
    status: Literal["hit", "miss", "unsafe", "unavailable"]
    reason: Literal[
        "hit",
        "not_found",
        "missing_ttl",
        "invalid_ttl",
        "oversized_entry",
        "invalid_entry",
        "redis_unavailable",
        "redis_timeout",
        "invalid_redis_response",
    ]
    entry: CacheEntry | None

    def __post_init__(self) -> None:
        if type(self.status) is not str or type(self.reason) is not str:
            raise CacheStorageError("invalid_entry")
        valid = {
            ("hit", "hit"),
            ("miss", "not_found"),
            ("unsafe", "missing_ttl"),
            ("unsafe", "invalid_ttl"),
            ("unsafe", "oversized_entry"),
            ("unsafe", "invalid_entry"),
            ("unavailable", "redis_unavailable"),
            ("unavailable", "redis_timeout"),
            ("unavailable", "invalid_redis_response"),
        }
        if (self.status, self.reason) not in valid:
            raise CacheStorageError("invalid_entry")
        if (self.status == "hit") != (type(self.entry) is CacheEntry):
            raise CacheStorageError("invalid_entry")

    def __repr__(self) -> str:
        return f"CacheReadOutcome(status={self.status!r}, reason={self.reason!r})"


@dataclass(frozen=True, slots=True, repr=False)
class CacheInvalidationOutcome:
    status: Literal["invalidated", "not_current", "uncertain"]
    reason: Literal[
        "deleted",
        "not_current",
        "redis_unavailable",
        "redis_timeout",
        "invalid_response",
    ]

    def __post_init__(self) -> None:
        if type(self.status) is not str or type(self.reason) is not str:
            raise CacheStorageError("invalid_entry")
        if (self.status, self.reason) not in {
            ("invalidated", "deleted"),
            ("not_current", "not_current"),
            ("uncertain", "redis_unavailable"),
            ("uncertain", "redis_timeout"),
            ("uncertain", "invalid_response"),
        }:
            raise CacheStorageError("invalid_entry")

    def __repr__(self) -> str:
        return f"CacheInvalidationOutcome(status={self.status!r}, reason={self.reason!r})"


@dataclass(frozen=True, slots=True)
class _CacheReply:
    status: int
    ttl_ms: int | None = None
    value: bytes | None = field(default=None, repr=False)


def _validate_put_reply(value: object) -> int:
    if type(value) is not int or value != 1:
        raise ValueError
    return value


def _validate_read_reply(value: object) -> _CacheReply:
    if type(value) is not list or not value or type(value[0]) is not int:
        raise ValueError
    status = value[0]
    if status == 0 and len(value) == 1:
        return _CacheReply(0)
    if status == 3 and len(value) == 1:
        return _CacheReply(3)
    if status == 4 and len(value) == 1:
        return _CacheReply(4)
    if (
        status in (1, 2)
        and len(value) == 3
        and type(value[1]) is int
        and type(value[2]) is bytes
        and len(value[2]) <= MAX_CACHE_ENTRY_BYTES
        and ((status == 1 and value[1] > 0) or (status == 2 and value[1] == -1))
    ):
        return _CacheReply(status, value[1], value[2])
    raise ValueError


def _validate_delete_reply(value: object) -> int:
    if type(value) is not int or value not in (0, 1):
        raise ValueError
    return value


_CACHE_PUT = TrustedScript(
    "cache_put_v1",
    "-- cache_put_v1\n"
    "local result = redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])\n"
    "if result and result.ok == 'OK' then return 1 end\n"
    "return 0",
    _validate_put_reply,
    max_argument_bytes=MAX_CACHE_ENTRY_BYTES,
    max_arguments_bytes=MAX_CACHE_ENTRY_BYTES + 16,
)

_CACHE_READ = TrustedScript(
    "cache_get_v1",
    "-- cache_get_v1\n"
    "local pttl = redis.call('PTTL', KEYS[1])\n"
    "if pttl == -2 then return {0} end\n"
    "local size = redis.pcall('STRLEN', KEYS[1])\n"
    "if type(size) == 'table' and size.err then return {4} end\n"
    "if size > tonumber(ARGV[1]) then return {3} end\n"
    "local value = redis.call('GET', KEYS[1])\n"
    "if pttl == -1 then return {2, -1, value} end\n"
    "if pttl <= 0 then return {0} end\n"
    "return {1, pttl, value}",
    _validate_read_reply,
)

_CACHE_COMPARE_DELETE = TrustedScript(
    "cache_compare_delete_v1",
    "-- cache_compare_delete_v1\n"
    "local current = redis.call('GET', KEYS[1])\n"
    "if current == ARGV[1] then return redis.call('DEL', KEYS[1]) end\n"
    "return 0",
    _validate_delete_reply,
    max_argument_bytes=MAX_CACHE_ENTRY_BYTES,
    max_arguments_bytes=MAX_CACHE_ENTRY_BYTES,
)


def _validate_ttl(ttl_seconds: object) -> int:
    if type(ttl_seconds) is not int or not 1 <= ttl_seconds <= MAX_CACHE_TTL_SECONDS:
        raise CacheStorageError("invalid_ttl")
    return ttl_seconds


def _validate_context(
    team: AuthenticatedTeam,
    identity: CacheIdentity,
    target: ResolvedTarget,
) -> None:
    if (
        type(team) is not AuthenticatedTeam
        or type(identity) is not CacheIdentity
        or type(target) is not ResolvedTarget
    ):
        raise CacheStorageError("invalid_context")
    try:
        validate_identifier(team.team_id)
        validate_identifier(team.key_id)
        identity.__post_init__()
        target.__post_init__()
    except (AttributeError, TypeError, ValueError):
        raise CacheStorageError("invalid_context") from None
    if identity.team_id != team.team_id:
        raise CacheStorageError("cross_team")
    if (
        type(target.provider) is not str
        or not _PROVIDER.fullmatch(target.provider)
        or type(target.model) is not str
        or not target.model
        or target.model != target.model.strip()
        or target.model == "auto"
        or any(char.isspace() or not char.isprintable() for char in target.model)
    ):
        raise CacheStorageError("invalid_context")


def _check_json_depth(text: str) -> None:
    depth = 0
    in_string = False
    escaped = False
    for character in text:
        if in_string:
            if escaped:
                escaped = False
            elif character == "\\":
                escaped = True
            elif character == '"':
                in_string = False
            continue
        if character == '"':
            in_string = True
        elif character in "[{":
            depth += 1
            if depth > MAX_CACHE_ENTRY_DEPTH:
                raise CacheStorageError("invalid_json")
        elif character in "]}":
            depth -= 1
            if depth < 0:
                raise CacheStorageError("invalid_json")


def _validate_json_tree(root: object) -> None:
    pending: list[tuple[object, int]] = [(root, 0)]
    nodes = 0
    while pending:
        value, depth = pending.pop()
        nodes += 1
        if nodes > MAX_CACHE_ENTRY_NODES or depth > MAX_CACHE_ENTRY_DEPTH:
            raise CacheStorageError("invalid_json")
        if type(value) is str:
            try:
                for offset in range(0, len(value), 4096):
                    value[offset : offset + 4096].encode("utf-8", errors="strict")
            except UnicodeEncodeError:
                raise CacheStorageError("invalid_json") from None
        elif type(value) is dict:
            if len(value) > MAX_CACHE_ENTRY_NODES:
                raise CacheStorageError("invalid_json")
            for key, nested in value.items():
                if type(key) is not str:
                    raise CacheStorageError("invalid_json")
                try:
                    key.encode("utf-8", errors="strict")
                except UnicodeEncodeError:
                    raise CacheStorageError("invalid_json") from None
                pending.append((key, depth + 1))
                pending.append((nested, depth + 1))
        elif type(value) is list:
            if len(value) > MAX_CACHE_ENTRY_NODES:
                raise CacheStorageError("invalid_json")
            pending.extend((nested, depth + 1) for nested in value)
        elif type(value) is float:
            if not math.isfinite(value):
                raise CacheStorageError("invalid_json")
        elif value is not None and type(value) not in (bool, int):
            raise CacheStorageError("invalid_json")


def _load_json(encoded: bytes) -> object:
    if type(encoded) is not bytes or len(encoded) > MAX_CACHE_ENTRY_BYTES:
        raise CacheStorageError("entry_too_large")

    def unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
        value: dict[str, object] = {}
        for key, item in pairs:
            if key in value:
                raise CacheStorageError("invalid_json")
            value[key] = item
        return value

    def finite_float(value: str) -> float:
        parsed = float(value)
        if not math.isfinite(parsed):
            raise CacheStorageError("invalid_json")
        return parsed

    def reject_constant(_value: str) -> None:
        raise CacheStorageError("invalid_json")

    try:
        text = encoded.decode("utf-8", errors="strict")
        _check_json_depth(text)
        result = json.loads(
            text,
            object_pairs_hook=unique_object,
            parse_float=finite_float,
            parse_constant=reject_constant,
        )
        _validate_json_tree(result)
        return result
    except CacheStorageError:
        raise
    except (UnicodeError, ValueError, TypeError, RecursionError):
        raise CacheStorageError("invalid_json") from None


def _dump_json(value: object, *, max_bytes: int = MAX_CACHE_ENTRY_BYTES) -> bytes:
    _validate_json_tree(value)
    encoder = json.JSONEncoder(
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    chunks = bytearray()
    try:
        for text in encoder.iterencode(value):
            encoded = text.encode("utf-8", errors="strict")
            if len(chunks) + len(encoded) > max_bytes:
                raise CacheStorageError("entry_too_large")
            chunks.extend(encoded)
    except CacheStorageError:
        raise
    except (UnicodeError, ValueError, TypeError, RecursionError):
        raise CacheStorageError("invalid_json") from None
    return bytes(chunks)


def _generation_from_bytes(encoded: bytes) -> str | None:
    try:
        payload = _load_json(encoded)
    except CacheStorageError:
        return None
    if type(payload) is not dict:
        return None
    generation = payload.get("generation")
    return generation if type(generation) is str and _GENERATION.fullmatch(generation) else None


class RedisCompletionCache:
    """Tenant-isolated optional cache; returned entries are candidates, not delivery approval."""

    def __init__(
        self,
        foundation: RedisFoundation,
        *,
        ttl_seconds: int = CACHE_TTL_SECONDS,
    ) -> None:
        if type(foundation) is not RedisFoundation:
            raise CacheStorageError("invalid_context")
        self._foundation = foundation
        self._keys = RedisKeys(foundation.options.namespace)
        self._ttl_seconds = _validate_ttl(ttl_seconds)

    async def put(
        self,
        *,
        team: AuthenticatedTeam,
        identity: CacheIdentity,
        target: ResolvedTarget,
        entry: CacheEntry,
    ) -> CacheWriteOutcome:
        _validate_context(team, identity, target)
        if type(entry) is not CacheEntry:
            raise CacheStorageError("invalid_entry")
        if entry._output_protection_seal is not _OUTPUT_PROTECTION_SEAL:
            raise CacheStorageError("output_protection_required")
        entry.__post_init__()
        if (
            entry.tenant_id != team.team_id
            or entry.identity != identity
            or entry.provider != target.provider
            or entry.model != target.model
        ):
            raise CacheStorageError(
                "cross_team" if entry.tenant_id != team.team_id else "invalid_entry"
            )
        stored_entry = entry._new_generation()
        encoded = stored_entry.to_bytes()
        key = self._key(team, identity)
        try:
            await self._foundation.execute_script(
                _CACHE_PUT,
                (key,),
                (encoded, self._ttl_seconds),
            )
        except asyncio.CancelledError:
            raise
        except RedisOperationTimeout:
            return CacheWriteOutcome("uncertain", "redis_timeout")
        except RedisConnectivityError:
            return CacheWriteOutcome("uncertain", "redis_unavailable")
        except RedisInvalidResponse:
            return CacheWriteOutcome("uncertain", "invalid_response")
        except RedisConfigurationError:
            raise CacheStorageError("invalid_context") from None
        return CacheWriteOutcome("stored", "stored")

    async def get(
        self,
        *,
        team: AuthenticatedTeam,
        identity: CacheIdentity,
        target: ResolvedTarget,
        output_policy: PIIProtectionPolicy,
    ) -> CacheReadOutcome:
        _validate_context(team, identity, target)
        if type(output_policy) is not PIIProtectionPolicy:
            raise CacheStorageError("invalid_context")
        try:
            output_policy.__post_init__()
            if output_policy.team_id != team.team_id:
                raise CacheStorageError("cross_team")
            expected_output_identity = OutputProtectionIdentity.derive(output_policy)
        except CacheStorageError:
            raise
        except (AttributeError, TypeError, ValueError):
            raise CacheStorageError("invalid_context") from None
        key = self._key(team, identity)
        try:
            reply = await self._foundation.execute_script(
                _CACHE_READ,
                (key,),
                (MAX_CACHE_ENTRY_BYTES,),
            )
        except asyncio.CancelledError:
            raise
        except RedisOperationTimeout:
            return CacheReadOutcome("unavailable", "redis_timeout", None)
        except RedisConnectivityError:
            return CacheReadOutcome("unavailable", "redis_unavailable", None)
        except RedisInvalidResponse:
            return CacheReadOutcome("unavailable", "invalid_redis_response", None)
        except RedisConfigurationError:
            raise CacheStorageError("invalid_context") from None
        if type(reply) is not _CacheReply:
            return CacheReadOutcome("unavailable", "invalid_redis_response", None)
        if reply.status == 0:
            return CacheReadOutcome("miss", "not_found", None)
        if reply.status == 3:
            return CacheReadOutcome("unsafe", "oversized_entry", None)
        if reply.status == 4:
            return CacheReadOutcome("unsafe", "invalid_entry", None)
        if reply.value is None:
            return CacheReadOutcome("unavailable", "invalid_redis_response", None)
        if reply.status == 2:
            await self._cleanup_if_version_matches(key, reply.value)
            return CacheReadOutcome("unsafe", "missing_ttl", None)
        if reply.ttl_ms is None or reply.ttl_ms > MAX_CACHE_TTL_SECONDS * 1000:
            await self._cleanup_if_version_matches(key, reply.value)
            return CacheReadOutcome("unsafe", "invalid_ttl", None)
        try:
            entry = CacheEntry.from_bytes(reply.value)
            self._validate_entry_context(
                entry,
                team=team,
                identity=identity,
                target=target,
                output_identity=expected_output_identity,
            )
        except CacheStorageError:
            await self._cleanup_if_version_matches(key, reply.value)
            return CacheReadOutcome("unsafe", "invalid_entry", None)
        return CacheReadOutcome("hit", "hit", entry)

    async def invalidate(
        self,
        *,
        team: AuthenticatedTeam,
        identity: CacheIdentity,
        target: ResolvedTarget,
        observed: CacheReadOutcome,
    ) -> CacheInvalidationOutcome:
        """Remove only the exact validated entry observed for this team and identity."""
        _validate_context(team, identity, target)
        if type(observed) is not CacheReadOutcome or observed.status != "hit":
            raise CacheStorageError("invalid_entry")
        entry = observed.entry
        if type(entry) is not CacheEntry:
            raise CacheStorageError("invalid_entry")
        try:
            entry.__post_init__()
            if (
                entry.tenant_id != team.team_id
                or entry.identity != identity
                or entry.provider != target.provider
                or entry.model != target.model
            ):
                raise CacheStorageError("invalid_entry")
            expected = entry.to_bytes()
        except CacheStorageError:
            raise
        except (AttributeError, TypeError, ValueError, RecursionError, UnicodeError):
            raise CacheStorageError("invalid_entry") from None
        key = self._key(team, identity)
        try:
            deleted = await self._foundation.execute_script(
                _CACHE_COMPARE_DELETE,
                (key,),
                (expected,),
            )
        except asyncio.CancelledError:
            raise
        except RedisOperationTimeout:
            return CacheInvalidationOutcome("uncertain", "redis_timeout")
        except RedisConnectivityError:
            return CacheInvalidationOutcome("uncertain", "redis_unavailable")
        except RedisInvalidResponse:
            return CacheInvalidationOutcome("uncertain", "invalid_response")
        except RedisConfigurationError:
            raise CacheStorageError("invalid_context") from None
        if deleted == 1:
            return CacheInvalidationOutcome("invalidated", "deleted")
        return CacheInvalidationOutcome("not_current", "not_current")

    def _key(self, team: AuthenticatedTeam, identity: CacheIdentity) -> RedisKey:
        try:
            return self._keys.cache_completion(team.team_id, identity.digest)
        except (AttributeError, TypeError, ValueError):
            raise CacheStorageError("invalid_context") from None

    async def _cleanup_if_version_matches(self, key: RedisKey, observed: bytes) -> None:
        if _generation_from_bytes(observed) is None:
            return
        try:
            await self._foundation.execute_script(
                _CACHE_COMPARE_DELETE,
                (key,),
                (observed,),
            )
        except asyncio.CancelledError:
            raise
        except (RedisOperationTimeout, RedisConnectivityError, RedisInvalidResponse):
            return
        except RedisConfigurationError:
            return

    @staticmethod
    def _validate_entry_context(
        entry: CacheEntry,
        *,
        team: AuthenticatedTeam,
        identity: CacheIdentity,
        target: ResolvedTarget,
        output_identity: OutputProtectionIdentity,
    ) -> None:
        if (
            entry.tenant_id != team.team_id
            or entry.identity != identity
            or entry.provider != target.provider
            or entry.model != target.model
            or entry.output_protection_identity != output_identity
        ):
            raise CacheStorageError("invalid_entry")
