"""Versioned Redis key names from trusted internal identifiers only."""

import re
from dataclasses import dataclass, field

_NAMESPACE = re.compile(r"[a-z][a-z0-9_-]*(?::[a-z][a-z0-9_-]*){1,7}\Z")
_IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}\Z")
_RESOURCE = re.compile(
    r"(?:rpm:\{key:[A-Za-z0-9][A-Za-z0-9_-]{0,63}\}:history|"
    r"budget:\{team:[A-Za-z0-9][A-Za-z0-9_-]{0,63}\}:"
    r"(?:state|(?:attempt|liability|op):[A-Za-z0-9][A-Za-z0-9_-]{0,63})|"
    r"cache:\{team:[A-Za-z0-9][A-Za-z0-9_-]{0,63}\}:completion:[a-f0-9]{64})\Z"
)
_CACHE_IDENTITY = re.compile(r"[a-f0-9]{64}\Z")


def validate_namespace(value: str) -> str:
    if (
        type(value) is not str
        or len(value) > 64
        or not _NAMESPACE.fullmatch(value)
        or not any(re.fullmatch(r"v[1-9][0-9]*", part) for part in value.split(":"))
    ):
        raise ValueError("invalid Redis namespace")
    return value


def _identifier(value: str) -> str:
    if type(value) is not str or not _IDENTIFIER.fullmatch(value):
        raise ValueError("invalid trusted Redis identifier") from None
    return value


@dataclass(frozen=True, slots=True)
class RedisKey:
    namespace: str = field(repr=False)
    value: str = field(repr=False)

    def __post_init__(self) -> None:
        validate_namespace(self.namespace)
        if (
            type(self.value) is not str
            or len(self.value) > 256
            or not self.value.startswith(self.namespace + ":")
            or not _RESOURCE.fullmatch(self.value[len(self.namespace) + 1 :])
        ):
            raise ValueError("invalid Redis key")


class RedisKeys:
    def __init__(self, namespace: str) -> None:
        self.namespace = validate_namespace(namespace)

    def rate_history(self, key_id: str) -> RedisKey:
        return RedisKey(
            self.namespace, f"{self.namespace}:rpm:{{key:{_identifier(key_id)}}}:history"
        )

    def team_accounting(self, team_id: str) -> RedisKey:
        return RedisKey(
            self.namespace, f"{self.namespace}:budget:{{team:{_identifier(team_id)}}}:state"
        )

    def attempt_reservation(self, team_id: str, attempt_id: str) -> RedisKey:
        return RedisKey(
            self.namespace,
            f"{self.namespace}:budget:{{team:{_identifier(team_id)}}}:attempt:{_identifier(attempt_id)}",
        )

    def outstanding_liability(self, team_id: str, attempt_id: str) -> RedisKey:
        return RedisKey(
            self.namespace,
            f"{self.namespace}:budget:{{team:{_identifier(team_id)}}}:liability:{_identifier(attempt_id)}",
        )

    def operation_idempotency(self, team_id: str, operation_id: str) -> RedisKey:
        return RedisKey(
            self.namespace,
            f"{self.namespace}:budget:{{team:{_identifier(team_id)}}}:op:{_identifier(operation_id)}",
        )

    def cache_completion(self, team_id: str, identity_digest: str) -> RedisKey:
        team = _identifier(team_id)
        if type(identity_digest) is not str or not _CACHE_IDENTITY.fullmatch(identity_digest):
            raise ValueError("invalid cache identity digest") from None
        return RedisKey(
            self.namespace,
            f"{self.namespace}:cache:{{team:{team}}}:completion:{identity_digest}",
        )
