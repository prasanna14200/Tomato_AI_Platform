"""Immutable trusted guardrail policy snapshots and resolution contracts."""

import asyncio
import hashlib
import json
import re
import unicodedata
from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Protocol, runtime_checkable

from services.gateway.auth.models import validate_identifier

_MAX_TOPICS = 32
_MAX_TOPIC_LENGTH = 100
_VERSION = re.compile(r"guardrail:v1:[a-f0-9]{64}\Z")
_WHITESPACE = re.compile(r"\s+", re.UNICODE)
_NORMALIZATION_MODE = "nfkc+casefold+whitespace"


class GuardrailPolicyError(ValueError):
    def __init__(self) -> None:
        super().__init__("Invalid trusted guardrail policy.")


class MissingGuardrailPolicyError(GuardrailPolicyError):
    def __init__(self) -> None:
        super().__init__()
        self.args = ("Required guardrail policy is missing.",)


class GuardrailPolicyUnavailableError(GuardrailPolicyError):
    def __init__(self) -> None:
        super().__init__()
        self.args = ("Guardrail policy is unavailable.",)


class CrossTeamGuardrailPolicyError(GuardrailPolicyError):
    def __init__(self) -> None:
        super().__init__()
        self.args = ("Guardrail policy team identity mismatch.",)


@dataclass(frozen=True, slots=True)
class GuardrailPolicyVersion:
    value: str

    def __post_init__(self) -> None:
        if type(self.value) is not str or not _VERSION.fullmatch(self.value):
            raise GuardrailPolicyError

    @classmethod
    def derive(
        cls,
        *,
        team_id: str,
        source_version: int,
        normalized_topics: tuple[str, ...],
    ) -> "GuardrailPolicyVersion":
        if type(team_id) is not str or type(source_version) is not int:
            raise GuardrailPolicyError
        if type(normalized_topics) is not tuple:
            raise GuardrailPolicyError
        try:
            validate_identifier(team_id)
        except ValueError:
            raise GuardrailPolicyError from None
        if type(source_version) is not int or source_version != 1:
            raise GuardrailPolicyError
        canonical = json.dumps(
            {
                "team": team_id,
                "source_version": source_version,
                "normalization": _NORMALIZATION_MODE,
                "blocked_topics": list(normalized_topics),
            },
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )
        digest = hashlib.sha256(
            canonical.encode("utf-8"),
            usedforsecurity=False,
        ).hexdigest()
        return cls(f"guardrail:v1:{digest}")


def normalize_guardrail_topic(value: object) -> str:
    if type(value) is not str:
        raise GuardrailPolicyError
    try:
        normalized = unicodedata.normalize("NFKC", value)
    except (TypeError, UnicodeError):
        raise GuardrailPolicyError from None
    normalized = normalized.casefold()
    normalized = _WHITESPACE.sub(" ", normalized).strip()
    if not normalized:
        raise GuardrailPolicyError
    if len(normalized) > _MAX_TOPIC_LENGTH:
        raise GuardrailPolicyError
    return normalized


@dataclass(frozen=True, slots=True)
class GuardrailPolicySnapshot:
    team_id: str
    policy_version: GuardrailPolicyVersion
    blocked_topics: tuple[str, ...]
    source_version: int = 1

    def __post_init__(self) -> None:
        if type(self.team_id) is not str:
            raise GuardrailPolicyError
        try:
            validate_identifier(self.team_id)
        except ValueError:
            raise GuardrailPolicyError from None
        if type(self.policy_version) is not GuardrailPolicyVersion:
            raise GuardrailPolicyError
        if type(self.source_version) is not int or self.source_version < 1:
            raise GuardrailPolicyError
        if type(self.blocked_topics) is not tuple:
            raise GuardrailPolicyError
        if len(self.blocked_topics) > _MAX_TOPICS:
            raise GuardrailPolicyError
        normalized: list[str] = []
        for topic in self.blocked_topics:
            if type(topic) is not str:
                raise GuardrailPolicyError
            if len(topic) > _MAX_TOPIC_LENGTH:
                raise GuardrailPolicyError
            canonical = normalize_guardrail_topic(topic)
            normalized.append(canonical)
        distinct = tuple(sorted(set(normalized)))
        derived = GuardrailPolicyVersion.derive(
            team_id=self.team_id,
            source_version=self.source_version,
            normalized_topics=distinct,
        )
        if self.policy_version != derived:
            raise GuardrailPolicyError
        object.__setattr__(self, "blocked_topics", distinct)

    @property
    def explicitly_empty(self) -> bool:
        return not self.blocked_topics

    @classmethod
    def create(
        cls,
        *,
        team_id: str,
        source_version: int,
        blocked_topics: object,
    ) -> "GuardrailPolicySnapshot":
        if type(blocked_topics) is not tuple:
            raise GuardrailPolicyError
        if len(blocked_topics) > _MAX_TOPICS:
            raise GuardrailPolicyError
        normalized: list[str] = []
        for topic in blocked_topics:
            if type(topic) is not str:
                raise GuardrailPolicyError
            if len(topic) > _MAX_TOPIC_LENGTH:
                raise GuardrailPolicyError
            normalized.append(normalize_guardrail_topic(topic))
        distinct = tuple(sorted(set(normalized)))
        version = GuardrailPolicyVersion.derive(
            team_id=team_id,
            source_version=source_version,
            normalized_topics=distinct,
        )
        return cls(team_id, version, distinct, source_version)


@runtime_checkable
class GuardrailPolicyResolver(Protocol):
    async def resolve(self, team_id: str) -> GuardrailPolicySnapshot | None: ...


class EvaluationGuardrailPolicyResolver:
    """Adapt the existing evaluation policy store without duplicating its state."""

    def __init__(self, store: object) -> None:
        from services.gateway.api.eval_hooks import EvaluationPolicyStore

        if type(store) is not EvaluationPolicyStore:
            raise GuardrailPolicyUnavailableError
        self._store = store

    async def resolve(self, team_id: str) -> GuardrailPolicySnapshot | None:
        try:
            validate_identifier(team_id)
        except ValueError:
            raise GuardrailPolicyError from None
        from services.gateway.api.eval_hooks import EvaluationPolicy

        try:
            policy = self._store.get(team_id)
        except asyncio.CancelledError:
            raise
        except BaseException:
            raise GuardrailPolicyUnavailableError from None
        if policy is None:
            return None
        if type(policy) is not EvaluationPolicy:
            raise GuardrailPolicyUnavailableError
        try:
            snapshot = GuardrailPolicySnapshot.create(
                team_id=team_id,
                source_version=policy.policy_version,
                blocked_topics=policy.blocked_topics,
            )
        except GuardrailPolicyError:
            raise GuardrailPolicyUnavailableError from None
        if snapshot.team_id != team_id:
            raise CrossTeamGuardrailPolicyError
        return snapshot


class StaticGuardrailPolicyResolver:
    """Trusted injected resolver for tests and later server-side composition."""

    def __init__(self, policies: Mapping[str, GuardrailPolicySnapshot | None]) -> None:
        if not isinstance(policies, Mapping):
            raise GuardrailPolicyUnavailableError
        snapshot = {}
        for team_id, policy in policies.items():
            try:
                validate_identifier(team_id)
            except ValueError:
                raise GuardrailPolicyError from None
            if policy is not None and type(policy) is not GuardrailPolicySnapshot:
                raise GuardrailPolicyError
            if policy is not None and policy.team_id != team_id:
                raise CrossTeamGuardrailPolicyError
            snapshot[team_id] = policy
        self._policies = MappingProxyType(snapshot)

    async def resolve(self, team_id: str) -> GuardrailPolicySnapshot | None:
        try:
            validate_identifier(team_id)
        except ValueError:
            raise GuardrailPolicyError from None
        policy = self._policies.get(team_id)
        if policy is not None and policy.team_id != team_id:
            raise CrossTeamGuardrailPolicyError
        return policy
