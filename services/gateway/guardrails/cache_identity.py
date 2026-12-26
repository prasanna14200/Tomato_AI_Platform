"""Standalone tenant-bound identity for exact-match completion caching."""

from __future__ import annotations

import hashlib
import json
import math
import re
from dataclasses import dataclass, field

from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.auth.models import AuthenticatedTeam, validate_identifier
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.guardrails.input import (
    GuardrailInputDecision,
    extract_request_text,
    literal_topic_matches,
    normalize_input_text,
)
from services.gateway.guardrails.output import OutputProtectionIdentity
from services.gateway.guardrails.pii import (
    PIIProtectionPolicy,
    PIIProtectionResult,
    _extract_provider_text,
)
from services.gateway.guardrails.policy import GuardrailPolicySnapshot
from services.gateway.providers.transport import build_payload
from services.gateway.routing.models import RoutingPolicy
from shared.redis.keys import RedisKeys, validate_namespace

MAX_CACHE_IDENTITY_BYTES = 512 * 1024
MAX_CACHE_IDENTITY_NODES = 131_072
MAX_CACHE_IDENTITY_DEPTH = 128
CACHE_IDENTITY_VERSION = 1
_DOMAIN = b"tomato-ai-platform:exact-cache-identity:v1\x00"
_PROMPT_PART = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
_IDENTITY_VALUE = re.compile(r"cache:v1:[0-9a-f]{64}\Z")
_PROVIDER_NAME = re.compile(r"[a-z][a-z0-9_-]*\Z")
_PROVIDER_PAYLOAD_SEMANTICS = "shared-build-payload-v1"
_TOOL_MESSAGE = "tool"


class CacheIdentityError(ValueError):
    """Fixed, sanitized error raised by the standalone identity builder."""

    def __init__(self, reason: str) -> None:
        if type(reason) is not str or reason not in {
            "missing_prompt_identity",
            "invalid_context",
            "cross_team_context",
            "ineligible_context",
            "unsupported_content",
            "identity_too_large",
            "invalid_identity",
        }:
            reason = "invalid_context"
        self.reason = reason
        super().__init__("Cache identity generation failed.")


@dataclass(frozen=True, slots=True)
class PromptIdentity:
    """Explicit trusted prompt/version label; no registry or default is implied."""

    prompt_id: str
    version: str

    def __post_init__(self) -> None:
        if (
            type(self.prompt_id) is not str
            or type(self.version) is not str
            or not _PROMPT_PART.fullmatch(self.prompt_id)
            or not _PROMPT_PART.fullmatch(self.version)
        ):
            raise ValueError("invalid prompt identity")


@dataclass(frozen=True, slots=True, init=False, repr=False)
class CacheIdentity:
    """A versioned opaque digest bound to one authenticated team."""

    team_id: str = field(repr=False)
    digest: str = field(repr=False)
    version: int

    def __init__(self, team_id: str, value: str, version: int = CACHE_IDENTITY_VERSION) -> None:
        if type(team_id) is not str:
            raise CacheIdentityError("invalid_identity") from None
        if (
            type(version) is not int
            or version != CACHE_IDENTITY_VERSION
            or type(value) is not str
            or not _IDENTITY_VALUE.fullmatch(value)
        ):
            raise CacheIdentityError("invalid_identity")
        object.__setattr__(self, "team_id", team_id)
        object.__setattr__(self, "digest", value.rsplit(":", 1)[1])
        object.__setattr__(self, "version", version)
        self.__post_init__()

    def __post_init__(self) -> None:
        if type(self.team_id) is not str:
            raise CacheIdentityError("invalid_identity")
        try:
            validate_identifier(self.team_id)
        except (TypeError, ValueError):
            raise CacheIdentityError("invalid_identity") from None
        if (
            type(self.version) is not int
            or self.version != CACHE_IDENTITY_VERSION
            or type(self.digest) is not str
            or not re.fullmatch(r"[0-9a-f]{64}", self.digest)
        ):
            raise CacheIdentityError("invalid_identity")

    @property
    def value(self) -> str:
        self.__post_init__()
        return f"cache:v{self.version}:{self.digest}"

    def key_for_namespace(self, namespace: str) -> str:
        self.__post_init__()
        try:
            validated_namespace = validate_namespace(namespace)
        except (TypeError, ValueError):
            raise CacheIdentityError("invalid_identity") from None
        try:
            return RedisKeys(validated_namespace).cache_completion(self.team_id, self.digest).value
        except (TypeError, ValueError):
            raise CacheIdentityError("invalid_identity") from None

    def __repr__(self) -> str:
        return f"CacheIdentity(version={self.version}, tenant_bound=True)"

    @classmethod
    def derive(
        cls,
        *,
        team: AuthenticatedTeam | None,
        target: ResolvedTarget | None,
        routing_policy: RoutingPolicy | None,
        prompt_identity: PromptIdentity | None,
        input_guardrail_policy: GuardrailPolicySnapshot | None,
        input_guardrail_decision: GuardrailInputDecision | None,
        input_pii_result: PIIProtectionResult | None,
        output_pii_policy: PIIProtectionPolicy | None,
    ) -> CacheIdentity:
        if prompt_identity is None:
            raise CacheIdentityError("missing_prompt_identity")
        if type(prompt_identity) is not PromptIdentity:
            raise CacheIdentityError("invalid_context")

        if (
            type(team) is not AuthenticatedTeam
            or type(target) is not ResolvedTarget
            or type(routing_policy) is not RoutingPolicy
            or type(input_guardrail_policy) is not GuardrailPolicySnapshot
            or type(input_guardrail_decision) is not GuardrailInputDecision
            or type(input_pii_result) is not PIIProtectionResult
            or type(output_pii_policy) is not PIIProtectionPolicy
        ):
            raise CacheIdentityError("invalid_context")

        if (
            type(team.team_id) is not str
            or type(team.key_id) is not str
            or len(team.team_id) > 64
            or len(team.key_id) > 64
        ):
            raise CacheIdentityError("invalid_context")
        if (
            type(prompt_identity.prompt_id) is not str
            or type(prompt_identity.version) is not str
            or len(prompt_identity.prompt_id) > 128
            or len(prompt_identity.version) > 128
        ):
            raise CacheIdentityError("invalid_context")
        if type(target.provider) is not str or type(target.model) is not str:
            raise CacheIdentityError("invalid_context")
        if (
            len(target.provider) > MAX_CACHE_IDENTITY_BYTES
            or len(target.model) > MAX_CACHE_IDENTITY_BYTES
        ):
            raise CacheIdentityError("identity_too_large")
        if type(routing_policy.allowed_providers) not in (frozenset, type(None)):
            raise CacheIdentityError("invalid_context")
        if routing_policy.allowed_providers is not None:
            if len(routing_policy.allowed_providers) > MAX_CACHE_IDENTITY_NODES:
                raise CacheIdentityError("identity_too_large")
            for provider in routing_policy.allowed_providers:
                if type(provider) is not str:
                    raise CacheIdentityError("invalid_context")
                if len(provider) > MAX_CACHE_IDENTITY_BYTES:
                    raise CacheIdentityError("identity_too_large")
        for policy in (input_guardrail_policy, output_pii_policy):
            if type(policy.team_id) is not str or len(policy.team_id) > 64:
                raise CacheIdentityError("invalid_context")
        input_pii_policy = input_pii_result.policy
        if input_pii_policy is not None:
            if type(input_pii_policy) is not PIIProtectionPolicy:
                raise CacheIdentityError("invalid_context")
            if type(input_pii_policy.team_id) is not str or len(input_pii_policy.team_id) > 64:
                raise CacheIdentityError("invalid_context")

        try:
            validate_identifier(team.team_id)
            validate_identifier(team.key_id)
            prompt_identity.__post_init__()
            target.__post_init__()
            routing_policy.__post_init__()
            input_guardrail_policy.__post_init__()
            input_guardrail_decision.__post_init__()
            input_pii_result.__post_init__()
            output_pii_policy.__post_init__()
        except (AttributeError, RecursionError, TypeError, ValueError):
            raise CacheIdentityError("invalid_context") from None

        if (
            not _PROVIDER_NAME.fullmatch(target.provider)
            or target.model != target.model.strip()
            or target.model == "auto"
            or not target.model
            or any(char.isspace() or not char.isprintable() for char in target.model)
        ):
            raise CacheIdentityError("invalid_context")

        team_id = team.team_id
        if (
            input_guardrail_policy.team_id != team_id
            or output_pii_policy.team_id != team_id
            or input_pii_result.policy is None
            or input_pii_result.policy.team_id != team_id
        ):
            raise CacheIdentityError("cross_team_context")

        if not input_guardrail_decision.allowed:
            raise CacheIdentityError("ineligible_context")
        if input_guardrail_decision.policy_version != input_guardrail_policy.policy_version.value:
            raise CacheIdentityError("invalid_context")
        if (
            input_pii_result.status != "clean"
            or input_pii_result.reason != "clean"
            or input_pii_result.findings
        ):
            raise CacheIdentityError("ineligible_context")

        protected_request = input_pii_result.protected_request
        if type(protected_request) is not ChatCompletionRequest:
            raise CacheIdentityError("ineligible_context")
        if protected_request.model != "auto" and protected_request.model != target.model:
            raise CacheIdentityError("ineligible_context")
        if protected_request.stream or protected_request.stream_options is not None:
            raise CacheIdentityError("ineligible_context")
        if protected_request.tools or protected_request.tool_choice is not None:
            raise CacheIdentityError("ineligible_context")
        if any(
            message.role == _TOOL_MESSAGE or message.tool_calls
            for message in protected_request.messages
        ):
            raise CacheIdentityError("ineligible_context")
        if (
            routing_policy.allowed_providers is not None
            and target.provider not in routing_policy.allowed_providers
        ):
            raise CacheIdentityError("ineligible_context")

        try:
            input_parts = extract_request_text(protected_request)
            normalized_parts = tuple(normalize_input_text(part) for part in input_parts)
        except (AttributeError, RecursionError, TypeError, UnicodeError, ValueError):
            raise CacheIdentityError("unsupported_content") from None
        for normalized_part in normalized_parts:
            if any(
                literal_topic_matches(normalized_part, topic)
                for topic in input_guardrail_policy.blocked_topics
            ):
                raise CacheIdentityError("ineligible_context")

        try:
            _extract_provider_text(protected_request)
            payload = build_payload(
                protected_request,
                model=target.model,
                streaming=False,
            )
            output_identity = OutputProtectionIdentity.derive(output_pii_policy)
        except (AttributeError, RecursionError, TypeError, UnicodeError, ValueError):
            raise CacheIdentityError("unsupported_content") from None

        material = {
            "identity_version": CACHE_IDENTITY_VERSION,
            "provider_payload_semantics": _PROVIDER_PAYLOAD_SEMANTICS,
            "team_id": team_id,
            "prompt": {
                "id": prompt_identity.prompt_id,
                "version": prompt_identity.version,
            },
            "routing_policy": {
                "strategy": routing_policy.strategy,
                "allowed_providers": (
                    None
                    if routing_policy.allowed_providers is None
                    else sorted(routing_policy.allowed_providers)
                ),
            },
            "resolved_target": {
                "provider": target.provider,
                "model": target.model,
            },
            "requested_model": protected_request.model,
            "provider_payload": payload,
            "guardrail_policy": input_guardrail_policy.policy_version.value,
            "input_pii_policy": input_pii_result.policy.protection_identity.value,
            "output_pii_policy": output_identity.value,
        }
        canonical = _canonical_json_bytes(material)
        digest = hashlib.sha256(_DOMAIN + canonical, usedforsecurity=False).hexdigest()
        return cls(team_id, f"cache:v{CACHE_IDENTITY_VERSION}:{digest}")


def _canonical_json_bytes(value: object) -> bytes:
    """Encode bounded JSON with deterministic object ordering and exact text."""
    pending: list[tuple[object, int, bool]] = [(value, 0, False)]
    active_containers: set[int] = set()
    node_count = 0
    raw_string_bytes = 0

    while pending:
        item, depth, exiting = pending.pop()
        if exiting:
            active_containers.remove(id(item))
            continue
        node_count += 1
        if node_count > MAX_CACHE_IDENTITY_NODES or depth > MAX_CACHE_IDENTITY_DEPTH:
            raise CacheIdentityError("identity_too_large")

        if type(item) is str:
            for offset in range(0, len(item), 4096):
                try:
                    raw_string_bytes += len(
                        item[offset : offset + 4096].encode("utf-8", errors="strict")
                    )
                except UnicodeEncodeError:
                    raise CacheIdentityError("unsupported_content") from None
                if raw_string_bytes > MAX_CACHE_IDENTITY_BYTES:
                    raise CacheIdentityError("identity_too_large")
        elif type(item) is dict or type(item) is list:
            container_id = id(item)
            if container_id in active_containers:
                raise CacheIdentityError("unsupported_content")
            active_containers.add(container_id)
            pending.append((item, depth, True))
            if len(item) > MAX_CACHE_IDENTITY_NODES:
                raise CacheIdentityError("identity_too_large")
            if type(item) is dict:
                for key, nested in item.items():
                    if type(key) is not str:
                        raise CacheIdentityError("unsupported_content")
                    pending.append((nested, depth + 1, False))
                    pending.append((key, depth + 1, False))
            else:
                pending.extend((nested, depth + 1, False) for nested in item)
        elif type(item) is int:
            if item.bit_length() > MAX_CACHE_IDENTITY_BYTES * 4:
                raise CacheIdentityError("identity_too_large")
        elif type(item) is float:
            if not math.isfinite(item):
                raise CacheIdentityError("unsupported_content")
        elif item is not None and type(item) is not bool:
            raise CacheIdentityError("unsupported_content")

    encoder = json.JSONEncoder(
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    encoded_json = bytearray()
    encoded_size = 0
    try:
        for chunk in encoder.iterencode(value):
            encoded = chunk.encode("utf-8", errors="strict")
            encoded_size += len(encoded)
            if encoded_size > MAX_CACHE_IDENTITY_BYTES:
                raise CacheIdentityError("identity_too_large")
            encoded_json.extend(encoded)
    except CacheIdentityError:
        raise
    except (RecursionError, TypeError, UnicodeError, ValueError):
        raise CacheIdentityError("unsupported_content") from None
    return bytes(encoded_json)
