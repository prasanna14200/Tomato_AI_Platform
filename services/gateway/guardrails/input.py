"""Standalone deterministic input blocked-topic evaluation."""

import re
import unicodedata
from dataclasses import dataclass
from typing import Literal

from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.auth.models import AuthenticatedTeam

from .policy import (
    CrossTeamGuardrailPolicyError,
    GuardrailPolicyError,
    GuardrailPolicyResolver,
    GuardrailPolicySnapshot,
    GuardrailPolicyUnavailableError,
    MissingGuardrailPolicyError,
)

MAX_INPUT_TEXT_BYTES = 64 * 1024
MAX_MESSAGES = 256
MAX_TOOL_TEXT_BYTES = 64 * 1024
_WHITESPACE = re.compile(r"\s+", re.UNICODE)
_UNICODE_WORD = re.compile(
    r"[^\W_]+",
    re.UNICODE,
)


class GuardrailInputError(GuardrailPolicyError):
    def __init__(self, reason: str) -> None:
        if reason not in {
            "missing_policy",
            "unavailable_policy",
            "cross_team_policy",
            "invalid_policy",
            "unsupported_content",
            "input_too_large",
        }:
            reason = "invalid_policy"
        self.reason = reason
        super().__init__()
        self.args = ("Guardrail input evaluation failed.",)


@dataclass(frozen=True, slots=True)
class GuardrailInputDecision:
    allowed: bool
    reason: Literal[
        "allowed",
        "blocked_topic",
        "missing_policy",
        "unavailable_policy",
        "cross_team_policy",
        "invalid_policy",
        "unsupported_content",
        "input_too_large",
    ]
    policy_version: str | None

    def __post_init__(self) -> None:
        if type(self.allowed) is not bool:
            raise GuardrailPolicyError
        if type(self.reason) is not str or self.reason not in {
            "allowed",
            "blocked_topic",
            "missing_policy",
            "unavailable_policy",
            "cross_team_policy",
            "invalid_policy",
            "unsupported_content",
            "input_too_large",
        }:
            raise GuardrailPolicyError
        if self.policy_version is not None and type(self.policy_version) is not str:
            raise GuardrailPolicyError
        if self.allowed and self.reason != "allowed":
            raise GuardrailPolicyError
        if not self.allowed and self.reason == "allowed":
            raise GuardrailPolicyError
        if self.reason == "allowed":
            if type(self.policy_version) is not str:
                raise GuardrailPolicyError
        elif self.reason == "blocked_topic":
            if type(self.policy_version) is not str:
                raise GuardrailPolicyError
        elif self.policy_version is not None:
            raise GuardrailPolicyError


def normalize_input_text(value: object) -> str:
    if type(value) is not str:
        raise GuardrailInputError("unsupported_content")
    try:
        normalized = unicodedata.normalize("NFKC", value)
    except (TypeError, UnicodeError):
        raise GuardrailInputError("unsupported_content") from None
    normalized = normalized.casefold()
    normalized = _WHITESPACE.sub(" ", normalized).strip()
    try:
        if len(normalized.encode("utf-8")) > MAX_INPUT_TEXT_BYTES:
            raise GuardrailInputError("input_too_large")
    except UnicodeEncodeError:
        raise GuardrailInputError("unsupported_content") from None
    return normalized


def _topic_pattern(topic: str) -> re.Pattern[str]:
    escaped = re.escape(topic)
    escaped = escaped.replace(r"\ ", r"\s+")
    starts_word = bool(topic and _UNICODE_WORD.fullmatch(topic[0]))
    ends_word = bool(topic and _UNICODE_WORD.fullmatch(topic[-1]))
    left = r"(?<![^\W])" if starts_word else ""
    right = r"(?![^\W])" if ends_word else ""
    return re.compile(left + escaped + right, re.UNICODE)


def literal_topic_matches(text: str, topic: str) -> bool:
    normalized_text = normalize_input_text(text)
    normalized_topic = normalize_input_text(topic)
    if not normalized_text or not normalized_topic:
        return False
    return _topic_pattern(normalized_topic).search(normalized_text) is not None


def extract_request_text(request: ChatCompletionRequest) -> tuple[str, ...]:
    if type(request) is not ChatCompletionRequest:
        raise GuardrailInputError("unsupported_content")
    if len(request.messages) > MAX_MESSAGES:
        raise GuardrailInputError("input_too_large")

    parts: list[str] = []
    total = 0
    for message in request.messages:
        if type(message.content) is str:
            text = message.content
            try:
                size = len(text.encode("utf-8"))
            except UnicodeEncodeError:
                raise GuardrailInputError("unsupported_content") from None
            total += size
            if total > MAX_INPUT_TEXT_BYTES:
                raise GuardrailInputError("input_too_large")
            parts.append(text)
        elif message.content is not None:
            raise GuardrailInputError("unsupported_content")

        if message.tool_calls is not None:
            for call in message.tool_calls:
                if type(call.function.name) is not str or type(call.function.arguments) is not str:
                    raise GuardrailInputError("unsupported_content")
                text = call.function.name + "\n" + call.function.arguments
                try:
                    size = len(text.encode("utf-8"))
                except UnicodeEncodeError:
                    raise GuardrailInputError("unsupported_content") from None
                total += size
                if total > MAX_INPUT_TEXT_BYTES:
                    raise GuardrailInputError("input_too_large")
                parts.append(text)

    if request.tools is not None:
        for tool in request.tools:
            if type(tool.function.name) is not str:
                raise GuardrailInputError("unsupported_content")
            text = tool.function.name
            if tool.function.description is not None:
                if type(tool.function.description) is not str:
                    raise GuardrailInputError("unsupported_content")
                text += "\n" + tool.function.description
            if tool.function.parameters is not None:
                import json

                try:
                    text += "\n" + json.dumps(
                        tool.function.parameters,
                        ensure_ascii=False,
                        sort_keys=True,
                        separators=(",", ":"),
                        allow_nan=False,
                    )
                except (TypeError, ValueError, UnicodeError, RecursionError):
                    raise GuardrailInputError("unsupported_content") from None
            try:
                size = len(text.encode("utf-8"))
            except UnicodeEncodeError:
                raise GuardrailInputError("unsupported_content") from None
            total += size
            if total > MAX_TOOL_TEXT_BYTES:
                raise GuardrailInputError("input_too_large")
            if total > MAX_INPUT_TEXT_BYTES:
                raise GuardrailInputError("input_too_large")
            parts.append(text)

    if request.response_format is not None:
        import json

        try:
            serialized_format = json.dumps(
                request.response_format.model_dump(mode="json", by_alias=True),
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            )
        except (TypeError, ValueError, UnicodeError, RecursionError):
            raise GuardrailInputError("unsupported_content") from None
        try:
            size = len(serialized_format.encode("utf-8"))
        except UnicodeEncodeError:
            raise GuardrailInputError("unsupported_content") from None
        total += size
        if total > MAX_TOOL_TEXT_BYTES or total > MAX_INPUT_TEXT_BYTES:
            raise GuardrailInputError("input_too_large")
        parts.append(serialized_format)

    return tuple(parts)


async def evaluate_input_guardrails(
    *,
    team: AuthenticatedTeam,
    request: ChatCompletionRequest,
    resolver: GuardrailPolicyResolver,
) -> GuardrailInputDecision:
    if type(team) is not AuthenticatedTeam:
        raise GuardrailInputError("invalid_policy")
    if type(request) is not ChatCompletionRequest:
        raise GuardrailInputError("unsupported_content")
    try:
        policy = await resolver.resolve(team.team_id)
    except MissingGuardrailPolicyError:
        raise GuardrailInputError("missing_policy") from None
    except GuardrailPolicyUnavailableError:
        raise GuardrailInputError("unavailable_policy") from None
    except CrossTeamGuardrailPolicyError:
        raise GuardrailInputError("cross_team_policy") from None
    except GuardrailPolicyError:
        raise GuardrailInputError("invalid_policy") from None
    except BaseException as exc:
        import asyncio

        if isinstance(exc, asyncio.CancelledError):
            raise
        raise GuardrailInputError("unavailable_policy") from None

    if policy is None:
        raise GuardrailInputError("missing_policy")
    if type(policy) is not GuardrailPolicySnapshot:
        raise GuardrailInputError("invalid_policy")
    if policy.team_id != team.team_id:
        raise GuardrailInputError("cross_team_policy")

    try:
        parts = extract_request_text(request)
    except GuardrailInputError:
        raise

    if policy.explicitly_empty:
        return GuardrailInputDecision(
            allowed=True,
            reason="allowed",
            policy_version=policy.policy_version.value,
        )

    for part in parts:
        normalized_part = normalize_input_text(part)
        for topic in policy.blocked_topics:
            if literal_topic_matches(normalized_part, topic):
                return GuardrailInputDecision(
                    allowed=False,
                    reason="blocked_topic",
                    policy_version=policy.policy_version.value,
                )
    return GuardrailInputDecision(
        allowed=True,
        reason="allowed",
        policy_version=policy.policy_version.value,
    )
