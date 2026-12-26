"""Standalone deterministic protection for normalized non-streaming responses."""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import re
from dataclasses import dataclass, field
from typing import Literal

from services.gateway.api.schemas import (
    ChatCompletionRequest,
    ChatCompletionResponse,
    JSONObjectResponseFormat,
    JSONSchemaResponseFormat,
    TextResponseFormat,
)
from services.gateway.auth.models import AuthenticatedTeam

from .pii import (
    _PLACEHOLDERS,
    PIICategory,
    PIIFinding,
    PIIProtectionError,
    PIIProtectionMode,
    PIIProtectionPolicy,
    PIIProtectionPolicyResolver,
    _bounded_json_text,
    _copy_validated_request,
    _detect_pii_json_text,
    _extract_provider_text,
    _masked_text,
    _resolve_findings,
    _utf8_size,
    detect_pii,
)

MAX_OUTPUT_CHOICES = 64
MAX_OUTPUT_TOOL_CALLS = 256
MAX_OUTPUT_TEXT_BYTES = 64 * 1024
MAX_OUTPUT_TOOL_TEXT_BYTES = 32 * 1024
MAX_OUTPUT_SERIALIZED_BYTES = 128 * 1024
_OUTPUT_SEMANTICS_VERSION = (
    "output-v3+strict-json-v3+placeholder-prefix-v1"
    "+choices64+calls256+text64k+tool32k+serialized128k"
)
_MASKABLE_CONTENT = re.compile(r"choices\[(\d+)\]\.message\.content\Z")
_OUTPUT_FINDING_LOCATION = re.compile(
    r"(?:response\.(?:id|model)"
    r"|choices\[\d+\]\.finish_reason"
    r"|choices\[\d+\]\.message\.content"
    r"|choices\[\d+\]\.message\.tool_calls\[\d+\]\."
    r"(?:id|function\.(?:name|arguments)))\Z"
)


class OutputProtectionError(ValueError):
    """Fixed, sanitized standalone output protection failure."""

    def __init__(self, reason: str) -> None:
        if type(reason) is not str or reason not in {
            "missing_policy",
            "invalid_policy",
            "unavailable_policy",
            "cross_team_policy",
            "unsupported_content",
            "output_too_large",
            "pii_found",
        }:
            reason = "invalid_policy"
        self.reason = reason
        super().__init__("Output protection evaluation failed.")


@dataclass(frozen=True, slots=True)
class OutputProtectionIdentity:
    value: str

    def __post_init__(self) -> None:
        if type(self.value) is not str or not re.fullmatch(
            r"output-pii:v1:[a-f0-9]{64}", self.value
        ):
            raise OutputProtectionError("invalid_policy")

    @classmethod
    def derive(cls, policy: PIIProtectionPolicy) -> OutputProtectionIdentity:
        if type(policy) is not PIIProtectionPolicy:
            raise OutputProtectionError("invalid_policy")
        try:
            policy.__post_init__()
        except (TypeError, ValueError):
            raise OutputProtectionError("invalid_policy") from None
        canonical = json.dumps(
            {
                "pii_protection_identity": policy.protection_identity.value,
                "output_semantics": _OUTPUT_SEMANTICS_VERSION,
            },
            ensure_ascii=True,
            separators=(",", ":"),
            sort_keys=True,
        )
        digest = hashlib.sha256(
            canonical.encode("ascii"),
            usedforsecurity=False,
        ).hexdigest()
        return cls(f"output-pii:v1:{digest}")


@dataclass(frozen=True, slots=True)
class _OutputRequestContext:
    response_format_type: Literal["text", "json_object", "json_schema"] | None


def _snapshot_request_context(request: ChatCompletionRequest) -> _OutputRequestContext:
    if type(request) is not ChatCompletionRequest:
        raise OutputProtectionError("unsupported_content")
    try:
        _extract_provider_text(request)
        validated = _copy_validated_request(request)
    except (AttributeError, TypeError, ValueError, RecursionError):
        raise OutputProtectionError("unsupported_content") from None
    if type(validated.stream) is not bool or validated.stream:
        raise OutputProtectionError("unsupported_content") from None
    response_format = validated.response_format
    if response_format is None:
        return _OutputRequestContext(None)
    if type(response_format) is TextResponseFormat and response_format.type == "text":
        return _OutputRequestContext("text")
    if type(response_format) is JSONObjectResponseFormat and response_format.type == "json_object":
        return _OutputRequestContext("json_object")
    if type(response_format) is JSONSchemaResponseFormat and response_format.type == "json_schema":
        return _OutputRequestContext("json_schema")
    raise OutputProtectionError("unsupported_content")


def _strict_json_loads(text: str) -> object:
    def object_without_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
        value: dict[str, object] = {}
        for key, item in pairs:
            if key in value:
                raise OutputProtectionError("unsupported_content")
            value[key] = item
        return value

    def finite_float(value: str) -> float:
        parsed = float(value)
        if not math.isfinite(parsed):
            raise OutputProtectionError("unsupported_content")
        return parsed

    def reject_constant(_value: str) -> None:
        raise OutputProtectionError("unsupported_content")

    try:
        return json.loads(
            text,
            object_pairs_hook=object_without_duplicate_keys,
            parse_float=finite_float,
            parse_constant=reject_constant,
        )
    except OutputProtectionError:
        raise
    except (json.JSONDecodeError, TypeError, ValueError, RecursionError):
        raise OutputProtectionError("unsupported_content") from None


def _looks_structured(text: str) -> bool:
    candidate = text.lstrip()
    return bool(
        candidate
        and (candidate[0] in '{["-0123456789' or candidate in {"NaN", "Infinity", "-Infinity"})
    )


def _preflight_output_text(response: ChatCompletionResponse) -> None:
    if type(response) is not ChatCompletionResponse:
        raise OutputProtectionError("unsupported_content")
    try:
        if type(response.choices) is not list:
            raise OutputProtectionError("unsupported_content")
        if len(response.choices) > MAX_OUTPUT_CHOICES:
            raise OutputProtectionError("output_too_large")
        total_bytes = 0
        tool_bytes = 0
        tool_call_count = 0

        def count_text(text: str, *, tool_text: bool = False) -> None:
            nonlocal total_bytes, tool_bytes
            if type(text) is not str:
                raise OutputProtectionError("unsupported_content")
            remaining = MAX_OUTPUT_TEXT_BYTES - total_bytes
            if tool_text:
                remaining = min(remaining, MAX_OUTPUT_TOOL_TEXT_BYTES - tool_bytes)
            try:
                size = _utf8_size(text, max_bytes=remaining)
            except PIIProtectionError as exc:
                reason = (
                    "output_too_large" if exc.reason == "input_too_large" else "unsupported_content"
                )
                raise OutputProtectionError(reason) from None
            total_bytes += size
            if tool_text:
                tool_bytes += size

        count_text(response.id)
        count_text(response.model)
        for choice in response.choices:
            if choice.finish_reason is not None:
                count_text(choice.finish_reason)
            if choice.message.content is not None:
                count_text(choice.message.content)
            calls = choice.message.tool_calls or ()
            tool_call_count += len(calls)
            if tool_call_count > MAX_OUTPUT_TOOL_CALLS:
                raise OutputProtectionError("output_too_large")
            for call in calls:
                count_text(call.id, tool_text=True)
                count_text(call.function.name, tool_text=True)
                count_text(call.function.arguments, tool_text=True)
    except OutputProtectionError:
        raise
    except (AttributeError, TypeError, RecursionError):
        raise OutputProtectionError("unsupported_content") from None


def _response_payload(response: ChatCompletionResponse) -> dict[str, object]:
    if type(response) is not ChatCompletionResponse:
        raise OutputProtectionError("unsupported_content")
    try:
        _preflight_output_text(response)
        if len(response.choices) > MAX_OUTPUT_CHOICES:
            raise OutputProtectionError("output_too_large")
        tool_call_count = sum(len(choice.message.tool_calls or ()) for choice in response.choices)
        if tool_call_count > MAX_OUTPUT_TOOL_CALLS:
            raise OutputProtectionError("output_too_large")
        copied = ChatCompletionResponse.model_validate(
            response.model_dump(mode="python", by_alias=True)
        )
    except OutputProtectionError:
        raise
    except (AttributeError, TypeError, ValueError, RecursionError):
        raise OutputProtectionError("unsupported_content") from None
    return copied.model_dump(mode="json", by_alias=True)


def _serialize_response(response: ChatCompletionResponse) -> bytes:
    payload = _response_payload(response)
    if len(response.choices) > MAX_OUTPUT_CHOICES:
        raise OutputProtectionError("output_too_large")
    try:
        serialized = _bounded_json_text(
            payload,
            max_bytes=MAX_OUTPUT_SERIALIZED_BYTES,
        )
        return serialized.encode("utf-8")
    except PIIProtectionError as exc:
        reason = "output_too_large" if exc.reason == "input_too_large" else "unsupported_content"
        raise OutputProtectionError(reason) from None
    except UnicodeEncodeError:
        raise OutputProtectionError("unsupported_content") from None


def _json_content_kind(
    text: str,
    request_context: _OutputRequestContext,
) -> bool:
    requires_json = request_context.response_format_type in {"json_object", "json_schema"}
    if not requires_json:
        remaining = text
        contained_placeholder = False
        for placeholder in _PLACEHOLDERS.values():
            if placeholder in remaining:
                contained_placeholder = True
                remaining = remaining.replace(placeholder, "")
        if contained_placeholder:
            if not any(char in remaining for char in '{}[],:"'):
                return False
    try:
        parsed = _strict_json_loads(text)
    except OutputProtectionError:
        if requires_json or _looks_structured(text):
            raise
        return False
    if request_context.response_format_type == "json_object" and type(parsed) is not dict:
        raise OutputProtectionError("unsupported_content")
    return True


def _analyze_response(
    response: ChatCompletionResponse,
    request_context: _OutputRequestContext,
    categories: frozenset[PIICategory],
) -> tuple[tuple[PIIFinding, ...], frozenset[str]]:
    if len(response.choices) > MAX_OUTPUT_CHOICES:
        raise OutputProtectionError("output_too_large")
    _serialize_response(response)

    total_bytes = 0
    tool_bytes = 0
    findings: list[PIIFinding] = []
    maskable_locations: set[str] = set()

    def inspect(
        location: str,
        text: str,
        *,
        maskable: bool = False,
        structured_json: bool = False,
        tool_text: bool = False,
    ) -> None:
        nonlocal total_bytes, tool_bytes
        remaining = MAX_OUTPUT_TEXT_BYTES - total_bytes
        if tool_text:
            remaining = min(remaining, MAX_OUTPUT_TOOL_TEXT_BYTES - tool_bytes)
        try:
            size = _utf8_size(text, max_bytes=remaining)
        except PIIProtectionError as exc:
            reason = (
                "output_too_large" if exc.reason == "input_too_large" else "unsupported_content"
            )
            raise OutputProtectionError(reason) from None
        total_bytes += size
        if tool_text:
            tool_bytes += size
        if maskable:
            maskable_locations.add(location)
        try:
            if structured_json:
                found = _detect_pii_json_text(
                    text,
                    field_location=location,
                    categories=categories,
                    require_valid_json=True,
                )
            elif location.endswith(".function.arguments"):
                _strict_json_loads(text)
                found = _detect_pii_json_text(
                    text,
                    field_location=location,
                    categories=categories,
                    require_valid_json=True,
                )
            else:
                found = detect_pii(
                    text,
                    field_location=location,
                    categories=categories,
                )
        except PIIProtectionError as exc:
            reason = (
                "output_too_large" if exc.reason == "input_too_large" else "unsupported_content"
            )
            raise OutputProtectionError(reason) from None
        findings.extend(found)

    inspect("response.id", response.id)
    inspect("response.model", response.model)
    for choice_index, choice in enumerate(response.choices):
        if choice.finish_reason is not None:
            inspect(f"choices[{choice_index}].finish_reason", choice.finish_reason)
        content = choice.message.content
        if content is not None:
            structured = _json_content_kind(content, request_context)
            content_location = f"choices[{choice_index}].message.content"
            inspect(
                content_location,
                content,
                maskable=not structured,
                structured_json=structured,
            )
        for call_index, call in enumerate(choice.message.tool_calls or ()):
            prefix = f"choices[{choice_index}].message.tool_calls[{call_index}]"
            inspect(f"{prefix}.id", call.id, tool_text=True)
            inspect(f"{prefix}.function.name", call.function.name, tool_text=True)
            inspect(
                f"{prefix}.function.arguments",
                call.function.arguments,
                tool_text=True,
            )
    return (
        tuple(
            sorted(
                _resolve_findings(findings),
                key=lambda item: (
                    item.field_location,
                    item.start,
                    item.end,
                    item.category.value,
                ),
            )
        ),
        frozenset(maskable_locations),
    )


def _protected_response_json(response: ChatCompletionResponse) -> bytes:
    return _serialize_response(response)


@dataclass(frozen=True, slots=True, init=False, repr=False)
class OutputProtectionResult:
    status: Literal["clean", "masked", "rejected", "required_failure"]
    reason: Literal[
        "clean",
        "masked",
        "pii_found",
        "missing_policy",
        "invalid_policy",
        "unavailable_policy",
        "cross_team_policy",
        "unsupported_content",
        "output_too_large",
    ]
    findings: tuple[PIIFinding, ...]
    _protected_response_json: bytes | None = field(repr=False)
    policy: PIIProtectionPolicy | None

    def __init__(
        self,
        status: Literal["clean", "masked", "rejected", "required_failure"],
        reason: Literal[
            "clean",
            "masked",
            "pii_found",
            "missing_policy",
            "invalid_policy",
            "unavailable_policy",
            "cross_team_policy",
            "unsupported_content",
            "output_too_large",
        ],
        findings: tuple[PIIFinding, ...],
        protected_response: ChatCompletionResponse | None,
        policy: PIIProtectionPolicy | None,
        *,
        request: ChatCompletionRequest | None = None,
        _request_context: _OutputRequestContext | None = None,
    ) -> None:
        if type(findings) is not tuple or any(type(item) is not PIIFinding for item in findings):
            raise OutputProtectionError("invalid_policy")
        if policy is not None and type(policy) is not PIIProtectionPolicy:
            raise OutputProtectionError("invalid_policy")
        if policy is not None:
            try:
                policy.__post_init__()
            except (TypeError, ValueError):
                raise OutputProtectionError("invalid_policy") from None
        if protected_response is not None:
            if type(protected_response) is not ChatCompletionResponse:
                raise OutputProtectionError("invalid_policy")
            try:
                owned_json = _protected_response_json(protected_response)
            except OutputProtectionError:
                raise OutputProtectionError("invalid_policy") from None
        else:
            owned_json = None
        object.__setattr__(self, "status", status)
        object.__setattr__(self, "reason", reason)
        object.__setattr__(self, "findings", findings)
        object.__setattr__(self, "_protected_response_json", owned_json)
        object.__setattr__(self, "policy", policy)
        if _request_context is not None and type(_request_context) is not _OutputRequestContext:
            raise OutputProtectionError("invalid_policy")
        request_context = _snapshot_request_context(request) if request is not None else None
        if (
            request_context is not None
            and _request_context is not None
            and request_context != _request_context
        ):
            raise OutputProtectionError("invalid_policy")
        context = request_context if request_context is not None else _request_context
        self.__post_init__(context)

    @property
    def protected_response(self) -> ChatCompletionResponse | None:
        if self._protected_response_json is None:
            return None
        return ChatCompletionResponse.model_validate_json(self._protected_response_json)

    @property
    def protection_identity(self) -> OutputProtectionIdentity | None:
        if self.policy is None:
            return None
        return OutputProtectionIdentity.derive(self.policy)

    def __repr__(self) -> str:
        return (
            f"OutputProtectionResult(status={self.status!r}, reason={self.reason!r}, "
            f"findings={self.findings!r}, protection_identity={self.protection_identity!r})"
        )

    def __post_init__(self, request_context: _OutputRequestContext | None = None) -> None:
        if type(self.status) is not str or self.status not in {
            "clean",
            "masked",
            "rejected",
            "required_failure",
        }:
            raise OutputProtectionError("invalid_policy")
        if type(self.reason) is not str or type(self.findings) is not tuple:
            raise OutputProtectionError("invalid_policy")
        if any(type(item) is not PIIFinding for item in self.findings):
            raise OutputProtectionError("invalid_policy")
        if (
            self._protected_response_json is not None
            and type(self._protected_response_json) is not bytes
        ):
            raise OutputProtectionError("invalid_policy")
        if self.policy is not None and type(self.policy) is not PIIProtectionPolicy:
            raise OutputProtectionError("invalid_policy")
        if self.policy is not None:
            try:
                self.policy.__post_init__()
            except (TypeError, ValueError):
                raise OutputProtectionError("invalid_policy") from None
        ordered = tuple(
            sorted(
                self.findings,
                key=lambda item: (
                    item.field_location,
                    item.start,
                    item.end,
                    item.category.value,
                ),
            )
        )
        if ordered != self.findings:
            raise OutputProtectionError("invalid_policy")
        previous_end: dict[str, int] = {}
        for finding in self.findings:
            if not _OUTPUT_FINDING_LOCATION.fullmatch(finding.field_location):
                raise OutputProtectionError("invalid_policy")
            if self.policy is not None and finding.category not in self.policy.categories:
                raise OutputProtectionError("invalid_policy")
            if finding.start < previous_end.get(finding.field_location, 0):
                raise OutputProtectionError("invalid_policy")
            previous_end[finding.field_location] = finding.end

        if self.status in {"clean", "masked"}:
            protected = self.protected_response
            if (
                protected is None
                or self.policy is None
                or request_context is None
                or self.reason != self.status
            ):
                raise OutputProtectionError("invalid_policy")
            try:
                remaining, maskable_locations = _analyze_response(
                    protected,
                    request_context,
                    self.policy.categories,
                )
            except OutputProtectionError:
                raise OutputProtectionError("invalid_policy") from None
            if self.status == "clean":
                if self.findings or remaining:
                    raise OutputProtectionError("invalid_policy")
                return
            if (
                self.policy.mode is not PIIProtectionMode.MASK
                or not self.findings
                or remaining
                or any(item.field_location not in maskable_locations for item in self.findings)
            ):
                raise OutputProtectionError("invalid_policy")
            required: dict[tuple[int, PIICategory], int] = {}
            for finding in self.findings:
                match = _MASKABLE_CONTENT.fullmatch(finding.field_location)
                if match is None:
                    raise OutputProtectionError("invalid_policy")
                key = (int(match.group(1)), finding.category)
                required[key] = required.get(key, 0) + 1
            for (choice_index, category), count in required.items():
                if choice_index >= len(protected.choices):
                    raise OutputProtectionError("invalid_policy")
                content = protected.choices[choice_index].message.content
                if type(content) is not str or content.count(_PLACEHOLDERS[category]) < count:
                    raise OutputProtectionError("invalid_policy")
            return

        if self.status == "rejected":
            if (
                self._protected_response_json is not None
                or self.policy is None
                or not self.findings
                or self.reason != "pii_found"
            ):
                raise OutputProtectionError("invalid_policy")
            return

        if (
            self._protected_response_json is not None
            or self.findings
            or self.reason
            not in {
                "missing_policy",
                "invalid_policy",
                "unavailable_policy",
                "cross_team_policy",
                "unsupported_content",
                "output_too_large",
            }
        ):
            raise OutputProtectionError("invalid_policy")


def _required_failure(
    reason: str,
    policy: PIIProtectionPolicy | None = None,
) -> OutputProtectionResult:
    return OutputProtectionResult("required_failure", reason, (), None, policy)


async def protect_response(
    *,
    team: AuthenticatedTeam,
    request: ChatCompletionRequest,
    response: ChatCompletionResponse,
    resolver: PIIProtectionPolicyResolver,
) -> OutputProtectionResult:
    if type(team) is not AuthenticatedTeam:
        return _required_failure("invalid_policy")
    try:
        request_context = _snapshot_request_context(request)
        response_snapshot = ChatCompletionResponse.model_validate(_response_payload(response))
        _serialize_response(response_snapshot)
    except OutputProtectionError as exc:
        return _required_failure(exc.reason)
    except (AttributeError, TypeError, ValueError, RecursionError):
        return _required_failure("unsupported_content")

    try:
        policy = await resolver.resolve(team.team_id)
    except asyncio.CancelledError:
        raise
    except PIIProtectionError as exc:
        reason = exc.reason
        if reason not in {
            "missing_policy",
            "invalid_policy",
            "unavailable_policy",
            "cross_team_policy",
        }:
            reason = "invalid_policy"
        return _required_failure(reason)
    except Exception:
        return _required_failure("unavailable_policy")
    if policy is None:
        return _required_failure("missing_policy")
    if type(policy) is not PIIProtectionPolicy:
        return _required_failure("invalid_policy")
    try:
        policy.__post_init__()
    except (AttributeError, TypeError, ValueError):
        return _required_failure("invalid_policy")
    if policy.team_id != team.team_id:
        return _required_failure("cross_team_policy")

    try:
        findings, maskable_locations = _analyze_response(
            response_snapshot,
            request_context,
            policy.categories,
        )
    except OutputProtectionError as exc:
        return _required_failure(exc.reason, policy)
    if not findings:
        return OutputProtectionResult(
            "clean",
            "clean",
            (),
            response_snapshot,
            policy,
            _request_context=request_context,
        )
    if policy.mode is PIIProtectionMode.REJECT:
        return OutputProtectionResult("rejected", "pii_found", findings, None, policy)
    if any(item.field_location not in maskable_locations for item in findings):
        return OutputProtectionResult(
            "rejected",
            "pii_found",
            findings,
            None,
            policy,
        )

    grouped: dict[str, list[PIIFinding]] = {}
    for finding in findings:
        grouped.setdefault(finding.field_location, []).append(finding)
    payload = _response_payload(response_snapshot)
    for location, field_findings in grouped.items():
        match = _MASKABLE_CONTENT.fullmatch(location)
        if match is None:
            return _required_failure("invalid_policy", policy)
        choice_index = int(match.group(1))
        content = response_snapshot.choices[choice_index].message.content
        if type(content) is not str:
            return _required_failure("unsupported_content", policy)
        payload["choices"][choice_index]["message"]["content"] = _masked_text(
            content,
            tuple(field_findings),
        )
    try:
        protected = ChatCompletionResponse.model_validate(payload)
        remaining, _ = _analyze_response(protected, request_context, policy.categories)
        if remaining:
            return _required_failure("invalid_policy", policy)
        return OutputProtectionResult(
            "masked",
            "masked",
            findings,
            protected,
            policy,
            _request_context=request_context,
        )
    except OutputProtectionError as exc:
        return _required_failure(exc.reason, policy)
    except (TypeError, ValueError):
        return _required_failure("unsupported_content", policy)
