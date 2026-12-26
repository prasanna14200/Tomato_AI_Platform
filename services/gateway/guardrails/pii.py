"""Standalone deterministic PII detection and protection contracts."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import Literal, Protocol, runtime_checkable

from services.gateway.api.schemas import ChatCompletionRequest, JSONSchemaResponseFormat
from services.gateway.auth.models import AuthenticatedTeam, validate_identifier

MAX_REQUEST_TEXT_BYTES = 64 * 1024
MAX_REQUEST_MESSAGES = 256
MAX_TOOL_TEXT_BYTES = 64 * 1024
_PII_SEMANTICS_VERSION = "detector-v1+mask-v1"


def _policy_identity_value(
    *,
    team_id: str,
    mode: PIIProtectionMode,
    source_version: int,
    categories: frozenset[PIICategory],
) -> str:
    canonical = json.dumps(
        {
            "team": team_id,
            "source_version": source_version,
            "semantics_version": _PII_SEMANTICS_VERSION,
            "mode": mode.value,
            "categories": sorted(item.value for item in categories),
        },
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    digest = hashlib.sha256(
        canonical.encode("utf-8"),
        usedforsecurity=False,
    ).hexdigest()
    return f"pii:v1:{digest}"


class PIICategory(StrEnum):
    EMAIL = "email"
    PHONE = "phone"
    PAYMENT_CARD = "payment_card"
    AADHAAR = "aadhaar"


class PIIProtectionMode(StrEnum):
    MASK = "MASK"
    REJECT = "REJECT"


class PIIProtectionError(ValueError):
    def __init__(self, reason: str) -> None:
        if type(reason) is not str or reason not in {
            "missing_policy",
            "invalid_policy",
            "unavailable_policy",
            "cross_team_policy",
            "unsupported_content",
            "input_too_large",
            "unsafe_structured_content",
        }:
            reason = "invalid_policy"
        self.reason = reason
        super().__init__("PII protection evaluation failed.")


@dataclass(frozen=True, slots=True)
class PIIFinding:
    category: PIICategory
    start: int
    end: int
    field_location: str
    source_length: int

    def __post_init__(self) -> None:
        if type(self.category) is not PIICategory:
            raise PIIProtectionError("invalid_policy")
        if type(self.start) is not int or type(self.end) is not int:
            raise PIIProtectionError("invalid_policy")
        if type(self.source_length) is not int:
            raise PIIProtectionError("invalid_policy")
        if self.start < 0 or self.end <= self.start:
            raise PIIProtectionError("invalid_policy")
        if self.source_length < self.end:
            raise PIIProtectionError("invalid_policy")
        if (
            type(self.field_location) is not str
            or len(self.field_location) > 200
            or not _FIELD_LOCATION.fullmatch(self.field_location)
        ):
            raise ValueError("invalid PII field location")


@dataclass(frozen=True, slots=True)
class PIIProtectionIdentity:
    value: str

    def __post_init__(self) -> None:
        if type(self.value) is not str or not re.fullmatch(r"pii:v1:[a-f0-9]{64}", self.value):
            raise ValueError("invalid PII protection identity")


@dataclass(frozen=True, slots=True)
class PIIProtectionPolicy:
    team_id: str
    mode: PIIProtectionMode
    source_version: int
    categories: frozenset[PIICategory]
    protection_identity: PIIProtectionIdentity

    def __post_init__(self) -> None:
        if type(self.team_id) is not str:
            raise ValueError("invalid PII team identity")
        try:
            validate_identifier(self.team_id)
        except ValueError:
            raise ValueError("invalid PII team identity") from None
        if type(self.mode) is not PIIProtectionMode:
            raise ValueError("invalid PII protection mode")
        if type(self.source_version) is not int or self.source_version != 1:
            raise ValueError("invalid PII protection source version")
        if type(self.categories) is not frozenset:
            raise ValueError("invalid PII category set")
        if not self.categories or any(type(item) is not PIICategory for item in self.categories):
            raise ValueError("invalid PII category set")
        if type(self.protection_identity) is not PIIProtectionIdentity:
            raise ValueError("invalid PII protection identity")
        expected = _policy_identity_value(
            team_id=self.team_id,
            mode=self.mode,
            source_version=self.source_version,
            categories=self.categories,
        )
        if self.protection_identity.value != expected:
            raise ValueError("invalid PII protection identity")
        object.__setattr__(self, "categories", frozenset(self.categories))

    @classmethod
    def create(
        cls,
        *,
        team_id: str,
        mode: PIIProtectionMode,
        source_version: int = 1,
        categories: frozenset[PIICategory] | set[PIICategory] | tuple[PIICategory, ...] = (
            PIICategory.EMAIL,
            PIICategory.PHONE,
            PIICategory.PAYMENT_CARD,
            PIICategory.AADHAAR,
        ),
    ) -> PIIProtectionPolicy:
        if type(team_id) is not str:
            raise ValueError("invalid PII team identity")
        try:
            validate_identifier(team_id)
        except ValueError:
            raise ValueError("invalid PII team identity") from None
        if type(mode) is not PIIProtectionMode:
            raise ValueError("invalid PII protection mode")
        if type(source_version) is not int or source_version != 1:
            raise ValueError("invalid PII protection source version")
        if type(categories) not in (frozenset, set, tuple):
            raise ValueError("invalid PII category set")
        category_set = frozenset(categories)
        if not category_set or any(type(item) is not PIICategory for item in category_set):
            raise ValueError("invalid PII category set")
        return cls(
            team_id,
            mode,
            source_version,
            category_set,
            PIIProtectionIdentity(
                _policy_identity_value(
                    team_id=team_id,
                    mode=mode,
                    source_version=source_version,
                    categories=category_set,
                )
            ),
        )


@dataclass(frozen=True, slots=True, init=False, repr=False)
class PIIProtectionResult:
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
        "input_too_large",
        "unsafe_structured_content",
    ]
    findings: tuple[PIIFinding, ...]
    _protected_request_json: bytes | None = field(repr=False)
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
            "input_too_large",
            "unsafe_structured_content",
        ],
        findings: tuple[PIIFinding, ...],
        protected_request: ChatCompletionRequest | None,
        policy: PIIProtectionPolicy | None,
    ) -> None:
        if protected_request is not None and type(protected_request) is not ChatCompletionRequest:
            raise PIIProtectionError("invalid_policy")
        try:
            if protected_request is None:
                owned_request_json = None
            else:
                _extract_provider_text(protected_request)
                copied = _copy_validated_request(protected_request)
                owned_request_json = copied.model_dump_json(by_alias=True).encode("utf-8")
        except (PIIProtectionError, TypeError, ValueError, UnicodeError):
            raise PIIProtectionError("invalid_policy") from None
        object.__setattr__(self, "status", status)
        object.__setattr__(self, "reason", reason)
        object.__setattr__(self, "findings", findings)
        object.__setattr__(self, "_protected_request_json", owned_request_json)
        object.__setattr__(self, "policy", policy)
        self.__post_init__()

    @property
    def protected_request(self) -> ChatCompletionRequest | None:
        if self._protected_request_json is None:
            return None
        return ChatCompletionRequest.model_validate_json(self._protected_request_json)

    @property
    def policy_identity(self) -> PIIProtectionIdentity | None:
        return None if self.policy is None else self.policy.protection_identity

    def __repr__(self) -> str:
        return (
            f"PIIProtectionResult(status={self.status!r}, reason={self.reason!r}, "
            f"findings={self.findings!r}, policy_identity={self.policy_identity!r})"
        )

    def __post_init__(self) -> None:
        if type(self.status) is not str or self.status not in {
            "clean",
            "masked",
            "rejected",
            "required_failure",
        }:
            raise PIIProtectionError("invalid_policy")
        if type(self.reason) is not str:
            raise PIIProtectionError("invalid_policy")
        if type(self.findings) is not tuple:
            raise PIIProtectionError("invalid_policy")
        if any(type(item) is not PIIFinding for item in self.findings):
            raise PIIProtectionError("invalid_policy")
        if (
            self._protected_request_json is not None
            and type(self._protected_request_json) is not bytes
        ):
            raise PIIProtectionError("invalid_policy")
        if self.policy is not None and type(self.policy) is not PIIProtectionPolicy:
            raise PIIProtectionError("invalid_policy")
        if self.policy is not None:
            try:
                self.policy.__post_init__()
            except (TypeError, ValueError):
                raise PIIProtectionError("invalid_policy") from None
        if self.status in {"clean", "masked", "rejected"} and self.policy is None:
            raise PIIProtectionError("invalid_policy")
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
            raise PIIProtectionError("invalid_policy")
        previous_end: dict[str, int] = {}
        for finding in self.findings:
            if self.policy is not None and finding.category not in self.policy.categories:
                raise PIIProtectionError("invalid_policy")
            if finding.start < previous_end.get(finding.field_location, 0):
                raise PIIProtectionError("invalid_policy")
            previous_end[finding.field_location] = finding.end
        if self.status == "masked":
            protected_request = self.protected_request
            if (
                protected_request is None
                or self.reason != "masked"
                or not self.findings
                or self.policy is None
                or self.policy.mode is not PIIProtectionMode.MASK
            ):
                raise PIIProtectionError("invalid_policy")
            if any(not _is_maskable_location(item.field_location) for item in self.findings):
                raise PIIProtectionError("invalid_policy")
            required_placeholders: dict[tuple[int, PIICategory], int] = {}
            for finding in self.findings:
                match = re.fullmatch(r"messages\[(\d+)\]\.content", finding.field_location)
                if match is None:
                    raise PIIProtectionError("invalid_policy")
                index = int(match.group(1))
                content = protected_request.messages[index].content
                if type(content) is not str:
                    raise PIIProtectionError("invalid_policy")
                key = (index, finding.category)
                required_placeholders[key] = required_placeholders.get(key, 0) + 1
            for (index, category), count in required_placeholders.items():
                placeholder = _PLACEHOLDERS[category]
                if protected_request.messages[index].content.count(placeholder) < count:
                    raise PIIProtectionError("invalid_policy")
            try:
                remaining, _ = _analyze_request(protected_request, self.policy.categories)
            except PIIProtectionError:
                raise PIIProtectionError("invalid_policy") from None
            if remaining:
                raise PIIProtectionError("invalid_policy")
        elif self.status == "clean":
            protected_request = self.protected_request
            if (
                self.findings
                or protected_request is None
                or self.reason != "clean"
                or self.policy is None
            ):
                raise PIIProtectionError("invalid_policy")
            try:
                remaining, _ = _analyze_request(protected_request, self.policy.categories)
            except PIIProtectionError:
                raise PIIProtectionError("invalid_policy") from None
            if remaining:
                raise PIIProtectionError("invalid_policy")
        elif self.status == "rejected":
            if (
                self._protected_request_json is not None
                or self.reason != "pii_found"
                or not self.findings
                or self.policy is None
            ):
                raise PIIProtectionError("invalid_policy")
        elif self.status == "required_failure":
            if (
                self._protected_request_json is not None
                or self.findings
                or self.reason
                not in {
                    "missing_policy",
                    "invalid_policy",
                    "unavailable_policy",
                    "cross_team_policy",
                    "unsupported_content",
                    "input_too_large",
                    "unsafe_structured_content",
                }
            ):
                raise PIIProtectionError("invalid_policy")


_EMAIL = re.compile(
    r"(?<![A-Za-z0-9.!#$%&'*+/=?^_`{|}~-])"
    r"[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+"
    r"@[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?"
    r"(?:\.[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?)+"
    r"(?![A-Za-z0-9-])",
    re.ASCII,
)
_PHONE = re.compile(
    r"(?<!\d)(?:"
    r"\+91[\s-]?[6-9]\d{9}"
    r"|91[\s-]?[6-9]\d{9}"
    r"|0[6-9]\d{9}"
    r"|[6-9]\d{9}"
    r"|(?:\+[1-9]\d{0,2})[\s-]?\d{6,12}"
    r")(?!\d)",
    re.ASCII,
)
_CARD = re.compile(r"(?<!\d)(?:\d[ -]?){12,18}\d(?!\d)", re.ASCII)
_AADHAAR = re.compile(r"(?<!\d)[2-9]\d{11}(?!\d)", re.ASCII)
_FIELD_LOCATION = re.compile(
    r"(?:"
    r"messages\[\d+\]\.(?:content|tool_call_id)"
    r"|messages\[\d+\]\.tool_calls\[\d+\]\."
    r"(?:id|function\.(?:name|arguments))"
    r"|tools\[\d+\]\.function\.(?:name|description|parameters)"
    r"|tool_choice\.function\.name"
    r"|response_format"
    r"|request\.model"
    r"|response\.(?:id|model)"
    r"|choices\[\d+\]\.finish_reason"
    r"|choices\[\d+\]\.message\.content"
    r"|choices\[\d+\]\.message\.tool_calls\[\d+\]\."
    r"(?:id|function\.(?:name|arguments))"
    r")\Z"
)


def _luhn_valid(value: str) -> bool:
    digits = [int(char) for char in value if char.isdigit()]
    if len(digits) not in range(13, 20):
        return False
    total = 0
    parity = len(digits) % 2
    for index, digit in enumerate(digits):
        if index % 2 == parity:
            digit *= 2
            if digit > 9:
                digit -= 9
        total += digit
    return total % 10 == 0


_VERHOEFF_MULTIPLICATION = (
    (0, 1, 2, 3, 4, 5, 6, 7, 8, 9),
    (1, 2, 3, 4, 0, 6, 7, 8, 9, 5),
    (2, 3, 4, 0, 1, 7, 8, 9, 5, 6),
    (3, 4, 0, 1, 2, 8, 9, 5, 6, 7),
    (4, 0, 1, 2, 3, 9, 5, 6, 7, 8),
    (5, 9, 8, 7, 6, 0, 1, 2, 3, 4),
    (6, 5, 9, 8, 7, 1, 2, 0, 4, 3),
    (7, 6, 5, 9, 8, 2, 3, 4, 0, 1),
    (8, 7, 6, 5, 9, 3, 4, 0, 1, 2),
    (9, 8, 7, 6, 5, 4, 3, 0, 1, 2),
)
_VERHOEFF_PERMUTATION = (
    (0, 1, 2, 3, 4, 5, 6, 7, 8, 9),
    (1, 5, 7, 6, 2, 8, 3, 0, 9, 4),
    (5, 8, 0, 3, 7, 9, 6, 1, 4, 2),
    (8, 9, 1, 6, 0, 4, 3, 5, 2, 7),
    (9, 4, 5, 3, 1, 2, 6, 8, 7, 0),
    (4, 2, 8, 6, 5, 7, 3, 9, 0, 1),
    (2, 7, 9, 3, 8, 0, 6, 4, 1, 5),
    (7, 0, 4, 6, 9, 1, 3, 2, 5, 8),
)


def _verhoeff_valid(value: str) -> bool:
    if len(value) != 12 or not value.isdigit() or value[0] not in "23456789":
        return False
    checksum = 0
    for index, char in enumerate(reversed(value)):
        digit = int(char)
        permutation = _VERHOEFF_PERMUTATION[index % 8][digit]
        checksum = _VERHOEFF_MULTIPLICATION[checksum][permutation]
    return checksum == 0


def _resolve_findings(findings: list[PIIFinding]) -> tuple[PIIFinding, ...]:
    priority = {
        PIICategory.EMAIL: 0,
        PIICategory.PAYMENT_CARD: 1,
        PIICategory.AADHAAR: 2,
        PIICategory.PHONE: 3,
    }
    by_location: dict[str, list[PIIFinding]] = {}
    for finding in findings:
        by_location.setdefault(finding.field_location, []).append(finding)

    result: list[PIIFinding] = []

    def append_component(
        start: int,
        end: int,
        location: str,
        source_length: int,
        categories: list[PIICategory],
    ) -> None:
        if not categories:
            return
        category = min(categories, key=priority.__getitem__)
        result.append(PIIFinding(category, start, end, location, source_length))

    for location, located in sorted(by_location.items()):
        ordered = sorted(
            located,
            key=lambda item: (item.start, -item.end, priority[item.category]),
        )
        start = end = source_length = 0
        categories: list[PIICategory] = []

        for finding in ordered:
            if categories and finding.source_length != source_length:
                raise PIIProtectionError("invalid_policy")
            if not categories or finding.start >= end:
                append_component(start, end, location, source_length, categories)
                start = finding.start
                end = finding.end
                source_length = finding.source_length
                categories = [finding.category]
                continue
            end = max(end, finding.end)
            categories.append(finding.category)
        append_component(start, end, location, source_length, categories)
    return tuple(sorted(result, key=lambda item: (item.field_location, item.start, item.end)))


def _is_maskable_location(location: str) -> bool:
    return re.fullmatch(r"messages\[\d+\]\.content", location) is not None


def _utf8_size(text: str, *, max_bytes: int) -> int:
    if max_bytes < 0:
        raise PIIProtectionError("input_too_large")
    size = 0
    try:
        for offset in range(0, len(text), 4096):
            size += len(text[offset : offset + 4096].encode("utf-8"))
            if size > max_bytes:
                raise PIIProtectionError("input_too_large")
    except UnicodeEncodeError:
        raise PIIProtectionError("unsupported_content") from None
    return size


def detect_pii(
    text: object,
    *,
    field_location: str,
    categories: frozenset[PIICategory] | None = None,
) -> tuple[PIIFinding, ...]:
    if type(text) is not str:
        raise PIIProtectionError("unsupported_content")
    if (
        type(field_location) is not str
        or len(field_location) > 200
        or not _FIELD_LOCATION.fullmatch(field_location)
    ):
        raise PIIProtectionError("invalid_policy")
    _utf8_size(text, max_bytes=MAX_REQUEST_TEXT_BYTES)
    selected = frozenset(PIICategory) if categories is None else categories
    if (
        type(selected) is not frozenset
        or not selected
        or any(type(item) is not PIICategory for item in selected)
    ):
        raise PIIProtectionError("invalid_policy")

    findings: list[PIIFinding] = []
    if PIICategory.EMAIL in selected:
        for match in _EMAIL.finditer(text):
            findings.append(
                PIIFinding(PIICategory.EMAIL, match.start(), match.end(), field_location, len(text))
            )
    if PIICategory.PHONE in selected:
        for match in _PHONE.finditer(text):
            findings.append(
                PIIFinding(PIICategory.PHONE, match.start(), match.end(), field_location, len(text))
            )
    if PIICategory.PAYMENT_CARD in selected:
        for match in _CARD.finditer(text):
            compact = re.sub(r"[ -]", "", match.group(0))
            if _luhn_valid(compact):
                findings.append(
                    PIIFinding(
                        PIICategory.PAYMENT_CARD,
                        match.start(),
                        match.end(),
                        field_location,
                        len(text),
                    )
                )
    if PIICategory.AADHAAR in selected:
        for match in _AADHAAR.finditer(text):
            if _verhoeff_valid(match.group(0)):
                findings.append(
                    PIIFinding(
                        PIICategory.AADHAAR,
                        match.start(),
                        match.end(),
                        field_location,
                        len(text),
                    )
                )
    return _resolve_findings(findings)


@runtime_checkable
class PIIProtectionPolicyResolver(Protocol):
    async def resolve(self, team_id: str) -> PIIProtectionPolicy | None: ...


class StaticPIIProtectionPolicyResolver:
    def __init__(self, policies: Mapping[str, PIIProtectionPolicy | None]) -> None:
        if not isinstance(policies, Mapping):
            raise PIIProtectionError("invalid_policy")
        snapshot = {}
        for team_id, policy in policies.items():
            try:
                validate_identifier(team_id)
            except ValueError:
                raise PIIProtectionError("invalid_policy") from None
            if policy is not None and type(policy) is not PIIProtectionPolicy:
                raise PIIProtectionError("invalid_policy")
            if policy is not None and policy.team_id != team_id:
                raise PIIProtectionError("cross_team_policy")
            snapshot[team_id] = policy
        self._policies = MappingProxyType(snapshot)

    async def resolve(self, team_id: str) -> PIIProtectionPolicy | None:
        try:
            validate_identifier(team_id)
        except ValueError:
            raise PIIProtectionError("invalid_policy") from None
        policy = self._policies.get(team_id)
        if policy is not None and policy.team_id != team_id:
            raise PIIProtectionError("cross_team_policy")
        return policy


_PLACEHOLDERS = {
    PIICategory.EMAIL: "[EMAIL_REDACTED]",
    PIICategory.PHONE: "[PHONE_REDACTED]",
    PIICategory.PAYMENT_CARD: "[PAYMENT_CARD_REDACTED]",
    PIICategory.AADHAAR: "[AADHAAR_REDACTED]",
}


def _masked_text(text: str, findings: tuple[PIIFinding, ...]) -> str:
    pieces = []
    cursor = 0
    for finding in findings:
        if finding.start < cursor or finding.source_length != len(text) or finding.end > len(text):
            raise PIIProtectionError("invalid_policy")
        pieces.append(text[cursor : finding.start])
        pieces.append(_PLACEHOLDERS[finding.category])
        cursor = finding.end
    pieces.append(text[cursor:])
    return "".join(pieces)


def _bounded_json_text(value: object, *, max_bytes: int) -> str:
    if max_bytes < 0:
        raise PIIProtectionError("input_too_large")
    pending = [value]
    visited_containers: set[int] = set()
    visited_nodes = 0
    raw_string_bytes = 0
    while pending:
        item = pending.pop()
        visited_nodes += 1
        if visited_nodes > max_bytes:
            raise PIIProtectionError("input_too_large")
        if type(item) is str:
            raw_string_bytes += _utf8_size(
                item,
                max_bytes=max_bytes - raw_string_bytes,
            )
        elif type(item) is dict or type(item) is list or type(item) is tuple:
            identity = id(item)
            if identity in visited_containers:
                continue
            visited_containers.add(identity)
            if len(item) > max_bytes:
                raise PIIProtectionError("input_too_large")
            if type(item) is dict:
                for key, nested in item.items():
                    pending.append(key)
                    pending.append(nested)
            else:
                pending.extend(item)

    encoder = json.JSONEncoder(
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    chunks: list[str] = []
    size = 0
    try:
        for chunk in encoder.iterencode(value):
            size += len(chunk.encode("utf-8"))
            if size > max_bytes:
                raise PIIProtectionError("input_too_large")
            chunks.append(chunk)
    except PIIProtectionError:
        raise
    except (TypeError, ValueError, UnicodeError, RecursionError):
        raise PIIProtectionError("unsupported_content") from None
    return "".join(chunks)


def _extract_provider_text(
    request: ChatCompletionRequest,
) -> tuple[tuple[str, str, bool], ...]:
    if type(request) is not ChatCompletionRequest:
        raise PIIProtectionError("unsupported_content")
    if len(request.messages) > MAX_REQUEST_MESSAGES:
        raise PIIProtectionError("input_too_large")

    fields: list[tuple[str, str, bool]] = []
    total = 0
    tool_total = 0

    def append_field(
        location: str,
        text: str,
        *,
        maskable: bool = False,
        tool_text: bool = False,
    ) -> None:
        nonlocal total, tool_total
        size = _utf8_size(text, max_bytes=MAX_REQUEST_TEXT_BYTES - total)
        total += size
        if tool_text:
            tool_total += size
            if tool_total > MAX_TOOL_TEXT_BYTES:
                raise PIIProtectionError("input_too_large")
        fields.append((location, text, maskable))

    append_field("request.model", request.model)
    for index, message in enumerate(request.messages):
        location = f"messages[{index}].content"
        if type(message.content) is str:
            append_field(
                location,
                message.content,
                maskable=True,
                tool_text=message.role == "tool",
            )
        elif message.content is not None:
            raise PIIProtectionError("unsupported_content")

        if message.tool_call_id is not None:
            append_field(
                f"messages[{index}].tool_call_id",
                message.tool_call_id,
                tool_text=True,
            )
        if message.tool_calls is not None:
            for call_index, call in enumerate(message.tool_calls):
                prefix = f"messages[{index}].tool_calls[{call_index}]"
                append_field(f"{prefix}.id", call.id, tool_text=True)
                append_field(
                    f"{prefix}.function.name",
                    call.function.name,
                    tool_text=True,
                )
                append_field(
                    f"{prefix}.function.arguments",
                    call.function.arguments,
                    tool_text=True,
                )

    if request.tool_choice is not None and not isinstance(request.tool_choice, str):
        append_field(
            "tool_choice.function.name",
            request.tool_choice.function.name,
            tool_text=True,
        )

    if request.tools is not None:
        for tool_index, tool in enumerate(request.tools):
            prefix = f"tools[{tool_index}].function"
            append_field(f"{prefix}.name", tool.function.name, tool_text=True)
            if tool.function.description is not None:
                append_field(
                    f"{prefix}.description",
                    tool.function.description,
                    tool_text=True,
                )
            if tool.function.parameters is not None:
                serialized = _bounded_json_text(
                    tool.function.parameters,
                    max_bytes=MAX_REQUEST_TEXT_BYTES - total,
                )
                append_field(f"{prefix}.parameters", serialized, tool_text=True)

    if request.response_format is not None:
        response_format = request.response_format
        if type(response_format) is JSONSchemaResponseFormat:
            response_format_value = {
                "type": response_format.type,
                "json_schema": {
                    "name": response_format.json_schema.name,
                    "schema": response_format.json_schema.schema_,
                },
            }
            if response_format.json_schema.strict is not None:
                response_format_value["json_schema"]["strict"] = response_format.json_schema.strict
        else:
            response_format_value = response_format.model_dump(
                mode="json",
                by_alias=True,
                exclude_none=True,
                exclude_unset=True,
            )
        serialized = _bounded_json_text(
            response_format_value,
            max_bytes=MAX_REQUEST_TEXT_BYTES - total,
        )
        append_field("response_format", serialized)

    return tuple(fields)


def _copy_validated_request(request: ChatCompletionRequest) -> ChatCompletionRequest:
    if type(request) is not ChatCompletionRequest:
        raise PIIProtectionError("unsupported_content")
    try:
        return ChatCompletionRequest.model_validate(
            request.model_dump(mode="python", by_alias=True)
        )
    except (TypeError, ValueError):
        raise PIIProtectionError("unsupported_content") from None


def _detect_pii_json_text(
    text: str,
    *,
    field_location: str,
    categories: frozenset[PIICategory],
    require_valid_json: bool = False,
) -> tuple[PIIFinding, ...]:
    findings = list(detect_pii(text, field_location=field_location, categories=categories))
    try:
        decoded = json.loads(text)
    except json.JSONDecodeError:
        if require_valid_json:
            raise PIIProtectionError("unsupported_content") from None
        return tuple(findings)
    except RecursionError:
        raise PIIProtectionError("unsupported_content") from None

    decoded_text = _bounded_json_text(
        decoded,
        max_bytes=MAX_REQUEST_TEXT_BYTES,
    )
    decoded_findings = detect_pii(
        decoded_text,
        field_location=field_location,
        categories=categories,
    )
    for category in sorted(
        {item.category for item in decoded_findings},
        key=lambda item: item.value,
    ):
        if text:
            findings.append(PIIFinding(category, 0, len(text), field_location, len(text)))
    return _resolve_findings(findings)


def _analyze_request(
    request: ChatCompletionRequest,
    categories: frozenset[PIICategory],
) -> tuple[tuple[PIIFinding, ...], frozenset[str]]:
    fields = _extract_provider_text(request)
    findings: list[PIIFinding] = []
    maskable_locations = set()
    for location, text, maskable in fields:
        if maskable:
            maskable_locations.add(location)
        if location.endswith(".function.arguments"):
            field_findings = _detect_pii_json_text(
                text,
                field_location=location,
                categories=categories,
            )
        else:
            field_findings = detect_pii(
                text,
                field_location=location,
                categories=categories,
            )
        findings.extend(field_findings)
    return (
        tuple(
            sorted(
                findings,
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


async def protect_request(
    *,
    team: AuthenticatedTeam,
    request: ChatCompletionRequest,
    resolver: PIIProtectionPolicyResolver,
) -> PIIProtectionResult:
    if type(team) is not AuthenticatedTeam:
        return PIIProtectionResult(
            "required_failure",
            "invalid_policy",
            (),
            None,
            None,
        )
    if type(request) is not ChatCompletionRequest:
        return PIIProtectionResult(
            "required_failure",
            "unsupported_content",
            (),
            None,
            None,
        )
    import asyncio

    try:
        policy = await resolver.resolve(team.team_id)
    except asyncio.CancelledError:
        raise
    except Exception:
        return PIIProtectionResult(
            "required_failure",
            "unavailable_policy",
            (),
            None,
            None,
        )
    if policy is None:
        return PIIProtectionResult(
            "required_failure",
            "missing_policy",
            (),
            None,
            None,
        )
    if type(policy) is not PIIProtectionPolicy:
        return PIIProtectionResult(
            "required_failure",
            "invalid_policy",
            (),
            None,
            None,
        )
    try:
        policy.__post_init__()
    except (TypeError, ValueError):
        return PIIProtectionResult(
            "required_failure",
            "invalid_policy",
            (),
            None,
            None,
        )
    if policy.team_id != team.team_id:
        return PIIProtectionResult(
            "required_failure",
            "cross_team_policy",
            (),
            None,
            None,
        )

    try:
        findings, maskable_locations = _analyze_request(request, policy.categories)
        structured_findings = [
            finding for finding in findings if finding.field_location not in maskable_locations
        ]
        if structured_findings:
            return PIIProtectionResult(
                "rejected",
                "pii_found",
                findings,
                None,
                policy,
            )

        if not findings:
            return PIIProtectionResult(
                "clean",
                "clean",
                (),
                _copy_validated_request(request),
                policy,
            )

        if policy.mode is PIIProtectionMode.REJECT:
            return PIIProtectionResult(
                "rejected",
                "pii_found",
                findings,
                None,
                policy,
            )

        protected = _copy_validated_request(request)
        for message_index, message in enumerate(protected.messages):
            location = f"messages[{message_index}].content"
            message_findings = tuple(
                finding for finding in findings if finding.field_location == location
            )
            if message.content is not None and message_findings:
                object.__setattr__(
                    message,
                    "content",
                    _masked_text(message.content, message_findings),
                )

        protected = _copy_validated_request(protected)
        remaining, _ = _analyze_request(protected, policy.categories)
        if remaining:
            return PIIProtectionResult(
                "required_failure",
                "unsafe_structured_content",
                (),
                None,
                policy,
            )
        return PIIProtectionResult(
            "masked",
            "masked",
            findings,
            protected,
            policy,
        )
    except PIIProtectionError as exc:
        return PIIProtectionResult(
            "required_failure",
            exc.reason,
            (),
            None,
            policy,
        )
    except (TypeError, ValueError):
        return PIIProtectionResult(
            "required_failure",
            "unsupported_content",
            (),
            None,
            policy,
        )
