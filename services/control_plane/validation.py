"""Strict validation, canonical serialization, and bounded JSON parsing helpers."""

from __future__ import annotations

import json
import math
import re
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

from services.gateway.auth.models import validate_identifier
from services.gateway.chat.resolver import ResolvedTarget

from .errors import ControlPlaneError

DEFAULT_MAX_CONFIG_BYTES = 65_536
MAX_CONFIG_FILE_BYTES = 1_048_576
DEFAULT_MAX_JSON_DEPTH = 32
MAX_JSON_DEPTH_LIMIT = 64
MAX_JSON_NODES = 16_384
MAX_JSON_NODES_LIMIT = 131_072

MAX_TEAMS = 256
MAX_PROVIDERS = 256
MAX_ALLOWED_PROVIDERS = 64
MAX_MODEL_ACCESS_TARGETS = 256
MAX_MODEL_NAME_LENGTH = 128
MAX_DECIMAL_DIGITS = 128
MAX_CANONICAL_DECIMAL_LENGTH = 128
MAX_SNAPSHOT_CANONICAL_BYTES = 1_048_576

MAX_BUDGET_INR = Decimal("1000000.00")
MAX_BUDGET_MINOR_INR = 100_000_000
BUDGET_UNITS_PER_MINOR = 10**22

_PROVIDER_NAME = re.compile(r"[a-z][a-z0-9_-]{0,31}\Z")
_VERSION = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\Z")
_DIGEST = re.compile(r"sha256:[0-9a-f]{64}\Z")
_INR_DECIMAL = re.compile(r"[0-9]{1,7}(?:\.[0-9]{1,2})?\Z")


def require_bool(value: object, *, reason: str) -> bool:
    if type(value) is not bool:
        raise ControlPlaneError(reason)
    return value


def require_strict_int(
    value: object,
    *,
    minimum: int,
    maximum: int,
    reason: str,
) -> int:
    if type(value) is not int or not minimum <= value <= maximum:
        raise ControlPlaneError(reason)
    return value


def require_provider_name(value: object, *, reason: str) -> str:
    if type(value) is not str or not _PROVIDER_NAME.fullmatch(value):
        raise ControlPlaneError(reason)
    return value


def require_version(value: object, *, reason: str = "invalid_version") -> str:
    if type(value) is not str or not _VERSION.fullmatch(value):
        raise ControlPlaneError(reason)
    return value


def require_digest_value(value: object) -> str:
    if type(value) is not str or not _DIGEST.fullmatch(value):
        raise ControlPlaneError("invalid_digest")
    return value


def require_team_id(value: object, *, reason: str = "invalid_identifier") -> str:
    if type(value) is not str:
        raise ControlPlaneError(reason)
    try:
        validate_identifier(value)
    except ValueError:
        raise ControlPlaneError(reason) from None
    return value


def _require_safe_text(
    value: object,
    *,
    max_length: int,
    reason: str,
) -> str:
    if type(value) is not str or not value.strip() or len(value) > max_length:
        raise ControlPlaneError(reason)
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in value):
        raise ControlPlaneError(reason)
    try:
        value.encode("utf-8", errors="strict")
    except UnicodeError:
        raise ControlPlaneError(reason) from None
    return value


def require_team_name(value: object, *, reason: str = "invalid_team_config") -> str:
    return _require_safe_text(value, max_length=200, reason=reason)


def require_target(value: object, *, reason: str) -> ResolvedTarget:
    if type(value) is not ResolvedTarget:
        raise ControlPlaneError(reason)
    require_provider_name(value.provider, reason=reason)
    model = _require_safe_text(value.model, max_length=MAX_MODEL_NAME_LENGTH, reason=reason)
    if model == "auto":
        raise ControlPlaneError(reason)
    return value


def require_utc_datetime(value: object, *, reason: str = "invalid_configuration") -> datetime:
    if (
        type(value) is not datetime
        or value.tzinfo is None
        or value.utcoffset() != UTC.utcoffset(value)
    ):
        raise ControlPlaneError(reason)
    return value


def _strip_decimal_zeros(value: Decimal) -> tuple[str, int]:
    """Return significant digit string and adjusted base-10 exponent (no ambient context)."""
    parts = value.as_tuple()
    exponent = parts.exponent
    if type(exponent) is not int:
        raise ControlPlaneError("invalid_configuration")
    digits = parts.digits
    start = 0
    end = len(digits)
    while start < end and digits[start] == 0:
        start += 1
    while end > start and digits[end - 1] == 0:
        end -= 1
        exponent += 1
    return "".join(map(str, digits[start:end])), exponent


def canonical_decimal_string(value: Decimal, *, reason: str = "invalid_configuration") -> str:
    """Serialize a finite non-negative Decimal canonically without ambient context or DoS."""
    if type(value) is not Decimal or not value.is_finite() or value < 0:
        raise ControlPlaneError(reason)
    if value.is_zero():
        return "0"
    digits_str, exponent = _strip_decimal_zeros(value)
    if not digits_str:
        return "0"
    if len(digits_str) > MAX_DECIMAL_DIGITS:
        raise ControlPlaneError(reason)
    if exponent >= 0:
        if len(digits_str) + exponent > MAX_CANONICAL_DECIMAL_LENGTH:
            raise ControlPlaneError(reason)
        return digits_str + ("0" * exponent)
    if -exponent < len(digits_str):
        if len(digits_str) + 1 > MAX_CANONICAL_DECIMAL_LENGTH:
            raise ControlPlaneError(reason)
        split = len(digits_str) + exponent
        return f"{digits_str[:split]}.{digits_str[split:]}"
    leading_zeros = -exponent - len(digits_str)
    if 2 + leading_zeros + len(digits_str) > MAX_CANONICAL_DECIMAL_LENGTH:
        raise ControlPlaneError(reason)
    return f"0.{'0' * leading_zeros}{digits_str}"


def parse_inr_to_minor(value: Decimal | str | int) -> int:
    """Convert an exact non-negative INR amount (at most 2 decimals) to integer paise.

    Uses pure ``Decimal.as_tuple()`` integer arithmetic so caller ambient Decimal
    precision, rounding modes, or traps can never round or truncate values.
    """
    if type(value) is bool:
        raise ControlPlaneError("invalid_budget_policy")
    if type(value) is int:
        if not 0 <= value <= MAX_BUDGET_MINOR_INR // 100:
            raise ControlPlaneError("invalid_budget_policy")
        return value * 100
    if type(value) is str:
        if not _INR_DECIMAL.fullmatch(value):
            raise ControlPlaneError("invalid_budget_policy")
        try:
            amount = Decimal(value)
        except InvalidOperation:
            raise ControlPlaneError("invalid_budget_policy") from None
    elif type(value) is Decimal:
        amount = value
    else:
        raise ControlPlaneError("invalid_budget_policy")
    if not amount.is_finite() or amount.is_signed():
        raise ControlPlaneError("invalid_budget_policy")
    if amount.is_zero():
        return 0
    digits_str, exponent = _strip_decimal_zeros(amount)
    if not digits_str:
        return 0
    if len(digits_str) > MAX_DECIMAL_DIGITS or exponent < -2:
        raise ControlPlaneError("invalid_budget_policy")
    scaled_exponent = exponent + 2
    if len(digits_str) + scaled_exponent > 9:
        raise ControlPlaneError("invalid_budget_policy")
    minor = int(digits_str) * (10**scaled_exponent)
    if not 0 <= minor <= MAX_BUDGET_MINOR_INR:
        raise ControlPlaneError("invalid_budget_policy")
    return minor


def canonical_json_bytes(value: object, *, domain: bytes = b"") -> bytes:
    """Encode structured data as deterministic compact UTF-8 JSON with optional domain prefix."""
    try:
        encoded = json.dumps(
            value,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
            sort_keys=True,
        ).encode("utf-8", errors="strict")
    except (TypeError, ValueError, UnicodeError, RecursionError):
        raise ControlPlaneError("invalid_configuration") from None
    return domain + encoded


def _reject_duplicate_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ControlPlaneError("duplicate_json_key")
        result[key] = value
    return result


def _reject_json_constant(_value: str) -> None:
    raise ControlPlaneError("invalid_json_file")


def _parse_strict_float(raw: str) -> float:
    value = float(raw)
    if not math.isfinite(value):
        raise ControlPlaneError("invalid_json_file")
    return value


def _validate_json_tree(root: object, *, max_depth: int, max_nodes: int) -> None:
    """Iteratively verify depth, node count, and strict UTF-8 string validity."""
    stack: list[tuple[object, int]] = [(root, 1)]
    nodes = 0
    while stack:
        current, depth = stack.pop()
        if depth > max_depth:
            raise ControlPlaneError("nesting_depth_exceeded")
        nodes += 1
        if nodes > max_nodes:
            raise ControlPlaneError("configuration_too_large")
        if type(current) is dict:
            for key, item in current.items():
                if type(key) is not str:
                    raise ControlPlaneError("invalid_json_file")
                try:
                    key.encode("utf-8", errors="strict")
                except UnicodeError:
                    raise ControlPlaneError("invalid_json_file") from None
                stack.append((item, depth + 1))
        elif type(current) is list:
            for item in current:
                stack.append((item, depth + 1))
        elif type(current) is str:
            try:
                current.encode("utf-8", errors="strict")
            except UnicodeError:
                raise ControlPlaneError("invalid_json_file") from None
        elif type(current) is float:
            if not math.isfinite(current):
                raise ControlPlaneError("invalid_json_file")
        elif type(current) not in (int, bool, type(None)):
            raise ControlPlaneError("invalid_json_file")


def _validate_parse_bounds(*, max_bytes: int, max_depth: int, max_nodes: int) -> None:
    require_strict_int(
        max_bytes,
        minimum=1,
        maximum=MAX_CONFIG_FILE_BYTES,
        reason="invalid_configuration",
    )
    require_strict_int(
        max_depth,
        minimum=1,
        maximum=MAX_JSON_DEPTH_LIMIT,
        reason="invalid_configuration",
    )
    require_strict_int(
        max_nodes,
        minimum=1,
        maximum=MAX_JSON_NODES_LIMIT,
        reason="invalid_configuration",
    )


def parse_strict_json_bytes(
    content: bytes,
    *,
    max_bytes: int = DEFAULT_MAX_CONFIG_BYTES,
    max_depth: int = DEFAULT_MAX_JSON_DEPTH,
    max_nodes: int = MAX_JSON_NODES,
) -> dict[str, object]:
    """Parse bounded strict UTF-8 JSON bytes requiring a single JSON object root."""
    _validate_parse_bounds(max_bytes=max_bytes, max_depth=max_depth, max_nodes=max_nodes)
    if type(content) is not bytes:
        raise ControlPlaneError("invalid_json_file")
    if len(content) > max_bytes:
        raise ControlPlaneError("configuration_too_large")
    if content.startswith(b"\xef\xbb\xbf") or b"\x00" in content:
        raise ControlPlaneError("invalid_json_file")
    try:
        decoded = content.decode("utf-8", errors="strict")
    except UnicodeError:
        raise ControlPlaneError("invalid_json_file") from None
    try:
        document = json.loads(
            decoded,
            object_pairs_hook=_reject_duplicate_object,
            parse_float=_parse_strict_float,
            parse_constant=_reject_json_constant,
        )
    except ControlPlaneError:
        raise
    except RecursionError:
        raise ControlPlaneError("nesting_depth_exceeded") from None
    except (ValueError, TypeError):
        raise ControlPlaneError("invalid_json_file") from None
    if type(document) is not dict:
        raise ControlPlaneError("invalid_json_file")
    _validate_json_tree(document, max_depth=max_depth, max_nodes=max_nodes)
    return document


def parse_strict_json_file(
    path: str | Path,
    *,
    max_bytes: int = DEFAULT_MAX_CONFIG_BYTES,
    max_depth: int = DEFAULT_MAX_JSON_DEPTH,
    max_nodes: int = MAX_JSON_NODES,
) -> dict[str, object]:
    """Read at most ``max_bytes + 1`` bytes and parse as strict JSON object."""
    _validate_parse_bounds(max_bytes=max_bytes, max_depth=max_depth, max_nodes=max_nodes)
    if type(path) is str:
        if not path.strip() or "\x00" in path:
            raise ControlPlaneError("invalid_json_file")
        file_path = Path(path)
    elif isinstance(path, Path):
        if not str(path).strip() or "\x00" in str(path):
            raise ControlPlaneError("invalid_json_file")
        file_path = path
    else:
        raise ControlPlaneError("invalid_json_file")
    try:
        with file_path.open("rb") as source:
            content = source.read(max_bytes + 1)
    except (OSError, ValueError):
        raise ControlPlaneError("invalid_json_file") from None
    return parse_strict_json_bytes(
        content,
        max_bytes=max_bytes,
        max_depth=max_depth,
        max_nodes=max_nodes,
    )
