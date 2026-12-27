"""Pure bounded validation over in-memory evaluation JSON structures."""

from __future__ import annotations

import math
import re

from services.control_plane.errors import ControlPlaneError
from services.control_plane.validation import canonical_json_bytes

from .errors import EvaluationContractError, EvaluationErrorReason

MAX_CASE_BYTES = 64 * 1024
MAX_DATASET_BYTES = 8 * 1024 * 1024
MAX_CASES = 100
MAX_JSON_DEPTH = 32
MAX_JSON_NODES = 16_384
_IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")
_VERSION = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,31}\Z")


def require_identity(value: object, *, version: bool = False) -> str:
    pattern = _VERSION if version else _IDENTIFIER
    if type(value) is not str or pattern.fullmatch(value) is None:
        raise EvaluationContractError("invalid_identity")
    return value


def require_strict_int(
    value: object, *, minimum: int, maximum: int, reason: EvaluationErrorReason
) -> int:
    if type(value) is not int or not minimum <= value <= maximum:
        raise EvaluationContractError(reason)
    return value


def bounded_json_bytes(value: object, *, maximum: int, reason: EvaluationErrorReason) -> bytes:
    """Sort object keys, retain array/text order, and reject unsafe trees before encoding."""
    active: set[int] = set()
    nodes = 0
    stack: list[tuple[object, int, bool]] = [(value, 1, False)]
    while stack:
        current, depth, exiting = stack.pop()
        if exiting:
            active.remove(id(current))
            continue
        nodes += 1
        if nodes > MAX_JSON_NODES or depth > MAX_JSON_DEPTH:
            raise EvaluationContractError("resource_limit")
        kind = type(current)
        if kind in (dict, list):
            if id(current) in active:
                raise EvaluationContractError(reason)
            active.add(id(current))
            stack.append((current, depth, True))
            if kind is dict:
                for key, item in current.items():
                    if type(key) is not str:
                        raise EvaluationContractError(reason)
                    try:
                        key.encode("utf-8", errors="strict")
                    except UnicodeError:
                        raise EvaluationContractError(reason) from None
                    stack.append((item, depth + 1, False))
            else:
                stack.extend((item, depth + 1, False) for item in current)
        elif kind is str:
            try:
                current.encode("utf-8", errors="strict")
            except UnicodeError:
                raise EvaluationContractError(reason) from None
        elif kind is int:
            if current.bit_length() > 256:
                raise EvaluationContractError("resource_limit")
        elif kind is float:
            if not math.isfinite(current):
                raise EvaluationContractError(reason)
        elif kind not in (bool, type(None)):
            raise EvaluationContractError(reason)
    try:
        encoded = canonical_json_bytes(value)
    except (ControlPlaneError, RecursionError):
        raise EvaluationContractError(reason) from None
    if len(encoded) > maximum:
        raise EvaluationContractError("resource_limit")
    return encoded
