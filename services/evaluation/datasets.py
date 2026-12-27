"""Bounded operator-local JSON loading for immutable evaluation datasets.

The caller chooses a trusted local file path. Path checks reject known special
files but do not defend against hostile filesystem races or grant tenant access.
No file discovery, execution, registry, or persistent storage occurs here.
"""

from __future__ import annotations

import json
import math
import os
import stat
from pathlib import Path

from services.control_plane.contracts import RevisionDigest
from services.control_plane.errors import ControlPlaneError

from .contracts import (
    CaseId,
    DatasetId,
    DatasetVersion,
    EvaluationCase,
    EvaluationDataset,
    EvaluatorId,
    EvaluatorSpec,
    EvaluatorVersion,
)
from .errors import EvaluationContractError
from .validation import MAX_CASES, MAX_DATASET_BYTES, bounded_json_bytes

MAX_RAW_DATASET_BYTES = 8 * 1024 * 1024
_DATASET_REQUIRED = frozenset({"schema_version", "dataset_id", "dataset_version", "cases"})
_DATASET_ALLOWED = _DATASET_REQUIRED | {"digest"}
_CASE_REQUIRED = frozenset({"case_id", "request", "evaluator", "expected"})
_CASE_ALLOWED = _CASE_REQUIRED | {"tags"}
_EVALUATOR_FIELDS = frozenset({"kind", "version"})


def _no_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    document: dict[str, object] = {}
    for key, value in pairs:
        if key in document:
            raise ValueError("duplicate key")
        document[key] = value
    return document


def _strict_integer(token: str) -> int:
    if len(token) > 79:
        raise ValueError("integer limit")
    number = int(token)
    if number.bit_length() > 256:
        raise ValueError("integer limit")
    return number


def _strict_float(token: str) -> float:
    if len(token) > 128:
        raise ValueError("float limit")
    number = float(token)
    if not math.isfinite(number):
        raise ValueError("nonfinite float")
    return number


def _reject_constant(_token: str) -> None:
    raise ValueError("nonfinite constant")


def _fields(
    value: object, *, required: frozenset[str], allowed: frozenset[str]
) -> dict[str, object]:
    if type(value) is not dict or not required.issubset(value) or not set(value).issubset(allowed):
        raise EvaluationContractError("invalid_dataset")
    return value


def _parse_dataset(raw: bytes) -> EvaluationDataset:
    if type(raw) is not bytes or not raw:
        raise EvaluationContractError("invalid_dataset")
    if len(raw) > MAX_RAW_DATASET_BYTES:
        raise EvaluationContractError("resource_limit")
    if raw.startswith(b"\xef\xbb\xbf") or b"\0" in raw:
        raise EvaluationContractError("invalid_dataset")
    parse_failed = False
    try:
        decoded = raw.decode("utf-8", errors="strict")
        document = json.loads(
            decoded,
            object_pairs_hook=_no_duplicate_keys,
            parse_int=_strict_integer,
            parse_float=_strict_float,
            parse_constant=_reject_constant,
        )
    except (ValueError, RecursionError, OverflowError):
        parse_failed = True
    if parse_failed:
        raise EvaluationContractError("invalid_dataset")
    bounded_json_bytes(document, maximum=MAX_DATASET_BYTES, reason="invalid_dataset")
    root = _fields(document, required=_DATASET_REQUIRED, allowed=_DATASET_ALLOWED)
    cases_raw = root["cases"]
    if type(cases_raw) is not list or not 1 <= len(cases_raw) <= MAX_CASES:
        raise EvaluationContractError("invalid_dataset")
    cases: list[EvaluationCase] = []
    for raw_case in cases_raw:
        case = _fields(raw_case, required=_CASE_REQUIRED, allowed=_CASE_ALLOWED)
        spec_raw = _fields(case["evaluator"], required=_EVALUATOR_FIELDS, allowed=_EVALUATOR_FIELDS)
        kind = spec_raw["kind"]
        if type(kind) is not str:
            raise EvaluationContractError("invalid_evaluator")
        spec = EvaluatorSpec(kind, EvaluatorId(kind), EvaluatorVersion(spec_raw["version"]))
        cases.append(
            EvaluationCase(
                CaseId(case["case_id"]),
                case["request"],
                spec,
                case["expected"],
                case.get("tags", []),
            )
        )
    supplied = root.get("digest")
    if "digest" in root:
        if type(supplied) is not str:
            raise EvaluationContractError("invalid_digest")
        try:
            supplied_digest = RevisionDigest(supplied)
        except ControlPlaneError:
            raise EvaluationContractError("invalid_digest") from None
    else:
        supplied_digest = None
    return EvaluationDataset(
        DatasetId(root["dataset_id"]),
        DatasetVersion(root["dataset_version"]),
        cases,
        schema_version=root["schema_version"],
        digest=supplied_digest,
    )


def load_dataset_bytes(raw: bytes) -> EvaluationDataset:
    """Validate one strict UTF-8 JSON object; never return a partial dataset."""
    reason = "invalid_dataset"
    try:
        return _parse_dataset(raw)
    except EvaluationContractError as error:
        reason = error.reason
    # Raise outside except so parser errors retaining raw JSON are not chained.
    raise EvaluationContractError(reason)


def load_dataset_file(path: str | Path) -> EvaluationDataset:
    """Read at most 8 MiB plus one byte from an operator-selected regular file."""
    if type(path) is str:
        raw_path = path
    elif isinstance(path, Path):
        raw_path = str(path)
    else:
        raise EvaluationContractError("invalid_dataset")
    if (
        not raw_path.strip()
        or "\0" in raw_path
        or "://" in raw_path
        or raw_path.startswith(("\\\\", "//"))
    ):
        raise EvaluationContractError("invalid_dataset")
    file_path = Path(raw_path)
    content: bytes | None = None
    try:
        if not stat.S_ISREG(file_path.stat().st_mode):
            raise OSError("not a regular file")
        with file_path.open("rb") as source:
            if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):
                raise OSError("not a regular file")
            chunks: list[bytes] = []
            remaining = MAX_RAW_DATASET_BYTES + 1
            while remaining:
                chunk = source.read(remaining)
                if not chunk:
                    break
                if type(chunk) is not bytes or len(chunk) > remaining:
                    raise OSError("invalid binary read")
                chunks.append(chunk)
                remaining -= len(chunk)
            content = b"".join(chunks)
    except (OSError, ValueError, TypeError):
        pass
    if content is None:
        raise EvaluationContractError("invalid_dataset")
    return load_dataset_bytes(content)
