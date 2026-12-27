"""Strict Stage 8.3 dataset loading without evaluation execution."""

import json
import stat
from dataclasses import FrozenInstanceError
from pathlib import Path
from types import SimpleNamespace

import pytest

from services.evaluation.contracts import EvaluationDataset
from services.evaluation.datasets import (
    MAX_RAW_DATASET_BYTES,
    load_dataset_bytes,
    load_dataset_file,
)
from services.evaluation.errors import EvaluationContractError
from services.gateway.providers.transport import ProviderTransport
from shared.redis.client import RedisFoundation


def _case(case_id: str = "case-1", *, content: str = "question") -> dict[str, object]:
    return {
        "case_id": case_id,
        "request": {"model": "test-model", "messages": [{"role": "user", "content": content}]},
        "evaluator": {"kind": "exact_text", "version": "v1"},
        "expected": "answer",
    }


def _document(cases: list[dict[str, object]] | None = None) -> dict[str, object]:
    return {
        "schema_version": 1,
        "dataset_id": "sample",
        "dataset_version": "v1",
        "cases": [_case()] if cases is None else cases,
    }


def _raw(document: object) -> bytes:
    return json.dumps(document, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def _reject(raw: bytes, *, reason: str | None = None) -> None:
    with pytest.raises(EvaluationContractError) as caught:
        load_dataset_bytes(raw)
    if reason is not None:
        assert caught.value.reason == reason
    assert caught.value.__context__ is None


def test_valid_bytes_file_and_equivalent_entry_points(tmp_path: Path) -> None:
    raw = _raw(_document())
    direct = load_dataset_bytes(raw)
    file_path = tmp_path / "dataset.json"
    file_path.write_bytes(raw)
    loaded = load_dataset_file(file_path)
    assert isinstance(direct, EvaluationDataset)
    assert loaded.digest == direct.digest
    assert loaded.canonical_bytes() == direct.canonical_bytes()
    assert load_dataset_file(str(file_path)).digest == direct.digest


@pytest.mark.parametrize("invalid", [None, "{}", bytearray(b"{}"), memoryview(b"{}"), 5])
def test_unsupported_raw_types_are_rejected(invalid: object) -> None:
    with pytest.raises(EvaluationContractError):
        load_dataset_bytes(invalid)


@pytest.mark.parametrize(
    "raw",
    [
        b"",
        b" \n\t",
        b"\xff",
        b"\xef\xbb\xbf{}",
        b"{",
        b"{} trailing",
        b"{}{}",
        b"null",
        b"[]",
        b'"text"',
    ],
)
def test_empty_utf8_bom_malformed_trailing_and_nonobject_rejected(raw: bytes) -> None:
    _reject(raw)


@pytest.mark.parametrize(
    "level",
    ["root", "case", "evaluator", "request", "tool", "expected"],
)
def test_duplicate_keys_at_all_document_levels_rejected(level: str) -> None:
    document = _document()
    case = document["cases"][0]
    if level == "tool":
        case["request"]["tools"] = [
            {"type": "function", "function": {"name": "lookup", "parameters": {}}}
        ]
    if level == "expected":
        case["evaluator"]["kind"] = "tool_arguments"
        case["expected"] = {"tool_name": "lookup", "arguments": {"x": 1}}
    valid = _raw(document)
    assert load_dataset_bytes(valid)
    snippet = {
        "root": b'"schema_version":1',
        "case": b'"case_id":"case-1"',
        "evaluator": b'"kind":"exact_text"',
        "request": b'"model":"test-model"',
        "tool": b'"name":"lookup"',
        "expected": b'"x":1',
    }[level]
    assert valid.count(snippet) == 1
    _reject(valid.replace(snippet, snippet + b"," + snippet))


def test_escaped_equivalent_duplicate_key_is_rejected() -> None:
    valid = _raw(_document())
    assert load_dataset_bytes(valid)
    _reject(valid.replace(b'"model":"test-model"', b'"model":"test-model","m\\u006fdel":"other"'))


@pytest.mark.parametrize(
    "number",
    [
        b"NaN",
        b"Infinity",
        b"-Infinity",
        b"1e999",
        b"-1e999",
        b"9" * 5000,
        b"1" + b"0" * 5000 + b".0",
    ],
)
def test_nonfinite_overflow_and_pathological_numbers_rejected(number: bytes) -> None:
    document = _document()
    case = document["cases"][0]
    case["evaluator"]["kind"] = "tool_arguments"
    case["expected"] = {"tool_name": "lookup", "arguments": {"value": 0}}
    valid = _raw(document)
    assert load_dataset_bytes(valid)
    _reject(valid.replace(b'"value":0', b'"value":' + number))


def test_ordinary_json_numbers_use_accepted_float_and_integer_semantics() -> None:
    document = _document()
    case = document["cases"][0]
    case["request"]["temperature"] = 0.5
    case["evaluator"]["kind"] = "tool_arguments"
    case["expected"] = {"tool_name": "lookup", "arguments": {"value": 1}}
    valid = _raw(document)
    assert load_dataset_bytes(valid).cases[0].request_copy().temperature == 0.5
    negative_zero = load_dataset_bytes(valid.replace(b'"value":1', b'"value":-0.0'))
    assert b"-0.0" in negative_zero.canonical_bytes()
    underflow = load_dataset_bytes(valid.replace(b'"value":1', b'"value":1e-4000'))
    assert b'"value":0.0' in underflow.canonical_bytes()


def test_malformed_unicode_depth_and_aggregate_nodes_rejected() -> None:
    valid = _raw(_document())
    _reject(valid.replace(b'"content":"question"', b'"content":"\\ud800"'))
    _reject(
        valid.replace(b'"content":"question"', b'"content":' + b"[" * 1200 + b"1" + b"]" * 1200)
    )
    document = _document()
    document["cases"][0]["expected"] = {
        "tool_name": "lookup",
        "arguments": {"values": list(range(17_000))},
    }
    document["cases"][0]["evaluator"]["kind"] = "tool_arguments"
    _reject(_raw(document), reason="resource_limit")


def test_aggregate_node_limit_rejects_individually_valid_cases() -> None:
    cases = [_case(f"case-{number}") for number in range(100)]
    for case in cases:
        case["evaluator"]["kind"] = "tool_arguments"
        case["expected"] = {"tool_name": "lookup", "arguments": {"values": list(range(200))}}
    assert load_dataset_bytes(_raw(_document(cases[:1])))
    _reject(_raw(_document(cases)), reason="resource_limit")


def test_exact_raw_limit_and_one_byte_excess() -> None:
    raw = _raw(_document())
    exact = raw + b" " * (MAX_RAW_DATASET_BYTES - len(raw))
    assert len(exact) == MAX_RAW_DATASET_BYTES
    assert load_dataset_bytes(exact).dataset_id.value == "sample"
    _reject(exact + b" ", reason="resource_limit")
    _reject(b"{" + b"X" * MAX_RAW_DATASET_BYTES, reason="resource_limit")


def test_file_read_is_bounded_and_handles_close(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "dataset.json"
    path.write_bytes(_raw(_document()))
    original_open = Path.open
    reads: list[int] = []
    handles: list[object] = []

    class RecordedFile:
        def __init__(self, inner: object) -> None:
            self.inner = inner
            handles.append(self)

        def __enter__(self) -> "RecordedFile":
            self.inner.__enter__()
            return self

        def __exit__(self, *args: object) -> object:
            return self.inner.__exit__(*args)

        def fileno(self) -> int:
            return self.inner.fileno()

        def read(self, size: int) -> bytes:
            reads.append(size)
            return self.inner.read(size)

        @property
        def closed(self) -> bool:
            return self.inner.closed

    def tracked_open(self: Path, *args: object, **kwargs: object) -> object:
        return RecordedFile(original_open(self, *args, **kwargs))

    monkeypatch.setattr(Path, "open", tracked_open)
    assert load_dataset_file(path).dataset_id.value == "sample"
    with original_open(path, "wb") as source:
        source.write(b"invalid")
    with pytest.raises(EvaluationContractError):
        load_dataset_file(path)
    assert reads == [
        MAX_RAW_DATASET_BYTES + 1,
        MAX_RAW_DATASET_BYTES + 1 - len(_raw(_document())),
        MAX_RAW_DATASET_BYTES + 1,
        MAX_RAW_DATASET_BYTES + 1 - len(b"invalid"),
    ]
    assert len(handles) == 2 and all(handle.closed for handle in handles)


def test_oversized_and_empty_files_are_rejected(tmp_path: Path) -> None:
    path = tmp_path / "dataset.json"
    path.write_bytes(b"")
    with pytest.raises(EvaluationContractError):
        load_dataset_file(path)
    path.write_bytes(b"{" + b"X" * MAX_RAW_DATASET_BYTES)
    with pytest.raises(EvaluationContractError) as caught:
        load_dataset_file(path)
    assert caught.value.reason == "resource_limit"


def test_file_handle_closes_when_read_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "read-failure.json"
    path.write_bytes(_raw(_document()))
    original_open = Path.open
    handles: list[object] = []

    class FailingFile:
        def __init__(self, inner: object) -> None:
            self.inner = inner
            handles.append(self)

        def __enter__(self) -> "FailingFile":
            self.inner.__enter__()
            return self

        def __exit__(self, *args: object) -> object:
            return self.inner.__exit__(*args)

        def fileno(self) -> int:
            return self.inner.fileno()

        def read(self, _size: int) -> bytes:
            raise OSError("SENSITIVE_READ_ERROR")

        @property
        def closed(self) -> bool:
            return self.inner.closed

    def failing_open(self: Path, *args: object, **kwargs: object) -> object:
        return FailingFile(original_open(self, *args, **kwargs))

    monkeypatch.setattr(Path, "open", failing_open)
    with pytest.raises(EvaluationContractError) as caught:
        load_dataset_file(path)
    assert "SENSITIVE_READ_ERROR" not in str(caught.value)
    assert caught.value.__context__ is None
    assert len(handles) == 1 and handles[0].closed


def test_post_open_regular_file_check_rejects_changed_file_type(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import services.evaluation.datasets as dataset_module

    path = tmp_path / "changed-type.json"
    path.write_bytes(_raw(_document()))
    original_open = Path.open
    handles: list[object] = []

    def tracked_open(self: Path, *args: object, **kwargs: object) -> object:
        handle = original_open(self, *args, **kwargs)
        handles.append(handle)
        return handle

    monkeypatch.setattr(Path, "open", tracked_open)
    monkeypatch.setattr(
        dataset_module.os, "fstat", lambda _descriptor: SimpleNamespace(st_mode=stat.S_IFIFO)
    )
    with pytest.raises(EvaluationContractError):
        load_dataset_file(path)
    assert len(handles) == 1 and handles[0].closed


def test_short_file_read_cannot_accept_valid_prefix_with_unread_trailing_data(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "short-read.json"
    valid = _raw(_document())
    path.write_bytes(valid + b" trailing-invalid-content")
    original_open = Path.open
    handles: list[object] = []

    class ShortReadFile:
        def __init__(self, inner: object) -> None:
            self.inner = inner
            self.first = True
            handles.append(self)

        def __enter__(self) -> "ShortReadFile":
            self.inner.__enter__()
            return self

        def __exit__(self, *args: object) -> object:
            return self.inner.__exit__(*args)

        def fileno(self) -> int:
            return self.inner.fileno()

        def read(self, size: int) -> bytes:
            if self.first:
                self.first = False
                return self.inner.read(min(size, len(valid)))
            return self.inner.read(size)

        @property
        def closed(self) -> bool:
            return self.inner.closed

    def short_open(self: Path, *args: object, **kwargs: object) -> object:
        return ShortReadFile(original_open(self, *args, **kwargs))

    monkeypatch.setattr(Path, "open", short_open)
    with pytest.raises(EvaluationContractError):
        load_dataset_file(path)
    assert len(handles) == 1 and handles[0].closed


def test_invalid_paths_directories_and_special_files_are_sanitized(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    secret = "SENSITIVE_PATH_MARKER"
    for path in (tmp_path / f"{secret}.json", tmp_path, "", "https://example.invalid/d.json", 7):
        with pytest.raises(EvaluationContractError) as caught:
            load_dataset_file(path)
        assert secret not in str(caught.value)
        assert caught.value.__context__ is None
    path = tmp_path / "special"
    path.write_bytes(_raw(_document()))
    original_stat = Path.stat

    def special_stat(self: Path, *args: object, **kwargs: object) -> object:
        if self == path:
            return SimpleNamespace(st_mode=stat.S_IFIFO)
        return original_stat(self, *args, **kwargs)

    monkeypatch.setattr(Path, "stat", special_stat)
    with pytest.raises(EvaluationContractError):
        load_dataset_file(path)


def test_unreadable_file_is_sanitized(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "unreadable.json"
    path.write_bytes(_raw(_document()))
    original_open = Path.open

    def denied(self: Path, *args: object, **kwargs: object) -> object:
        if self == path:
            raise PermissionError("SENSITIVE_FILESYSTEM_MARKER")
        return original_open(self, *args, **kwargs)

    monkeypatch.setattr(Path, "open", denied)
    with pytest.raises(EvaluationContractError) as caught:
        load_dataset_file(path)
    assert "SENSITIVE_FILESYSTEM_MARKER" not in str(caught.value)
    assert caught.value.__context__ is None


@pytest.mark.parametrize(
    "change",
    [
        lambda d: d.pop("schema_version"),
        lambda d: d.pop("dataset_id"),
        lambda d: d.update(extra=1),
        lambda d: d.update(schema_version=2),
        lambda d: d.update(dataset_id="bad\nidentity"),
        lambda d: d.update(cases=[]),
        lambda d: d.update(cases=[_case("same"), _case("same")]),
        lambda d: d.update(cases=[_case(str(i)) for i in range(101)]),
    ],
)
def test_dataset_structure_identity_cardinality_and_fields_rejected(change: object) -> None:
    document = _document()
    change(document)
    _reject(_raw(document))


@pytest.mark.parametrize("field", ["schema_version", "dataset_id", "dataset_version", "cases"])
def test_each_required_root_field_is_enforced(field: str) -> None:
    document = _document()
    document.pop(field)
    _reject(_raw(document))
    document = _document()
    document[field] = None
    _reject(_raw(document))


@pytest.mark.parametrize("field", ["case_id", "request", "evaluator", "expected"])
def test_each_required_case_field_is_enforced(field: str) -> None:
    document = _document()
    document["cases"][0].pop(field)
    _reject(_raw(document))
    document = _document()
    document["cases"][0][field] = None
    _reject(_raw(document))


@pytest.mark.parametrize(
    "change",
    [
        lambda c: c.pop("expected"),
        lambda c: c.update(extra=1),
        lambda c: c.update(tags=None),
        lambda c: c.update(evaluator={"kind": "exact_text"}),
        lambda c: c.update(evaluator={"kind": "exact_text", "version": "v1", "id": "x"}),
        lambda c: c.update(evaluator={"kind": "python", "version": "v1"}),
        lambda c: c.update(evaluator={"kind": "exact_text", "version": "v2"}),
        lambda c: c.update(expected={"wrong": "type"}),
        lambda c: c.update(request={"model": "", "messages": []}),
        lambda c: c["request"].update(stream=True),
        lambda c: c["request"]["messages"][0].update(content="x" * 65_536),
    ],
)
def test_case_evaluator_request_and_size_rejected(change: object) -> None:
    document = _document()
    change(document["cases"][0])
    _reject(_raw(document))


def test_invalid_second_case_rejects_entire_dataset() -> None:
    document = _document([_case("first"), _case("second")])
    document["cases"][1]["request"]["stream"] = True
    _reject(_raw(document))


def test_digest_canonicalization_content_order_and_supplied_verification() -> None:
    document = _document([_case("first"), _case("second")])
    plain = load_dataset_bytes(_raw(document))
    reordered = {
        "cases": document["cases"],
        "dataset_version": "v1",
        "dataset_id": "sample",
        "schema_version": 1,
    }
    assert load_dataset_bytes(json.dumps(reordered, indent=2).encode()).digest == plain.digest
    assert (
        load_dataset_bytes(_raw({**document, "cases": list(reversed(document["cases"]))})).digest
        != plain.digest
    )
    changed = _document([_case("first"), _case("second", content="other")])
    assert load_dataset_bytes(_raw(changed)).digest != plain.digest
    assert (
        load_dataset_bytes(_raw({**document, "digest": plain.digest.value})).digest == plain.digest
    )
    _reject(_raw({**document, "digest": "sha256:" + "0" * 64}))
    _reject(_raw({**document, "digest": "malformed"}))
    _reject(_raw({**document, "digest": None}))


def test_accepted_canonical_dataset_bytes_reload_with_identical_digest() -> None:
    direct = load_dataset_bytes(_raw(_document()))
    loaded = load_dataset_bytes(direct.canonical_bytes())
    assert loaded.digest == direct.digest
    assert loaded.canonical_bytes() == direct.canonical_bytes()
    changed = _document()
    changed["cases"][0]["request"]["messages"].append({"role": "user", "content": "second"})
    first = load_dataset_bytes(_raw(changed))
    changed["cases"][0]["request"]["messages"].reverse()
    assert load_dataset_bytes(_raw(changed)).digest != first.digest


def test_loaded_dataset_is_immutable_and_preserves_request_aliases() -> None:
    document = _document()
    document["cases"][0]["request"]["temperature"] = None
    document["cases"][0]["request"]["response_format"] = {
        "type": "json_schema",
        "json_schema": {"name": "reply", "schema": {"type": "object"}},
    }
    dataset = load_dataset_bytes(_raw(document))
    document["cases"][0]["request"]["messages"][0]["content"] = "changed"
    request = dataset.cases[0].request_copy()
    assert request.messages[0].content == "question"
    assert "temperature" in request.model_fields_set and request.temperature is None
    assert (
        request.model_dump(by_alias=True)["response_format"]["json_schema"]["schema"]["type"]
        == "object"
    )
    request.messages[0].content = "changed"
    assert dataset.cases[0].request_copy().messages[0].content == "question"
    with pytest.raises(FrozenInstanceError):
        dataset.cases = ()


def test_diagnostics_hide_sensitive_content_and_paths(tmp_path: Path) -> None:
    marker = "SENSITIVE_DATASET_MARKER"
    document = _document([_case(content=marker)])
    document["cases"][0]["request"]["api_key"] = marker
    raw = _raw(document)
    _reject(raw)
    path = tmp_path / f"{marker}.json"
    path.write_bytes(raw)
    with pytest.raises(EvaluationContractError) as caught:
        load_dataset_file(path)
    assert marker not in str(caught.value)
    assert marker not in repr(caught.value)
    assert caught.value.__context__ is None


@pytest.mark.parametrize(
    "location",
    [
        "prompt",
        "expected",
        "tool_arguments",
        "duplicate_key",
        "unknown_field",
        "identity",
        "evaluator",
    ],
)
def test_sensitive_loader_errors_have_no_public_exception_chain(location: str) -> None:
    import traceback

    marker = "SENSITIVE_EVALUATION_MARKER"
    document = _document()
    case = document["cases"][0]
    if location == "prompt":
        case["request"]["messages"][0]["content"] = marker
        case["request"]["api_key"] = marker
    elif location == "expected":
        case["expected"] = {"raw": marker}
    elif location == "tool_arguments":
        case["evaluator"]["kind"] = "tool_arguments"
        case["expected"] = {"tool_name": "lookup", "arguments": [marker]}
    elif location == "unknown_field":
        document[marker] = 1
    elif location == "identity":
        document["dataset_id"] = marker + "\n"
    elif location == "evaluator":
        case["evaluator"]["kind"] = marker
    raw = _raw(document)
    if location == "duplicate_key":
        raw = raw.replace(
            b'"dataset_id":"sample"',
            (f'"{marker}":1,"{marker}":2,').encode() + b'"dataset_id":"sample"',
        )
    with pytest.raises(EvaluationContractError) as caught:
        load_dataset_bytes(raw)
    error = caught.value
    assert marker not in str(error)
    assert marker not in repr(error)
    assert marker not in repr(error.args)
    assert marker not in repr(vars(error))
    assert marker not in "".join(traceback.format_exception(error))
    assert error.__cause__ is None and error.__context__ is None


def test_unexpected_programming_failure_is_not_classified_as_bad_dataset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import services.evaluation.datasets as dataset_module

    def broken(_raw: bytes) -> EvaluationDataset:
        raise ValueError("synthetic-programming-defect")

    monkeypatch.setattr(dataset_module, "_parse_dataset", broken)
    with pytest.raises(ValueError, match="synthetic-programming-defect"):
        load_dataset_bytes(_raw(_document()))


def test_loading_does_not_call_provider_http_redis_or_database(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import socket
    import sqlite3

    import httpx

    def forbidden(*args: object, **kwargs: object) -> None:
        raise AssertionError("external call")

    async def forbidden_async(*args: object, **kwargs: object) -> None:
        raise AssertionError("external call")

    path = tmp_path / "local.json"
    path.write_bytes(_raw(_document()))
    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(sqlite3, "connect", forbidden)
    monkeypatch.setattr(httpx.AsyncClient, "send", forbidden_async)
    monkeypatch.setattr(ProviderTransport, "complete", forbidden_async)
    monkeypatch.setattr(ProviderTransport, "stream", forbidden_async)
    monkeypatch.setattr(RedisFoundation, "execute_script", forbidden_async)
    assert load_dataset_bytes(_raw(_document())).dataset_id.value == "sample"
    assert load_dataset_file(path).dataset_id.value == "sample"
