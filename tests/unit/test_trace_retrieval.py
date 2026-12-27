"""Tenant-scoped, read-only retrieval of persisted canonical trace events."""

import asyncio
import hashlib
import json
import sqlite3
import threading
from datetime import UTC, datetime

import httpx
import pytest
from pydantic import SecretStr

from services.gateway.auth.models import AuthenticatedTeam, Team
from services.gateway.auth.repository import InMemoryAuthRepository
from services.gateway.main import create_app
from services.gateway.observability import retrieval as retrieval_module
from services.gateway.observability.correlation import RequestCorrelation, RequestId, TraceId
from services.gateway.observability.events import AuthenticationEvent, RequestIngressEvent
from services.gateway.observability.persistence import SQLiteTraceStore, TracePersistenceConfig
from services.gateway.observability.queue import BoundedTraceQueue
from services.gateway.observability.retrieval import (
    SQLiteTraceReader,
    TraceRetrievalConfig,
    TraceRetrievalError,
    serialize_page,
)
from shared.config import Settings

NOW = datetime(2026, 1, 2, 3, 4, 5, 123456, UTC)
TEAM_A = AuthenticatedTeam("team_a", "Team A", "key_a")
TEAM_B = AuthenticatedTeam("team_b", "Team B", "key_b")


def event(team: AuthenticatedTeam, trace_id: TraceId) -> AuthenticationEvent:
    correlation = RequestCorrelation(RequestId.new(), trace_id).bind(team)
    return AuthenticationEvent.from_correlation(correlation, timestamp_utc=NOW, outcome="succeeded")


async def make_store(tmp_path):
    path = tmp_path / "traces.sqlite3"
    store = SQLiteTraceStore(TracePersistenceConfig.for_path(str(path)))
    await store.initialize_async()
    return store, path


def test_retrieval_config_is_strict_and_bounded(tmp_path):
    path = str(tmp_path / "trace.sqlite3")
    config = TraceRetrievalConfig(path)
    assert (config.default_page_size, config.max_page_size) == (10, 50)
    for kwargs in (
        {"default_page_size": True},
        {"max_page_size": 51},
        {"max_response_bytes": 4095},
        {"max_concurrent_reads": 5},
        {"read_timeout_seconds": float("nan")},
        {"busy_timeout_seconds": 0},
    ):
        with pytest.raises(TraceRetrievalError):
            TraceRetrievalConfig(path, **kwargs)


def test_reader_writer_composition_rejects_different_database_paths(tmp_path):
    with pytest.raises(ValueError, match="paths disagree"):
        create_app(
            settings=Settings(_env_file=None),
            trace_queue=BoundedTraceQueue(),
            trace_persistence=TracePersistenceConfig.for_path(str(tmp_path / "writer.sqlite3")),
            trace_retrieval=TraceRetrievalConfig(str(tmp_path / "reader.sqlite3")),
        )
    assert not (tmp_path / "writer.sqlite3").exists()
    assert not (tmp_path / "reader.sqlite3").exists()


@pytest.mark.asyncio
async def test_tenant_scoped_ordered_pages_and_read_only_database(tmp_path):
    store, path = await make_store(tmp_path)
    trace_id = TraceId.new()
    own = [event(TEAM_A, trace_id) for _ in range(4)]
    foreign = event(TEAM_B, trace_id)
    ingress = RequestIngressEvent.from_correlation(
        RequestCorrelation(RequestId.new(), trace_id),
        timestamp_utc=NOW,
        outcome="started",
    )
    results = await store.write_batch_async(
        tuple(item.to_bytes() for item in (*reversed(own), foreign, ingress))
    )
    assert all(item.status == "inserted" for item in results)
    reader = SQLiteTraceReader(TraceRetrievalConfig(str(path), default_page_size=2))
    try:
        first = await reader.fetch_page(TEAM_A, trace_id)
        second = await reader.fetch_page(TEAM_A, trace_id, cursor=first.next_cursor)
        assert len(first.events) == len(second.events) == 2
        assert first.has_more and first.next_cursor
        assert not second.has_more and second.next_cursor is None
        ids = [json.loads(item)["event_id"] for item in (*first.events, *second.events)]
        assert ids == sorted(item.event_id.value for item in own)
        assert len(serialize_page(first)) <= reader.config.max_response_bytes
        other = await reader.fetch_page(TEAM_B, trace_id)
        assert [json.loads(item)["event_id"] for item in other.events] == [foreign.event_id.value]
        with pytest.raises(TraceRetrievalError) as denied:
            await reader.fetch_page(TEAM_B, trace_id, cursor=first.next_cursor)
        assert denied.value.reason == "invalid_parameter"
        with pytest.raises(TraceRetrievalError) as unknown:
            await reader.fetch_page(TEAM_B, TraceId.new())
        assert unknown.value.reason == "not_found"
        assert await store.row_count_async() == 6
        with sqlite3.connect(path) as connection:
            plan = connection.execute(
                "EXPLAIN QUERY PLAN SELECT event_id FROM trace_events "
                "WHERE team_id=? AND trace_id=? AND (timestamp_utc,event_id)>(?,?) "
                "ORDER BY timestamp_utc,event_id LIMIT ?",
                (TEAM_A.team_id, trace_id.value, "", "", 3),
            ).fetchall()
            assert "idx_trace_events_team_trace_order" in repr(plan)
    finally:
        assert await reader.close_async()
        assert await store.close_async(deadline_seconds=1)


@pytest.mark.asyncio
async def test_missing_database_never_created_and_corruption_is_sanitized(tmp_path):
    missing = tmp_path / "missing.sqlite3"
    reader = SQLiteTraceReader(TraceRetrievalConfig(str(missing)))
    try:
        with pytest.raises(TraceRetrievalError) as error:
            await reader.fetch_page(TEAM_A, TraceId.new())
        assert error.value.reason == "unavailable"
        assert not missing.exists()
    finally:
        assert await reader.close_async()

    store, path = await make_store(tmp_path)
    trace_id = TraceId.new()
    original = event(TEAM_A, trace_id)
    assert (await store.write_batch_async((original.to_bytes(),)))[0].status == "inserted"
    reader = SQLiteTraceReader(TraceRetrievalConfig(str(path)))
    try:
        with sqlite3.connect(path) as connection:
            connection.execute(
                "UPDATE trace_events SET payload_sha256=? WHERE event_id=?",
                ("0" * 64, original.event_id.value),
            )
        with pytest.raises(TraceRetrievalError) as error:
            await reader.fetch_page(TEAM_A, trace_id)
        assert error.value.reason == "corrupted"
        assert str(path) not in str(error.value)
    finally:
        assert await reader.close_async()
        assert await store.close_async(deadline_seconds=1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "corruption", ["unsupported_version", "malformed", "conflicting_team", "oversized"]
)
async def test_corrupted_stored_evidence_fails_closed(tmp_path, corruption):
    store, path = await make_store(tmp_path)
    trace_id = TraceId.new()
    original = event(TEAM_A, trace_id)
    assert (await store.write_batch_async((original.to_bytes(),)))[0].status == "inserted"
    with sqlite3.connect(path) as connection:
        if corruption == "unsupported_version":
            connection.execute(
                "UPDATE trace_events SET schema_version=2 WHERE event_id=?",
                (original.event_id.value,),
            )
        elif corruption == "malformed":
            payload = b"synthetic-sensitive-marker"
            connection.execute(
                "UPDATE trace_events SET payload=?, payload_sha256=? WHERE event_id=?",
                (payload, hashlib.sha256(payload).hexdigest(), original.event_id.value),
            )
        elif corruption == "conflicting_team":
            payload = event(TEAM_B, trace_id).to_bytes()
            connection.execute(
                "UPDATE trace_events SET payload=?, payload_sha256=? WHERE event_id=?",
                (payload, hashlib.sha256(payload).hexdigest(), original.event_id.value),
            )
        else:
            payload = b"x" * 2049
            connection.execute(
                "UPDATE trace_events SET payload=?, payload_sha256=? WHERE event_id=?",
                (payload, hashlib.sha256(payload).hexdigest(), original.event_id.value),
            )
    reader = SQLiteTraceReader(TraceRetrievalConfig(str(path)))
    try:
        with pytest.raises(TraceRetrievalError) as error:
            await reader.fetch_page(TEAM_A, trace_id)
        assert error.value.reason == "corrupted"
        assert "synthetic-sensitive-marker" not in str(error.value)
        assert str(path) not in str(error.value)
    finally:
        assert await reader.close_async()
        assert await store.close_async(deadline_seconds=1)


@pytest.mark.asyncio
async def test_oversized_payload_is_bounded_before_python_row_materialization(
    tmp_path, monkeypatch
):
    store, path = await make_store(tmp_path)
    trace_id = TraceId.new()
    original = event(TEAM_A, trace_id)
    assert (await store.write_batch_async((original.to_bytes(),)))[0].status == "inserted"
    payload = b"x" * (1024 * 1024)
    with sqlite3.connect(path) as connection:
        connection.execute(
            "UPDATE trace_events SET payload=?, payload_sha256=? WHERE event_id=?",
            (payload, hashlib.sha256(payload).hexdigest(), original.event_id.value),
        )
    real_connect = sqlite3.connect
    seen = []

    def bounded_row(_cursor, row):
        for value in row:
            if type(value) is bytes:
                seen.append(len(value))
                if len(value) > 2049:
                    raise AssertionError("unbounded payload materialization")
        return row

    def tracked_connect(*args, **kwargs):
        connection = real_connect(*args, **kwargs)
        connection.row_factory = bounded_row
        return connection

    monkeypatch.setattr(retrieval_module.sqlite3, "connect", tracked_connect)
    reader = SQLiteTraceReader(TraceRetrievalConfig(str(path)))
    try:
        with pytest.raises(TraceRetrievalError) as error:
            await reader.fetch_page(TEAM_A, trace_id)
        assert error.value.reason == "corrupted"
        assert seen and max(seen) <= 2049
    finally:
        assert await reader.close_async()
        assert await store.close_async(deadline_seconds=1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "oversized_text",
    ["x" * (1024 * 1024), "界" * 100_000],
    ids=["ascii", "multibyte_utf8"],
)
async def test_oversized_indexed_metadata_is_bounded_before_python_row_materialization(
    tmp_path, monkeypatch, oversized_text
):
    store, path = await make_store(tmp_path)
    trace_id = TraceId.new()
    original = event(TEAM_A, trace_id)
    assert (await store.write_batch_async((original.to_bytes(),)))[0].status == "inserted"
    with sqlite3.connect(path) as connection:
        connection.execute(
            "UPDATE trace_events SET event_type=? WHERE event_id=?",
            (oversized_text, original.event_id.value),
        )
    real_connect = sqlite3.connect
    seen = []
    seen_bytes = []

    def bounded_row(_cursor, row):
        for value in row:
            if type(value) is str:
                seen.append(len(value))
                seen_bytes.append(len(value.encode("utf-8")))
                if len(value) > 256:
                    raise AssertionError("unbounded metadata materialization")
        return row

    def tracked_connect(*args, **kwargs):
        connection = real_connect(*args, **kwargs)
        connection.row_factory = bounded_row
        return connection

    monkeypatch.setattr(retrieval_module.sqlite3, "connect", tracked_connect)
    reader = SQLiteTraceReader(TraceRetrievalConfig(str(path)))
    try:
        with pytest.raises(TraceRetrievalError) as error:
            await reader.fetch_page(TEAM_A, trace_id)
        assert error.value.reason == "corrupted"
        assert seen and max(seen) <= 256
        assert max(seen_bytes) <= 1024
    finally:
        assert await reader.close_async()
        assert await store.close_async(deadline_seconds=1)


@pytest.mark.asyncio
async def test_response_size_and_cursor_validation(tmp_path):
    store, path = await make_store(tmp_path)
    trace_id = TraceId.new()
    events = tuple(event(TEAM_A, trace_id).to_bytes() for _ in range(30))
    assert all(item.status == "inserted" for item in await store.write_batch_async(events))
    reader = SQLiteTraceReader(
        TraceRetrievalConfig(str(path), default_page_size=30, max_response_bytes=4096)
    )
    try:
        first = await reader.fetch_page(TEAM_A, trace_id)
        assert 1 <= len(first.events) < 30
        assert first.has_more and first.next_cursor
        assert len(serialize_page(first)) <= 4096
        second = await reader.fetch_page(TEAM_A, trace_id, cursor=first.next_cursor)
        assert second.events and second.events[0] not in first.events
        for value in ("bad", first.next_cursor + "!", "x" * 513):
            with pytest.raises(TraceRetrievalError) as error:
                await reader.fetch_page(TEAM_A, trace_id, cursor=value)
            assert error.value.reason == "invalid_parameter"
        with pytest.raises(TraceRetrievalError):
            await reader.fetch_page(TEAM_A, TraceId.new(), cursor=first.next_cursor)
    finally:
        assert await reader.close_async()
        assert await store.close_async(deadline_seconds=1)


@pytest.mark.asyncio
async def test_additive_index_migration_preserves_existing_events(tmp_path):
    store, path = await make_store(tmp_path)
    trace_id = TraceId.new()
    original = event(TEAM_A, trace_id)
    assert (await store.write_batch_async((original.to_bytes(),)))[0].status == "inserted"
    assert await store.close_async(deadline_seconds=1)
    with sqlite3.connect(path) as connection:
        connection.execute("DROP INDEX idx_trace_events_team_trace_order")
    reopened = SQLiteTraceStore(TracePersistenceConfig.for_path(str(path)))
    await reopened.initialize_async()
    reader = SQLiteTraceReader(TraceRetrievalConfig(str(path)))
    try:
        page = await reader.fetch_page(TEAM_A, trace_id)
        assert json.loads(page.events[0])["event_id"] == original.event_id.value
        assert await reopened.row_count_async() == 1
        with sqlite3.connect(path) as connection:
            indexes = connection.execute(
                "SELECT name FROM sqlite_master WHERE type='index'"
            ).fetchall()
            assert ("idx_trace_events_team_trace_order",) in indexes
    finally:
        assert await reader.close_async()
        assert await reopened.close_async(deadline_seconds=1)


@pytest.mark.asyncio
async def test_reader_remains_available_while_writer_thread_is_active(tmp_path):
    store, path = await make_store(tmp_path)
    trace_id = TraceId.new()
    first = event(TEAM_A, trace_id)
    second = event(TEAM_A, trace_id)
    assert (await store.write_batch_async((first.to_bytes(),)))[0].status == "inserted"
    started = threading.Event()
    release = threading.Event()
    original_write = store.write_batch

    def held_write(payloads):
        started.set()
        assert release.wait(3)
        return original_write(payloads)

    store.write_batch = held_write
    reader = SQLiteTraceReader(TraceRetrievalConfig(str(path)))
    write = asyncio.create_task(store.write_batch_async((second.to_bytes(),)))
    try:
        assert await asyncio.to_thread(started.wait, 1)
        before = await reader.fetch_page(TEAM_A, trace_id)
        assert len(before.events) == 1
        release.set()
        assert (await write)[0].status == "inserted"
        after = await reader.fetch_page(TEAM_A, trace_id)
        assert len(after.events) == 2
    finally:
        release.set()
        assert await reader.close_async()
        assert await store.close_async(deadline_seconds=1)


@pytest.mark.asyncio
async def test_locked_sqlite_database_returns_fixed_unavailable_error(tmp_path):
    store, path = await make_store(tmp_path)
    trace_id = TraceId.new()
    assert (await store.write_batch_async((event(TEAM_A, trace_id).to_bytes(),)))[
        0
    ].status == "inserted"
    assert await store.close_async(deadline_seconds=1)
    lock = sqlite3.connect(path, timeout=0)
    try:
        assert lock.execute("PRAGMA journal_mode=DELETE").fetchone()[0] == "delete"
        lock.execute("BEGIN EXCLUSIVE")
        reader = SQLiteTraceReader(
            TraceRetrievalConfig(str(path), busy_timeout_seconds=0.01, read_timeout_seconds=1.0)
        )
        try:
            with pytest.raises(TraceRetrievalError) as error:
                await reader.fetch_page(TEAM_A, trace_id)
            assert error.value.reason == "unavailable"
            assert str(path) not in str(error.value)
        finally:
            assert await reader.close_async()
    finally:
        lock.rollback()
        lock.close()


@pytest.mark.asyncio
async def test_cancelled_or_timed_out_read_retains_capacity_until_thread_finishes(tmp_path):
    reader = SQLiteTraceReader(
        TraceRetrievalConfig(
            str(tmp_path / "missing.sqlite3"),
            max_concurrent_reads=1,
            read_timeout_seconds=0.02,
        )
    )
    started = threading.Event()
    release = threading.Event()

    def blocked(*_args):
        started.set()
        assert release.wait(3)
        raise TraceRetrievalError("unavailable")

    reader._read = blocked
    first = asyncio.create_task(reader.fetch_page(TEAM_A, TraceId.new()))
    try:
        assert await asyncio.to_thread(started.wait, 1)
        with pytest.raises(TraceRetrievalError) as timeout:
            await first
        assert timeout.value.reason == "unavailable"
        assert reader.outstanding_reads == 1
        with pytest.raises(TraceRetrievalError) as capacity:
            await reader.fetch_page(TEAM_A, TraceId.new())
        assert capacity.value.reason == "capacity"
        assert not await reader.close_async()
    finally:
        release.set()
        assert await reader.close_async()


@pytest.mark.asyncio
async def test_cancelled_read_retains_capacity_until_worker_finishes(tmp_path):
    reader = SQLiteTraceReader(
        TraceRetrievalConfig(str(tmp_path / "missing.sqlite3"), max_concurrent_reads=1)
    )
    started = threading.Event()
    release = threading.Event()

    def blocked(*_args):
        started.set()
        assert release.wait(3)
        raise TraceRetrievalError("unavailable")

    reader._read = blocked
    task = asyncio.create_task(reader.fetch_page(TEAM_A, TraceId.new()))
    try:
        assert await asyncio.to_thread(started.wait, 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert reader.outstanding_reads == 1
        with pytest.raises(TraceRetrievalError) as error:
            await reader.fetch_page(TEAM_A, TraceId.new())
        assert error.value.reason == "capacity"
    finally:
        release.set()
        assert await reader.close_async()


@pytest.mark.asyncio
async def test_authenticated_api_is_tenant_scoped_and_disabled_by_default(tmp_path):
    store, path = await make_store(tmp_path)
    trace_id = TraceId.new()
    a = event(TEAM_A, trace_id)
    a_second = event(TEAM_A, trace_id)
    b = event(TEAM_B, trace_id)
    foreign_trace = TraceId.new()
    foreign_only = event(TEAM_B, foreign_trace)
    assert all(
        item.status == "inserted"
        for item in await store.write_batch_async(
            (a.to_bytes(), a_second.to_bytes(), b.to_bytes(), foreign_only.to_bytes())
        )
    )
    repository = InMemoryAuthRepository()
    await repository.create_team(Team(TEAM_A.team_id, TEAM_A.team_name))
    await repository.create_team(Team(TEAM_B.team_id, TEAM_B.team_name))
    settings = Settings(
        _env_file=None,
        api_key_pepper=SecretStr("synthetic-pepper-material-32-bytes-long"),
    )
    app = create_app(
        settings=settings,
        auth_repository=repository,
        trace_retrieval=TraceRetrievalConfig(str(path), default_page_size=1, max_page_size=2),
    )
    disabled = create_app(settings=settings, auth_repository=repository)
    missing_path = tmp_path / "not-created.sqlite3"
    unavailable = create_app(
        settings=settings,
        auth_repository=repository,
        trace_retrieval=TraceRetrievalConfig(str(missing_path)),
    )
    try:
        async with app.router.lifespan_context(app):
            key_a = (await app.state.auth_service.issue_key(TEAM_A.team_id)).reveal_for_delivery()
            key_b = (await app.state.auth_service.issue_key(TEAM_B.team_id)).reveal_for_delivery()
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                url = f"/v1/traces/{trace_id.value}"
                own = await client.get(url, headers={"Authorization": f"Bearer {key_a}"})
                own_next = await client.get(
                    url,
                    headers={"Authorization": f"Bearer {key_a}"},
                    params={"cursor": own.json()["next_cursor"]},
                )
                other = await client.get(url, headers={"Authorization": f"Bearer {key_b}"})
                unauthenticated = await client.get(url)
                invalid = await client.get(url, headers={"Authorization": "Bearer invalid"})
                unknown = await client.get(
                    f"/v1/traces/{TraceId.new().value}",
                    headers={"Authorization": f"Bearer {key_a}"},
                )
                foreign_to_a = await client.get(
                    f"/v1/traces/{foreign_trace.value}",
                    headers={"Authorization": f"Bearer {key_a}"},
                )
                wrong_cursor = await client.get(
                    url,
                    headers={"Authorization": f"Bearer {key_b}"},
                    params={"cursor": own.json()["next_cursor"]},
                )
                spoofed = await client.get(
                    url,
                    headers={"Authorization": f"Bearer {key_a}", "X-Team-ID": TEAM_B.team_id},
                )
                malformed = await client.get(
                    "/v1/traces/not-a-trace", headers={"Authorization": f"Bearer {key_a}"}
                )
                injection = await client.get(
                    "/v1/traces/%27%20OR%201%3D1",
                    headers={"Authorization": f"Bearer {key_a}"},
                )
                bad_limit = await client.get(
                    url, headers={"Authorization": f"Bearer {key_a}"}, params={"limit": "3"}
                )
                tenant_parameter = await client.get(
                    url,
                    headers={"Authorization": f"Bearer {key_a}"},
                    params={"team_id": TEAM_B.team_id},
                )
                assert own.status_code == other.status_code == spoofed.status_code == 200
                assert own_next.status_code == 200
                assert sorted(
                    item["event_id"] for item in own.json()["events"] + own_next.json()["events"]
                ) == sorted((a.event_id.value, a_second.event_id.value))
                assert own.json()["has_more"] is True
                assert own_next.json()["has_more"] is False
                assert own.headers["cache-control"] == "no-store"
                assert [item["event_id"] for item in other.json()["events"]] == [b.event_id.value]
                assert spoofed.json() == own.json()
                assert unauthenticated.status_code == invalid.status_code == 401
                assert unknown.status_code == 404
                assert foreign_to_a.status_code == 404
                assert foreign_to_a.json() == unknown.json()
                assert wrong_cursor.status_code == 400
                assert malformed.status_code == 400
                assert injection.status_code == bad_limit.status_code == 400
                assert tenant_parameter.status_code == 400
                sensitive = b"synthetic-sensitive-marker"
                with sqlite3.connect(path) as connection:
                    connection.execute(
                        "UPDATE trace_events SET payload=?, payload_sha256=? WHERE event_id=?",
                        (sensitive, hashlib.sha256(sensitive).hexdigest(), a.event_id.value),
                    )
                corrupted = await client.get(
                    url,
                    headers={"Authorization": f"Bearer {key_a}"},
                    params={"limit": "2"},
                )
                assert corrupted.status_code == 503
                assert corrupted.json()["error"]["code"] == "trace_corrupted"
                assert str(path) not in corrupted.text
                assert sensitive.decode("ascii") not in corrupted.text
        async with disabled.router.lifespan_context(disabled):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=disabled), base_url="http://test"
            ) as client:
                response = await client.get(
                    f"/v1/traces/{trace_id.value}",
                    headers={"Authorization": f"Bearer {key_a}"},
                )
                assert response.status_code == 503
                assert response.json()["error"]["code"] == "trace_retrieval_disabled"
        async with unavailable.router.lifespan_context(unavailable):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=unavailable), base_url="http://test"
            ) as client:
                response = await client.get(
                    f"/v1/traces/{trace_id.value}",
                    headers={"Authorization": f"Bearer {key_a}"},
                )
                assert response.status_code == 503
                assert response.json()["error"]["code"] == "trace_unavailable"
                assert str(missing_path) not in response.text
                assert not missing_path.exists()
    finally:
        assert await store.close_async(deadline_seconds=1)


@pytest.mark.asyncio
async def test_separate_application_readers_keep_database_configuration_isolated(tmp_path):
    first_store, first_path = await make_store(tmp_path / "first")
    second_store, second_path = await make_store(tmp_path / "second")
    trace_id = TraceId.new()
    first_event = event(TEAM_A, trace_id)
    second_event = event(TEAM_A, trace_id)
    assert (await first_store.write_batch_async((first_event.to_bytes(),)))[0].status == "inserted"
    assert (await second_store.write_batch_async((second_event.to_bytes(),)))[
        0
    ].status == "inserted"
    repository = InMemoryAuthRepository()
    await repository.create_team(Team(TEAM_A.team_id, TEAM_A.team_name))
    settings = Settings(
        _env_file=None,
        api_key_pepper=SecretStr("synthetic-pepper-material-32-bytes-long"),
    )
    first = create_app(
        settings=settings,
        auth_repository=repository,
        trace_retrieval=TraceRetrievalConfig(str(first_path)),
    )
    second = create_app(
        settings=settings,
        auth_repository=repository,
        trace_retrieval=TraceRetrievalConfig(str(second_path)),
    )
    try:
        async with first.router.lifespan_context(first), second.router.lifespan_context(second):
            key = (await first.state.auth_service.issue_key(TEAM_A.team_id)).reveal_for_delivery()
            assert first.state.trace_reader is not second.state.trace_reader
            async with (
                httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=first), base_url="http://test"
                ) as client_first,
                httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=second), base_url="http://test"
                ) as client_second,
            ):
                url = f"/v1/traces/{trace_id.value}"
                headers = {"Authorization": f"Bearer {key}"}
                a = await client_first.get(url, headers=headers)
                b = await client_second.get(url, headers=headers)
                assert a.status_code == b.status_code == 200
                assert a.json()["events"][0]["event_id"] == first_event.event_id.value
                assert b.json()["events"][0]["event_id"] == second_event.event_id.value
    finally:
        assert await first_store.close_async(deadline_seconds=1)
        assert await second_store.close_async(deadline_seconds=1)


@pytest.mark.asyncio
async def test_application_shutdown_cancellation_retains_active_read_and_propagates(tmp_path):
    app = create_app(
        settings=Settings(_env_file=None),
        trace_retrieval=TraceRetrievalConfig(str(tmp_path / "missing.sqlite3")),
    )
    started = threading.Event()
    release = threading.Event()
    entered_close = asyncio.Event()
    allow_shutdown = asyncio.Event()
    owned = []

    def blocked(*_args):
        started.set()
        assert release.wait(3)
        raise TraceRetrievalError("unavailable")

    async def lifespan_run():
        async with app.router.lifespan_context(app):
            reader = app.state.trace_reader
            owned.append(reader)
            reader._read = blocked
            original_close = reader.close_async

            async def observed_close():
                entered_close.set()
                return await original_close()

            reader.close_async = observed_close
            read = asyncio.create_task(reader.fetch_page(TEAM_A, TraceId.new()))
            assert await asyncio.to_thread(started.wait, 1)
            read.cancel()
            with pytest.raises(asyncio.CancelledError):
                await read
            await allow_shutdown.wait()

    task = asyncio.create_task(lifespan_run())
    try:
        assert await asyncio.to_thread(started.wait, 1)
        allow_shutdown.set()
        await asyncio.wait_for(entered_close.wait(), 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert app.state.trace_reader is None
        assert owned[0].outstanding_reads == 1
    finally:
        release.set()
        if owned:
            assert await owned[0].close_async()


@pytest.mark.asyncio
async def test_shutdown_cancellation_does_not_mask_existing_lifespan_failure(tmp_path):
    app = create_app(
        settings=Settings(_env_file=None),
        trace_retrieval=TraceRetrievalConfig(str(tmp_path / "missing.sqlite3")),
    )
    original = ValueError("synthetic startup-independent failure")
    reader = None
    with pytest.raises(ValueError) as raised:
        async with app.router.lifespan_context(app):
            reader = app.state.trace_reader
            original_close = reader.close_async

            async def cancel_after_close():
                assert await original_close()
                raise asyncio.CancelledError

            reader.close_async = cancel_after_close
            raise original
    assert raised.value is original
    assert reader is not None and reader.outstanding_reads == 0
    assert app.state.trace_reader is None


@pytest.mark.asyncio
async def test_partial_startup_failure_releases_claimed_queue_store_and_client(
    tmp_path, monkeypatch
):
    config = TracePersistenceConfig.for_path(str(tmp_path / "traces.sqlite3"))
    store = SQLiteTraceStore(config)
    queue = BoundedTraceQueue()
    clients = []

    def client_factory():
        client = httpx.AsyncClient()
        clients.append(client)
        return client

    def fail_reader(_config):
        raise ValueError("synthetic reader startup failure")

    app = create_app(
        settings=Settings(_env_file=None),
        client_factory=client_factory,
        trace_queue=queue,
        trace_persistence=config,
        trace_store=store,
        trace_retrieval=TraceRetrievalConfig(config.database_path),
    )
    monkeypatch.setitem(create_app.__globals__, "SQLiteTraceReader", fail_reader)
    with pytest.raises(ValueError, match="synthetic reader startup failure"):
        async with app.router.lifespan_context(app):
            pytest.fail("startup should fail after acquiring resources")
    assert clients and clients[0].is_closed
    assert queue.snapshot().state == "closed"
    assert store._close_completed
    assert app.state.trace_store is None
    assert app.state.trace_reader is None
