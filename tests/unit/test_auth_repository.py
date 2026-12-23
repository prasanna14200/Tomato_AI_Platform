"""Single-process repository constraints, isolation, and revocation."""

import asyncio
from datetime import UTC, datetime, timedelta

import pytest

from services.gateway.auth.errors import DuplicateRecordError
from services.gateway.auth.models import APIKeyRecord, Team
from services.gateway.auth.repository import InMemoryAuthRepository


def record(key_id="key_1", team_id="team_1", digest=None):
    return APIKeyRecord(
        key_id=key_id,
        team_id=team_id,
        digest=digest or "a" * 64,
        created_at=datetime.now(UTC),
    )


@pytest.mark.asyncio
async def test_team_creation_lookup_and_duplicate_rejection():
    repository = InMemoryAuthRepository()
    team = Team("team_1", "Team One")
    assert await repository.create_team(team) == team
    assert await repository.get_team("team_1") == team
    assert await repository.get_team("missing") is None
    with pytest.raises(DuplicateRecordError):
        await repository.create_team(team)


@pytest.mark.asyncio
async def test_key_storage_lookup_uniqueness_and_team_reference():
    repository = InMemoryAuthRepository()
    with pytest.raises(ValueError, match="unknown team"):
        await repository.store_key(record())
    await repository.create_team(Team("team_1", "Team One"))
    first = record()
    await repository.store_key(first)
    assert await repository.get_key_by_digest(first.digest) == first
    assert await repository.get_key_by_digest("b" * 64) is None
    with pytest.raises(DuplicateRecordError):
        await repository.store_key(record("key_1", digest="b" * 64))
    with pytest.raises(DuplicateRecordError):
        await repository.store_key(record("key_2", digest=first.digest))
    second = record("key_2", digest="b" * 64)
    await repository.store_key(second)
    assert await repository.get_key_by_digest(second.digest) == second


@pytest.mark.asyncio
async def test_revoking_one_key_is_idempotent_and_leaves_other_key_active():
    repository = InMemoryAuthRepository()
    await repository.create_team(Team("team_1", "Team One"))
    first = record()
    second = record("key_2", digest="b" * 64)
    await repository.store_key(first)
    await repository.store_key(second)
    when = first.created_at + timedelta(seconds=1)
    revoked = await repository.revoke_key(first.key_id, when)
    assert revoked.active is False and revoked.revoked_at == when
    assert await repository.revoke_key(first.key_id, when + timedelta(days=1)) == revoked
    assert (await repository.get_key_by_digest(second.digest)).active is True
    assert await repository.revoke_key("missing", when) is None


@pytest.mark.asyncio
async def test_disabled_team_rejects_new_key_and_repositories_are_isolated():
    first = InMemoryAuthRepository()
    second = InMemoryAuthRepository()
    await first.create_team(Team("team_1", "Team One"))
    await first.disable_team("team_1")
    assert (await first.get_team("team_1")).active is False
    assert await first.disable_team("team_1") == await first.get_team("team_1")
    with pytest.raises(ValueError, match="disabled team"):
        await first.store_key(record())
    assert await second.get_team("team_1") is None


@pytest.mark.asyncio
async def test_concurrent_duplicate_digest_cannot_silently_overwrite():
    repository = InMemoryAuthRepository()
    await repository.create_team(Team("team_1", "Team One"))
    results = await asyncio.gather(
        repository.store_key(record("key_1")),
        repository.store_key(record("key_2")),
        return_exceptions=True,
    )
    assert sum(result is None for result in results) == 1
    assert sum(isinstance(result, DuplicateRecordError) for result in results) == 1
    assert len(repository._keys) == 1


def test_persisted_record_representation_excludes_plaintext():
    saved = record()
    assert "tomato_" not in repr(saved)
    assert saved.digest not in repr(saved)
