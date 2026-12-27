"""Authentication service tests use isolated repositories and synthetic credentials."""

import pytest
from pydantic import SecretStr

from services.gateway.auth.errors import (
    AuthenticationError,
    AuthenticationUnavailableError,
    DuplicateRecordError,
)
from services.gateway.auth.keys import generate_credential
from services.gateway.auth.models import Team
from services.gateway.auth.repository import InMemoryAuthRepository
from services.gateway.auth.service import AuthService
from shared.config import Settings

PEPPER = SecretStr("synthetic-pepper-material-32-bytes-long")


async def setup_service():
    repository = InMemoryAuthRepository()
    await repository.create_team(Team("team_a", "Team A"))
    return repository, AuthService(repository, PEPPER)


@pytest.mark.asyncio
async def test_issue_authenticate_trusted_identity_and_no_plaintext_storage():
    repository, service = await setup_service()
    issued = await service.issue_key("team_a")
    credential = issued.reveal_for_delivery()
    identity = await service.authenticate(credential)
    assert (identity.team_id, identity.team_name, identity.key_id) == (
        "team_a",
        "Team A",
        issued.record.key_id,
    )
    saved = await repository.get_key_by_digest(issued.record.digest)
    assert saved == issued.record
    assert saved.digest != credential
    assert credential not in repr(saved)
    assert credential not in repr(issued)
    assert not hasattr(identity, "digest")


@pytest.mark.asyncio
async def test_unknown_malformed_and_revoked_credentials_are_indistinguishable():
    _, service = await setup_service()
    issued = await service.issue_key("team_a")
    unknown = generate_credential().get_secret_value()
    for credential in (unknown, "malformed"):
        with pytest.raises(AuthenticationError) as caught:
            await service.authenticate(credential)
        assert str(caught.value) == "Invalid API key."
    assert await service.revoke_key(issued.record.key_id) is True
    assert await service.revoke_key(issued.record.key_id) is True
    with pytest.raises(AuthenticationError) as caught:
        await service.authenticate(issued.reveal_for_delivery())
    assert str(caught.value) == "Invalid API key."
    assert await service.revoke_key("missing") is False


@pytest.mark.asyncio
async def test_disabled_team_blocks_all_keys_without_affecting_other_team():
    repository, service = await setup_service()
    await repository.create_team(Team("team_b", "Team B"))
    first = await service.issue_key("team_a")
    second = await service.issue_key("team_a")
    other = await service.issue_key("team_b")
    assert await service.revoke_key(first.record.key_id) is True
    assert (await service.authenticate(second.reveal_for_delivery())).team_id == "team_a"
    assert await service.disable_team("team_a") is True
    for issued in (first, second):
        with pytest.raises(AuthenticationError):
            await service.authenticate(issued.reveal_for_delivery())
    assert (await service.authenticate(other.reveal_for_delivery())).team_id == "team_b"
    with pytest.raises(AuthenticationError):
        await service.issue_key("team_a")


@pytest.mark.asyncio
async def test_missing_team_after_key_lookup_is_rejected():
    class MissingTeamRepository(InMemoryAuthRepository):
        hide_team = False

        async def get_team(self, team_id):
            return None if self.hide_team else await super().get_team(team_id)

    repository = MissingTeamRepository()
    await repository.create_team(Team("team_a", "Team A"))
    service = AuthService(repository, PEPPER)
    issued = await service.issue_key("team_a")
    repository.hide_team = True
    with pytest.raises(AuthenticationError):
        await service.authenticate(issued.reveal_for_delivery())


@pytest.mark.asyncio
async def test_repository_failure_fails_closed_without_leaking_diagnostics():
    class FailingRepository(InMemoryAuthRepository):
        async def get_key_by_digest(self, digest):
            raise RuntimeError("synthetic sensitive repository detail")

    repository = FailingRepository()
    service = AuthService(repository, PEPPER)
    with pytest.raises(AuthenticationUnavailableError) as caught:
        await service.authenticate(generate_credential().get_secret_value())
    assert "sensitive" not in str(caught.value)


@pytest.mark.asyncio
async def test_duplicate_digest_or_id_during_issuance_is_retried_boundedly(monkeypatch):
    repository, service = await setup_service()
    original = repository.store_key
    calls = 0

    async def store_with_one_collision(record):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise DuplicateRecordError
        await original(record)

    monkeypatch.setattr(repository, "store_key", store_with_one_collision)
    issued = await service.issue_key("team_a")
    assert calls == 2
    assert (await service.authenticate(issued.reveal_for_delivery())).team_id == "team_a"


@pytest.mark.asyncio
async def test_repeated_issuance_collision_fails_closed(monkeypatch):
    repository, service = await setup_service()

    async def always_collide(_record):
        raise DuplicateRecordError

    monkeypatch.setattr(repository, "store_key", always_collide)
    with pytest.raises(AuthenticationUnavailableError):
        await service.issue_key("team_a")


@pytest.mark.asyncio
async def test_missing_configuration_and_invalid_team_fail_closed():
    repository = InMemoryAuthRepository()
    with pytest.raises(AuthenticationUnavailableError):
        AuthService(repository, None)
    with pytest.raises(AuthenticationUnavailableError):
        AuthService.from_settings(repository, Settings(_env_file=None, api_key_pepper=None))
    configured = AuthService.from_settings(
        repository, Settings(_env_file=None, api_key_pepper=PEPPER)
    )
    assert isinstance(configured, AuthService)
    service = AuthService(repository, PEPPER)
    with pytest.raises(AuthenticationError):
        await service.issue_key("missing")
    with pytest.raises(AuthenticationError):
        await service.issue_key("bad team id")


@pytest.mark.asyncio
async def test_configured_credential_bootstrap_is_idempotent_and_never_returns_plaintext():
    repository = InMemoryAuthRepository()
    service = AuthService(repository, PEPPER)
    credential = generate_credential()
    team = Team("evaluator", "Restricted evaluator")

    first = await service.provision_credential(team, credential)
    repeated = await service.provision_credential(team, credential)

    assert repeated == first
    assert (await service.authenticate(credential.get_secret_value())).team_id == "evaluator"
    assert credential.get_secret_value() not in repr(first)
    assert first.digest != credential.get_secret_value()
