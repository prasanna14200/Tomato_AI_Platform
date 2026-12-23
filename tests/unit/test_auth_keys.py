"""Credential and domain-model checks use synthetic secrets only."""

from datetime import UTC, datetime, timedelta, timezone

import pytest
from pydantic import SecretStr

from services.gateway.auth.errors import AuthenticationError, AuthenticationUnavailableError
from services.gateway.auth.keys import (
    MAX_CREDENTIAL_LENGTH,
    CredentialHasher,
    generate_credential,
    validate_credential,
)
from services.gateway.auth.models import APIKeyRecord, AuthenticatedTeam, IssuedAPIKey, Team

PEPPER = SecretStr("p" * 32)


def test_generated_credentials_have_expected_format_and_randomness():
    credentials = [generate_credential() for _ in range(30)]
    values = [credential.get_secret_value() for credential in credentials]
    assert len(set(values)) == 30
    assert all(
        value.startswith("tomato_") and len(value) == MAX_CREDENTIAL_LENGTH for value in values
    )
    for value in values:
        validate_credential(value)
    assert all(
        value not in repr(credential) for value, credential in zip(values, credentials, strict=True)
    )


def test_hmac_digest_is_deterministic_and_pepper_specific():
    first = "tomato_" + "A" * 43
    second = "tomato_" + "B" * 43
    hasher = CredentialHasher(PEPPER)
    assert hasher.digest(first) == hasher.digest(first)
    assert hasher.digest(first) != hasher.digest(second)
    assert hasher.digest(first) != CredentialHasher(SecretStr("q" * 32)).digest(first)
    assert len(hasher.digest(first)) == 64
    assert first not in repr(hasher)
    assert PEPPER.get_secret_value() not in repr(hasher)


@pytest.mark.parametrize("pepper", [None, SecretStr(""), SecretStr("p" * 31)])
def test_missing_or_short_pepper_fails_closed(pepper):
    with pytest.raises(AuthenticationUnavailableError):
        CredentialHasher(pepper)


@pytest.mark.parametrize(
    "credential",
    [
        "",
        "tomato_",
        "tomato_" + "x" * 42,
        "tomato_" + "x" * 44,
        "wrong_" + "x" * 43,
        "tomato_" + "!" * 43,
        "x" * 5000,
        None,
    ],
)
def test_malformed_credentials_are_rejected_without_echo(credential):
    with pytest.raises(AuthenticationError) as caught:
        validate_credential(credential)
    if credential:
        assert str(credential) not in str(caught.value)


def test_domain_records_are_immutable_secret_safe_and_utc():
    credential = generate_credential()
    digest = CredentialHasher(PEPPER).digest(credential.get_secret_value())
    record = APIKeyRecord(
        key_id="key_1", team_id="team_1", digest=digest, created_at=datetime.now(UTC)
    )
    issued = IssuedAPIKey(record=record, _credential=credential)
    authenticated = AuthenticatedTeam(team_id="team_1", team_name="Team One", key_id="key_1")
    assert issued.reveal_for_delivery() == credential.get_secret_value()
    assert digest not in repr(record)
    assert digest not in repr(issued)
    assert credential.get_secret_value() not in repr(issued)
    assert not hasattr(authenticated, "digest")
    assert not hasattr(authenticated, "credential")
    with pytest.raises(AttributeError):
        record.active = False


@pytest.mark.parametrize(
    "kwargs",
    [
        {"team_id": " ", "name": "Valid"},
        {"team_id": "team", "name": "   "},
        {"team_id": "team", "name": "Valid", "active": 1},
    ],
)
def test_invalid_team_states(kwargs):
    with pytest.raises(ValueError):
        Team(**kwargs)


def test_invalid_key_states_and_non_utc_timestamps():
    now = datetime.now(UTC)
    digest = "a" * 64
    with pytest.raises(ValueError):
        APIKeyRecord("bad id", "team", digest, created_at=now)
    with pytest.raises(ValueError):
        APIKeyRecord("key", "team", "not-a-digest", created_at=now)
    with pytest.raises(ValueError):
        APIKeyRecord("key", "team", digest, created_at=now.replace(tzinfo=None))
    with pytest.raises(ValueError):
        APIKeyRecord("key", "team", digest, created_at=now.astimezone(timezone(timedelta(hours=1))))
    with pytest.raises(ValueError):
        APIKeyRecord("key", "team", digest, active=False, created_at=now)
    with pytest.raises(ValueError):
        APIKeyRecord("key", "team", digest, created_at=now, revoked_at=now)
    with pytest.raises(ValueError):
        APIKeyRecord(
            "key",
            "team",
            digest,
            active=False,
            created_at=now,
            revoked_at=now - timedelta(seconds=1),
        )
