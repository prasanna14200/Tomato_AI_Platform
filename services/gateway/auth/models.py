"""Immutable authentication domain values; persisted records contain no plaintext key."""

import re
from dataclasses import dataclass, field
from datetime import UTC, datetime

from pydantic import SecretStr

_IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}\Z")
_DIGEST = re.compile(r"[0-9a-f]{64}\Z")


def validate_identifier(value: str) -> None:
    if not isinstance(value, str) or not _IDENTIFIER.fullmatch(value):
        raise ValueError("identifier must be 1-64 ASCII letters, digits, underscores, or hyphens")


def _require_utc(value: datetime) -> None:
    if (
        not isinstance(value, datetime)
        or value.tzinfo is None
        or value.utcoffset() != UTC.utcoffset(value)
    ):
        raise ValueError("timestamp must be timezone-aware UTC")


@dataclass(frozen=True, slots=True)
class Team:
    team_id: str
    name: str
    active: bool = True

    def __post_init__(self) -> None:
        validate_identifier(self.team_id)
        if not isinstance(self.name, str) or not self.name.strip() or len(self.name) > 200:
            raise ValueError("team name must be nonblank and at most 200 characters")
        if type(self.active) is not bool:
            raise ValueError("team active must be boolean")


@dataclass(frozen=True, slots=True)
class APIKeyRecord:
    key_id: str
    team_id: str
    digest: str = field(repr=False)
    active: bool = True
    created_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    revoked_at: datetime | None = None

    def __post_init__(self) -> None:
        validate_identifier(self.key_id)
        validate_identifier(self.team_id)
        if not isinstance(self.digest, str) or not _DIGEST.fullmatch(self.digest):
            raise ValueError("credential digest must be lowercase HMAC-SHA256 hex")
        if type(self.active) is not bool:
            raise ValueError("key active must be boolean")
        _require_utc(self.created_at)
        if self.revoked_at is not None:
            _require_utc(self.revoked_at)
            if self.revoked_at < self.created_at:
                raise ValueError("revocation cannot predate creation")
        if self.active == (self.revoked_at is not None):
            raise ValueError("key active and revoked_at must agree")


@dataclass(frozen=True, slots=True)
class AuthenticatedTeam:
    team_id: str
    team_name: str
    key_id: str

    def __post_init__(self) -> None:
        validate_identifier(self.team_id)
        validate_identifier(self.key_id)
        if not isinstance(self.team_name, str) or not self.team_name.strip():
            raise ValueError("authenticated team name must be nonblank")


@dataclass(frozen=True, slots=True)
class IssuedAPIKey:
    """Transient delivery object; plaintext leaves only via reveal_for_delivery()."""

    record: APIKeyRecord
    _credential: SecretStr = field(repr=False)

    def __post_init__(self) -> None:
        if not isinstance(self.record, APIKeyRecord) or not isinstance(self._credential, SecretStr):
            raise ValueError("issued key requires record and protected credential")

    def reveal_for_delivery(self) -> str:
        """Explicit internal boundary for external delivery by a later stage."""
        return self._credential.get_secret_value()
