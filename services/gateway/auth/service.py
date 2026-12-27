"""Internal issuance, authentication and revocation using trusted records."""

import hashlib
import hmac
from datetime import UTC, datetime
from uuid import uuid4

from pydantic import SecretStr

from shared.config import Settings

from .errors import AuthenticationError, AuthenticationUnavailableError, DuplicateRecordError
from .keys import CredentialHasher, generate_credential, validate_credential
from .models import APIKeyRecord, AuthenticatedTeam, IssuedAPIKey, Team, validate_identifier
from .repository import AuthRepository

_MAX_ISSUE_ATTEMPTS = 5


class AuthService:
    """Uses one injected repository; no identity or authentication cache."""

    def __init__(self, repository: AuthRepository, pepper: SecretStr | None) -> None:
        if not isinstance(repository, AuthRepository):
            raise TypeError("repository must implement AuthRepository")
        self._repository = repository
        self._hasher = CredentialHasher(pepper)

    @classmethod
    def from_settings(cls, repository: AuthRepository, settings: Settings) -> "AuthService":
        """Use the existing API_KEY_PEPPER setting; missing material fails closed."""
        return cls(repository, settings.api_key_pepper)

    async def issue_key(self, team_id: str) -> IssuedAPIKey:
        """Issue internally; retry duplicate digests or IDs a bounded number of times."""
        try:
            validate_identifier(team_id)
        except ValueError:
            raise AuthenticationError from None
        try:
            team = await self._repository.get_team(team_id)
        except Exception:
            raise AuthenticationUnavailableError from None
        if team is None or not team.active:
            raise AuthenticationError
        for _ in range(_MAX_ISSUE_ATTEMPTS):
            credential = generate_credential()
            digest = self._hasher.digest(credential.get_secret_value())
            record = APIKeyRecord(
                key_id=uuid4().hex,
                team_id=team_id,
                digest=digest,
                created_at=datetime.now(UTC),
            )
            try:
                await self._repository.store_key(record)
            except DuplicateRecordError:
                continue
            except ValueError:
                raise AuthenticationError from None
            except Exception:
                raise AuthenticationUnavailableError from None
            return IssuedAPIKey(record=record, _credential=credential)
        raise AuthenticationUnavailableError

    async def provision_credential(self, team: Team, credential: SecretStr) -> APIKeyRecord:
        """Idempotently install a configured credential without persisting its plaintext."""
        if type(team) is not Team or not isinstance(credential, SecretStr):
            raise AuthenticationError
        try:
            team.__post_init__()
            digest = self._hasher.digest(credential.get_secret_value())
        except (AuthenticationError, TypeError, ValueError):
            raise AuthenticationError from None

        try:
            current_team = await self._repository.get_team(team.team_id)
            if current_team is None:
                try:
                    await self._repository.create_team(team)
                except DuplicateRecordError:
                    pass
                current_team = await self._repository.get_team(team.team_id)
            if current_team != team:
                raise AuthenticationError

            existing = await self._repository.get_key_by_digest(digest)
            if existing is not None:
                if existing.team_id != team.team_id or not existing.active:
                    raise AuthenticationError
                return existing

            key_id = "bootstrap_" + hashlib.sha256(
                digest.encode("ascii"), usedforsecurity=False
            ).hexdigest()[:32]
            record = APIKeyRecord(
                key_id=key_id,
                team_id=team.team_id,
                digest=digest,
                created_at=datetime.now(UTC),
            )
            await self._repository.store_key(record)
            return record
        except AuthenticationError:
            raise
        except DuplicateRecordError:
            try:
                existing = await self._repository.get_key_by_digest(digest)
            except Exception:
                raise AuthenticationUnavailableError from None
            if (
                existing is not None
                and existing.team_id == team.team_id
                and existing.active
            ):
                return existing
            raise AuthenticationUnavailableError from None
        except Exception:
            raise AuthenticationUnavailableError from None

    async def authenticate(self, credential: str) -> AuthenticatedTeam:
        validate_credential(credential)
        digest = self._hasher.digest(credential)
        try:
            record = await self._repository.get_key_by_digest(digest)
            if (
                record is None
                or not hmac.compare_digest(record.digest, digest)
                or not record.active
            ):
                raise AuthenticationError
            team = await self._repository.get_team(record.team_id)
            if team is None or not team.active or team.team_id != record.team_id:
                raise AuthenticationError
            return AuthenticatedTeam(
                team_id=team.team_id, team_name=team.name, key_id=record.key_id
            )
        except AuthenticationError:
            raise
        except Exception:
            raise AuthenticationUnavailableError from None

    async def revoke_key(self, key_id: str) -> bool:
        """Idempotent internal operation; return False only for an unknown ID."""
        try:
            validate_identifier(key_id)
            record = await self._repository.revoke_key(key_id, datetime.now(UTC))
        except ValueError:
            raise AuthenticationError from None
        except Exception:
            raise AuthenticationUnavailableError from None
        return record is not None

    async def disable_team(self, team_id: str) -> bool:
        try:
            validate_identifier(team_id)
            team = await self._repository.disable_team(team_id)
        except ValueError:
            raise AuthenticationError from None
        except Exception:
            raise AuthenticationUnavailableError from None
        return team is not None
