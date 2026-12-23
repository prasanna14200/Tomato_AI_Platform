"""Async repository contract and single-process, non-durable implementation."""

import asyncio
import hmac
from abc import ABC, abstractmethod
from dataclasses import replace
from datetime import datetime

from .errors import DuplicateRecordError
from .models import APIKeyRecord, Team, _require_utc


class AuthRepository(ABC):
    @abstractmethod
    async def create_team(self, team: Team) -> Team: ...

    @abstractmethod
    async def get_team(self, team_id: str) -> Team | None: ...

    @abstractmethod
    async def store_key(self, record: APIKeyRecord) -> None: ...

    @abstractmethod
    async def get_key_by_digest(self, digest: str) -> APIKeyRecord | None: ...

    @abstractmethod
    async def revoke_key(self, key_id: str, revoked_at: datetime) -> APIKeyRecord | None: ...

    @abstractmethod
    async def disable_team(self, team_id: str) -> Team | None: ...


class InMemoryAuthRepository(AuthRepository):
    """Instance-local dictionaries protected by one asyncio lock; not durable."""

    def __init__(self) -> None:
        self._teams: dict[str, Team] = {}
        self._keys: dict[str, APIKeyRecord] = {}
        self._digest_index: dict[str, str] = {}
        self._lock = asyncio.Lock()

    async def create_team(self, team: Team) -> Team:
        async with self._lock:
            if team.team_id in self._teams:
                raise DuplicateRecordError
            self._teams[team.team_id] = team
            return team

    async def get_team(self, team_id: str) -> Team | None:
        async with self._lock:
            return self._teams.get(team_id)

    async def store_key(self, record: APIKeyRecord) -> None:
        async with self._lock:
            team = self._teams.get(record.team_id)
            if team is None:
                raise ValueError("key references an unknown team")
            if not team.active:
                raise ValueError("key references a disabled team")
            if record.key_id in self._keys or record.digest in self._digest_index:
                raise DuplicateRecordError
            self._keys[record.key_id] = record
            self._digest_index[record.digest] = record.key_id

    async def get_key_by_digest(self, digest: str) -> APIKeyRecord | None:
        async with self._lock:
            key_id = self._digest_index.get(digest)
            record = self._keys.get(key_id) if key_id is not None else None
            if record is None or not hmac.compare_digest(record.digest, digest):
                return None
            return record

    async def revoke_key(self, key_id: str, revoked_at: datetime) -> APIKeyRecord | None:
        _require_utc(revoked_at)
        async with self._lock:
            record = self._keys.get(key_id)
            if record is None:
                return None
            if not record.active:
                return record  # Idempotent: retain the first revocation timestamp.
            updated = replace(record, active=False, revoked_at=revoked_at)
            self._keys[key_id] = updated
            return updated

    async def disable_team(self, team_id: str) -> Team | None:
        async with self._lock:
            team = self._teams.get(team_id)
            if team is None:
                return None
            if not team.active:
                return team
            updated = replace(team, active=False)
            self._teams[team_id] = updated
            return updated
