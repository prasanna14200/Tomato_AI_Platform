"""Trusted per-team routing policy storage; no public management route."""

import asyncio
from abc import ABC, abstractmethod

from services.gateway.auth.models import validate_identifier

from .models import RoutingPolicy


class RoutingPolicyRepository(ABC):
    @abstractmethod
    async def get(self, team_id: str) -> RoutingPolicy | None: ...

    @abstractmethod
    async def set(self, team_id: str, policy: RoutingPolicy) -> None: ...

    @abstractmethod
    async def remove(self, team_id: str) -> None: ...


class InMemoryRoutingPolicyRepository(RoutingPolicyRepository):
    """Instance-local, lock-protected records that disappear on restart."""

    def __init__(self) -> None:
        self._policies: dict[str, RoutingPolicy] = {}
        self._lock = asyncio.Lock()

    async def get(self, team_id: str) -> RoutingPolicy | None:
        validate_identifier(team_id)
        async with self._lock:
            return self._policies.get(team_id)

    async def set(self, team_id: str, policy: RoutingPolicy) -> None:
        validate_identifier(team_id)
        if not isinstance(policy, RoutingPolicy):
            raise TypeError("policy must be RoutingPolicy")
        async with self._lock:
            self._policies[team_id] = policy

    async def remove(self, team_id: str) -> None:
        validate_identifier(team_id)
        async with self._lock:
            self._policies.pop(team_id, None)
