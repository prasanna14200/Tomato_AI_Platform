"""Scripted Redis state for deterministic evaluation provisioning tests."""

import hashlib

from redis.exceptions import TimeoutError as RedisTimeoutError

from services.gateway.accounting.budget import _INIT, _READ
from shared.redis.scripts import TrustedScript


class ProvisioningRedis:
    def __init__(self) -> None:
        self.data: dict[str, dict[bytes, bytes]] = {}
        self.calls: list[str] = []
        self.lose_next_init_reply = False
        self._init_sha = TrustedScript("budget_init_v1", _INIT, lambda value: value).sha1
        self._read_sha = TrustedScript("budget_read_v1", _READ, lambda value: value).sha1

    async def ping(self) -> bool:
        return True

    async def evalsha(self, sha: str, numkeys: int, *values: object) -> object:
        if numkeys != 1 or not values or type(values[0]) is not str:
            raise AssertionError("invalid scripted Redis call")
        key = values[0]
        if sha == self._init_sha:
            self.calls.append("init")
            if key in self.data:
                return 0
            team, generation, limit = values[1:]
            self.data[key] = {
                b"team": str(team).encode(),
                b"generation": str(generation).encode(),
                b"limit": str(limit).encode(),
                b"settled": b"0",
                b"held": b"0",
                b"version": b"0",
                b"count": b"0",
            }
            if self.lose_next_init_reply:
                self.lose_next_init_reply = False
                raise RedisTimeoutError
            return 1
        if sha == self._read_sha:
            self.calls.append("read")
            state = self.data.get(key)
            if state is None:
                return [0]
            return [1, [part for pair in state.items() for part in pair]]
        raise AssertionError("unexpected trusted script")

    async def script_load(self, source: str) -> str:
        return hashlib.sha1(source.encode("utf-8"), usedforsecurity=False).hexdigest()

    async def aclose(self) -> None:
        return None
