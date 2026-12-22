"""Instance-owned provider registry; selection policy lives elsewhere."""

import re

from .base import ProviderAdapter


class ProviderRegistry:
    def __init__(self) -> None:
        self._providers: dict[str, ProviderAdapter] = {}

    def register(self, adapter: ProviderAdapter) -> None:
        if not isinstance(adapter, ProviderAdapter):
            raise TypeError("adapter must implement ProviderAdapter")
        name = adapter.name
        if not isinstance(name, str) or not name.strip():
            raise ValueError("provider name must not be blank")
        if not re.fullmatch(r"[a-z][a-z0-9_-]*", name):
            raise ValueError("provider name must be a stable lowercase identifier")
        if name in self._providers:
            raise ValueError("provider is already registered")
        self._providers[name] = adapter

    def get(self, name: str) -> ProviderAdapter:
        if not isinstance(name, str) or not name.strip():
            raise ValueError("provider name must not be blank")
        try:
            return self._providers[name]
        except KeyError:
            raise LookupError("provider is not registered") from None

    def names(self) -> tuple[str, ...]:
        return tuple(sorted(self._providers))
