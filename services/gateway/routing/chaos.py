"""Bounded request-local provider unavailability directive and safe evidence."""

import re
from collections.abc import Iterable
from dataclasses import dataclass, field

from services.gateway.providers.registry import ProviderRegistry

_PROVIDER_ID = re.compile(r"[a-z][a-z0-9_-]{0,63}\Z")
_PREFIX = b"fail-provider="
_MAX_HEADER_BYTES = 96


class ChaosDirectiveError(ValueError):
    def __init__(self) -> None:
        super().__init__("Invalid chaos directive.")


@dataclass(frozen=True, slots=True)
class ChaosDirective:
    provider: str = field(repr=False)

    def __post_init__(self) -> None:
        if type(self.provider) is not str or _PROVIDER_ID.fullmatch(self.provider) is None:
            raise ChaosDirectiveError


@dataclass(frozen=True, slots=True)
class ChaosEvidence:
    provider: str = field(repr=False)
    outcome: str = "synthetic_provider_unavailable"

    def __post_init__(self) -> None:
        if (
            type(self.provider) is not str
            or _PROVIDER_ID.fullmatch(self.provider) is None
            or type(self.outcome) is not str
            or self.outcome != "synthetic_provider_unavailable"
        ):
            raise ChaosDirectiveError


def parse_chaos_header(
    raw_headers: Iterable[tuple[bytes, bytes]], registry: ProviderRegistry
) -> ChaosDirective | None:
    """Parse one exact ASGI header without normalizing ambiguous input."""
    if not isinstance(registry, ProviderRegistry):
        raise TypeError("registry must be ProviderRegistry")
    value = None
    try:
        for name, candidate in raw_headers:
            if type(name) is not bytes:
                raise ChaosDirectiveError
            lowered = name.lower()
            if lowered.strip() == b"x-tomato-chaos" and lowered != b"x-tomato-chaos":
                raise ChaosDirectiveError
            if lowered == b"x-tomato-chaos":
                if value is not None or type(candidate) is not bytes:
                    raise ChaosDirectiveError
                value = candidate
    except (TypeError, ValueError, AttributeError):
        raise ChaosDirectiveError from None
    if value is None:
        return None
    if len(value) > _MAX_HEADER_BYTES or not value.startswith(_PREFIX):
        raise ChaosDirectiveError
    name = value[len(_PREFIX) :]
    try:
        provider = name.decode("ascii")
    except UnicodeError:
        raise ChaosDirectiveError from None
    directive = ChaosDirective(provider)
    try:
        registry.get(directive.provider)
    except (LookupError, ValueError):
        raise ChaosDirectiveError from None
    return directive
