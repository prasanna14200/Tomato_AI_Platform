"""Immutable tenant-aware prompt registry over exact control-plane prompt identities."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from threading import Lock
from types import MappingProxyType
from unicodedata import category

from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.guardrails.cache_identity import PromptIdentity

from .contracts import ControlPlaneSnapshot, PromptBinding, validate_snapshot
from .errors import ControlPlaneError
from .team_resolver import ResolvedTeamConfig
from .validation import require_team_id

DEFAULT_PROMPT_REGISTRY_CAPACITY = 1024
MAX_PROMPT_REGISTRY_CAPACITY = 10_000
MAX_PROMPT_REGISTRY_BYTES = 256 * 1024 * 1024
MAX_PROMPT_CONTENT_CHARS = 64 * 1024
MAX_PROMPT_METADATA_ENTRIES = 16
MAX_PROMPT_METADATA_KEY_CHARS = 64
MAX_PROMPT_METADATA_VALUE_CHARS = 512


@dataclass(frozen=True, slots=True)
class PromptDefinition:
    """A deeply immutable prompt revision for one global or team-owned identity."""

    identity: PromptIdentity
    content: str = field(repr=False)
    owner_team_id: str | None = None
    metadata: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}), repr=False)

    def __post_init__(self) -> None:
        if type(self.identity) is not PromptIdentity:
            raise ControlPlaneError("invalid_prompt_definition")
        try:
            self.identity.__post_init__()
        except (AttributeError, TypeError, ValueError):
            raise ControlPlaneError("invalid_prompt_definition") from None

        if type(self.owner_team_id) is not str and self.owner_team_id is not None:
            raise ControlPlaneError("invalid_prompt_owner")
        if self.owner_team_id is not None:
            require_team_id(self.owner_team_id, reason="invalid_prompt_owner")

        if type(self.content) is not str:
            raise ControlPlaneError("invalid_prompt_content")
        if not self.content.strip():
            raise ControlPlaneError("invalid_prompt_content")
        if len(self.content) > MAX_PROMPT_CONTENT_CHARS:
            raise ControlPlaneError("configuration_too_large")
        if "\x00" in self.content:
            raise ControlPlaneError("invalid_prompt_content")
        try:
            self.content.encode("utf-8", errors="strict")
        except UnicodeError:
            raise ControlPlaneError("invalid_prompt_content") from None
        if any(category(char) == "Cc" and char not in "\n\r\t" for char in self.content):
            raise ControlPlaneError("invalid_prompt_content")

        if not isinstance(self.metadata, Mapping):
            raise ControlPlaneError("invalid_prompt_metadata")
        try:
            items = dict(self.metadata)
        except (TypeError, ValueError):
            raise ControlPlaneError("invalid_prompt_metadata") from None
        if len(items) > MAX_PROMPT_METADATA_ENTRIES:
            raise ControlPlaneError("configuration_too_large")
        copied: dict[str, str] = {}
        for key, value in items.items():
            if (
                type(key) is not str
                or not key
                or len(key) > MAX_PROMPT_METADATA_KEY_CHARS
                or any(category(char) == "Cc" for char in key)
            ):
                raise ControlPlaneError("invalid_prompt_metadata")
            if (
                type(value) is not str
                or len(value) > MAX_PROMPT_METADATA_VALUE_CHARS
                or any(category(char) == "Cc" for char in value)
            ):
                raise ControlPlaneError("invalid_prompt_metadata")
            try:
                key.encode("utf-8", errors="strict")
                value.encode("utf-8", errors="strict")
            except UnicodeError:
                raise ControlPlaneError("invalid_prompt_metadata") from None
            copied[key] = value
        object.__setattr__(self, "metadata", MappingProxyType(copied))


@dataclass(frozen=True, slots=True)
class PromptRegistrationOutcome:
    """Registration result without exposing prompt content."""

    status: str
    identity: PromptIdentity

    def __post_init__(self) -> None:
        if type(self.status) is not str or self.status not in {"registered", "unchanged"}:
            raise ControlPlaneError("invalid_prompt_registry")
        if type(self.identity) is not PromptIdentity:
            raise ControlPlaneError("invalid_prompt_registry")


class PromptRegistry:
    """Application-scoped, bounded exact-identity prompt registry."""

    def __init__(
        self,
        *,
        capacity: int = DEFAULT_PROMPT_REGISTRY_CAPACITY,
        max_storage_bytes: int = MAX_PROMPT_REGISTRY_BYTES,
    ) -> None:
        if type(capacity) is not int or not 1 <= capacity <= MAX_PROMPT_REGISTRY_CAPACITY:
            raise ControlPlaneError("invalid_prompt_registry")
        if (
            type(max_storage_bytes) is not int
            or not 1 <= max_storage_bytes <= MAX_PROMPT_REGISTRY_BYTES
        ):
            raise ControlPlaneError("invalid_prompt_registry")
        self._capacity = capacity
        self._max_storage_bytes = max_storage_bytes
        self._stored_bytes = 0
        self._definitions: dict[PromptIdentity, PromptDefinition] = {}
        self._lock = Lock()

    @property
    def capacity(self) -> int:
        return self._capacity

    @property
    def size(self) -> int:
        with self._lock:
            return len(self._definitions)

    @property
    def stored_bytes(self) -> int:
        """UTF-8 payload bytes retained; excludes Python object and index overhead."""
        with self._lock:
            return self._stored_bytes

    def register(self, definition: PromptDefinition) -> PromptRegistrationOutcome:
        if type(definition) is not PromptDefinition:
            raise ControlPlaneError("invalid_prompt_definition")
        try:
            definition.__post_init__()
        except (AttributeError, TypeError, ValueError):
            raise ControlPlaneError("invalid_prompt_definition") from None
        payload_bytes = _definition_payload_bytes(definition)

        with self._lock:
            existing = self._definitions.get(definition.identity)
            if existing is not None:
                if existing == definition:
                    return PromptRegistrationOutcome("unchanged", definition.identity)
                raise ControlPlaneError("prompt_revision_conflict")
            if len(self._definitions) >= self._capacity:
                raise ControlPlaneError("prompt_registry_full")
            if self._stored_bytes + payload_bytes > self._max_storage_bytes:
                raise ControlPlaneError("prompt_registry_storage_full")
            self._definitions[definition.identity] = definition
            self._stored_bytes += payload_bytes
            return PromptRegistrationOutcome("registered", definition.identity)

    def lookup(
        self,
        identity: PromptIdentity,
        authenticated_team: AuthenticatedTeam,
    ) -> PromptDefinition:
        if type(identity) is not PromptIdentity:
            raise ControlPlaneError("invalid_prompt_definition")
        try:
            identity.__post_init__()
        except (AttributeError, TypeError, ValueError):
            raise ControlPlaneError("invalid_prompt_definition") from None
        if type(authenticated_team) is not AuthenticatedTeam:
            raise ControlPlaneError("invalid_identifier")
        try:
            authenticated_team.__post_init__()
        except (AttributeError, TypeError, ValueError):
            raise ControlPlaneError("invalid_identifier") from None

        with self._lock:
            definition = self._definitions.get(identity)
            if definition is None:
                raise ControlPlaneError("prompt_not_found")
            if (
                definition.owner_team_id is not None
                and definition.owner_team_id != authenticated_team.team_id
            ):
                raise ControlPlaneError("prompt_not_found")
            return definition

    def resolve_binding(
        self,
        binding: PromptBinding,
        authenticated_team: AuthenticatedTeam,
    ) -> PromptDefinition:
        if type(binding) is not PromptBinding:
            raise ControlPlaneError("invalid_prompt_binding")
        try:
            binding.__post_init__()
        except (AttributeError, TypeError, ValueError):
            raise ControlPlaneError("invalid_prompt_binding") from None
        if type(authenticated_team) is not AuthenticatedTeam:
            raise ControlPlaneError("invalid_identifier")
        try:
            authenticated_team.__post_init__()
        except (AttributeError, TypeError, ValueError):
            raise ControlPlaneError("invalid_identifier") from None

        if (
            binding.owner_team_id is not None
            and binding.owner_team_id != authenticated_team.team_id
        ):
            raise ControlPlaneError("cross_team_policy")
        definition = self.lookup(binding.identity, authenticated_team)
        if definition.owner_team_id != binding.owner_team_id:
            raise ControlPlaneError("prompt_not_found")
        return definition

    def resolve_for_team(
        self,
        resolved_team: ResolvedTeamConfig,
        authenticated_team: AuthenticatedTeam,
        *,
        snapshot: ControlPlaneSnapshot,
    ) -> PromptDefinition | None:
        if type(resolved_team) is not ResolvedTeamConfig:
            raise ControlPlaneError("invalid_configuration")
        if type(authenticated_team) is not AuthenticatedTeam:
            raise ControlPlaneError("invalid_identifier")
        try:
            authenticated_team.__post_init__()
        except (AttributeError, TypeError, ValueError):
            raise ControlPlaneError("invalid_identifier") from None
        if resolved_team.team.team_id != authenticated_team.team_id:
            raise ControlPlaneError("cross_team_policy")
        if not resolved_team.team.active:
            raise ControlPlaneError("team_inactive")
        if type(snapshot) is not ControlPlaneSnapshot:
            raise ControlPlaneError("invalid_configuration")
        validate_snapshot(snapshot)
        if (
            snapshot.version != resolved_team.snapshot_version
            or snapshot.digest != resolved_team.snapshot_digest
        ):
            raise ControlPlaneError("stale_revision")
        team = snapshot.teams.get(authenticated_team.team_id)
        if team is None or team.team_id != authenticated_team.team_id:
            raise ControlPlaneError("cross_team_policy")
        if team != resolved_team.team:
            raise ControlPlaneError("stale_revision")
        if not team.active:
            raise ControlPlaneError("team_inactive")
        binding = team.prompt_binding
        if binding != resolved_team.prompt_binding:
            raise ControlPlaneError("stale_revision")
        if binding is None:
            return None
        return self.resolve_binding(binding, authenticated_team)


def _definition_payload_bytes(definition: PromptDefinition) -> int:
    values = [
        definition.identity.prompt_id,
        definition.identity.version,
        definition.content,
    ]
    if definition.owner_team_id is not None:
        values.append(definition.owner_team_id)
    for key, value in definition.metadata.items():
        values.extend((key, value))
    return sum(len(value.encode("utf-8")) for value in values)
