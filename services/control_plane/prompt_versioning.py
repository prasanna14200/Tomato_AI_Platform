"""Process-local lifecycle management for explicitly adopted prompt versions."""

from __future__ import annotations

from dataclasses import dataclass
from threading import Lock
from typing import Literal

from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.guardrails.cache_identity import PromptIdentity

from .errors import ControlPlaneError
from .prompt_registry import MAX_PROMPT_REGISTRY_CAPACITY, PromptRegistry
from .validation import require_team_id

DEFAULT_PROMPT_VERSION_FAMILY_CAPACITY = 1024
MAX_PROMPT_VERSION_FAMILY_CAPACITY = 1024
DEFAULT_PROMPT_VERSION_CAPACITY = 10_000
MAX_PROMPT_VERSION_CAPACITY = MAX_PROMPT_REGISTRY_CAPACITY
DEFAULT_PROMPT_VERSION_HISTORY_CAPACITY = 10_000
MAX_PROMPT_VERSION_HISTORY_CAPACITY = 10_000


@dataclass(frozen=True, slots=True, eq=False, repr=False)
class PromptLifecycleAuthority:
    """Opaque process-local capability supplied by trusted control-plane wiring."""

    def __repr__(self) -> str:
        return "PromptLifecycleAuthority(<redacted>)"


@dataclass(frozen=True, slots=True)
class PromptVersionReference:
    """A prompt identity and its immutable lifecycle ownership, without prompt content."""

    identity: PromptIdentity
    owner_team_id: str | None

    def __post_init__(self) -> None:
        if type(self.identity) is not PromptIdentity:
            raise ControlPlaneError("invalid_prompt_version")
        try:
            self.identity.__post_init__()
        except (AttributeError, TypeError, ValueError):
            raise ControlPlaneError("invalid_prompt_version") from None
        if self.owner_team_id is not None:
            require_team_id(self.owner_team_id, reason="invalid_prompt_version")


@dataclass(frozen=True, slots=True)
class PromptVersionAdoptionOutcome:
    """Result of explicitly adopting a registered version into lifecycle management."""

    status: Literal["adopted", "unchanged"]
    reference: PromptVersionReference

    def __post_init__(self) -> None:
        if type(self.status) is not str or self.status not in {"adopted", "unchanged"}:
            raise ControlPlaneError("invalid_prompt_version")
        _validate_reference(self.reference)


@dataclass(frozen=True, slots=True)
class PromptVersionActivationOutcome:
    """Result of activating one exact, previously adopted version."""

    status: Literal["activated", "unchanged"]
    active_reference: PromptVersionReference
    previous_reference: PromptVersionReference | None

    def __post_init__(self) -> None:
        if type(self.status) is not str or self.status not in {"activated", "unchanged"}:
            raise ControlPlaneError("invalid_prompt_version")
        _validate_reference(self.active_reference)
        if self.previous_reference is not None:
            _validate_reference(self.previous_reference)
            _require_same_family(
                self.active_reference,
                self.previous_reference,
            )
        if (self.status == "unchanged") != (self.active_reference == self.previous_reference):
            raise ControlPlaneError("invalid_prompt_version")


@dataclass(frozen=True, slots=True)
class PromptVersionRollbackOutcome:
    """Result of rolling back to one exact previously activated version."""

    status: Literal["rolled_back", "unchanged"]
    active_reference: PromptVersionReference
    previous_reference: PromptVersionReference

    def __post_init__(self) -> None:
        if type(self.status) is not str or self.status not in {"rolled_back", "unchanged"}:
            raise ControlPlaneError("invalid_prompt_version")
        _validate_reference(self.active_reference)
        _validate_reference(self.previous_reference)
        _require_same_family(self.active_reference, self.previous_reference)
        if (self.status == "unchanged") != (self.active_reference == self.previous_reference):
            raise ControlPlaneError("invalid_prompt_version")


@dataclass(frozen=True, slots=True)
class PromptVersionHistoryEntry:
    """Immutable, content-free record of a successful lifecycle state change."""

    operation: Literal["activated", "rolled_back"]
    active_reference: PromptVersionReference
    previous_reference: PromptVersionReference | None
    sequence: int

    def __post_init__(self) -> None:
        if type(self.operation) is not str or self.operation not in {
            "activated",
            "rolled_back",
        }:
            raise ControlPlaneError("invalid_prompt_version")
        _validate_reference(self.active_reference)
        if self.previous_reference is not None:
            _validate_reference(self.previous_reference)
            _require_same_family(self.active_reference, self.previous_reference)
        if type(self.sequence) is not int or self.sequence < 1:
            raise ControlPlaneError("invalid_prompt_version")
        if self.operation == "rolled_back" and (
            self.previous_reference is None or self.active_reference == self.previous_reference
        ):
            raise ControlPlaneError("invalid_prompt_version")
        if (
            self.operation == "activated"
            and self.previous_reference is not None
            and self.active_reference == self.previous_reference
        ):
            raise ControlPlaneError("invalid_prompt_version")


@dataclass(slots=True)
class _PromptFamily:
    owner_team_id: str | None
    active_reference: PromptVersionReference | None = None


class PromptVersionManager:
    """Bounded, process-local lifecycle state over an existing prompt registry.

    The manager adopts only definitions already present in ``registry``. Team
    operations require a matching ``AuthenticatedTeam`` value. Global mutations
    additionally require the exact capability configured at construction; this
    in-process boundary is not external authentication. Existing bindings and
    snapshots remain pinned; this manager only exposes active references for
    future integration. Registry, lifecycle state, and repository activation are
    not atomic across their independent instances. History is never evicted:
    once full, state-changing activation and rollback fail without mutation.
    ``history`` is a trusted internal administrative view containing references
    across families and tenants; it must not be exposed to tenant-facing callers.
    The same capability may intentionally be configured on multiple managers;
    authorization follows trusted distribution of that exact object.
    """

    def __init__(
        self,
        registry: PromptRegistry,
        *,
        global_authority: PromptLifecycleAuthority | None = None,
        max_families: int = DEFAULT_PROMPT_VERSION_FAMILY_CAPACITY,
        max_versions: int = DEFAULT_PROMPT_VERSION_CAPACITY,
        max_history_entries: int = DEFAULT_PROMPT_VERSION_HISTORY_CAPACITY,
    ) -> None:
        if type(registry) is not PromptRegistry:
            raise ControlPlaneError("invalid_prompt_version_manager")
        if global_authority is not None and type(global_authority) is not (
            PromptLifecycleAuthority
        ):
            raise ControlPlaneError("invalid_prompt_version_manager")
        if (
            type(max_families) is not int
            or not 1 <= max_families <= MAX_PROMPT_VERSION_FAMILY_CAPACITY
            or type(max_versions) is not int
            or not 1 <= max_versions <= MAX_PROMPT_VERSION_CAPACITY
            or type(max_history_entries) is not int
            or not 1 <= max_history_entries <= MAX_PROMPT_VERSION_HISTORY_CAPACITY
        ):
            raise ControlPlaneError("invalid_prompt_version_manager")
        self._registry = registry
        self._global_authority = global_authority
        self._max_families = max_families
        self._max_versions = max_versions
        self._max_history_entries = max_history_entries
        self._families: dict[str, _PromptFamily] = {}
        self._versions: dict[PromptIdentity, PromptVersionReference] = {}
        self._history: list[PromptVersionHistoryEntry] = []
        self._lock = Lock()

    @property
    def family_count(self) -> int:
        with self._lock:
            return len(self._families)

    @property
    def version_count(self) -> int:
        with self._lock:
            return len(self._versions)

    @property
    def history(self) -> tuple[PromptVersionHistoryEntry, ...]:
        """Trusted internal audit view spanning families; never tenant-facing."""
        with self._lock:
            return tuple(self._history)

    def adopt_version(
        self,
        identity: PromptIdentity,
        authenticated_team: AuthenticatedTeam,
        *,
        authority: PromptLifecycleAuthority | None = None,
    ) -> PromptVersionAdoptionOutcome:
        """Track an existing registry definition without activating it."""
        _validate_identity(identity)
        team = _validate_authenticated_team(authenticated_team)
        try:
            definition = self._registry.lookup(identity, team)
        except ControlPlaneError as exc:
            if exc.reason == "invalid_prompt_definition":
                raise ControlPlaneError("invalid_prompt_version") from None
            raise
        reference = PromptVersionReference(identity, definition.owner_team_id)

        with self._lock:
            self._authorize(reference, team, authority)
            family = self._families.get(identity.prompt_id)
            if family is not None and family.owner_team_id != reference.owner_team_id:
                raise ControlPlaneError("prompt_version_family_conflict")
            existing = self._versions.get(identity)
            if existing is not None:
                if existing != reference:
                    raise ControlPlaneError("prompt_version_conflict")
                return PromptVersionAdoptionOutcome("unchanged", existing)
            if family is None and len(self._families) >= self._max_families:
                raise ControlPlaneError("prompt_version_capacity")
            if len(self._versions) >= self._max_versions:
                raise ControlPlaneError("prompt_version_capacity")

            if family is None:
                family = _PromptFamily(reference.owner_team_id)
                self._families[identity.prompt_id] = family
            self._versions[identity] = reference
            return PromptVersionAdoptionOutcome("adopted", reference)

    def get_version_reference(
        self,
        identity: PromptIdentity,
        authenticated_team: AuthenticatedTeam,
    ) -> PromptVersionReference:
        """Return an adopted reference; registry presence alone is not adoption."""
        _validate_identity(identity)
        team = _validate_authenticated_team(authenticated_team)
        with self._lock:
            reference = self._versions.get(identity)
            if reference is None:
                raise ControlPlaneError("prompt_version_not_found")
            self._authorize(reference, team, None, read_only=True)
            return reference

    def get_active_reference(
        self,
        prompt_id: str,
        authenticated_team: AuthenticatedTeam,
    ) -> PromptVersionReference | None:
        """Read the active reference without selecting a fallback version."""
        _validate_prompt_id(prompt_id)
        team = _validate_authenticated_team(authenticated_team)
        with self._lock:
            family = self._families.get(prompt_id)
            if family is None:
                return None
            if family.owner_team_id is not None and family.owner_team_id != team.team_id:
                return None
            return family.active_reference

    def activate(
        self,
        prompt_id: str,
        identity: PromptIdentity,
        authenticated_team: AuthenticatedTeam,
        *,
        authority: PromptLifecycleAuthority | None = None,
    ) -> PromptVersionActivationOutcome:
        """Activate an adopted version in the explicitly named prompt family."""
        _validate_prompt_id(prompt_id)
        _validate_identity(identity)
        team = _validate_authenticated_team(authenticated_team)
        if identity.prompt_id != prompt_id:
            raise ControlPlaneError("prompt_version_family_conflict")

        with self._lock:
            reference = self._versions.get(identity)
            family = self._families.get(prompt_id)
            if reference is None or family is None:
                raise ControlPlaneError("prompt_version_not_found")
            self._authorize(reference, team, authority)
            if family.active_reference == reference:
                return PromptVersionActivationOutcome("unchanged", reference, reference)
            self._require_history_capacity()
            previous = family.active_reference
            entry = PromptVersionHistoryEntry(
                "activated",
                reference,
                previous,
                len(self._history) + 1,
            )
            self._history.append(entry)
            family.active_reference = reference
            return PromptVersionActivationOutcome("activated", reference, previous)

    def rollback(
        self,
        prompt_id: str,
        identity: PromptIdentity,
        authenticated_team: AuthenticatedTeam,
        *,
        authority: PromptLifecycleAuthority | None = None,
    ) -> PromptVersionRollbackOutcome:
        """Explicitly restore an exact, previously activated version."""
        _validate_prompt_id(prompt_id)
        _validate_identity(identity)
        team = _validate_authenticated_team(authenticated_team)
        if identity.prompt_id != prompt_id:
            raise ControlPlaneError("prompt_version_family_conflict")

        with self._lock:
            reference = self._versions.get(identity)
            family = self._families.get(prompt_id)
            if reference is None or family is None:
                raise ControlPlaneError("prompt_version_not_found")
            self._authorize(reference, team, authority)
            current = family.active_reference
            if current is None:
                raise ControlPlaneError("prompt_version_not_active")
            if current == reference:
                return PromptVersionRollbackOutcome("unchanged", reference, current)
            if not any(
                entry.active_reference == reference
                and entry.active_reference.identity.prompt_id == prompt_id
                for entry in self._history
            ):
                raise ControlPlaneError("prompt_version_not_activated")
            self._require_history_capacity()
            entry = PromptVersionHistoryEntry(
                "rolled_back",
                reference,
                current,
                len(self._history) + 1,
            )
            self._history.append(entry)
            family.active_reference = reference
            return PromptVersionRollbackOutcome("rolled_back", reference, current)

    def _authorize(
        self,
        reference: PromptVersionReference,
        team: AuthenticatedTeam,
        authority: PromptLifecycleAuthority | None,
        *,
        read_only: bool = False,
    ) -> None:
        self._authorize_owner(reference.owner_team_id, team, authority, read_only=read_only)

    def _authorize_owner(
        self,
        owner_team_id: str | None,
        team: AuthenticatedTeam,
        authority: PromptLifecycleAuthority | None,
        *,
        read_only: bool = False,
    ) -> None:
        if owner_team_id is not None:
            if owner_team_id != team.team_id:
                raise ControlPlaneError("prompt_version_not_found")
            return
        if not read_only and (
            self._global_authority is None or authority is not self._global_authority
        ):
            raise ControlPlaneError("prompt_version_unauthorized")

    def _require_history_capacity(self) -> None:
        if len(self._history) >= self._max_history_entries:
            raise ControlPlaneError("prompt_version_history_full")


def _validate_identity(identity: object) -> PromptIdentity:
    if type(identity) is not PromptIdentity:
        raise ControlPlaneError("invalid_prompt_version")
    try:
        identity.__post_init__()
    except (AttributeError, TypeError, ValueError):
        raise ControlPlaneError("invalid_prompt_version") from None
    return identity


def _validate_reference(reference: object) -> PromptVersionReference:
    if type(reference) is not PromptVersionReference:
        raise ControlPlaneError("invalid_prompt_version")
    try:
        reference.__post_init__()
    except (AttributeError, TypeError, ValueError):
        raise ControlPlaneError("invalid_prompt_version") from None
    return reference


def _require_same_family(
    active_reference: PromptVersionReference,
    previous_reference: PromptVersionReference,
) -> None:
    if (
        active_reference.identity.prompt_id != previous_reference.identity.prompt_id
        or active_reference.owner_team_id != previous_reference.owner_team_id
    ):
        raise ControlPlaneError("invalid_prompt_version")


def _validate_prompt_id(prompt_id: object) -> str:
    if type(prompt_id) is not str:
        raise ControlPlaneError("invalid_prompt_version")
    try:
        PromptIdentity(prompt_id, "v1").__post_init__()
    except (TypeError, ValueError):
        raise ControlPlaneError("invalid_prompt_version") from None
    return prompt_id


def _validate_authenticated_team(team: object) -> AuthenticatedTeam:
    if type(team) is not AuthenticatedTeam:
        raise ControlPlaneError("invalid_identifier")
    try:
        team.__post_init__()
    except (AttributeError, TypeError, ValueError):
        raise ControlPlaneError("invalid_identifier") from None
    return team
