"""Contract tests for standalone prompt version lifecycle management."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import FrozenInstanceError
from threading import Barrier
from types import MappingProxyType
from unittest.mock import patch

import httpx
import pytest

from services.control_plane import (
    ControlPlaneError,
    PromptBinding,
    PromptDefinition,
    PromptLifecycleAuthority,
    PromptRegistry,
    PromptVersionActivationOutcome,
    PromptVersionHistoryEntry,
    PromptVersionManager,
    PromptVersionReference,
    PromptVersionRollbackOutcome,
)
from services.gateway.accounting.budget import BudgetAttemptAccounting, BudgetReservationService
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.guardrails.cache_identity import PromptIdentity
from services.gateway.providers.transport import ProviderTransport
from shared.redis.client import RedisFoundation

TEAM_A = AuthenticatedTeam("team-a", "Team A", "key-a")
TEAM_B = AuthenticatedTeam("team-b", "Team B", "key-b")


def _definition(
    version: str,
    *,
    prompt_id: str = "support",
    owner_team_id: str | None = "team-a",
    content: str | None = None,
) -> PromptDefinition:
    return PromptDefinition(
        identity=PromptIdentity(prompt_id, version),
        content=content if content is not None else f"Prompt body {version}",
        owner_team_id=owner_team_id,
        metadata=MappingProxyType({}),
    )


def _manager(
    definitions: tuple[PromptDefinition, ...] = (),
    *,
    owner_team_id: str | None = "team-a",
    authority: PromptLifecycleAuthority | None = None,
    max_families: int = 1024,
    max_versions: int = 10_000,
    max_history_entries: int = 10_000,
) -> tuple[PromptRegistry, PromptVersionManager]:
    registry = PromptRegistry()
    for definition in definitions:
        registry.register(definition)
    return registry, PromptVersionManager(
        registry,
        global_authority=authority,
        max_families=max_families,
        max_versions=max_versions,
        max_history_entries=max_history_entries,
    )


def _adopt(
    manager: PromptVersionManager,
    identity: PromptIdentity,
    *,
    owner_team_id: str | None = "team-a",
    authority: PromptLifecycleAuthority | None = None,
) -> None:
    team = TEAM_A if owner_team_id in (None, "team-a") else TEAM_B
    manager.adopt_version(identity, team, authority=authority)


def _team_manager(
    versions: tuple[str, ...] = ("v1", "v2"),
    *,
    max_history_entries: int = 10_000,
) -> tuple[PromptRegistry, PromptVersionManager]:
    definitions = tuple(_definition(version) for version in versions)
    registry, manager = _manager(definitions, max_history_entries=max_history_entries)
    for definition in definitions:
        manager.adopt_version(definition.identity, TEAM_A)
    return registry, manager


def _global_manager(
    versions: tuple[str, ...] = ("v1", "v2"),
    *,
    authority: PromptLifecycleAuthority | None = None,
) -> tuple[PromptRegistry, PromptVersionManager, PromptLifecycleAuthority]:
    capability = authority or PromptLifecycleAuthority()
    definitions = tuple(_definition(version, owner_team_id=None) for version in versions)
    registry, manager = _manager(definitions, owner_team_id=None, authority=capability)
    return registry, manager, capability


def test_valid_lifecycle_manager_initialization() -> None:
    registry = PromptRegistry()
    manager = PromptVersionManager(registry)
    assert manager.family_count == 0
    assert manager.version_count == 0
    assert manager.history == ()


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_families": 0},
        {"max_families": -1},
        {"max_families": True},
        {"max_families": 1.0},
        {"max_families": 1025},
        {"max_versions": 0},
        {"max_versions": -1},
        {"max_versions": False},
        {"max_versions": 1.0},
        {"max_versions": 10_001},
        {"max_history_entries": 0},
        {"max_history_entries": -1},
        {"max_history_entries": True},
        {"max_history_entries": 1.0},
        {"max_history_entries": 10_001},
    ],
)
def test_invalid_manager_configuration(kwargs: dict[str, int]) -> None:
    with pytest.raises(ControlPlaneError, match="Invalid prompt version manager"):
        PromptVersionManager(PromptRegistry(), **kwargs)


def test_empty_lifecycle_state() -> None:
    _, manager = _manager()
    assert manager.get_active_reference("support", TEAM_A) is None
    assert manager.history == ()


def test_registered_version_recognized_only_after_adoption() -> None:
    definition = _definition("v1")
    _, manager = _manager((definition,))
    with pytest.raises(ControlPlaneError, match="Prompt version was not found"):
        manager.get_version_reference(definition.identity, TEAM_A)
    result = manager.adopt_version(definition.identity, TEAM_A)
    assert result.reference == PromptVersionReference(definition.identity, "team-a")
    assert manager.get_version_reference(definition.identity, TEAM_A) == result.reference


def test_unknown_registered_version_rejected() -> None:
    _, manager = _manager()
    with pytest.raises(ControlPlaneError, match="Prompt definition was not found"):
        manager.adopt_version(PromptIdentity("support", "missing"), TEAM_A)
    assert manager.family_count == manager.version_count == 0


def test_registration_does_not_automatically_activate() -> None:
    definition = _definition("v1")
    _, manager = _manager((definition,))
    assert manager.get_active_reference("support", TEAM_A) is None
    assert manager.family_count == manager.version_count == 0


def test_explicit_first_activation() -> None:
    _, manager = _team_manager(("v1",))
    result = manager.activate("support", PromptIdentity("support", "v1"), TEAM_A)
    assert result.status == "activated"
    assert result.active_reference.identity == PromptIdentity("support", "v1")
    assert result.previous_reference is None


def test_active_reference_retrieval() -> None:
    _, manager = _team_manager(("v1",))
    expected = manager.activate("support", PromptIdentity("support", "v1"), TEAM_A)
    assert manager.get_active_reference("support", TEAM_A) == expected.active_reference


def test_activation_of_another_registered_version() -> None:
    _, manager = _team_manager()
    manager.activate("support", PromptIdentity("support", "v1"), TEAM_A)
    result = manager.activate("support", PromptIdentity("support", "v2"), TEAM_A)
    assert result.status == "activated"
    assert result.previous_reference.identity == PromptIdentity("support", "v1")
    assert manager.get_active_reference("support", TEAM_A) == result.active_reference


def test_activation_does_not_modify_registered_definition() -> None:
    definition = _definition("v1")
    registry, manager = _manager((definition,))
    manager.adopt_version(definition.identity, TEAM_A)
    manager.activate("support", definition.identity, TEAM_A)
    assert registry.lookup(definition.identity, TEAM_A) is definition
    assert registry.size == 1


def test_idempotent_repeated_activation() -> None:
    _, manager = _team_manager(("v1",))
    manager.activate("support", PromptIdentity("support", "v1"), TEAM_A)
    result = manager.activate("support", PromptIdentity("support", "v1"), TEAM_A)
    assert result.status == "unchanged"


def test_idempotent_activation_does_not_duplicate_history() -> None:
    _, manager = _team_manager(("v1",))
    identity = PromptIdentity("support", "v1")
    manager.activate("support", identity, TEAM_A)
    before = manager.history
    manager.activate("support", identity, TEAM_A)
    assert manager.history == before
    assert len(manager.history) == 1


def test_unknown_activation_target_rejected() -> None:
    _, manager = _team_manager(("v1",))
    with pytest.raises(ControlPlaneError, match="Prompt version was not found"):
        manager.activate("support", PromptIdentity("support", "missing"), TEAM_A)


def test_failed_activation_preserves_previous_state() -> None:
    _, manager = _team_manager(("v1",))
    manager.activate("support", PromptIdentity("support", "v1"), TEAM_A)
    active_before = manager.get_active_reference("support", TEAM_A)
    history_before = manager.history
    with pytest.raises(ControlPlaneError):
        manager.activate("support", PromptIdentity("support", "missing"), TEAM_A)
    assert manager.get_active_reference("support", TEAM_A) == active_before
    assert manager.history == history_before


def test_cross_family_activation_rejected() -> None:
    _, manager = _team_manager(("v1",))
    with pytest.raises(ControlPlaneError, match="family ownership or identity"):
        manager.activate("other-family", PromptIdentity("support", "v1"), TEAM_A)


def test_unauthorized_cross_team_activation_rejected() -> None:
    _, manager = _team_manager(("v1",))
    manager.activate("support", PromptIdentity("support", "v1"), TEAM_A)
    before = manager.history
    with pytest.raises(ControlPlaneError, match="Prompt version was not found"):
        manager.activate("support", PromptIdentity("support", "v1"), TEAM_B)
    assert manager.history == before


def test_private_lifecycle_lookup_conceals_version_existence() -> None:
    definition = _definition("v1", owner_team_id="team-a")
    _, manager = _manager((definition,))
    manager.adopt_version(definition.identity, TEAM_A)
    manager.activate("support", definition.identity, TEAM_A)

    with pytest.raises(ControlPlaneError) as unauthorized_lookup:
        manager.get_version_reference(definition.identity, TEAM_B)
    with pytest.raises(ControlPlaneError) as missing_lookup:
        manager.get_version_reference(PromptIdentity("support", "missing"), TEAM_B)
    assert unauthorized_lookup.value.reason == missing_lookup.value.reason

    assert manager.get_active_reference("support", TEAM_B) is None
    assert manager.get_active_reference("missing-family", TEAM_B) is None

    with pytest.raises(ControlPlaneError) as unauthorized_activation:
        manager.activate("support", definition.identity, TEAM_B)
    with pytest.raises(ControlPlaneError) as missing_activation:
        manager.activate("support", PromptIdentity("support", "missing"), TEAM_B)
    assert unauthorized_activation.value.reason == missing_activation.value.reason


def test_tenant_scoped_reads_cannot_retrieve_another_teams_version_history() -> None:
    definition = _definition("v1", owner_team_id="team-a")
    _, manager = _manager((definition,))
    manager.adopt_version(definition.identity, TEAM_A)
    manager.activate("support", definition.identity, TEAM_A)

    with pytest.raises(ControlPlaneError, match="Prompt version was not found"):
        manager.get_version_reference(definition.identity, TEAM_B)
    assert manager.get_active_reference("support", TEAM_B) is None
    assert manager.history[0].active_reference.owner_team_id == "team-a"


def test_history_is_trusted_internal_cross_tenant_administrative_view() -> None:
    first = _definition("v1", prompt_id="team-a-prompt", owner_team_id="team-a")
    second = _definition("v1", prompt_id="team-b-prompt", owner_team_id="team-b")
    _, manager = _manager((first, second))
    manager.adopt_version(first.identity, TEAM_A)
    manager.adopt_version(second.identity, TEAM_B)
    manager.activate(first.identity.prompt_id, first.identity, TEAM_A)
    manager.activate(second.identity.prompt_id, second.identity, TEAM_B)

    assert {entry.active_reference.owner_team_id for entry in manager.history} == {
        "team-a",
        "team-b",
    }
    with pytest.raises(ControlPlaneError, match="Prompt version was not found"):
        manager.get_version_reference(first.identity, TEAM_B)
    assert manager.get_active_reference(first.identity.prompt_id, TEAM_B) is None


def test_global_capability_does_not_bypass_team_ownership() -> None:
    definition = _definition("v1", owner_team_id="team-a")
    authority = PromptLifecycleAuthority()
    _, manager = _manager((definition,), authority=authority)
    manager.adopt_version(definition.identity, TEAM_A)
    before = manager.history
    with pytest.raises(ControlPlaneError, match="Prompt version was not found"):
        manager.activate("support", definition.identity, TEAM_B, authority=authority)
    assert manager.history == before


def test_authorized_team_lifecycle_operation() -> None:
    _, manager = _team_manager(("v1",))
    result = manager.activate("support", PromptIdentity("support", "v1"), TEAM_A)
    assert result.status == "activated"


def test_trusted_global_lifecycle_operation() -> None:
    _, manager, authority = _global_manager(("v1",))
    identity = PromptIdentity("support", "v1")
    adopted = manager.adopt_version(identity, TEAM_A, authority=authority)
    activated = manager.activate("support", identity, TEAM_A, authority=authority)
    assert adopted.status == "adopted"
    assert activated.status == "activated"


def test_unauthorized_global_lifecycle_mutation_rejected() -> None:
    _, manager, _ = _global_manager(("v1",))
    with pytest.raises(ControlPlaneError, match="not authorized"):
        manager.adopt_version(PromptIdentity("support", "v1"), TEAM_A)
    assert manager.family_count == manager.version_count == 0


def test_inconsistent_family_ownership_rejected_without_registry_mutation() -> None:
    definitions = (
        _definition("v1", owner_team_id="team-a"),
        _definition("v2", owner_team_id="team-b"),
    )
    registry, manager = _manager(definitions)
    manager.adopt_version(definitions[0].identity, TEAM_A)
    family_before = manager.family_count
    versions_before = manager.version_count
    with pytest.raises(ControlPlaneError, match="family ownership"):
        manager.adopt_version(definitions[1].identity, TEAM_B)
    assert manager.family_count == family_before
    assert manager.version_count == versions_before
    assert registry.size == 2
    assert registry.lookup(definitions[1].identity, TEAM_B) is definitions[1]


@pytest.mark.parametrize(
    ("first_owner", "second_owner", "first_team", "second_team"),
    [
        (None, "team-a", TEAM_A, TEAM_A),
        ("team-a", None, TEAM_A, TEAM_A),
    ],
)
def test_global_and_team_versions_cannot_change_family_owner(
    first_owner: str | None,
    second_owner: str | None,
    first_team: AuthenticatedTeam,
    second_team: AuthenticatedTeam,
) -> None:
    definitions = (
        _definition("v1", owner_team_id=first_owner),
        _definition("v2", owner_team_id=second_owner),
    )
    authority = PromptLifecycleAuthority()
    _, manager = _manager(definitions, authority=authority)
    manager.adopt_version(definitions[0].identity, first_team, authority=authority)
    with pytest.raises(ControlPlaneError, match="family ownership"):
        manager.adopt_version(definitions[1].identity, second_team, authority=authority)
    assert manager.version_count == 1


def test_failed_first_adoption_does_not_establish_family_owner() -> None:
    definition = _definition("v1", owner_team_id=None)
    authority = PromptLifecycleAuthority()
    _, manager = _manager((definition,), authority=authority)
    with pytest.raises(ControlPlaneError, match="not authorized"):
        manager.adopt_version(definition.identity, TEAM_A, authority=PromptLifecycleAuthority())
    assert manager.family_count == manager.version_count == 0
    assert (
        manager.adopt_version(definition.identity, TEAM_A, authority=authority).status == "adopted"
    )


def test_invalid_trusted_identity_rejected() -> None:
    _, manager = _manager((_definition("v1"),))
    with pytest.raises(ControlPlaneError, match="Invalid control plane identifier"):
        manager.adopt_version(PromptIdentity("support", "v1"), object())  # type: ignore[arg-type]


def test_corrupted_authenticated_team_fields_are_rejected() -> None:
    _, manager = _manager((_definition("v1"),))
    corrupted = AuthenticatedTeam("team-a", "Team A", "key-a")
    object.__setattr__(corrupted, "team_id", "not a valid team")
    with pytest.raises(ControlPlaneError, match="Invalid control plane identifier"):
        manager.adopt_version(PromptIdentity("support", "v1"), corrupted)


def test_repeated_adoption_is_idempotent() -> None:
    definition = _definition("v1")
    _, manager = _manager((definition,))
    first = manager.adopt_version(definition.identity, TEAM_A)
    second = manager.adopt_version(definition.identity, TEAM_A)
    assert first.status == "adopted"
    assert second.status == "unchanged"
    assert manager.family_count == manager.version_count == 1


def test_exact_opaque_version_identifier_preserved() -> None:
    definition = _definition("release-10")
    _, manager = _manager((definition,))
    reference = manager.adopt_version(definition.identity, TEAM_A).reference
    assert reference.identity.version == "release-10"


def test_no_automatic_highest_version_selection() -> None:
    _, manager = _team_manager(("v1", "v9"))
    assert manager.get_active_reference("support", TEAM_A) is None
    manager.activate("support", PromptIdentity("support", "v1"), TEAM_A)
    assert manager.get_active_reference("support", TEAM_A).identity.version == "v1"


def test_missing_active_version_handled_safely() -> None:
    _, manager = _team_manager(("v1",))
    assert manager.get_active_reference("support", TEAM_A) is None


def test_valid_activation_history() -> None:
    _, manager = _team_manager()
    manager.activate("support", PromptIdentity("support", "v1"), TEAM_A)
    manager.activate("support", PromptIdentity("support", "v2"), TEAM_A)
    assert [entry.operation for entry in manager.history] == ["activated", "activated"]
    assert [entry.sequence for entry in manager.history] == [1, 2]


def test_history_results_are_immutable() -> None:
    _, manager = _team_manager(("v1",))
    manager.activate("support", PromptIdentity("support", "v1"), TEAM_A)
    history = manager.history
    with pytest.raises(AttributeError):
        history.append(history[0])  # type: ignore[attr-defined]
    with pytest.raises(FrozenInstanceError):
        history[0].sequence = 2  # type: ignore[misc]


def test_inconsistent_activation_outcome_rejected() -> None:
    first = PromptVersionReference(PromptIdentity("support", "v1"), "team-a")
    second = PromptVersionReference(PromptIdentity("support", "v2"), "team-a")
    with pytest.raises(ControlPlaneError, match="Invalid prompt version lifecycle value"):
        PromptVersionActivationOutcome("unchanged", first, second)


def test_inconsistent_rollback_outcome_rejected() -> None:
    first = PromptVersionReference(PromptIdentity("support", "v1"), "team-a")
    with pytest.raises(ControlPlaneError, match="Invalid prompt version lifecycle value"):
        PromptVersionRollbackOutcome("rolled_back", first, first)


def test_inconsistent_history_relationships_rejected() -> None:
    first = PromptVersionReference(PromptIdentity("support", "v1"), "team-a")
    other_family = PromptVersionReference(PromptIdentity("other", "v2"), "team-a")
    other_owner = PromptVersionReference(PromptIdentity("support", "v2"), "team-b")
    invalid_entries = (
        ("rolled_back", first, None, 1),
        ("rolled_back", first, first, 1),
        ("activated", first, other_family, 1),
        ("activated", first, other_owner, 2),
        ("activated", first, None, 0),
    )
    for operation, active, previous, sequence in invalid_entries:
        with pytest.raises(ControlPlaneError, match="Invalid prompt version lifecycle value"):
            PromptVersionHistoryEntry(operation, active, previous, sequence)


def test_successful_rollback_to_previously_activated_version() -> None:
    _, manager = _team_manager()
    manager.activate("support", PromptIdentity("support", "v1"), TEAM_A)
    manager.activate("support", PromptIdentity("support", "v2"), TEAM_A)
    result = manager.rollback("support", PromptIdentity("support", "v1"), TEAM_A)
    assert result.status == "rolled_back"
    assert result.active_reference.identity.version == "v1"
    assert result.previous_reference.identity.version == "v2"
    assert manager.history[-1].operation == "rolled_back"


def test_repeated_rollback_to_current_version_is_idempotent() -> None:
    _, manager = _team_manager()
    first, second = PromptIdentity("support", "v1"), PromptIdentity("support", "v2")
    manager.activate("support", first, TEAM_A)
    manager.activate("support", second, TEAM_A)
    manager.rollback("support", first, TEAM_A)
    before = manager.history
    result = manager.rollback("support", first, TEAM_A)
    assert result.status == "unchanged"
    assert manager.history == before


def test_rollback_does_not_modify_prompt_content() -> None:
    first = _definition("v1", content="preserve this content")
    second = _definition("v2", content="second revision")
    registry, manager = _manager((first, second))
    manager.adopt_version(first.identity, TEAM_A)
    manager.adopt_version(second.identity, TEAM_A)
    manager.activate("support", first.identity, TEAM_A)
    manager.activate("support", second.identity, TEAM_A)
    manager.rollback("support", first.identity, TEAM_A)
    assert registry.lookup(first.identity, TEAM_A).content == "preserve this content"
    assert registry.lookup(second.identity, TEAM_A).content == "second revision"


def test_rollback_to_unknown_version_rejected() -> None:
    _, manager = _team_manager(("v1",))
    manager.activate("support", PromptIdentity("support", "v1"), TEAM_A)
    with pytest.raises(ControlPlaneError, match="Prompt version was not found"):
        manager.rollback("support", PromptIdentity("support", "missing"), TEAM_A)


def test_rollback_to_never_activated_version_rejected() -> None:
    _, manager = _team_manager()
    manager.activate("support", PromptIdentity("support", "v1"), TEAM_A)
    with pytest.raises(ControlPlaneError, match="not previously activated"):
        manager.rollback("support", PromptIdentity("support", "v2"), TEAM_A)


def test_cross_family_rollback_rejected() -> None:
    _, manager = _team_manager(("v1",))
    manager.activate("support", PromptIdentity("support", "v1"), TEAM_A)
    with pytest.raises(ControlPlaneError, match="family ownership or identity"):
        manager.rollback("other-family", PromptIdentity("support", "v1"), TEAM_A)


def test_unauthorized_rollback_rejected() -> None:
    _, manager = _team_manager()
    manager.activate("support", PromptIdentity("support", "v1"), TEAM_A)
    manager.activate("support", PromptIdentity("support", "v2"), TEAM_A)
    with pytest.raises(ControlPlaneError, match="Prompt version was not found"):
        manager.rollback("support", PromptIdentity("support", "v1"), TEAM_B)


def test_failed_rollback_preserves_state_and_history() -> None:
    _, manager = _team_manager()
    manager.activate("support", PromptIdentity("support", "v1"), TEAM_A)
    manager.activate("support", PromptIdentity("support", "v2"), TEAM_A)
    active_before = manager.get_active_reference("support", TEAM_A)
    history_before = manager.history
    with pytest.raises(ControlPlaneError):
        manager.rollback("support", PromptIdentity("support", "missing"), TEAM_A)
    assert manager.get_active_reference("support", TEAM_A) == active_before
    assert manager.history == history_before


def test_lifecycle_resource_limits_are_enforced_without_partial_mutation() -> None:
    definitions = (
        _definition("v1"),
        _definition("v2"),
        _definition("v1", prompt_id="other"),
    )
    _, manager = _manager(definitions, max_families=1, max_versions=1)
    manager.adopt_version(definitions[0].identity, TEAM_A)
    with pytest.raises(ControlPlaneError, match="capacity is exhausted"):
        manager.adopt_version(definitions[1].identity, TEAM_A)
    with pytest.raises(ControlPlaneError, match="capacity is exhausted"):
        manager.adopt_version(definitions[2].identity, TEAM_A)
    assert manager.family_count == manager.version_count == 1


def test_history_exhaustion_rejects_rollback_without_eviction_or_state_change() -> None:
    _, manager = _team_manager(("v1", "v2"), max_history_entries=2)
    first, second = PromptIdentity("support", "v1"), PromptIdentity("support", "v2")
    manager.activate("support", first, TEAM_A)
    manager.activate("support", second, TEAM_A)
    active_before, history_before = manager.get_active_reference("support", TEAM_A), manager.history
    with pytest.raises(ControlPlaneError, match="history capacity is exhausted"):
        manager.rollback("support", first, TEAM_A)
    assert manager.get_active_reference("support", TEAM_A) == active_before
    assert manager.history == history_before


def test_idempotent_activation_is_allowed_when_history_is_full() -> None:
    _, manager = _team_manager(("v1",), max_history_entries=1)
    identity = PromptIdentity("support", "v1")
    manager.activate("support", identity, TEAM_A)
    before = manager.history
    assert manager.activate("support", identity, TEAM_A).status == "unchanged"
    assert manager.history == before


def test_concurrent_activation_cannot_exceed_history_capacity() -> None:
    _, manager = _team_manager(("v1", "v2"), max_history_entries=1)
    barrier = Barrier(2)

    def activate(version: str) -> str:
        barrier.wait(timeout=2)
        try:
            manager.activate("support", PromptIdentity("support", version), TEAM_A)
            return "activated"
        except ControlPlaneError as exc:
            assert exc.reason == "prompt_version_history_full"
            return "full"

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(activate, ("v1", "v2")))
    assert sorted(results) == ["activated", "full"]
    assert len(manager.history) == 1
    assert manager.get_active_reference("support", TEAM_A) == manager.history[0].active_reference


def test_concurrent_activation_history_is_atomic() -> None:
    _, manager = _team_manager()
    barrier = Barrier(2)

    def activate(version: str) -> str:
        barrier.wait(timeout=2)
        return manager.activate("support", PromptIdentity("support", version), TEAM_A).status

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(activate, ("v1", "v2")))
    history = manager.history
    active = manager.get_active_reference("support", TEAM_A)
    assert results == ["activated", "activated"]
    assert [entry.sequence for entry in history] == [1, 2]
    assert history[-1].active_reference == active


def test_separate_manager_instance_isolation() -> None:
    definition = _definition("v1")
    registry, first = _manager((definition,))
    second = PromptVersionManager(registry)
    first.adopt_version(definition.identity, TEAM_A)
    first.activate("support", definition.identity, TEAM_A)
    assert second.get_active_reference("support", TEAM_A) is None
    assert second.family_count == second.version_count == 0


def test_explicitly_pinned_prompt_binding_remains_unchanged() -> None:
    definitions = (_definition("v1"), _definition("v2"))
    registry, manager = _manager(definitions)
    binding = PromptBinding(definitions[0].identity, owner_team_id="team-a")
    for definition in definitions:
        manager.adopt_version(definition.identity, TEAM_A)
    manager.activate("support", definitions[1].identity, TEAM_A)
    assert registry.resolve_binding(binding, TEAM_A) is definitions[0]
    assert manager.get_active_reference("support", TEAM_A).identity == definitions[1].identity
    assert binding.identity == definitions[0].identity


def test_errors_and_representations_do_not_expose_prompt_content_or_authority() -> None:
    marker = "SYNTHETIC_PROMPT_CONTENT_MARKER"
    definition = _definition("v1", content=marker, owner_team_id=None)
    authority = PromptLifecycleAuthority()
    _, manager = _manager((definition,), owner_team_id=None, authority=authority)
    with pytest.raises(ControlPlaneError) as error:
        manager.adopt_version(definition.identity, TEAM_A)
    assert marker not in str(error.value)
    assert marker not in repr(error.value)
    assert marker not in repr(authority)
    assert "authority" not in repr(manager.history)


def test_global_authority_permits_global_adoption() -> None:
    _, manager, authority = _global_manager(("v1",))
    result = manager.adopt_version(PromptIdentity("support", "v1"), TEAM_A, authority=authority)
    assert result.status == "adopted"


def test_global_authority_permits_global_activation() -> None:
    _, manager, authority = _global_manager(("v1",))
    identity = PromptIdentity("support", "v1")
    manager.adopt_version(identity, TEAM_A, authority=authority)
    assert manager.activate("support", identity, TEAM_A, authority=authority).status == "activated"


def test_global_authority_permits_global_rollback() -> None:
    _, manager, authority = _global_manager(("v1", "v2"))
    first, second = PromptIdentity("support", "v1"), PromptIdentity("support", "v2")
    for identity in (first, second):
        manager.adopt_version(identity, TEAM_A, authority=authority)
        manager.activate("support", identity, TEAM_A, authority=authority)
    result = manager.rollback("support", first, TEAM_A, authority=authority)
    assert result.status == "rolled_back"


@pytest.mark.parametrize("authority", [None, object(), "admin", True])
def test_missing_or_invalid_global_capability_rejected(authority: object) -> None:
    _, manager, _ = _global_manager(("v1",))
    with pytest.raises(ControlPlaneError, match="not authorized"):
        manager.adopt_version(
            PromptIdentity("support", "v1"),
            TEAM_A,
            authority=authority,  # type: ignore[arg-type]
        )
    assert manager.family_count == manager.version_count == 0


def test_capability_from_another_manager_is_rejected() -> None:
    _, manager, _ = _global_manager(("v1",))
    foreign = PromptLifecycleAuthority()
    with pytest.raises(ControlPlaneError, match="not authorized"):
        manager.adopt_version(PromptIdentity("support", "v1"), TEAM_A, authority=foreign)


def test_same_capability_can_be_configured_for_multiple_managers() -> None:
    authority = PromptLifecycleAuthority()
    definition = _definition("v1", owner_team_id=None)
    registry_a, manager_a = _manager((definition,), authority=authority)
    registry_b, manager_b = _manager((definition,), authority=authority)
    identity = definition.identity
    assert manager_a.adopt_version(identity, TEAM_A, authority=authority).status == "adopted"
    assert manager_b.adopt_version(identity, TEAM_A, authority=authority).status == "adopted"
    assert registry_a.size == registry_b.size == 1


def test_global_authority_is_not_exposed_in_nonempty_history_or_errors() -> None:
    marker = "SYNTHETIC_AUTHORITY_MARKER"
    authority = PromptLifecycleAuthority()
    definition = _definition("v1", owner_team_id=None, content=marker)
    _, manager = _manager((definition,), authority=authority)
    manager.adopt_version(definition.identity, TEAM_A, authority=authority)
    outcome = manager.activate("support", definition.identity, TEAM_A, authority=authority)
    assert repr(authority) not in repr(outcome)
    assert marker not in repr(manager.history)
    assert repr(authority) not in repr(manager.history)


def test_unconfigured_global_authority_never_authorizes_mutation() -> None:
    definition = _definition("v1", owner_team_id=None)
    _, manager = _manager((definition,), authority=None)
    with pytest.raises(ControlPlaneError, match="not authorized"):
        manager.adopt_version(definition.identity, TEAM_A)
    assert manager.family_count == manager.version_count == 0


def test_authenticated_team_cannot_mutate_global_state_without_capability() -> None:
    _, manager, _ = _global_manager(("v1",))
    with pytest.raises(ControlPlaneError, match="not authorized"):
        manager.adopt_version(PromptIdentity("support", "v1"), TEAM_A)
    assert manager.history == ()


def test_rejected_global_operations_preserve_active_reference_and_history() -> None:
    _, manager, authority = _global_manager(("v1", "v2"))
    first, second = PromptIdentity("support", "v1"), PromptIdentity("support", "v2")
    for identity in (first, second):
        manager.adopt_version(identity, TEAM_A, authority=authority)
    manager.activate("support", first, TEAM_A, authority=authority)
    active_before, history_before = manager.get_active_reference("support", TEAM_A), manager.history
    with pytest.raises(ControlPlaneError):
        manager.activate("support", second, TEAM_A)
    with pytest.raises(ControlPlaneError):
        manager.rollback("support", first, TEAM_A)
    assert manager.get_active_reference("support", TEAM_A) == active_before
    assert manager.history == history_before


def test_global_registry_lookup_is_unaffected_by_lifecycle_authority() -> None:
    definition = _definition("v1", owner_team_id=None)
    registry, manager, _ = _global_manager(("v1",))
    assert registry.lookup(definition.identity, TEAM_B).content == definition.content
    assert manager.get_active_reference("support", TEAM_B) is None


def test_registry_and_prompt_content_are_unchanged_by_lifecycle_operations() -> None:
    definitions = (_definition("v1"), _definition("v2"))
    registry, manager = _manager(definitions)
    original_size, original_bytes = registry.size, registry.stored_bytes
    with (
        patch.object(RedisFoundation, "execute_script", autospec=True) as redis_write,
        patch.object(httpx.AsyncClient, "send", autospec=True) as http_send,
        patch.object(ProviderTransport, "complete", autospec=True) as provider_complete,
        patch.object(ProviderTransport, "stream", autospec=True) as provider_stream,
        patch.object(BudgetReservationService, "reserve", autospec=True) as accounting_reserve,
        patch.object(BudgetAttemptAccounting, "authorize", autospec=True) as accounting_authorize,
        patch.object(BudgetAttemptAccounting, "settle", autospec=True) as accounting_settle,
    ):
        for definition in definitions:
            manager.adopt_version(definition.identity, TEAM_A)
        manager.activate("support", definitions[0].identity, TEAM_A)
        manager.activate("support", definitions[1].identity, TEAM_A)
        manager.rollback("support", definitions[0].identity, TEAM_A)
        redis_write.assert_not_awaited()
        http_send.assert_not_awaited()
        provider_complete.assert_not_awaited()
        provider_stream.assert_not_called()
        accounting_reserve.assert_not_awaited()
        accounting_authorize.assert_not_awaited()
        accounting_settle.assert_not_awaited()
    assert (registry.size, registry.stored_bytes) == (original_size, original_bytes)
    assert tuple(registry.lookup(item.identity, TEAM_A).content for item in definitions) == tuple(
        item.content for item in definitions
    )


def test_activation_and_rollback_fail_when_history_is_full_without_partial_state() -> None:
    _, manager = _team_manager(("v1", "v2"), max_history_entries=1)
    first, second = PromptIdentity("support", "v1"), PromptIdentity("support", "v2")
    manager.activate("support", first, TEAM_A)
    active_before, history_before = manager.get_active_reference("support", TEAM_A), manager.history
    with pytest.raises(ControlPlaneError, match="history capacity is exhausted"):
        manager.activate("support", second, TEAM_A)
    assert manager.get_active_reference("support", TEAM_A) == active_before
    assert manager.history == history_before


def test_concurrent_first_adoption_establishes_one_family_owner() -> None:
    definitions = (
        _definition("v1", owner_team_id="team-a"),
        _definition("v2", owner_team_id="team-b"),
    )
    _, manager = _manager(definitions)
    barrier = Barrier(2)

    def adopt(
        definition: PromptDefinition,
        team: AuthenticatedTeam,
    ) -> tuple[str, PromptIdentity]:
        barrier.wait(timeout=2)
        try:
            manager.adopt_version(definition.identity, team)
            return ("adopted", definition.identity)
        except ControlPlaneError:
            return ("rejected", definition.identity)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(
            pool.map(
                adopt,
                definitions,
                (TEAM_A, TEAM_B),
            )
        )
    assert sorted(result for result, _ in results) == ["adopted", "rejected"]
    assert manager.family_count == manager.version_count == 1
    adopted_identity = next(identity for result, identity in results if result == "adopted")
    adopted_team = TEAM_A if adopted_identity.version == "v1" else TEAM_B
    assert (
        manager.get_version_reference(adopted_identity, adopted_team).owner_team_id
        == adopted_team.team_id
    )


def test_concurrent_duplicate_adoption_is_idempotent() -> None:
    definition = _definition("v1")
    _, manager = _manager((definition,))
    barrier = Barrier(2)

    def adopt() -> str:
        barrier.wait(timeout=2)
        return manager.adopt_version(definition.identity, TEAM_A).status

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: adopt(), range(2)))
    assert sorted(results) == ["adopted", "unchanged"]
    assert manager.family_count == manager.version_count == 1


@pytest.mark.parametrize("limit", ["families", "versions"])
def test_concurrent_adoption_cannot_exceed_capacity(limit: str) -> None:
    definitions = (
        _definition("v1", prompt_id="first"),
        _definition("v1", prompt_id="second"),
    )
    kwargs = {"max_families": 1} if limit == "families" else {"max_versions": 1}
    _, manager = _manager(definitions, **kwargs)
    barrier = Barrier(2)

    def adopt(definition: PromptDefinition) -> str:
        barrier.wait(timeout=2)
        try:
            manager.adopt_version(definition.identity, TEAM_A)
            return "adopted"
        except ControlPlaneError as exc:
            assert exc.reason == "prompt_version_capacity"
            return "full"

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(adopt, definitions))
    assert sorted(results) == ["adopted", "full"]
    assert manager.family_count <= 1
    assert manager.version_count <= 1


def test_concurrent_activation_and_rollback_keep_history_consistent() -> None:
    _, manager = _team_manager(("v1", "v2", "v3"))
    first, second, third = (PromptIdentity("support", version) for version in ("v1", "v2", "v3"))
    manager.activate("support", first, TEAM_A)
    manager.activate("support", second, TEAM_A)
    barrier = Barrier(2)

    def activate_new() -> str:
        barrier.wait(timeout=2)
        return manager.activate("support", third, TEAM_A).status

    def rollback_old() -> str:
        barrier.wait(timeout=2)
        return manager.rollback("support", first, TEAM_A).status

    with ThreadPoolExecutor(max_workers=2) as pool:
        activated = pool.submit(activate_new)
        rolled_back = pool.submit(rollback_old)
        assert activated.result(timeout=3) == "activated"
        assert rolled_back.result(timeout=3) == "rolled_back"
    history = manager.history
    assert [entry.sequence for entry in history] == [1, 2, 3, 4]
    assert history[-1].active_reference == manager.get_active_reference("support", TEAM_A)
    assert all(
        history[index].previous_reference == history[index - 1].active_reference
        for index in range(1, len(history))
    )
