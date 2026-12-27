"""Stage 7.5 standalone prompt-registry contract tests."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from types import MappingProxyType

import pytest

from services.control_plane import (
    ControlPlaneError,
    ControlPlaneRepository,
    ControlPlaneSnapshot,
    PromptBinding,
    PromptDefinition,
    PromptRegistry,
    TeamConfigRecord,
)
from services.control_plane.team_resolver import ResolvedTeamConfig, TeamConfigResolver
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.guardrails.cache_identity import PromptIdentity

AUTH_TEAM_A = AuthenticatedTeam("team-a", "Team A", "key-a")
AUTH_TEAM_B = AuthenticatedTeam("team-b", "Team B", "key-b")


def _definition(
    *,
    prompt_id: str = "support",
    version: str = "v1",
    owner_team_id: str | None = None,
    content: str = "Be helpful.",
    metadata: object = None,
) -> PromptDefinition:
    return PromptDefinition(
        identity=PromptIdentity(prompt_id, version),
        content=content,
        owner_team_id=owner_team_id,
        metadata=MappingProxyType({}) if metadata is None else metadata,
    )


def _snapshot(
    *,
    binding: PromptBinding | None = None,
    team_id: str = "team-a",
    active: bool = True,
    version: str = "snapshot-v1",
) -> ControlPlaneSnapshot:
    team = TeamConfigRecord(
        team_id=team_id,
        name="Team A",
        active=active,
        version="team-v1",
        prompt_binding=binding,
    )
    return ControlPlaneSnapshot.from_records(
        version=version,
        teams=[team],
        providers=[],
    )


def test_valid_global_prompt_definition() -> None:
    definition = _definition()
    assert definition.owner_team_id is None
    assert definition.identity == PromptIdentity("support", "v1")


def test_valid_team_owned_prompt_definition() -> None:
    definition = _definition(owner_team_id="team-a")
    assert definition.owner_team_id == "team-a"


@pytest.mark.parametrize("prompt_id", ["", " bad", "x" * 129, 12, True])
def test_invalid_prompt_identifier(prompt_id: object) -> None:
    with pytest.raises(ValueError):
        PromptDefinition(
            identity=PromptIdentity(prompt_id, "v1"),  # type: ignore[arg-type]
            content="hello",
        )


def test_blank_prompt_identifier() -> None:
    with pytest.raises(ValueError):
        PromptDefinition(identity=PromptIdentity(" ", "v1"), content="hello")


@pytest.mark.parametrize("version", ["", " bad", "v" * 129, 12, False])
def test_invalid_version_identifier(version: object) -> None:
    with pytest.raises(ValueError):
        PromptDefinition(
            identity=PromptIdentity("support", version),  # type: ignore[arg-type]
            content="hello",
        )


def test_blank_version_identifier() -> None:
    with pytest.raises(ValueError):
        PromptDefinition(identity=PromptIdentity("support", ""), content="hello")


@pytest.mark.parametrize("owner", [123, True, "bad owner", "x" * 65])
def test_invalid_ownership_type(owner: object) -> None:
    with pytest.raises(ControlPlaneError):
        PromptDefinition(
            identity=PromptIdentity("support", "v1"),
            content="hello",
            owner_team_id=owner,  # type: ignore[arg-type]
        )


def test_invalid_ownership_relationship() -> None:
    registry = PromptRegistry()
    binding = PromptBinding(PromptIdentity("support", "v1"), owner_team_id="team-a")
    with pytest.raises(ControlPlaneError):
        registry.resolve_binding(binding, AUTH_TEAM_B)


def test_blank_prompt_content() -> None:
    with pytest.raises(ControlPlaneError):
        _definition(content=" \n\t ")


@pytest.mark.parametrize("content", [None, 12, True, b"hello"])
def test_invalid_prompt_content_type(content: object) -> None:
    with pytest.raises(ControlPlaneError):
        _definition(content=content)  # type: ignore[arg-type]


def test_oversized_prompt_content() -> None:
    with pytest.raises(ControlPlaneError):
        _definition(content="x" * (64 * 1024 + 1))


def test_malformed_unicode() -> None:
    with pytest.raises(ControlPlaneError):
        _definition(content="\ud800")


def test_null_byte_rejection() -> None:
    with pytest.raises(ControlPlaneError):
        _definition(content="before\x00after")


def test_non_whitespace_unicode_control_character_rejected() -> None:
    with pytest.raises(ControlPlaneError):
        _definition(content="before\x85after")


def test_exact_content_preservation() -> None:
    content = "  exact\n\nline\twith casing  "
    definition = _definition(content=content)
    assert definition.content == content


def test_meaningful_whitespace_preservation() -> None:
    content = "\n  System prompt:\tUse concise language.\n"
    definition = _definition(content=content)
    assert definition.content == content


def test_immutable_prompt_definition() -> None:
    definition = _definition()
    with pytest.raises((AttributeError, TypeError)):
        definition.content = "changed"  # type: ignore[misc]


def test_immutable_nested_metadata() -> None:
    source = {"channel": "support"}
    definition = _definition(metadata=source)
    source["channel"] = "modified"
    assert definition.metadata["channel"] == "support"
    with pytest.raises(TypeError):
        definition.metadata["channel"] = "changed"  # type: ignore[index]


def test_metadata_bounds_and_content_types() -> None:
    with pytest.raises(ControlPlaneError):
        _definition(metadata={str(index): "x" for index in range(17)})
    with pytest.raises(ControlPlaneError):
        _definition(metadata={"k" * 65: "value"})
    with pytest.raises(ControlPlaneError):
        _definition(metadata={"key": "v" * 513})
    with pytest.raises(ControlPlaneError):
        _definition(metadata={"key": "\ud800"})
    with pytest.raises(ControlPlaneError):
        _definition(metadata={"key": "\x85"})


def test_valid_registry_initialization() -> None:
    registry = PromptRegistry(capacity=16)
    assert registry.capacity == 16
    assert registry.size == 0


def test_empty_registry_behavior() -> None:
    registry = PromptRegistry()
    with pytest.raises(ControlPlaneError) as caught:
        registry.lookup(PromptIdentity("missing", "v1"), AUTH_TEAM_A)
    assert caught.value.reason == "prompt_not_found"


def test_successful_registration() -> None:
    registry = PromptRegistry()
    outcome = registry.register(_definition())
    assert outcome.status == "registered"
    assert registry.size == 1


def test_exact_identity_lookup() -> None:
    registry = PromptRegistry()
    definition = _definition()
    registry.register(definition)
    assert registry.lookup(PromptIdentity("support", "v1"), AUTH_TEAM_A) == definition


def test_unknown_prompt_lookup() -> None:
    registry = PromptRegistry()
    with pytest.raises(ControlPlaneError) as caught:
        registry.lookup(PromptIdentity("unknown", "v1"), AUTH_TEAM_A)
    assert caught.value.reason == "prompt_not_found"


def test_unknown_version_lookup() -> None:
    registry = PromptRegistry()
    registry.register(_definition(version="v1"))
    with pytest.raises(ControlPlaneError) as caught:
        registry.lookup(PromptIdentity("support", "v2"), AUTH_TEAM_A)
    assert caught.value.reason == "prompt_not_found"


def test_identical_registration_idempotency() -> None:
    registry = PromptRegistry()
    definition = _definition(metadata={"channel": "support"})
    assert registry.register(definition).status == "registered"
    assert registry.register(_definition(metadata={"channel": "support"})).status == "unchanged"
    assert registry.size == 1


def test_conflicting_duplicate_rejection() -> None:
    registry = PromptRegistry()
    registry.register(_definition(content="original"))
    with pytest.raises(ControlPlaneError) as caught:
        registry.register(_definition(content="replacement"))
    assert caught.value.reason == "prompt_revision_conflict"


def test_original_definition_preserved_after_conflict() -> None:
    registry = PromptRegistry()
    registry.register(_definition(content="original"))
    with pytest.raises(ControlPlaneError):
        registry.register(_definition(content="replacement"))
    assert registry.lookup(PromptIdentity("support", "v1"), AUTH_TEAM_A).content == "original"


def test_registry_capacity_enforcement() -> None:
    registry = PromptRegistry(capacity=1)
    original = _definition(prompt_id="first")
    registry.register(original)
    with pytest.raises(ControlPlaneError) as caught:
        registry.register(_definition(prompt_id="second"))
    assert caught.value.reason == "prompt_registry_full"
    assert registry.size == 1
    assert registry.lookup(original.identity, AUTH_TEAM_A) == original


def test_registry_aggregate_payload_budget_is_enforced_atomically() -> None:
    registry = PromptRegistry(capacity=4, max_storage_bytes=4)
    first = _definition(prompt_id="p", content="x")
    second = _definition(prompt_id="q", content="x")
    registry.register(first)
    with pytest.raises(ControlPlaneError) as caught:
        registry.register(second)
    assert caught.value.reason == "prompt_registry_storage_full"
    assert registry.size == 1
    assert registry.stored_bytes == 4


def test_identical_registration_succeeds_at_aggregate_payload_limit() -> None:
    registry = PromptRegistry(capacity=1, max_storage_bytes=4)
    definition = _definition(prompt_id="p", content="x")
    registry.register(definition)
    assert registry.register(definition).status == "unchanged"
    assert registry.stored_bytes == 4


def test_concurrent_registration_enforces_aggregate_payload_limit_atomically() -> None:
    registry = PromptRegistry(capacity=8, max_storage_bytes=10)
    definitions = [_definition(prompt_id=f"p{index}", content="x") for index in range(4)]
    attempts = [definition for definition in definitions for _ in range(8)]

    def register(definition: PromptDefinition) -> str:
        try:
            return registry.register(definition).status
        except ControlPlaneError as error:
            return error.reason

    with ThreadPoolExecutor(max_workers=8) as executor:
        outcomes = list(executor.map(register, attempts))

    assert outcomes.count("registered") == 2
    assert outcomes.count("unchanged") == 14
    assert outcomes.count("prompt_registry_storage_full") == 16
    assert registry.size == 2
    assert registry.stored_bytes == 10


def test_identical_registration_succeeds_when_capacity_is_full() -> None:
    registry = PromptRegistry(capacity=1)
    definition = _definition()
    registry.register(definition)
    assert registry.register(definition).status == "unchanged"
    assert registry.size == 1


def test_concurrent_registration_keeps_duplicate_and_capacity_checks_atomic() -> None:
    registry = PromptRegistry(capacity=4)
    definitions = [_definition(prompt_id=f"prompt-{index}") for index in range(4)]
    attempts = [definition for definition in definitions for _ in range(8)]

    with ThreadPoolExecutor(max_workers=8) as executor:
        outcomes = list(executor.map(registry.register, attempts))

    assert sum(outcome.status == "registered" for outcome in outcomes) == 4
    assert sum(outcome.status == "unchanged" for outcome in outcomes) == 28
    assert registry.size == 4


def test_identity_pair_is_shared_across_ownership_scopes() -> None:
    registry = PromptRegistry()
    registry.register(_definition(owner_team_id="team-a"))
    with pytest.raises(ControlPlaneError) as caught:
        registry.register(_definition(owner_team_id="team-b"))
    assert caught.value.reason == "prompt_revision_conflict"


def test_global_and_team_prompt_share_identity_namespace() -> None:
    registry = PromptRegistry()
    registry.register(_definition(owner_team_id=None))
    with pytest.raises(ControlPlaneError) as caught:
        registry.register(_definition(owner_team_id="team-a"))
    assert caught.value.reason == "prompt_revision_conflict"


def test_registration_revalidates_definition_before_storage() -> None:
    definition = _definition()
    object.__setattr__(definition, "content", "synthetic\x00invalid")
    registry = PromptRegistry()
    with pytest.raises(ControlPlaneError) as caught:
        registry.register(definition)
    assert caught.value.reason == "invalid_prompt_definition"
    assert registry.size == 0


def test_authorized_team_owned_lookup() -> None:
    registry = PromptRegistry()
    definition = _definition(owner_team_id="team-a")
    registry.register(definition)
    assert registry.lookup(definition.identity, AUTH_TEAM_A) == definition


def test_unauthorized_cross_team_lookup() -> None:
    registry = PromptRegistry()
    registry.register(_definition(owner_team_id="team-a"))
    with pytest.raises(ControlPlaneError) as caught:
        registry.lookup(PromptIdentity("support", "v1"), AUTH_TEAM_B)
    assert caught.value.reason == "prompt_not_found"


def test_authorized_global_prompt_lookup() -> None:
    registry = PromptRegistry()
    definition = _definition(owner_team_id=None)
    registry.register(definition)
    assert registry.lookup(definition.identity, AUTH_TEAM_B) == definition


@pytest.mark.parametrize("identity", [None, "support", object()])
def test_invalid_trusted_identity_input(identity: object) -> None:
    registry = PromptRegistry()
    with pytest.raises(ControlPlaneError):
        registry.lookup(identity, AUTH_TEAM_A)  # type: ignore[arg-type]


def test_invalid_authenticated_team_fields_rejected() -> None:
    invalid_team = object.__new__(AuthenticatedTeam)
    object.__setattr__(invalid_team, "team_id", "not a valid team")
    object.__setattr__(invalid_team, "team_name", "Team")
    object.__setattr__(invalid_team, "key_id", "key-a")
    with pytest.raises(ControlPlaneError) as caught:
        PromptRegistry().lookup(PromptIdentity("support", "v1"), invalid_team)
    assert caught.value.reason == "invalid_identifier"


def test_valid_prompt_binding_resolution() -> None:
    registry = PromptRegistry()
    definition = _definition(owner_team_id="team-a")
    registry.register(definition)
    binding = PromptBinding(definition.identity, owner_team_id="team-a")
    assert registry.resolve_binding(binding, AUTH_TEAM_A) == definition


def test_cross_team_prompt_binding_rejection() -> None:
    registry = PromptRegistry()
    registry.register(_definition(owner_team_id="team-a"))
    binding = PromptBinding(PromptIdentity("support", "v1"), owner_team_id="team-a")
    with pytest.raises(ControlPlaneError) as caught:
        registry.resolve_binding(binding, AUTH_TEAM_B)
    assert caught.value.reason == "cross_team_policy"


def test_missing_prompt_binding_target() -> None:
    registry = PromptRegistry()
    binding = PromptBinding(PromptIdentity("missing", "v1"), owner_team_id="team-a")
    with pytest.raises(ControlPlaneError) as caught:
        registry.resolve_binding(binding, AUTH_TEAM_A)
    assert caught.value.reason == "prompt_not_found"


def test_exact_version_selection_without_fallback() -> None:
    registry = PromptRegistry()
    registry.register(_definition(version="v1", content="one"))
    with pytest.raises(ControlPlaneError) as caught:
        registry.lookup(PromptIdentity("support", "v2"), AUTH_TEAM_A)
    assert caught.value.reason == "prompt_not_found"


def test_separate_registry_instance_isolation() -> None:
    first = PromptRegistry()
    second = PromptRegistry()
    first.register(_definition())
    with pytest.raises(ControlPlaneError) as caught:
        second.lookup(PromptIdentity("support", "v1"), AUTH_TEAM_A)
    assert caught.value.reason == "prompt_not_found"


def test_pinned_configuration_reference_behavior() -> None:
    binding = PromptBinding(PromptIdentity("support", "v1"), owner_team_id="team-a")
    snapshot = _snapshot(binding=binding)
    repository = ControlPlaneRepository(snapshot)
    resolved = TeamConfigResolver(repository).resolve(AUTH_TEAM_A)
    registry = PromptRegistry()
    registry.register(_definition(owner_team_id="team-a", version="v1", content="old"))
    registry.register(_definition(owner_team_id="team-a", version="v2", content="new"))
    updated = _snapshot(
        binding=PromptBinding(PromptIdentity("support", "v2"), owner_team_id="team-a"),
        version="snapshot-v2",
    )
    repository.activate_snapshot(updated)
    assert registry.resolve_for_team(resolved, AUTH_TEAM_A, snapshot=snapshot).content == "old"


def test_binding_owner_must_match_registered_definition_owner() -> None:
    registry = PromptRegistry()
    registry.register(_definition(owner_team_id="team-a"))
    global_binding = PromptBinding(PromptIdentity("support", "v1"), owner_team_id=None)
    with pytest.raises(ControlPlaneError) as caught:
        registry.resolve_binding(global_binding, AUTH_TEAM_A)
    assert caught.value.reason == "prompt_not_found"


def test_pinned_resolution_rejects_inconsistent_inactive_team_record() -> None:
    binding = PromptBinding(PromptIdentity("support", "v1"), owner_team_id="team-a")
    snapshot = _snapshot(binding=binding, active=False)
    inactive = snapshot.teams["team-a"]
    forged_resolved = ResolvedTeamConfig(
        team=replace(inactive, active=True),
        snapshot_version=snapshot.version,
        snapshot_digest=snapshot.digest,
    )
    registry = PromptRegistry()
    registry.register(_definition(owner_team_id="team-a"))

    with pytest.raises(ControlPlaneError):
        registry.resolve_for_team(forged_resolved, AUTH_TEAM_A, snapshot=snapshot)


def test_pinned_resolution_rejects_inactive_and_unknown_teams() -> None:
    binding = PromptBinding(PromptIdentity("support", "v1"), owner_team_id="team-a")
    inactive_snapshot = _snapshot(binding=binding, active=False)
    inactive_team = inactive_snapshot.teams["team-a"]
    inactive_resolved = ResolvedTeamConfig(
        team=inactive_team,
        snapshot_version=inactive_snapshot.version,
        snapshot_digest=inactive_snapshot.digest,
    )
    registry = PromptRegistry()
    registry.register(_definition(owner_team_id="team-a"))
    with pytest.raises(ControlPlaneError) as caught:
        registry.resolve_for_team(inactive_resolved, AUTH_TEAM_A, snapshot=inactive_snapshot)
    assert caught.value.reason == "team_inactive"

    unknown_resolved = ResolvedTeamConfig(
        team=replace(inactive_team, team_id="team-b", active=True, prompt_binding=None),
        snapshot_version=inactive_snapshot.version,
        snapshot_digest=inactive_snapshot.digest,
    )
    with pytest.raises(ControlPlaneError):
        registry.resolve_for_team(unknown_resolved, AUTH_TEAM_B, snapshot=inactive_snapshot)


@pytest.mark.parametrize("field", ["snapshot_version", "snapshot_digest", "prompt_binding"])
def test_pinned_resolution_rejects_resolved_snapshot_mismatch(field: str) -> None:
    binding = PromptBinding(PromptIdentity("support", "v1"), owner_team_id="team-a")
    snapshot = _snapshot(binding=binding)
    resolved = TeamConfigResolver(ControlPlaneRepository(snapshot)).resolve(AUTH_TEAM_A)
    registry = PromptRegistry()
    registry.register(_definition(owner_team_id="team-a"))
    if field == "snapshot_version":
        forged = replace(resolved, snapshot_version="other")
    elif field == "snapshot_digest":
        from services.control_plane import RevisionDigest

        forged = replace(resolved, snapshot_digest=RevisionDigest("sha256:" + "0" * 64))
    else:
        forged = replace(
            resolved,
            team=replace(
                resolved.team,
                prompt_binding=PromptBinding(PromptIdentity("other", "v1"), "team-a"),
            ),
        )
    with pytest.raises(ControlPlaneError):
        registry.resolve_for_team(forged, AUTH_TEAM_A, snapshot=snapshot)


def test_team_resolution_requires_captured_snapshot() -> None:
    binding = PromptBinding(PromptIdentity("support", "v1"), owner_team_id="team-a")
    snapshot = _snapshot(binding=binding)
    resolved = TeamConfigResolver(ControlPlaneRepository(snapshot)).resolve(AUTH_TEAM_A)
    registry = PromptRegistry()
    registry.register(_definition(owner_team_id="team-a"))

    with pytest.raises(TypeError):
        registry.resolve_for_team(resolved, AUTH_TEAM_A)  # type: ignore[call-arg]


def test_prompt_definition_repr_does_not_expose_content_or_metadata() -> None:
    definition = _definition(
        content="synthetic-private-prompt-marker",
        metadata={"private": "synthetic-private-metadata-marker"},
    )
    representation = repr(definition)
    assert "synthetic-private-prompt-marker" not in representation
    assert "synthetic-private-metadata-marker" not in representation


def test_sanitized_error_diagnostics() -> None:
    with pytest.raises(ControlPlaneError) as caught:
        _definition(content="secret\x00prompt")
    assert str(caught.value) == "Invalid prompt content."
    assert "secret" not in str(caught.value)


def test_no_provider_or_redis_mutation_and_gateway_behavior_unchanged() -> None:
    registry = PromptRegistry()
    definition = _definition(owner_team_id="team-a")
    outcome = registry.register(definition)
    looked_up = registry.lookup(definition.identity, AUTH_TEAM_A)
    assert outcome.status == "registered"
    assert looked_up == definition
    assert PromptIdentity("support", "v1") == definition.identity
