"""Unit tests for Stage 7.3 read-only tenant-isolated team configuration resolver."""

from __future__ import annotations

import pytest

from services.control_plane import (
    BudgetPolicySpec,
    ControlPlaneError,
    ControlPlaneRepository,
    ControlPlaneSnapshot,
    ModelAccessPolicy,
    ResolvedTeamConfig,
    TeamConfigRecord,
    TeamConfigResolver,
)
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.guardrails.cache_eligibility import CachePermissionPolicy


def _make_snapshot(version: str = "rev-1", *, alpha_name: str = "Alpha") -> ControlPlaneSnapshot:
    return ControlPlaneSnapshot.from_records(
        version=version,
        teams=[
            TeamConfigRecord(
                team_id="team-alpha",
                name=alpha_name,
                active=True,
                version="t-v1",
                model_access=ModelAccessPolicy(allowed_providers=frozenset()),
                budget_policy=BudgetPolicySpec.from_inr(
                    team_id="team-alpha",
                    rpm=60,
                    budget_inr="100.00",
                    version="b-v1",
                    accounting_required=True,
                ),
                cache_permission=CachePermissionPolicy(
                    team_id="team-alpha", enabled=False, version="c-v1"
                ),
            ),
            TeamConfigRecord(
                team_id="team-disabled",
                name="Disabled Team",
                active=False,
                version="t-v1",
            ),
        ],
        providers=[],
    )


def test_resolve_active_authenticated_team() -> None:
    snap = _make_snapshot()
    repo = ControlPlaneRepository(snap)
    resolver = TeamConfigResolver(repo)
    auth = AuthenticatedTeam(team_id="team-alpha", team_name="Alpha", key_id="key-1")

    resolved = resolver.resolve(auth)
    assert isinstance(resolved, ResolvedTeamConfig)
    assert resolved.team_id == "team-alpha"
    assert resolved.snapshot_version == "rev-1"
    assert resolved.snapshot_digest == snap.digest
    assert resolved.routing_policy is None
    assert resolved.guardrail_policy is None
    assert resolved.cache_permission is not None and resolved.cache_permission.enabled is False
    assert resolved.budget_policy is not None and resolved.budget_policy.accounting_required is True


def test_rejects_unknown_inactive_and_untrusted_identity() -> None:
    repo = ControlPlaneRepository(_make_snapshot())
    resolver = TeamConfigResolver(repo)

    unknown = AuthenticatedTeam(team_id="team-unknown", team_name="Unknown", key_id="key-9")
    with pytest.raises(ControlPlaneError) as caught:
        resolver.resolve(unknown)
    assert caught.value.reason == "team_not_found"
    assert "team-alpha" not in str(caught.value)

    disabled = AuthenticatedTeam(team_id="team-disabled", team_name="Disabled", key_id="key-2")
    with pytest.raises(ControlPlaneError) as caught:
        resolver.resolve(disabled)
    assert caught.value.reason == "team_inactive"

    with pytest.raises(ControlPlaneError) as caught:
        resolver.resolve("team-alpha")  # type: ignore[arg-type]
    assert caught.value.reason == "invalid_identifier"

    with pytest.raises(ControlPlaneError) as caught:
        TeamConfigResolver("not-a-repository")  # type: ignore[arg-type]
    assert caught.value.reason == "invalid_configuration"


def test_captured_snapshot_remains_consistent_after_repository_update() -> None:
    s1 = _make_snapshot("rev-1", alpha_name="Alpha v1")
    s2 = _make_snapshot("rev-2", alpha_name="Alpha v2")
    repo = ControlPlaneRepository(s1)
    resolver = TeamConfigResolver(repo)
    auth = AuthenticatedTeam(team_id="team-alpha", team_name="Alpha", key_id="key-1")

    pinned = resolver.capture_snapshot()
    repo.activate_snapshot(s2, expected_digest=s1.digest)

    # Pinned snapshot continues resolving rev-1 while unpinned lookup sees rev-2.
    old_view = resolver.resolve(auth, snapshot=pinned)
    new_view = resolver.resolve(auth)
    assert old_view.snapshot_version == "rev-1"
    assert old_view.team.name == "Alpha v1"
    assert old_view.snapshot_digest == s1.digest
    assert new_view.snapshot_version == "rev-2"
    assert new_view.team.name == "Alpha v2"
    assert new_view.snapshot_digest == s2.digest


def test_uninitialized_repository_fails_closed() -> None:
    resolver = TeamConfigResolver(ControlPlaneRepository())
    auth = AuthenticatedTeam(team_id="team-alpha", team_name="Alpha", key_id="key-1")
    with pytest.raises(ControlPlaneError) as caught:
        resolver.resolve(auth)
    assert caught.value.reason == "snapshot_not_initialized"
