"""Unit tests for Stage 7.3 atomic single-snapshot control plane repository."""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from services.control_plane import (
    ActivationOutcome,
    ControlPlaneError,
    ControlPlaneRepository,
    ControlPlaneSnapshot,
    ModelAccessPolicy,
    TeamConfigRecord,
)


def _snap(version: str, *, team_name: str = "Alpha") -> ControlPlaneSnapshot:
    return ControlPlaneSnapshot.from_records(
        version=version,
        teams=[
            TeamConfigRecord(
                team_id="team-alpha",
                name=team_name,
                active=True,
                version="t-v1",
                model_access=ModelAccessPolicy(allowed_providers=frozenset()),
            )
        ],
        providers=[],
    )


def test_repository_initialization_and_activation_lifecycle() -> None:
    repo = ControlPlaneRepository()
    assert repo.get_snapshot() is None
    assert repo.get_revision() is None
    with pytest.raises(ControlPlaneError) as caught:
        repo.require_snapshot()
    assert caught.value.reason == "snapshot_not_initialized"

    s1 = _snap("rev-1")
    outcome = repo.activate_snapshot(s1)
    assert outcome == ActivationOutcome(status="activated", version="rev-1", digest=s1.digest)
    assert repo.get_snapshot() is s1
    assert repo.get_revision() == ("rev-1", s1.digest)

    # Same revision + same digest is idempotent.
    repeat = repo.activate_snapshot(_snap("rev-1"))
    assert repeat == ActivationOutcome(status="unchanged", version="rev-1", digest=s1.digest)
    assert repo.get_snapshot() is s1

    # Same revision + different digest fails without replacing active snapshot.
    conflicting = _snap("rev-1", team_name="Mutated Alpha")
    with pytest.raises(ControlPlaneError) as caught:
        repo.activate_snapshot(conflicting)
    assert caught.value.reason == "revision_conflict"
    assert repo.get_snapshot() is s1

    # New revision atomically replaces active snapshot; old reference remains valid.
    s2 = _snap("rev-2", team_name="Alpha v2")
    out2 = repo.activate_snapshot(s2, expected_version="rev-1", expected_digest=s1.digest)
    assert out2 == ActivationOutcome(status="activated", version="rev-2", digest=s2.digest)
    assert repo.get_snapshot() is s2
    assert s1.teams["team-alpha"].name == "Alpha"
    assert s2.teams["team-alpha"].name == "Alpha v2"


def test_repository_rejects_invalid_and_stale_updates_preserving_active() -> None:
    s1 = _snap("rev-1")
    repo = ControlPlaneRepository(s1)

    with pytest.raises(ControlPlaneError) as caught:
        repo.activate_snapshot("not-a-snapshot")  # type: ignore[arg-type]
    assert caught.value.reason == "invalid_configuration"
    assert repo.get_snapshot() is s1

    s2 = _snap("rev-2")
    with pytest.raises(ControlPlaneError) as caught:
        repo.activate_snapshot(s2, expected_version="rev-0")
    assert caught.value.reason == "stale_revision"
    assert repo.get_snapshot() is s1

    wrong_digest = _snap("rev-9").digest
    with pytest.raises(ControlPlaneError) as caught:
        repo.activate_snapshot(s2, expected_digest=wrong_digest)
    assert caught.value.reason == "stale_revision"
    assert repo.get_snapshot() is s1

    empty = ControlPlaneRepository()
    with pytest.raises(ControlPlaneError) as caught:
        empty.activate_snapshot(s1, expected_version="rev-0")
    assert caught.value.reason == "stale_revision"
    assert empty.get_snapshot() is None


def test_separate_repository_instances_are_isolated() -> None:
    s1 = _snap("rev-1")
    s2 = _snap("rev-2")
    repo_a = ControlPlaneRepository(s1)
    repo_b = ControlPlaneRepository(s2)
    assert repo_a.get_revision() == ("rev-1", s1.digest)
    assert repo_b.get_revision() == ("rev-2", s2.digest)
    repo_a.activate_snapshot(_snap("rev-3"))
    assert repo_b.get_revision() == ("rev-2", s2.digest)


def test_concurrent_update_conflict_and_reader_consistency() -> None:
    s1 = _snap("rev-1", team_name="v1")
    s2 = _snap("rev-2", team_name="v2")
    s3 = _snap("rev-3", team_name="v3")
    repo = ControlPlaneRepository(s1)
    barrier = threading.Barrier(4)

    def attempt_update(candidate: ControlPlaneSnapshot) -> str:
        barrier.wait()
        try:
            outcome = repo.activate_snapshot(candidate, expected_digest=s1.digest)
            return outcome.status
        except ControlPlaneError as exc:
            return exc.reason

    def reader() -> tuple[str, str]:
        barrier.wait()
        snap = repo.require_snapshot()
        # Snapshot version and team name must always belong to the same revision.
        return (snap.version, snap.teams["team-alpha"].name)

    with ThreadPoolExecutor(max_workers=4) as pool:
        f_u2 = pool.submit(attempt_update, s2)
        f_u3 = pool.submit(attempt_update, s3)
        f_r1 = pool.submit(reader)
        f_r2 = pool.submit(reader)
        results = sorted([f_u2.result(), f_u3.result()])
        observed = [f_r1.result(), f_r2.result()]

    assert results == ["activated", "stale_revision"]
    for version, name in observed:
        assert (version, name) in {("rev-1", "v1"), ("rev-2", "v2"), ("rev-3", "v3")}

    # Repository retains only one active snapshot (no unbounded history attributes).
    assert repo.get_snapshot() in (s2, s3)
    assert not hasattr(repo, "_history")


def test_combined_cas_mismatch_and_aba_revision_reuse_characterization() -> None:
    a1 = _snap("rev-a", team_name="A1")
    b = _snap("rev-b", team_name="B")
    a2 = _snap("rev-a", team_name="A2")
    repo = ControlPlaneRepository(a1)

    # Combined CAS requires BOTH expected_version and expected_digest to match.
    with pytest.raises(ControlPlaneError) as caught:
        repo.activate_snapshot(b, expected_version="rev-a", expected_digest=b.digest)
    assert caught.value.reason == "stale_revision"
    with pytest.raises(ControlPlaneError) as caught:
        repo.activate_snapshot(b, expected_version="rev-wrong", expected_digest=a1.digest)
    assert caught.value.reason == "stale_revision"
    assert repo.get_snapshot() is a1

    # Single-snapshot content-based CAS permits A -> B -> A and A -> B -> A' (ABA).
    assert (
        repo.activate_snapshot(b, expected_version="rev-a", expected_digest=a1.digest).status
        == "activated"
    )
    assert (
        repo.activate_snapshot(a1, expected_version="rev-b", expected_digest=b.digest).status
        == "activated"
    )
    assert (
        repo.activate_snapshot(b, expected_version="rev-a", expected_digest=a1.digest).status
        == "activated"
    )
    assert (
        repo.activate_snapshot(a2, expected_version="rev-b", expected_digest=b.digest).status
        == "activated"
    )
    assert repo.get_revision() == ("rev-a", a2.digest)
