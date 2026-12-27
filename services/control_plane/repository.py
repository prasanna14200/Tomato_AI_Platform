"""Single-process atomic repository for one active control plane snapshot."""

from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Literal

from .contracts import ControlPlaneSnapshot, RevisionDigest, validate_snapshot
from .errors import ControlPlaneError
from .validation import require_version


@dataclass(frozen=True, slots=True)
class ActivationOutcome:
    """Result of an atomic snapshot activation attempt."""

    status: Literal["activated", "unchanged"]
    version: str
    digest: RevisionDigest


class ControlPlaneRepository:
    """Application-scoped, thread-safe holder for one active immutable snapshot.

    Concurrency guarantee:
        Uses an in-process ``threading.Lock`` so ``get_snapshot()``,
        ``get_revision()``, and ``activate_snapshot()`` are atomic within one
        Python process (across threads and asyncio tasks). No unbounded revision
        history is retained, and no distributed or cross-process atomicity is
        claimed.
    """

    def __init__(self, initial_snapshot: ControlPlaneSnapshot | None = None) -> None:
        self._lock = threading.Lock()
        self._active: ControlPlaneSnapshot | None = None
        if initial_snapshot is not None:
            validate_snapshot(initial_snapshot)
            self._active = initial_snapshot

    def get_snapshot(self) -> ControlPlaneSnapshot | None:
        """Return the currently active immutable snapshot, or ``None`` if uninitialized."""
        with self._lock:
            return self._active

    def require_snapshot(self) -> ControlPlaneSnapshot:
        """Return the active immutable snapshot or fail closed when uninitialized."""
        with self._lock:
            if self._active is None:
                raise ControlPlaneError("snapshot_not_initialized")
            return self._active

    def get_revision(self) -> tuple[str, RevisionDigest] | None:
        """Return ``(version, digest)`` for the active snapshot, or ``None``."""
        with self._lock:
            if self._active is None:
                return None
            return (self._active.version, self._active.digest)

    def activate_snapshot(
        self,
        snapshot: ControlPlaneSnapshot,
        *,
        expected_version: str | None = None,
        expected_digest: RevisionDigest | None = None,
    ) -> ActivationOutcome:
        """Atomically replace the active snapshot after full validation and CAS checks.

        Revision semantics (single-snapshot content-based CAS):
        - First activation (uninitialized): succeeds unless an expected revision/digest
          was supplied, in which case ``stale_revision`` is raised.
        - Omitting both ``expected_version`` and ``expected_digest`` performs an
          unconditional replacement; callers requiring lost-update protection must
          supply at least one expected value.
        - Same version and same digest as currently active: idempotent no-op returning
          ``status="unchanged"``.
        - Same version and different digest as currently active: rejected with
          ``revision_conflict``.
        - Different version: atomically replaces the active snapshot.
        - Because only one active snapshot is retained (no unbounded history),
          content-based CAS does not prevent historical ABA revision reuse
          (e.g., ``A -> B -> A`` or ``A -> B -> A'``).
        - Any validation, stale-expectation, or conflict error leaves the active snapshot
          unchanged.
        """
        validate_snapshot(snapshot)
        if expected_version is not None:
            require_version(expected_version)
        if expected_digest is not None and type(expected_digest) is not RevisionDigest:
            raise ControlPlaneError("invalid_digest")
        if expected_digest is not None:
            expected_digest.__post_init__()

        with self._lock:
            current = self._active
            if expected_version is not None or expected_digest is not None:
                if current is None:
                    raise ControlPlaneError("stale_revision")
                if expected_version is not None and current.version != expected_version:
                    raise ControlPlaneError("stale_revision")
                if expected_digest is not None and current.digest != expected_digest:
                    raise ControlPlaneError("stale_revision")
            if current is not None and current.version == snapshot.version:
                if current.digest == snapshot.digest:
                    return ActivationOutcome(
                        status="unchanged",
                        version=snapshot.version,
                        digest=snapshot.digest,
                    )
                raise ControlPlaneError("revision_conflict")
            self._active = snapshot
            return ActivationOutcome(
                status="activated",
                version=snapshot.version,
                digest=snapshot.digest,
            )
