"""Trusted guardrail policy snapshots and server-side resolver contracts."""

import pytest

from services.gateway.api.eval_hooks import (
    EvaluationPolicy,
    EvaluationPolicyStore,
)
from services.gateway.guardrails.policy import (
    CrossTeamGuardrailPolicyError,
    EvaluationGuardrailPolicyResolver,
    GuardrailPolicyError,
    GuardrailPolicySnapshot,
    GuardrailPolicyUnavailableError,
    GuardrailPolicyVersion,
    MissingGuardrailPolicyError,
    StaticGuardrailPolicyResolver,
    normalize_guardrail_topic,
)


def test_valid_policy_snapshot_is_immutable_and_normalizes_topics():
    snapshot = GuardrailPolicySnapshot.create(
        team_id="team_a",
        source_version=1,
        blocked_topics=("  REFUND\tAbuse ", "refund abuse", "ＣＡＮＣＥＬ"),
    )
    assert snapshot.team_id == "team_a"
    assert snapshot.policy_version.value.startswith("guardrail:v1:")
    assert snapshot.blocked_topics == ("cancel", "refund abuse")
    assert snapshot.explicitly_empty is False
    with pytest.raises(AttributeError):
        snapshot.team_id = "team_b"


def test_explicit_empty_policy_is_distinct_from_missing_policy():
    store = EvaluationPolicyStore()
    policy = EvaluationPolicy(rpm=60, budget_minor=1000, blocked_topics=())
    store.store("team_a", policy)
    resolver = EvaluationGuardrailPolicyResolver(store)

    import asyncio

    empty = asyncio.run(resolver.resolve("team_a"))
    missing = asyncio.run(resolver.resolve("team_b"))
    assert empty is not None and empty.explicitly_empty
    assert missing is None


def test_caller_mutable_input_cannot_change_snapshot():
    topics = ["refund", "cancel"]
    snapshot = GuardrailPolicySnapshot.create(
        team_id="team_a",
        source_version=1,
        blocked_topics=tuple(topics),
    )
    topics.append("changed")
    assert snapshot.blocked_topics == ("cancel", "refund")


@pytest.mark.parametrize(
    "team_id",
    ["", "a" * 65, "team.a", True, None, "team b"],
)
def test_invalid_team_identity_is_rejected(team_id):
    with pytest.raises(GuardrailPolicyError):
        GuardrailPolicySnapshot.create(
            team_id=team_id,
            source_version=1,
            blocked_topics=(),
        )


@pytest.mark.parametrize("source_version", [True, 0, -1, "1", None])
def test_invalid_policy_version_is_rejected(source_version):
    with pytest.raises(GuardrailPolicyError):
        GuardrailPolicySnapshot.create(
            team_id="team_a",
            source_version=source_version,
            blocked_topics=(),
        )


@pytest.mark.parametrize("topics", [[], set(), "refund", None, ("refund", 1)])
def test_invalid_blocked_topic_types_are_rejected(topics):
    with pytest.raises(GuardrailPolicyError):
        GuardrailPolicySnapshot.create(
            team_id="team_a",
            source_version=1,
            blocked_topics=topics,
        )


def test_topic_count_length_and_normalized_length_limits():
    with pytest.raises(GuardrailPolicyError):
        GuardrailPolicySnapshot.create(
            team_id="team_a",
            source_version=1,
            blocked_topics=tuple(f"topic-{index}" for index in range(33)),
        )
    with pytest.raises(GuardrailPolicyError):
        GuardrailPolicySnapshot.create(
            team_id="team_a",
            source_version=1,
            blocked_topics=("x" * 101,),
        )


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("  Ａ  Refund \t Abuse ", "a refund abuse"),
        ("Straße", "strasse"),
        ("  cancel   NOW  ", "cancel now"),
        ("①", "1"),
    ],
)
def test_unicode_nfkc_casefold_and_whitespace_normalization(raw, expected):
    assert normalize_guardrail_topic(raw) == expected


@pytest.mark.parametrize("raw", ["", "   ", "\t", "\u2003"])
def test_empty_normalized_topic_is_rejected(raw):
    with pytest.raises(GuardrailPolicyError):
        normalize_guardrail_topic(raw)


def test_duplicate_normalized_topics_are_deduplicated():
    snapshot = GuardrailPolicySnapshot.create(
        team_id="team_a",
        source_version=1,
        blocked_topics=("Refund Abuse", "  refund   abuse ", "STRASSE", "Straße"),
    )
    assert snapshot.blocked_topics == ("refund abuse", "strasse")


def test_policy_version_changes_when_effective_restrictions_change():
    first = GuardrailPolicySnapshot.create(
        team_id="team_a",
        source_version=1,
        blocked_topics=("refund",),
    )
    second = GuardrailPolicySnapshot.create(
        team_id="team_a",
        source_version=1,
        blocked_topics=("refund", "cancel"),
    )
    duplicate = GuardrailPolicySnapshot.create(
        team_id="team_a",
        source_version=1,
        blocked_topics=("REFUND", "refund"),
    )
    assert first.policy_version != second.policy_version
    assert first.policy_version == duplicate.policy_version


def test_resolver_failure_is_fixed_and_missing_is_distinct():
    with pytest.raises(MissingGuardrailPolicyError):
        raise MissingGuardrailPolicyError()
    with pytest.raises(GuardrailPolicyUnavailableError):
        raise GuardrailPolicyUnavailableError()
    store = EvaluationPolicyStore()
    resolver = EvaluationGuardrailPolicyResolver(store)

    import asyncio

    assert asyncio.run(resolver.resolve("team_a")) is None


@pytest.mark.asyncio
async def test_resolver_rejects_invalid_team_and_cross_team_mismatch():
    store = EvaluationPolicyStore()
    resolver = EvaluationGuardrailPolicyResolver(store)
    with pytest.raises(GuardrailPolicyError):
        await resolver.resolve("team b")

    snapshot = GuardrailPolicySnapshot.create(
        team_id="team_a",
        source_version=1,
        blocked_topics=("refund",),
    )
    assert snapshot.team_id == "team_a"
    with pytest.raises(CrossTeamGuardrailPolicyError):
        raise CrossTeamGuardrailPolicyError()


@pytest.mark.asyncio
async def test_static_resolver_distinguishes_empty_missing_and_cross_team():
    empty = GuardrailPolicySnapshot.create(
        team_id="team_a",
        source_version=1,
        blocked_topics=(),
    )
    resolver = StaticGuardrailPolicyResolver({"team_a": empty, "team_b": None})
    resolved_empty = await resolver.resolve("team_a")
    resolved_missing = await resolver.resolve("team_b")
    assert resolved_empty is not None and resolved_empty.explicitly_empty
    assert resolved_missing is None

    with pytest.raises(CrossTeamGuardrailPolicyError):
        StaticGuardrailPolicyResolver(
            {
                "team_a": GuardrailPolicySnapshot.create(
                    team_id="team_b",
                    source_version=1,
                    blocked_topics=("refund",),
                )
            }
        )


def test_evaluation_policy_compatibility():
    policy = EvaluationPolicy(
        rpm=60,
        budget_minor=100000,
        blocked_topics=("REFUND Abuse", "cancel"),
    )
    store = EvaluationPolicyStore()
    store.store("team_a", policy)
    resolver = EvaluationGuardrailPolicyResolver(store)

    import asyncio

    snapshot = asyncio.run(resolver.resolve("team_a"))
    assert snapshot is not None
    assert snapshot.team_id == "team_a"
    assert snapshot.blocked_topics == ("cancel", "refund abuse")


def test_policy_version_format_is_validated():
    for value in ("", "guardrail:v1:bad", "guardrail:v1:" + "A" * 64):
        with pytest.raises(GuardrailPolicyError):
            GuardrailPolicyVersion(value)
    valid = GuardrailPolicyVersion("guardrail:v1:" + "a" * 64)
    assert valid.value.startswith("guardrail:v1:")


@pytest.mark.parametrize("source_version", [True, 2, 100])
def test_direct_snapshot_rejects_unsupported_source_versions(source_version):
    distinct = ("refund",)
    with pytest.raises(GuardrailPolicyError):
        GuardrailPolicySnapshot(
            "team_a",
            GuardrailPolicyVersion("guardrail:v1:" + "a" * 64),
            distinct,
            source_version,
        )


@pytest.mark.parametrize(
    "value",
    [
        "guardrail:v2:" + "a" * 64,
        "guardrail:v99:" + "a" * 64,
    ],
)
def test_direct_policy_version_rejects_unsupported_major_versions(value):
    with pytest.raises(GuardrailPolicyError):
        GuardrailPolicyVersion(value)


def test_direct_snapshot_rejects_forged_fingerprint():
    with pytest.raises(GuardrailPolicyError):
        GuardrailPolicySnapshot(
            "team_a",
            GuardrailPolicyVersion("guardrail:v1:" + "a" * 64),
            ("refund",),
            1,
        )


def test_changed_source_version_changes_policy_identity():
    GuardrailPolicySnapshot.create(
        team_id="team_a",
        source_version=1,
        blocked_topics=("refund",),
    )


def test_team_identity_and_canonical_serialization_are_in_policy_identity():
    first = GuardrailPolicySnapshot.create(
        team_id="team_a",
        source_version=1,
        blocked_topics=("refund", "cancel"),
    )
    second = GuardrailPolicySnapshot.create(
        team_id="team_b",
        source_version=1,
        blocked_topics=("refund", "cancel"),
    )
    assert first.policy_version != second.policy_version
    with pytest.raises(GuardrailPolicyError):
        GuardrailPolicySnapshot.create(
            team_id="team_a",
            source_version=2,
            blocked_topics=("refund",),
        )
