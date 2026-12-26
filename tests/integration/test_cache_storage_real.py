"""Opt-in actual Redis checks for standalone completion-cache storage."""

import asyncio
import json
import os
import time
import uuid

import pytest
from pydantic import SecretStr

from services.gateway.api.schemas import ChatCompletionRequest, ChatCompletionResponse
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.guardrails.cache_identity import CacheIdentity, PromptIdentity
from services.gateway.guardrails.cache_storage import (
    CACHE_TTL_SECONDS,
    MAX_CACHE_ENTRY_BYTES,
    MAX_CACHE_TTL_SECONDS,
    CacheEntry,
    CacheInvalidationOutcome,
    RedisCompletionCache,
)
from services.gateway.guardrails.input import GuardrailInputDecision
from services.gateway.guardrails.output import OutputProtectionResult
from services.gateway.guardrails.pii import (
    PIIProtectionMode,
    PIIProtectionPolicy,
    PIIProtectionResult,
)
from services.gateway.guardrails.policy import GuardrailPolicySnapshot
from services.gateway.routing.models import RoutingPolicy
from shared.config import Settings
from shared.redis.client import RedisFoundation, RedisOptions
from shared.redis.keys import RedisKeys

TARGET = ResolvedTarget("gemini", "gemini-2.0-flash")


def _team(suffix: str = "a") -> AuthenticatedTeam:
    return AuthenticatedTeam(f"cache_team_{suffix}", "Synthetic cache team", f"key_{suffix}")


def _policy(team: AuthenticatedTeam) -> PIIProtectionPolicy:
    return PIIProtectionPolicy.create(team_id=team.team_id, mode=PIIProtectionMode.MASK)


def _identity(team: AuthenticatedTeam, target: ResolvedTarget = TARGET) -> CacheIdentity:
    policy = _policy(team)
    request = ChatCompletionRequest.model_validate(
        {"model": "auto", "messages": [{"role": "user", "content": "synthetic input"}]}
    )
    guardrail = GuardrailPolicySnapshot.create(
        team_id=team.team_id,
        source_version=1,
        blocked_topics=("unsafe synthetic topic",),
    )
    return CacheIdentity.derive(
        team=team,
        target=target,
        routing_policy=RoutingPolicy("cheapest", frozenset({target.provider})),
        prompt_identity=PromptIdentity("synthetic-prompt", "v1"),
        input_guardrail_policy=guardrail,
        input_guardrail_decision=GuardrailInputDecision(
            True,
            "allowed",
            guardrail.policy_version.value,
        ),
        input_pii_result=PIIProtectionResult("clean", "clean", (), request, policy),
        output_pii_policy=policy,
    )


def _entry(
    team: AuthenticatedTeam,
    identity: CacheIdentity,
    content: str = "synthetic cache completion",
) -> CacheEntry:
    policy = _policy(team)
    request = ChatCompletionRequest.model_validate(
        {"model": "auto", "messages": [{"role": "user", "content": "synthetic input"}]}
    )
    response = ChatCompletionResponse.model_validate(
        {
            "id": "cache_completion",
            "object": "chat.completion",
            "created": 1,
            "model": TARGET.model,
            "choices": [
                {
                    "index": 0,
                    "message": {"role": "assistant", "content": content},
                    "finish_reason": "stop",
                }
            ],
        }
    )
    protected = OutputProtectionResult(
        "clean",
        "clean",
        (),
        response,
        policy,
        request=request,
    )
    return CacheEntry(
        team=team,
        identity=identity,
        target=TARGET,
        output=protected,
    )


def _real_cache(ttl_seconds: int = CACHE_TTL_SECONDS):
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("actual Redis cache test requires RUN_REDIS_INTEGRATION=1")
    url = os.getenv("REDIS_TEST_URL")
    if not url:
        pytest.fail("REDIS_TEST_URL must be set for actual Redis cache tests")
    namespace = f"tomato:test:v1:cache_{uuid.uuid4().hex}"
    options = RedisOptions.from_settings(
        Settings(
            _env_file=None,
            enable_redis_foundation=True,
            redis_url=SecretStr(url),
            redis_accounting_namespace=namespace,
        )
    )
    foundation = RedisFoundation.create(options)
    return RedisCompletionCache(foundation, ttl_seconds=ttl_seconds), foundation, namespace


async def _remove_key(foundation: RedisFoundation, identity: CacheIdentity) -> None:
    key = identity.key_for_namespace(foundation.options.namespace)
    await foundation._client.delete(key)


@pytest.mark.asyncio
async def test_real_cache_put_get_ttl_is_atomic_and_reads_do_not_refresh() -> None:
    cache, foundation, namespace = _real_cache()
    team = _team()
    identity = _identity(team)
    key = identity.key_for_namespace(namespace)
    try:
        await foundation.check_connectivity()
        written = await cache.put(
            team=team,
            identity=identity,
            target=TARGET,
            entry=_entry(team, identity),
        )
        assert written.status == "stored"
        ttl_before = await foundation._client.pttl(key)
        assert 0 < ttl_before <= CACHE_TTL_SECONDS * 1000

        result = await cache.get(
            team=team,
            identity=identity,
            target=TARGET,
            output_policy=_policy(team),
        )
        assert result.status == "hit"
        assert result.entry is not None
        assert result.entry.response.choices[0].message.content == "synthetic cache completion"
        ttl_after = await foundation._client.pttl(key)
        assert 0 < ttl_after <= ttl_before
    finally:
        await _remove_key(foundation, identity)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_real_cache_expiration_returns_miss_without_sliding_extension() -> None:
    cache, foundation, _ = _real_cache(ttl_seconds=1)
    team = _team()
    identity = _identity(team)
    try:
        assert (
            await cache.put(
                team=team,
                identity=identity,
                target=TARGET,
                entry=_entry(team, identity),
            )
        ).status == "stored"
        deadline = time.monotonic() + 2.5
        result = None
        while time.monotonic() < deadline:
            result = await cache.get(
                team=team,
                identity=identity,
                target=TARGET,
                output_policy=_policy(team),
            )
            if result.status == "miss":
                break
            await asyncio.sleep(0.01)
        assert result is not None and result.status == "miss"
    finally:
        await _remove_key(foundation, identity)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_real_cache_isolates_tenants_and_preserves_financial_and_rpm_keys() -> None:
    cache, foundation, namespace = _real_cache()
    first_team = _team("first")
    second_team = _team("second")
    first_identity = _identity(first_team)
    second_identity = _identity(second_team)
    keys = RedisKeys(namespace)
    budget = keys.team_accounting(first_team.team_id)
    rpm = keys.rate_history(first_team.key_id)
    cache_key_a = keys.cache_completion(first_team.team_id, first_identity.digest)
    cache_key_b = keys.cache_completion(second_team.team_id, second_identity.digest)
    try:
        assert cache_key_a.value != cache_key_b.value
        assert "{team:" + first_team.team_id + "}" in cache_key_a.value
        assert "{team:" + first_team.team_id + "}" in budget.value
        await foundation._client.set(budget.value, b"synthetic-financial-state")
        await foundation._client.set(rpm.value, b"synthetic-rpm-state")

        for team, identity in (
            (first_team, first_identity),
            (second_team, second_identity),
        ):
            result = await cache.put(
                team=team,
                identity=identity,
                target=TARGET,
                entry=_entry(team, identity),
            )
            assert result.status == "stored"
        assert await foundation._client.get(budget.value) == b"synthetic-financial-state"
        assert await foundation._client.get(rpm.value) == b"synthetic-rpm-state"
        assert await foundation._client.ttl(budget.value) == -1
        assert await foundation._client.ttl(rpm.value) == -1
    finally:
        await foundation._client.delete(
            budget.value, rpm.value, cache_key_a.value, cache_key_b.value
        )
        await foundation.aclose()


@pytest.mark.asyncio
async def test_real_cache_rejects_wrong_owner_identity_and_persistent_envelopes() -> None:
    cache, foundation, namespace = _real_cache()
    team = _team()
    identity = _identity(team)
    key = identity.key_for_namespace(namespace)
    valid_entry = _entry(team, identity)
    try:
        wrong_owner = json.loads(valid_entry.to_bytes())
        wrong_owner["tenant_id"] = "cache_team_other"
        await foundation._client.set(
            key,
            json.dumps(wrong_owner, separators=(",", ":"), sort_keys=True).encode("utf-8"),
            ex=60,
        )
        owner_result = await cache.get(
            team=team,
            identity=identity,
            target=TARGET,
            output_policy=_policy(team),
        )
        assert owner_result.status == "unsafe"

        wrong_identity = json.loads(valid_entry.to_bytes())
        wrong_identity["identity"] = "cache:v1:" + "f" * 64
        await foundation._client.set(
            key,
            json.dumps(wrong_identity, separators=(",", ":"), sort_keys=True).encode("utf-8"),
            ex=60,
        )
        identity_result = await cache.get(
            team=team,
            identity=identity,
            target=TARGET,
            output_policy=_policy(team),
        )
        assert identity_result.status == "unsafe"

        await foundation._client.set(key, valid_entry.to_bytes())
        persistent = await cache.get(
            team=team,
            identity=identity,
            target=TARGET,
            output_policy=_policy(team),
        )
        assert persistent.status == "unsafe"
        assert persistent.reason == "missing_ttl"
    finally:
        await _remove_key(foundation, identity)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_real_cache_malformed_json_is_safe_miss_and_not_leaked() -> None:
    cache, foundation, namespace = _real_cache()
    team = _team()
    identity = _identity(team)
    key = identity.key_for_namespace(namespace)
    try:
        await foundation._client.set(
            key,
            b'{"response":"synthetic-private-response","generation":"malformed"}',
            ex=60,
        )
        result = await cache.get(
            team=team,
            identity=identity,
            target=TARGET,
            output_policy=_policy(team),
        )
        assert result.status == "unsafe"
        assert result.entry is None
        assert "synthetic-private-response" not in repr(result)
    finally:
        await _remove_key(foundation, identity)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_real_cache_wrong_type_and_oversized_values_are_safe_nonhits() -> None:
    cache, foundation, namespace = _real_cache()
    team = _team()
    identity = _identity(team)
    key = identity.key_for_namespace(namespace)
    try:
        await foundation._client.rpush(key, b"synthetic wrong-type value")
        wrong_type = await cache.get(
            team=team,
            identity=identity,
            target=TARGET,
            output_policy=_policy(team),
        )
        assert wrong_type.status == "unsafe"
        assert wrong_type.reason == "invalid_entry"
        assert await foundation._client.type(key) == b"list"

        oversized = b"x" * (MAX_CACHE_ENTRY_BYTES + 1)
        await foundation._client.set(key, oversized, ex=60)
        too_large = await cache.get(
            team=team,
            identity=identity,
            target=TARGET,
            output_policy=_policy(team),
        )
        assert too_large.status == "unsafe"
        assert too_large.reason == "oversized_entry"
        assert await foundation._client.get(key) == oversized

        valid_entry = _entry(team, identity)
        await foundation._client.set(
            key,
            valid_entry.to_bytes(),
            ex=MAX_CACHE_TTL_SECONDS + 1,
        )
        over_ttl = await cache.get(
            team=team,
            identity=identity,
            target=TARGET,
            output_policy=_policy(team),
        )
        assert over_ttl.status == "unsafe"
        assert over_ttl.reason == "invalid_ttl"
        assert await foundation._client.get(key) is None
    finally:
        await _remove_key(foundation, identity)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_real_cache_conditional_cleanup_preserves_concurrent_replacement() -> None:
    cache, foundation, namespace = _real_cache()
    team = _team()
    identity = _identity(team)
    key = identity.key_for_namespace(namespace)
    original = _entry(team, identity)
    replacement = _entry(team, identity)
    corrupt = json.loads(original.to_bytes())
    corrupt["tenant_id"] = "cache_team_other"
    observed = json.dumps(corrupt, separators=(",", ":"), sort_keys=True).encode("utf-8")
    original_execute = foundation.execute_script
    replaced = False

    async def replace_before_cleanup(script, keys, args):
        nonlocal replaced
        if script.name == "cache_compare_delete_v1" and not replaced:
            replaced = True
            await foundation._client.set(key, replacement.to_bytes(), ex=60)
        return await original_execute(script, keys, args)

    foundation.execute_script = replace_before_cleanup
    try:
        await foundation._client.set(key, observed, ex=60)
        first = await cache.get(
            team=team,
            identity=identity,
            target=TARGET,
            output_policy=_policy(team),
        )
        second = await cache.get(
            team=team,
            identity=identity,
            target=TARGET,
            output_policy=_policy(team),
        )
        assert first.status == "unsafe"
        assert second.status == "hit"
        assert second.entry is not None
        assert second.entry.generation != original.generation
        assert second.entry.response == original.response
    finally:
        foundation.execute_script = original_execute
        await _remove_key(foundation, identity)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_real_cache_concurrent_writers_are_atomic_last_writer_wins() -> None:
    cache, foundation, _ = _real_cache()
    team = _team()
    identity = _identity(team)
    contents = ("synthetic writer A", "synthetic writer B")
    try:
        outcomes = await asyncio.gather(
            *(
                cache.put(
                    team=team,
                    identity=identity,
                    target=TARGET,
                    entry=_entry(team, identity, content),
                )
                for content in contents
            )
        )
        assert all(result.status == "stored" for result in outcomes)
        retrieved = await cache.get(
            team=team,
            identity=identity,
            target=TARGET,
            output_policy=_policy(team),
        )
        assert retrieved.status == "hit"
        assert retrieved.entry is not None
        assert retrieved.entry.response.choices[0].message.content in contents
    finally:
        await _remove_key(foundation, identity)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_real_cache_invalidation_preserves_a_replacement_generation() -> None:
    cache, foundation, _ = _real_cache()
    team = _team("invalidate")
    identity = _identity(team)
    try:
        await foundation.check_connectivity()
        first = _entry(team, identity, "first synthetic response")
        assert (
            await cache.put(team=team, identity=identity, target=TARGET, entry=first)
        ).status == "stored"
        observed = await cache.get(
            team=team,
            identity=identity,
            target=TARGET,
            output_policy=_policy(team),
        )
        assert observed.status == "hit"

        replacement = _entry(team, identity, "replacement synthetic response")
        assert (
            await cache.put(team=team, identity=identity, target=TARGET, entry=replacement)
        ).status == "stored"
        assert await cache.invalidate(
            team=team,
            identity=identity,
            target=TARGET,
            observed=observed,
        ) == CacheInvalidationOutcome("not_current", "not_current")
        current = await cache.get(
            team=team,
            identity=identity,
            target=TARGET,
            output_policy=_policy(team),
        )
        assert current.status == "hit"
        assert current.entry is not None
        assert current.entry.response.choices[0].message.content == "replacement synthetic response"
        assert await cache.invalidate(
            team=team,
            identity=identity,
            target=TARGET,
            observed=current,
        ) == CacheInvalidationOutcome("invalidated", "deleted")
        assert (
            await cache.get(
                team=team,
                identity=identity,
                target=TARGET,
                output_policy=_policy(team),
            )
        ).status == "miss"
    finally:
        await _remove_key(foundation, identity)
        await foundation.aclose()
