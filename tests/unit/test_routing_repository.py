"""Trusted in-memory team policies are independent and read consistently."""

import asyncio

import pytest

from services.gateway.routing import InMemoryRoutingPolicyRepository, RoutingPolicy


@pytest.mark.asyncio
async def test_missing_policy_is_none_and_teams_are_independent():
    repository = InMemoryRoutingPolicyRepository()
    assert await repository.get("team_a") is None
    providers = {"gemini"}
    await repository.set("team_a", RoutingPolicy("cheapest", providers))
    await repository.set("team_b", RoutingPolicy("quality", {"groq"}))
    providers.add("groq")
    assert (await repository.get("team_a")).allowed_providers == frozenset({"gemini"})
    assert (await repository.get("team_b")).allowed_providers == frozenset({"groq"})


@pytest.mark.asyncio
async def test_concurrent_team_policy_writes_remain_isolated():
    repository = InMemoryRoutingPolicyRepository()
    await asyncio.gather(
        *(
            repository.set(f"team_{index}", RoutingPolicy("fastest", {"gemini"}))
            for index in range(50)
        )
    )
    results = await asyncio.gather(*(repository.get(f"team_{index}") for index in range(50)))
    assert all(result == RoutingPolicy("fastest", {"gemini"}) for result in results)
    assert len(repository._policies) == 50


@pytest.mark.asyncio
async def test_repository_rejects_invalid_identity_and_policy():
    repository = InMemoryRoutingPolicyRepository()
    with pytest.raises(ValueError):
        await repository.get("invalid team")
    with pytest.raises(ValueError):
        await repository.set("invalid team", RoutingPolicy("quality"))
    with pytest.raises(TypeError):
        await repository.set("team_a", "quality")
