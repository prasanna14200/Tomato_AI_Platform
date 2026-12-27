"""Environment-gated organizer hooks with isolated, mock-only gateway state."""

import asyncio
from dataclasses import FrozenInstanceError
from decimal import Decimal

import httpx
import pytest
from pydantic import SecretStr

from services.gateway.accounting.budget import BudgetAttemptAccounting
from services.gateway.api.eval_hooks import (
    EvaluationPolicy,
    EvaluationPolicyStore,
    EvaluationTeamRequest,
)
from services.gateway.api.schemas import ChatCompletionResponse
from services.gateway.auth.errors import AuthenticationError, AuthenticationUnavailableError
from services.gateway.auth.repository import InMemoryAuthRepository
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.main import create_app
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.models import ModelProfile, RoutingPolicy
from shared.config import Settings
from tests.support_redis import ProvisioningRedis

PEPPER = SecretStr("synthetic-pepper-material-32-bytes-long")
ADMIN_KEY = SecretStr("synthetic-admin-provisioning-key")
MARKER = "synthetic-sensitive-evaluation-marker"


class FakeAdapter(ProviderAdapter):
    def __init__(self, name, model):
        self._name = name
        self._model = model
        self.calls = []

    @property
    def name(self):
        return self._name

    @property
    def model_capabilities(self):
        return {
            self._model: ModelCapabilities(
                text_chat=True,
                streaming=True,
                function_tools=False,
                streamed_tool_calls=False,
                json_object_output=False,
                json_schema_output=False,
                token_usage_reporting=False,
                streaming_usage_reporting=False,
            )
        }

    async def complete(self, request, *, model):
        self.calls.append((request, model))
        return ChatCompletionResponse.model_validate(
            {
                "id": "completion_1",
                "object": "chat.completion",
                "created": 1,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": "OK"},
                        "finish_reason": "stop",
                    }
                ],
            }
        )

    async def stream(self, request, *, model):
        if False:
            yield None


def setup(
    *,
    enabled=True,
    pepper=PEPPER,
    providers=True,
    target=True,
    repository=None,
    routed=False,
    redis_enabled=True,
    redis_instance=None,
    admin_api_key=ADMIN_KEY,
    accounting_enabled=False,
    model_profiles=None,
    evaluation_database_path=":memory:",
):
    registry = ProviderRegistry()
    gemini = FakeAdapter("gemini", "gemini-model")
    groq = FakeAdapter("groq", "groq-model")
    if providers:
        registry.register(groq)
        registry.register(gemini)
    gemini_target = ResolvedTarget("gemini", "gemini-model")
    if accounting_enabled and model_profiles is None:
        model_profiles = {
            gemini_target: ModelProfile(
                gemini_target,
                Decimal("1"),
                Decimal("1"),
                metadata_provenance="synthetic-accounting-test",
            ),
            ResolvedTarget("groq", "groq-model"): ModelProfile(
                ResolvedTarget("groq", "groq-model"),
                Decimal("1"),
                Decimal("1"),
                metadata_provenance="synthetic-accounting-test",
            ),
        }
    repository = repository if repository is not None else InMemoryAuthRepository()
    redis_client = (
        (redis_instance if redis_instance is not None else ProvisioningRedis())
        if redis_enabled
        else None
    )
    app = create_app(
        settings=Settings(
            _env_file=None,
            enable_eval_hooks=enabled,
            api_key_pepper=pepper,
            admin_api_key=admin_api_key,
            enable_redis_foundation=redis_enabled,
            enable_accounting_enforcement=accounting_enabled,
            redis_url=(SecretStr("redis://127.0.0.1:6379/0") if redis_enabled else None),
            evaluation_database_path=str(evaluation_database_path),
        ),
        redis_client=redis_client,
        legacy_eval_compat=not routed,
        evaluation_routing_policy=RoutingPolicy("cheapest") if routed else None,
        auth_repository=repository,
        provider_registry=registry,
        eval_default_target=gemini_target if target else None,
        model_profiles=model_profiles,
    )
    app.state.provisioning_redis = redis_client
    return app, repository, gemini, groq


async def client_for(app, *, admin_key=ADMIN_KEY):
    headers = (
        {"Authorization": f"Bearer {admin_key.get_secret_value()}"}
        if isinstance(admin_key, SecretStr)
        else None
    )
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test", headers=headers
    )


@pytest.mark.asyncio
async def test_evaluation_team_provisioning_rejects_missing_or_invalid_admin_bearer():
    app, repository, _, _ = setup()
    async with app.router.lifespan_context(app):
        async with await client_for(app, admin_key=None) as client:
            missing = await client.post("/api/eval/team", json={})
            invalid = await client.post(
                "/api/eval/team",
                json={},
                headers={"Authorization": "Bearer invalid-admin-key"},
            )
        assert missing.status_code == 401
        assert invalid.status_code == 401
        assert missing.headers["www-authenticate"] == "Bearer"
        assert repository._teams == {}

    unconfigured_app, unconfigured_repository, _, _ = setup(admin_api_key=None)
    async with unconfigured_app.router.lifespan_context(unconfigured_app):
        async with await client_for(unconfigured_app) as client:
            response = await client.post("/api/eval/team", json={})
        assert response.status_code == 401
        assert unconfigured_repository._teams == {}


@pytest.mark.asyncio
async def test_evaluation_team_provisioning_accepts_admin_bearer():
    app, repository, _, _ = setup()
    async with app.router.lifespan_context(app):
        async with await client_for(app) as client:
            provisioned = await client.post("/api/eval/team", json={})
        assert provisioned.status_code == 200
        assert provisioned.headers["cache-control"] == "no-store"
        assert provisioned.json()["api_key"].startswith("tomato_")
        assert len(repository._teams) == 1


@pytest.mark.asyncio
async def test_environment_accounting_enforcement_wires_redis_budget_and_rpm():
    app, _, _, _ = setup(accounting_enabled=True, routed=True)
    async with app.router.lifespan_context(app):
        assert app.state.accounting_enforcement_active is True
        assert type(app.state.resilience_executor._accounting) is BudgetAttemptAccounting
        assert app.state.accounting_eligibility(ResolvedTarget("gemini", "gemini-model")) is True
        assert app.state.rate_limit_service is not None
        assert app.state.rpm_policy_resolver is None
        assert type(app.state.eval_policy_store) is EvaluationPolicyStore


def test_environment_accounting_rejects_missing_verified_price_profiles():
    target = ResolvedTarget("gemini", "gemini-model")
    with pytest.raises(ValueError, match="positive, provenance-backed prices"):
        setup(
            accounting_enabled=True,
            model_profiles={
                target: ModelProfile(target, metadata_provenance="synthetic-unpriced-test")
            },
        )


@pytest.mark.asyncio
async def test_authenticated_evaluation_run_api_creates_and_masks_foreign_runs(
    tmp_path,
):
    app, _, _, _ = setup(evaluation_database_path=tmp_path / "evaluation.sqlite3")
    async with app.router.lifespan_context(app):
        async with await client_for(app) as client:
            provision = await client.post("/api/eval/team", json={})
            assert provision.status_code == 200
            key = provision.json()["api_key"]
            created = await client.post(
                "/api/eval/runs",
                json={
                    "dataset": {
                        "schema_version": 1,
                        "dataset_id": "api-dataset",
                        "dataset_version": "v1",
                        "cases": [
                            {
                                "case_id": "api-case",
                                "request": {
                                    "model": "gemini-model",
                                    "messages": [{"role": "user", "content": "synthetic"}],
                                },
                                "evaluator": {"kind": "exact_text", "version": "v1"},
                                "expected": "expected",
                            }
                        ],
                    },
                    "concurrency": 1,
                },
                headers={"Authorization": f"Bearer {key}"},
            )
            assert created.status_code == 202
            run_id = created.json()["run_id"]
            foreign = await client.get(
                f"/api/eval/runs/{run_id}",
                headers={"Authorization": "Bearer " + "tomato_" + "0" * 43},
            )
            assert foreign.status_code in {401, 404}
            own = None
            for _ in range(100):
                own = await client.get(
                    f"/api/eval/runs/{run_id}",
                    headers={"Authorization": f"Bearer {key}"},
                )
                if own.status_code == 200:
                    break
                assert own.status_code == 404
                await asyncio.sleep(0.01)
            assert own is not None and own.status_code == 200
            result = own.json()
            assert result["status"] == "completed"
            assert result["summary"]["executed_cases"] == 1
            case = result["cases"][0]
            assert case["case_id"] == "api-case"
            assert case["evaluator"] == {"id": "exact_text", "version": "v1"}
            assert case["outcome"] == "infrastructure_error"
            assert case["failure_category"] == "policy"
            assert case["score_basis_points"] is None
            evidence = case["evidence"]
            assert evidence is not None
            assert evidence["actual_successful_target"] is None
            assert evidence["attempts"] is None
            assert evidence["prompt"] is None
            assert type(evidence["request_id"]) is str and len(evidence["request_id"]) == 32
            assert type(evidence["trace_id"]) is str and len(evidence["trace_id"]) == 32


@pytest.mark.asyncio
async def test_disabled_hooks_are_404_and_absent_from_openapi():
    assert Settings.model_fields["enable_eval_hooks"].default is False
    app, _, _, _ = setup(enabled=False)
    async with app.router.lifespan_context(app):
        async with await client_for(app) as client:
            assert (await client.post("/api/eval/team", json={})).status_code == 404
            assert (await client.get("/api/eval/providers")).status_code == 404
            schema = (await client.get("/openapi.json")).json()
            assert "/api/eval/team" not in schema["paths"]
            assert "/api/eval/providers" not in schema["paths"]
            assert (await client.get("/health/live")).json() == {"status": "live"}
            assert (await client.get("/health/ready")).json() == {
                "status": "ready",
                "scope": "bootstrap",
            }


@pytest.mark.asyncio
async def test_enabled_empty_request_issues_hashed_key_and_authenticates_chat():
    app, repository, gemini, _ = setup()
    async with app.router.lifespan_context(app):
        async with await client_for(app) as client:
            schema = (await client.get("/openapi.json")).json()
            assert "/api/eval/team" in schema["paths"]
            assert "/api/eval/providers" in schema["paths"]
            issued = await client.post("/api/eval/team", json={})
            assert issued.status_code == 200
            assert issued.headers["cache-control"] == "no-store"
            assert set(issued.json()) == {"api_key"}
            key = issued.json()["api_key"]
            assert key.startswith("tomato_")
            identity = await app.state.auth_service.authenticate(key)
            assert identity.team_id.startswith("eval_")
            policy = app.state.eval_policy_store.get(identity.team_id)
            assert policy.rpm == 60 and policy.budget_minor == 100000
            assert policy.policy_version == 1
            assert policy.blocked_topics == ()
            budget = await app.state.budget_reservation_service._read(identity.team_id)
            assert budget is not None
            assert budget[0].limit_units == policy.budget_minor * 10**22
            assert app.state.accounting_enforcement_active is False
            record = await repository.get_key_by_digest(app.state.auth_service._hasher.digest(key))
            assert record.team_id == identity.team_id and record.active
            assert key not in repr(record) and key not in repr(repository._keys)
            assert key not in repr(repository._teams)
            for model in ("auto", "unknown"):
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": model, "messages": [{"role": "user", "content": "Hi"}]},
                    headers={
                        "Authorization": f"Bearer {key}",
                    },
                )
                assert response.status_code == 200
                assert response.json()["model"] == "gemini-model"
                chaos = await client.post(
                    "/v1/chat/completions",
                    json={"model": model, "messages": [{"role": "user", "content": "Hi"}]},
                    headers={
                        "Authorization": f"Bearer {key}",
                        "X-Tomato-Chaos": "fail-provider=gemini",
                    },
                )
                assert chaos.status_code == 503
                assert chaos.json()["error"]["code"] == "chat_unavailable"
            invalid = await client.post(
                "/v1/chat/completions",
                json={"model": "auto", "messages": [{"role": "user", "content": "Hi"}]},
                headers={"Authorization": "Bearer tomato_" + "A" * 43},
            )
            assert invalid.status_code == 401
            assert len(gemini.calls) == 2
            assert all(key not in str(call) for call in gemini.calls)


@pytest.mark.asyncio
async def test_explicit_policy_is_isolated_and_zero_budget_is_preserved():
    app, _, _, _ = setup()
    async with app.router.lifespan_context(app):
        async with await client_for(app) as client:
            first = await client.post(
                "/api/eval/team",
                json={"rpm": 1, "budget_inr": "0.00", "blocked_topics": ["refund abuse"]},
            )
            second = await client.post(
                "/api/eval/team",
                json={"rpm": 500, "budget_inr": 12.34, "blocked_topics": []},
            )
            assert first.status_code == second.status_code == 200
            first_key, second_key = first.json()["api_key"], second.json()["api_key"]
            assert first_key != second_key
            first_id = (await app.state.auth_service.authenticate(first_key)).team_id
            second_id = (await app.state.auth_service.authenticate(second_key)).team_id
            assert first_id != second_id
            assert app.state.eval_policy_store.get(first_id).budget_minor == 0
            assert app.state.eval_policy_store.get(first_id).blocked_topics == ("refund abuse",)
            assert app.state.eval_policy_store.get(second_id).budget_minor == 1234
            assert app.state.eval_policy_store.get(second_id).blocked_topics == ()
            first_state = await app.state.budget_reservation_service._read(first_id)
            second_state = await app.state.budget_reservation_service._read(second_id)
            assert first_state is not None and first_state[0].limit_units == 0
            assert second_state is not None and second_state[0].limit_units == 1234 * 10**22


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "payload",
    [
        {"rpm": 0},
        {"rpm": -1},
        {"rpm": True},
        {"rpm": 10001},
        {"budget_inr": -1},
        {"budget_inr": True},
        {"budget_inr": "NaN"},
        {"budget_inr": "Infinity"},
        {"budget_inr": "0.001"},
        {"budget_inr": "1000000.01"},
        {"blocked_topics": [""]},
        {"blocked_topics": ["x" * 101]},
        {"blocked_topics": ["x"] * 33},
        {"blocked_topics": "refund"},
        {"team_id": "existing_team"},
        {"provider_api_key": MARKER},
    ],
)
async def test_invalid_inputs_have_safe_errors_and_create_no_team(payload, caplog):
    app, repository, _, _ = setup()
    async with app.router.lifespan_context(app):
        async with await client_for(app) as client:
            result = await client.post("/api/eval/team", json=payload)
            assert result.status_code == 400
            assert set(result.json()) == {"error"}
            assert MARKER not in result.text and MARKER not in caplog.text
            assert repository._teams == {}


@pytest.mark.asyncio
async def test_concurrent_provisioning_generates_independent_teams_and_credentials():
    app, repository, _, _ = setup()
    async with app.router.lifespan_context(app):
        async with await client_for(app) as client:
            responses = await asyncio.gather(
                *(
                    client.post(
                        "/api/eval/team",
                        json={"rpm": index + 1, "blocked_topics": [f"topic-{index}"]},
                    )
                    for index in range(20)
                )
            )
        assert all(response.status_code == 200 for response in responses)
        keys = [response.json()["api_key"] for response in responses]
        assert len(set(keys)) == 20
        ids = [(await app.state.auth_service.authenticate(key)).team_id for key in keys]
        assert len(set(ids)) == 20
        assert len(repository._teams) == len(app.state.eval_policy_store._policies) == 20
        states = [await app.state.budget_reservation_service._read(team_id) for team_id in ids]
        assert all(state is not None for state in states)
        assert [app.state.eval_policy_store.get(team_id).rpm for team_id in ids] == list(
            range(1, 21)
        )
        assert [app.state.eval_policy_store.get(team_id).blocked_topics for team_id in ids] == [
            (f"topic-{index}",) for index in range(20)
        ]


@pytest.mark.asyncio
async def test_key_issuance_failure_disables_incomplete_team_and_removes_policy(monkeypatch):
    app, repository, _, _ = setup()
    async with app.router.lifespan_context(app):

        async def fail_issue(_team_id):
            raise AuthenticationUnavailableError

        monkeypatch.setattr(app.state.auth_service, "issue_key", fail_issue)
        async with await client_for(app) as client:
            result = await client.post("/api/eval/team", json={})
        assert result.status_code == 503
        assert set(result.json()) == {"error"}
        assert len(repository._teams) == 1
        assert all(not team.active for team in repository._teams.values())
        assert app.state.eval_policy_store._policies == {}
        assert app.state.model_resolver._evaluation_defaults == {}
        for team_id in repository._teams:
            state = await app.state.budget_reservation_service._read(team_id)
            assert state is not None and state[0].held_units == state[0].settled_units == 0


@pytest.mark.asyncio
async def test_policy_store_failure_rolls_back_and_hides_sensitive_exception(monkeypatch, caplog):
    app, repository, _, _ = setup()
    async with app.router.lifespan_context(app):

        def fail_store(_team_id, _policy):
            raise RuntimeError(MARKER)

        monkeypatch.setattr(app.state.eval_policy_store, "store", fail_store)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            result = await client.post(
                "/api/eval/team",
                json={},
                headers={"Authorization": f"Bearer {ADMIN_KEY.get_secret_value()}"},
            )
        assert result.status_code == 500
        assert MARKER not in result.text and MARKER not in caplog.text
        assert all(not team.active for team in repository._teams.values())
        assert app.state.model_resolver._evaluation_defaults == {}


@pytest.mark.asyncio
async def test_discovery_reflects_sorted_registry_without_secrets_or_network():
    app, _, _, _ = setup()
    async with app.router.lifespan_context(app):
        async with await client_for(app) as client:
            result = await client.get("/api/eval/providers")
        assert result.status_code == 200
        assert result.json() == {"providers": ["gemini", "groq"]}
        assert "synthetic-pepper" not in result.text
    empty_app, _, _, _ = setup(providers=False, target=False)
    async with empty_app.router.lifespan_context(empty_app):
        async with await client_for(empty_app) as client:
            empty = await client.get("/api/eval/providers")
            unusable = await client.post("/api/eval/team", json={})
        assert empty.json() == {"providers": []}
        assert unusable.status_code == 503


@pytest.mark.asyncio
async def test_missing_pepper_or_target_fails_closed_without_creating_teams():
    for pepper, target in ((None, True), (PEPPER, False)):
        app, repository, _, _ = setup(pepper=pepper, target=target)
        async with app.router.lifespan_context(app):
            async with await client_for(app) as client:
                result = await client.post("/api/eval/team", json={})
            assert result.status_code == 503
            assert repository._teams == {}


@pytest.mark.asyncio
async def test_missing_redis_configuration_fails_before_creating_evaluation_identity():
    app, repository, _, _ = setup(redis_enabled=False)
    async with app.router.lifespan_context(app):
        async with await client_for(app) as client:
            result = await client.post("/api/eval/team", json={})
        assert result.status_code == 503
        assert result.json()["error"]["code"] == "chat_unavailable"
        assert repository._teams == {}


@pytest.mark.asyncio
async def test_budget_initialization_is_confirmed_before_key_issuance(monkeypatch):
    app, _, _, _ = setup()
    events = []
    async with app.router.lifespan_context(app):
        budget_service = app.state.budget_reservation_service
        initialize = budget_service.initialize_new
        issue_key = app.state.auth_service.issue_key

        async def tracked_initialize(*args, **kwargs):
            events.append("initialize_started")
            result = await initialize(*args, **kwargs)
            events.append("initialize_confirmed")
            return result

        async def tracked_issue(team_id):
            events.append("issue_key")
            return await issue_key(team_id)

        monkeypatch.setattr(budget_service, "initialize_new", tracked_initialize)
        monkeypatch.setattr(app.state.auth_service, "issue_key", tracked_issue)
        async with await client_for(app) as client:
            result = await client.post("/api/eval/team", json={})
        assert result.status_code == 200
        assert events == ["initialize_started", "initialize_confirmed", "issue_key"]


@pytest.mark.asyncio
async def test_budget_state_collision_fails_closed_without_adopting_or_erasing_state(monkeypatch):
    app, repository, _, _ = setup()
    team_id = "eval_" + "a" * 32
    monkeypatch.setattr(
        "services.gateway.api.eval_hooks.uuid4", lambda: type("Id", (), {"hex": "a" * 32})()
    )
    async with app.router.lifespan_context(app):
        budget_service = app.state.budget_reservation_service
        existing = await budget_service.initialize(
            team_id, 1234 * 10**22, provisioning_authorized=True
        )
        async with await client_for(app) as client:
            result = await client.post("/api/eval/team", json={"budget_inr": "12.34"})
        assert result.status_code == 503
        assert "api_key" not in result.json()
        assert len(repository._teams) == 1
        assert not (await repository.get_team(team_id)).active
        assert app.state.eval_policy_store.get(team_id) is None
        retained = await budget_service._read(team_id)
        assert retained is not None and retained[0] == existing
        assert repository._keys == {}


@pytest.mark.asyncio
async def test_ambiguous_budget_initialization_retains_state_and_never_issues_key(
    monkeypatch, caplog
):
    fake = ProvisioningRedis()
    fake.lose_next_init_reply = True
    app, repository, _, _ = setup(redis_instance=fake)
    key_issue_calls = []
    async with app.router.lifespan_context(app):
        original_issue = app.state.auth_service.issue_key

        async def track_issue(team_id):
            key_issue_calls.append(team_id)
            return await original_issue(team_id)

        monkeypatch.setattr(app.state.auth_service, "issue_key", track_issue)
        async with await client_for(app) as client:
            result = await client.post("/api/eval/team", json={})
        assert result.status_code == 503
        assert "api_key" not in result.json()
        assert key_issue_calls == []
        assert fake.calls.count("init") == 1
        team_id = next(iter(repository._teams))
        assert not (await repository.get_team(team_id)).active
        assert app.state.eval_policy_store.get(team_id) is None
        retained = await app.state.budget_reservation_service._read(team_id)
        assert retained is not None and retained[0].held_units == 0
        assert "Evaluation budget state retained after incomplete provisioning" in caplog.text


@pytest.mark.asyncio
async def test_cancellation_after_team_write_disables_incomplete_team():
    written = asyncio.Event()

    class SuspendedRepository(InMemoryAuthRepository):
        async def create_team(self, team):
            await super().create_team(team)
            written.set()
            await asyncio.Event().wait()
            return team

    repository = SuspendedRepository()
    app, _, _, _ = setup(repository=repository)
    async with app.router.lifespan_context(app):
        async with await client_for(app) as client:
            task = asyncio.create_task(client.post("/api/eval/team", json={}))
            await written.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        assert len(repository._teams) == 1
        assert all(not team.active for team in repository._teams.values())
        assert app.state.eval_policy_store._policies == {}
        assert app.state.model_resolver._evaluation_defaults == {}
        assert not app.state.provisioning_redis.data


@pytest.mark.asyncio
async def test_cancellation_after_key_write_invalidates_undelivered_key(monkeypatch):
    app, repository, _, _ = setup()
    written = asyncio.Event()
    captured = []
    async with app.router.lifespan_context(app):
        original_issue = app.state.auth_service.issue_key

        async def suspended_issue(team_id):
            issued = await original_issue(team_id)
            captured.append(issued.reveal_for_delivery())
            written.set()
            await asyncio.Event().wait()

        monkeypatch.setattr(app.state.auth_service, "issue_key", suspended_issue)
        async with await client_for(app) as client:
            task = asyncio.create_task(client.post("/api/eval/team", json={}))
            await written.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        assert len(repository._teams) == len(repository._keys) == 1
        assert all(not team.active for team in repository._teams.values())
        with pytest.raises(AuthenticationError):
            await app.state.auth_service.authenticate(captured[0])
        assert app.state.eval_policy_store._policies == {}
        assert app.state.model_resolver._evaluation_defaults == {}
        team_id = next(iter(repository._teams))
        state = await app.state.budget_reservation_service._read(team_id)
        assert state is not None


@pytest.mark.asyncio
async def test_rollback_failure_preserves_original_error_and_safe_log(monkeypatch, caplog):
    class FailingDisableRepository(InMemoryAuthRepository):
        async def disable_team(self, team_id):
            raise RuntimeError(MARKER + "-rollback")

    repository = FailingDisableRepository()
    app, _, _, _ = setup(repository=repository)
    async with app.router.lifespan_context(app):

        def fail_store(_team_id, _policy):
            raise RuntimeError(MARKER + "-original")

        monkeypatch.setattr(app.state.eval_policy_store, "store", fail_store)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            result = await client.post(
                "/api/eval/team",
                json={},
                headers={"Authorization": f"Bearer {ADMIN_KEY.get_secret_value()}"},
            )
        assert result.status_code == 500
        assert MARKER not in result.text and MARKER not in caplog.text
        assert "Evaluation team disable failed; internal_error" in caplog.text
        assert len(repository._teams) == 1
        assert repository._keys == {}
        assert app.state.eval_policy_store._policies == {}
        assert app.state.model_resolver._evaluation_defaults == {}


def test_policy_snapshot_is_immutable_after_request_mutation():
    topics = ["one"]
    request = EvaluationTeamRequest(blocked_topics=topics)
    policy = EvaluationPolicy.from_request(request)
    store = EvaluationPolicyStore()
    store.store("a", policy)
    topics.append("two")
    request.blocked_topics.append("three")
    assert store.get("a").blocked_topics == ("one",)
    with pytest.raises(FrozenInstanceError):
        store.get("a").blocked_topics = ("changed",)


@pytest.mark.parametrize(
    "rpm,budget_minor,topics,version",
    [
        (True, 0, (), 1),
        (0, 0, (), 1),
        (10_001, 0, (), 1),
        (1, True, (), 1),
        (1, 100_000_001, (), 1),
        (1, 0, [], 1),
        (1, 0, ("x" * 101,), 1),
        (1, 0, (), 2),
    ],
)
def test_evaluation_policy_direct_construction_rejects_invalid_state(
    rpm, budget_minor, topics, version
):
    with pytest.raises(ValueError, match="^invalid evaluation policy$"):
        EvaluationPolicy(rpm, budget_minor, topics, version)


@pytest.mark.asyncio
async def test_known_undelivered_key_revoked_if_team_disable_fails(monkeypatch, caplog):
    class FailingDisableRepository(InMemoryAuthRepository):
        async def disable_team(self, team_id):
            raise RuntimeError(MARKER + "-rollback")

    repository = FailingDisableRepository()
    app, _, _, _ = setup(repository=repository)
    captured = []
    async with app.router.lifespan_context(app):

        def fail_response(*_args, **kwargs):
            captured.append(kwargs["content"]["api_key"])
            raise RuntimeError(MARKER + "-response")

        monkeypatch.setattr(
            "services.gateway.api.eval_hooks.EvaluationCredentialResponse", fail_response
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            result = await client.post(
                "/api/eval/team",
                json={},
                headers={"Authorization": f"Bearer {ADMIN_KEY.get_secret_value()}"},
            )
        assert result.status_code == 500
        assert MARKER not in result.text and MARKER not in caplog.text
        assert len(repository._keys) == 1
        assert all(not key.active for key in repository._keys.values())
        with pytest.raises(AuthenticationError):
            await app.state.auth_service.authenticate(captured[0])
        assert app.state.eval_policy_store._policies == {}
        assert app.state.model_resolver._evaluation_defaults == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("routed", [False, True])
async def test_send_cancellation_before_credential_body_invalidates_team(routed):
    app, repository, _, _ = setup(routed=routed)
    sent = []
    consumed = False

    async def receive():
        nonlocal consumed
        if not consumed:
            consumed = True
            return {"type": "http.request", "body": b"{}", "more_body": False}
        return {"type": "http.disconnect"}

    async def send(message):
        sent.append(message["type"])
        if message["type"] == "http.response.body":
            raise asyncio.CancelledError

    scope = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.4"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": "/api/eval/team",
        "raw_path": b"/api/eval/team",
        "query_string": b"",
        "root_path": "",
        "headers": [
            (b"content-type", b"application/json"),
            (b"authorization", f"Bearer {ADMIN_KEY.get_secret_value()}".encode("ascii")),
        ],
        "server": ("test", 80),
        "client": ("test", 123),
    }
    async with app.router.lifespan_context(app):
        with pytest.raises(asyncio.CancelledError):
            await app(scope, receive, send)
        assert sent == ["http.response.start", "http.response.body"]
        assert len(repository._teams) == len(repository._keys) == 1
        assert all(not team.active for team in repository._teams.values())
        if routed:
            assert await app.state.routing_repository.get(next(iter(repository._teams))) is None
