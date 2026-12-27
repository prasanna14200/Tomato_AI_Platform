"""Serve a fully composed local dashboard fixture against isolated real Redis."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import uuid
from decimal import Decimal
from pathlib import Path

import uvicorn
from pydantic import SecretStr

from services.control_plane.contracts import BudgetPolicySpec
from services.control_plane.prompt_registry import PromptDefinition
from services.gateway.accounting.budget import BudgetReservationService
from services.gateway.api.eval_hooks import EvaluationPolicy
from services.gateway.auth.models import Team
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.guardrails.cache_identity import PromptIdentity
from services.gateway.observability.metrics import ProviderMetricConfig, ProviderMetrics
from services.gateway.observability.persistence import TracePersistenceConfig
from services.gateway.observability.queue import BoundedTraceQueue
from services.gateway.observability.retrieval import TraceRetrievalConfig
from services.gateway.providers.errors import ProviderTimeoutError
from services.gateway.routing.backoff import RetryPolicy
from services.gateway.routing.executor import ExecutionPolicy
from shared.config import Settings
from shared.redis.client import RedisFoundation, RedisOptions
from tests.integration.test_gateway_control_plane_real import (
    SyntheticGatewayAdapter,
    _make_app,
)


class DashboardSyntheticAdapter(SyntheticGatewayAdapter):
    def __init__(
        self,
        *,
        name: str = "gemini",
        model: str = "gemini-model",
        price: Decimal = Decimal("1"),
        failures: int = 0,
    ) -> None:
        super().__init__(name=name, model=model, price=price, failures=0)
        self._fallback_failures_remaining = failures

    async def complete(self, request, *, model):
        message = request.messages[-1].content or ""
        if "DELAY_EVALUATION_CANCELLATION" in message:
            self.calls.append(("complete", request))
            await asyncio.sleep(2)
        if "FORCE_ALL_PROVIDERS_FAILURE" in message:
            self.calls.append(("complete", request))
            raise ProviderTimeoutError(self.name)
        if "FORCE_CONTROLLED_FALLBACK" in message and self._fallback_failures_remaining:
            self.calls.append(("complete", request))
            self._fallback_failures_remaining -= 1
            raise ProviderTimeoutError(self.name)
        return await super().complete(request, model=model)


def _state_file(state_dir: Path) -> Path:
    return state_dir / "runtime-state.json"


def _load_state(state_dir: Path) -> dict[str, str]:
    path = _state_file(state_dir)
    if path.exists():
        data = json.loads(path.read_text(encoding="utf-8"))
        expected = {"namespace", "team_id", "denied_team_id", "foreign_team_id"}
        if type(data) is not dict or set(data) != expected:
            raise ValueError("invalid local runtime state")
        return data
    nonce = uuid.uuid4().hex
    data = {
        "namespace": f"tomato:test:v1:dashboard_{nonce}",
        "team_id": f"team_{nonce}",
        "denied_team_id": f"team_denied_{nonce}",
        "foreign_team_id": f"team_foreign_{nonce}",
    }
    path.write_text(json.dumps(data, sort_keys=True), encoding="utf-8")
    return data


async def _wait_for_shutdown(path: Path, server: uvicorn.Server) -> None:
    while not server.should_exit:
        if path.exists():
            path.unlink()
            server.should_exit = True
            return
        await asyncio.sleep(0.2)


async def serve(state_dir: Path, host: str, port: int, redis_url: str) -> None:
    state_dir.mkdir(parents=True, exist_ok=True)
    state_dir = state_dir.resolve()
    repository_root = Path(__file__).resolve().parents[2]
    if state_dir == repository_root or repository_root in state_dir.parents:
        raise ValueError("local runtime state must be outside the repository")
    state = _load_state(state_dir)
    settings = Settings(
        _env_file=None,
        enable_redis_foundation=True,
        redis_url=SecretStr(redis_url),
        redis_accounting_namespace=state["namespace"],
    )
    foundation = RedisFoundation.create(RedisOptions.from_settings(settings))
    success_team = Team(state["team_id"], "Synthetic dashboard evaluator")
    denied_team = Team(state["denied_team_id"], "Synthetic zero-budget team")
    foreign_team = Team(state["foreign_team_id"], "Synthetic isolation team")
    primary = DashboardSyntheticAdapter(failures=5)
    fallback = DashboardSyntheticAdapter(
        name="groq",
        model="groq-model",
        price=Decimal("2"),
    )
    trace_path = str(state_dir / "traces.sqlite3")
    evaluation_path = str(state_dir / "evaluations.sqlite3")
    prompt_identity = PromptIdentity("dashboard-assistant", "v1")
    prompt_definition = PromptDefinition(
        prompt_identity,
        "You are a deterministic local dashboard fixture. Reply with synthetic result.",
    )
    execution_policy = ExecutionPolicy(
        retry=RetryPolicy(
            max_attempts=2,
            base_delay_seconds=0.001,
            max_backoff_seconds=0.001,
        ),
        max_total_attempts=4,
    )
    queue = BoundedTraceQueue()
    provider_metrics = ProviderMetrics(
        ProviderMetricConfig(
            (
                ResolvedTarget(primary.name, next(iter(primary.model_capabilities))),
                ResolvedTarget(fallback.name, next(iter(fallback.model_capabilities))),
            )
        ),
        trace_queue=queue,
    )
    app, _, _, _, _, _ = await _make_app(
        foundation,
        success_team.team_id,
        (primary, fallback),
        budget_inr="1.00",
        budget_overrides={denied_team.team_id: "0.00"},
        additional_teams=(denied_team, foreign_team),
        prompt_identity=prompt_identity,
        prompt_definitions=(prompt_definition,),
        execution_policy=execution_policy,
        trace_queue=queue,
        trace_persistence=TracePersistenceConfig.for_path(trace_path),
        trace_retrieval=TraceRetrievalConfig(trace_path),
        provider_metrics=provider_metrics,
        enable_eval_hooks=True,
        evaluation_database_path=evaluation_path,
    )
    budget_service = BudgetReservationService(foundation)
    await foundation.check_connectivity()
    for team in (success_team, denied_team, foreign_team):
        policy = BudgetPolicySpec.from_inr(
            team_id=team.team_id,
            rpm=100,
            budget_inr="0.00" if team == denied_team else "1.00",
            version="budget-v1",
            accounting_required=True,
        )
        await budget_service.initialize(
            team.team_id,
            policy.initial_budget_units,
            provisioning_authorized=True,
        )

    config = uvicorn.Config(
        app,
        host=host,
        port=port,
        log_level="warning",
        access_log=False,
        lifespan="off",
    )
    server = uvicorn.Server(config)
    shutdown_path = state_dir / "shutdown.flag"
    try:
        async with app.router.lifespan_context(app):
            for team in (success_team, denied_team, foreign_team):
                app.state.eval_policy_store.store(
                    team.team_id,
                    EvaluationPolicy(100, 100_000, ()),
                )
            keys = {}
            for label, team in (
                ("success", success_team),
                ("denied", denied_team),
                ("foreign", foreign_team),
            ):
                issued = await app.state.auth_service.issue_key(team.team_id)
                keys[label] = issued.reveal_for_delivery()
            key_path = state_dir / "team-keys.json"
            key_path.write_text(json.dumps(keys), encoding="utf-8")
            os.chmod(key_path, 0o600)

            server_task = asyncio.create_task(server.serve())
            shutdown_task = asyncio.create_task(_wait_for_shutdown(shutdown_path, server))
            deadline = asyncio.get_running_loop().time() + 30
            while not server.started and not server_task.done():
                if asyncio.get_running_loop().time() >= deadline:
                    raise TimeoutError("local gateway startup timed out")
                await asyncio.sleep(0.05)
            if server_task.done():
                await server_task
                raise RuntimeError("local gateway stopped before readiness")
            print(
                f"LOCAL_RUNTIME_READY url=http://{host}:{port}/dashboard/ "
                f"team={success_team.team_id} state_dir={state_dir} key_file={key_path}"
            )
            try:
                await server_task
            finally:
                shutdown_task.cancel()
                await asyncio.gather(shutdown_task, return_exceptions=True)
    finally:
        await foundation.aclose()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--state-dir",
        type=Path,
        required=True,
        help="Private temporary directory; reused across controlled restarts.",
    )
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument(
        "--redis-url",
        default=os.environ.get("REDIS_TEST_URL", "redis://127.0.0.1:6379/0"),
    )
    args = parser.parse_args()
    if args.host not in {"127.0.0.1", "localhost"} or not 1 <= args.port <= 65535:
        parser.error("the local runtime must bind to loopback and a valid port")
    if not args.redis_url.startswith(("redis://", "rediss://")):
        parser.error("redis URL scheme must be redis or rediss")
    asyncio.run(serve(args.state_dir, args.host, args.port, args.redis_url))


if __name__ == "__main__":
    main()
