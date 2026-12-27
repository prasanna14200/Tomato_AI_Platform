"""Gateway application factory and bootstrap health routes."""

import asyncio
import json
import logging
import sys
import time
from collections.abc import Awaitable, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import fields
from pathlib import Path
from threading import Lock

import httpx
from fastapi import FastAPI, Request
from pydantic import SecretStr
from fastapi.staticfiles import StaticFiles
from starlette.types import Receive, Scope, Send

from services.control_plane import load_control_plane_file
from services.control_plane.errors import ControlPlaneError
from services.control_plane.prompt_loader import load_prompt_registry_file
from services.control_plane.prompt_registry import PromptRegistry
from services.control_plane.repository import ControlPlaneRepository
from services.evaluation.persistence import EvaluationPersistenceStore
from services.gateway.accounting.budget import (
    BudgetAttemptAccounting,
    BudgetReservationService,
    ProviderAttemptAccounting,
)
from services.gateway.accounting.rate_limit import RateLimitService, RatePolicy
from services.gateway.api.chat import router as chat_router
from services.gateway.api.dashboard import router as dashboard_router
from services.gateway.api.error_handlers import (
    install_chat_error_handlers,
    unexpected_error_handler,
)
from services.gateway.api.eval_hooks import EvaluationPolicyStore, EvaluationRunRegistry
from services.gateway.api.eval_hooks import router as eval_router
from services.gateway.api.refund_demo import router as refund_demo_router
from services.gateway.api.streaming import STREAM_STATE_KEY
from services.gateway.api.traces import router as traces_router
from services.gateway.auth.dependencies import install_auth_error_handler
from services.gateway.auth.errors import AuthenticationUnavailableError
from services.gateway.auth.models import Team
from services.gateway.auth.repository import AuthRepository, InMemoryAuthRepository
from services.gateway.auth.service import AuthService
from services.gateway.chat.control_plane import GatewayControlPlane
from services.gateway.chat.resolver import ModelResolver, ResolvedTarget
from services.gateway.chat.service import ChatService
from services.gateway.guardrails.integration import GuardrailGatewayIntegration
from services.gateway.observability.correlation import (
    CORRELATION_REQUIRED_KEY,
    CorrelationError,
    abandon_correlation,
    enter_correlation,
    exit_correlation,
)
from services.gateway.observability.decision_metrics import DecisionMetrics
from services.gateway.observability.events import (
    MAX_ELAPSED_MS,
    RequestCompletionEvent,
    RequestIngressEvent,
    StreamingLifecycleEvent,
)
from services.gateway.observability.metrics import ProviderMetrics
from services.gateway.observability.persistence import (
    SQLiteTraceStore,
    TracePersistenceConfig,
    TracePersistenceWorker,
)
from services.gateway.observability.queue import BoundedTraceQueue
from services.gateway.observability.retrieval import SQLiteTraceReader, TraceRetrievalConfig
from services.gateway.observability.submission import submit_request_event
from services.gateway.providers.base import ModelCapabilities
from services.gateway.providers.gemini import GeminiAdapter
from services.gateway.providers.groq import GroqAdapter
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.circuit_breaker import InMemoryCircuitBreaker
from services.gateway.routing.configuration import (
    RoutingConfigurationError,
    load_routing_configuration,
)
from services.gateway.routing.executor import ExecutionPolicy, ResilienceExecutor
from services.gateway.routing.models import ModelProfile, RoutingPolicy
from services.gateway.routing.repository import (
    InMemoryRoutingPolicyRepository,
    RoutingPolicyRepository,
)
from services.gateway.routing.router import CandidateDiscovery
from shared.config import Settings
from shared.redis.client import RedisClientProtocol, RedisFoundation, RedisOptions

_logger = logging.getLogger("tomato.gateway")


class GatewayApplication(FastAPI):
    """Keep handled unexpected HTTP errors out of Uvicorn traceback logging."""

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await super().__call__(scope, receive, send)
            return

        scope[CORRELATION_REQUIRED_KEY] = True
        try:
            correlation_token = enter_correlation(scope)
        except Exception:
            scope.pop(CORRELATION_REQUIRED_KEY, None)
            _logger.error("Request correlation unavailable; internal_error")
            response = await unexpected_error_handler(Request(scope), Exception())
            await response(scope, receive, send)
            return

        response_started = False
        response_done = False
        response_status = None
        request_failed = False
        trace_chat = scope.get("method") == "POST" and scope.get("path") == "/v1/chat/completions"
        started_ns = time.monotonic_ns() if trace_chat else None
        if trace_chat:
            # FastAPI sets this in super().__call__, after this outer ingress boundary.
            scope["app"] = self
            submit_request_event(scope, RequestIngressEvent, outcome="started")

        async def tracked_send(message):
            nonlocal response_started, response_done, response_status
            if message["type"] == "http.response.start":
                response_started = True
                response_status = message.get("status")
                scope["_tomato_response_committed"] = True
            await send(message)
            if message["type"] == "http.response.body" and not message.get("more_body", False):
                response_done = True

        try:
            try:
                await super().__call__(scope, receive, tracked_send)
            except Exception:
                request_failed = True
                # Starlette sends the safe 500 response, then re-raises the
                # original exception. Do not pass its traceback to Uvicorn.
                _logger.error("Unhandled gateway request; internal_error")
                if not response_started:
                    response = await unexpected_error_handler(Request(scope), Exception())
                    await response(scope, receive, send)
        finally:
            try:
                owned_stream = scope.get("state", {}).pop(STREAM_STATE_KEY, None)
                stream_outcome = getattr(owned_stream, "_trace_outcome", None)
                if owned_stream is not None:
                    try:
                        await owned_stream.aclose()
                    except Exception:
                        _logger.error("Streaming cleanup failed; internal_error")
            finally:
                if trace_chat and started_ns is not None:
                    elapsed_ms = (time.monotonic_ns() - started_ns) // 1_000_000
                    if 0 <= elapsed_ms <= MAX_ELAPSED_MS:
                        cancellation = isinstance(sys.exc_info()[1], asyncio.CancelledError)
                        if stream_outcome in {"complete", "failed", "cancelled", "disconnected"}:
                            submit_request_event(
                                scope,
                                StreamingLifecycleEvent,
                                outcome=stream_outcome,
                                elapsed_ms=elapsed_ms,
                            )
                        outcome = (
                            "cancelled"
                            if cancellation
                            else "disconnected"
                            if stream_outcome == "disconnected"
                            else "failed"
                            if request_failed
                            or stream_outcome in {"failed", "cancelled"}
                            or response_status is None
                            or response_status >= 400
                            or not response_done
                            else "success"
                        )
                        submit_request_event(
                            scope, RequestCompletionEvent, outcome=outcome, elapsed_ms=elapsed_ms
                        )
                try:
                    exit_correlation(scope, correlation_token)
                except CorrelationError:
                    abandon_correlation(scope, correlation_token)
                    _logger.error("Request correlation cleanup failed; internal_error")
                finally:
                    scope.pop(CORRELATION_REQUIRED_KEY, None)


def _new_client() -> httpx.AsyncClient:
    return httpx.AsyncClient(timeout=httpx.Timeout(15.0, connect=5.0), follow_redirects=False)


def _parse_deterministic_failures(raw: str | None) -> dict[str, int]:
    if raw is None or not raw.strip():
        return {}

    def unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
        result: dict[str, object] = {}
        for key, value in pairs:
            if key in result:
                raise ValueError
            result[key] = value
        return result

    try:
        parsed = json.loads(raw, object_pairs_hook=unique_object)
        if type(parsed) is not dict or set(parsed) - {"gemini", "groq"}:
            raise ValueError
        if any(type(count) is not int or not 0 <= count <= 10_000 for count in parsed.values()):
            raise ValueError
        return parsed
    except (TypeError, ValueError):
        raise ValueError("invalid deterministic provider failure configuration") from None


def _deterministic_transport(failures: Mapping[str, int]) -> httpx.AsyncClient:
    provider_hosts = {
        "generativelanguage.googleapis.com": "gemini",
        "api.groq.com": "groq",
    }
    counts = {"gemini": 0, "groq": 0}
    lock = Lock()

    def respond(request: httpx.Request) -> httpx.Response:
        provider = provider_hosts.get(request.url.host)
        if provider is None or request.method != "POST":
            return httpx.Response(404, request=request)
        try:
            payload = json.loads(request.content)
            model = payload["model"]
            messages = payload["messages"]
            if type(model) is not str or type(messages) is not list:
                raise ValueError
            user_text = "\n".join(
                item["content"]
                for item in messages
                if type(item) is dict
                and item.get("role") == "user"
                and type(item.get("content")) is str
            )
        except (KeyError, TypeError, ValueError):
            return httpx.Response(400, request=request)

        with lock:
            counts[provider] += 1
            call_number = counts[provider]
        if call_number <= failures.get(provider, 0):
            return httpx.Response(
                503,
                json={"error": {"message": "Controlled deterministic test failure."}},
                request=request,
            )

        content = "READY" if "exact word ready" in user_text.casefold() else (
            "Deterministic local provider response."
        )
        prompt_tokens = max(1, (len(user_text) + 3) // 4)
        completion_tokens = max(1, (len(content) + 3) // 4)
        return httpx.Response(
            200,
            json={
                "id": f"chatcmpl-test-{provider}-{call_number}",
                "object": "chat.completion",
                "created": 1,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": content},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {
                    "prompt_tokens": prompt_tokens,
                    "completion_tokens": completion_tokens,
                    "total_tokens": prompt_tokens + completion_tokens,
                },
            },
            request=request,
        )

    return httpx.AsyncClient(
        transport=httpx.MockTransport(respond),
        timeout=httpx.Timeout(15.0, connect=5.0),
        follow_redirects=False,
    )


def _load_runtime_control_plane(
    configuration: Settings,
    repository: ControlPlaneRepository | None,
    prompt_registry: PromptRegistry | None,
) -> tuple[ControlPlaneRepository | None, PromptRegistry | None, bool]:
    control_path = configuration.control_plane_config_file
    prompt_path = configuration.prompt_registry_file
    if (control_path is None) != (prompt_path is None):
        raise ValueError("control-plane and prompt registry files must be configured together")
    if control_path is None:
        return repository, prompt_registry, False
    if repository is not None or prompt_registry is not None:
        raise ValueError("file-backed and injected control-plane configuration cannot be combined")
    try:
        snapshot = load_control_plane_file(control_path)
        registry = load_prompt_registry_file(prompt_path, snapshot=snapshot)
    except ControlPlaneError:
        raise ValueError("invalid file-backed control-plane configuration") from None
    return ControlPlaneRepository(snapshot), registry, True


def _configured_capabilities(raw: str | None, model: str | None) -> dict[str, ModelCapabilities]:
    """Accept only a complete, operator-declared boolean capability record."""
    if not raw or not model:
        return {}
    try:
        if not model.strip() or model == "auto":
            raise ValueError
        values = json.loads(raw)
        if not isinstance(values, dict) or set(values) != {
            field.name for field in fields(ModelCapabilities)
        }:
            raise ValueError
        if any(type(value) is not bool for value in values.values()):
            raise ValueError
        return {model: ModelCapabilities(**values)}
    except (TypeError, ValueError):
        _logger.error("Invalid model capability declaration; provider unavailable")
        return {}


def _has_accounting_profile(profile: ModelProfile | None) -> bool:
    return (
        isinstance(profile, ModelProfile)
        and profile.input_inr_per_million_tokens is not None
        and profile.input_inr_per_million_tokens > 0
        and profile.output_inr_per_million_tokens is not None
        and profile.output_inr_per_million_tokens > 0
        and isinstance(profile.metadata_provenance, str)
        and bool(profile.metadata_provenance.strip())
    )


def create_app(
    *,
    settings: Settings | None = None,
    auth_repository: AuthRepository | None = None,
    provider_registry: ProviderRegistry | None = None,
    model_resolver: ModelResolver | None = None,
    chat_service: ChatService | None = None,
    http_client: httpx.AsyncClient | None = None,
    redis_client: RedisClientProtocol | None = None,
    client_factory: Callable[[], httpx.AsyncClient] | None = None,
    provider_capabilities: Mapping[str, Mapping[str, ModelCapabilities]] | None = None,
    team_defaults: Mapping[str, ResolvedTarget] | None = None,
    eval_default_target: ResolvedTarget | None = None,
    routing_policies: Mapping[str, RoutingPolicy] | None = None,
    model_profiles: Mapping[ResolvedTarget, ModelProfile] | None = None,
    evaluation_routing_policy: RoutingPolicy | None = None,
    legacy_eval_compat: bool = False,
    routing_repository: RoutingPolicyRepository | None = None,
    execution_policy: ExecutionPolicy | None = None,
    executor_factory: Callable[[ProviderRegistry, InMemoryCircuitBreaker], ResilienceExecutor]
    | None = None,
    rate_limit_service: RateLimitService | None = None,
    rpm_policy_resolver: Callable[[object], RatePolicy | None | Awaitable[RatePolicy | None]]
    | None = None,
    accounting: ProviderAttemptAccounting | None = None,
    accounting_enforcement_active: bool = False,
    accounting_eligibility: Callable[[ResolvedTarget], bool] | None = None,
    guardrail_integration: GuardrailGatewayIntegration | None = None,
    trace_queue: BoundedTraceQueue | None = None,
    trace_persistence: TracePersistenceConfig | None = None,
    trace_store: SQLiteTraceStore | None = None,
    trace_persistence_worker: TracePersistenceWorker | None = None,
    provider_metrics: ProviderMetrics | None = None,
    decision_metrics: DecisionMetrics | None = None,
    trace_retrieval: TraceRetrievalConfig | None = None,
    control_plane_repository: ControlPlaneRepository | None = None,
    prompt_registry: PromptRegistry | None = None,
) -> FastAPI:
    """Build routes now; create reusable resources only inside lifespan startup.

    Capability declarations come from operator settings or explicit injection.
    The default application infers no model capabilities.
    """
    if http_client is not None and client_factory is not None:
        raise ValueError("provide either http_client or client_factory")
    configuration = settings if settings is not None else Settings()
    control_plane_repository, prompt_registry, file_backed_control_plane = (
        _load_runtime_control_plane(configuration, control_plane_repository, prompt_registry)
    )
    evaluator_configured = (
        configuration.evaluator_team_id is not None or configuration.evaluator_api_key is not None
    )
    if evaluator_configured and (
        configuration.evaluator_team_id is None or configuration.evaluator_api_key is None
    ):
        raise ValueError("evaluator team ID and API key must be configured together")
    if evaluator_configured and not file_backed_control_plane:
        raise ValueError("configured evaluator identity requires file-backed control-plane policy")
    if configuration.deterministic_provider_mode:
        if configuration.app_env.casefold() == "production":
            raise ValueError("deterministic providers are forbidden in production")
        if (
            not file_backed_control_plane
            or not configuration.enable_redis_foundation
            or not configuration.enable_accounting_enforcement
            or not configuration.enable_eval_hooks
            or not evaluator_configured
            or http_client is not None
            or client_factory is not None
        ):
            raise ValueError(
                "deterministic provider mode requires authenticated, accounted file-backed runtime"
            )
        deterministic_failures = _parse_deterministic_failures(
            configuration.deterministic_provider_failures
        )
    else:
        deterministic_failures = {}
    if configuration.trace_database_path is not None:
        if (
            trace_queue is not None
            or trace_persistence is not None
            or trace_store is not None
            or trace_persistence_worker is not None
            or trace_retrieval is not None
        ):
            raise ValueError("trace file configuration cannot be combined with injected services")
        trace_queue = BoundedTraceQueue()
        trace_persistence = TracePersistenceConfig.for_path(configuration.trace_database_path)
        trace_retrieval = TraceRetrievalConfig(configuration.trace_database_path)
    if (control_plane_repository is None) != (prompt_registry is None):
        raise ValueError("control-plane repository and prompt registry must be configured together")
    control_plane = (
        GatewayControlPlane(control_plane_repository, prompt_registry)
        if control_plane_repository is not None and prompt_registry is not None
        else None
    )
    if redis_client is not None and not configuration.enable_redis_foundation:
        raise ValueError("Redis client requires enabled foundation")
    redis_options = (
        RedisOptions.from_settings(configuration) if configuration.enable_redis_foundation else None
    )
    if configuration.routing_config_file not in (None, ""):
        if file_backed_control_plane:
            if any(
                item is not None
                for item in (
                    routing_policies,
                    model_profiles,
                    evaluation_routing_policy,
                    routing_repository,
                )
            ):
                raise ValueError("routing configuration sources cannot be combined")
            file_teams, file_profiles, evaluation_routing_policy = load_routing_configuration(
                configuration.routing_config_file,
                enable_eval_hooks=configuration.enable_eval_hooks,
            )
            if file_teams or file_profiles:
                raise ValueError(
                    "file-backed control plane owns team policies and model profiles"
                )
        else:
            if any(
                item is not None
                for item in (
                    routing_policies,
                    model_profiles,
                    evaluation_routing_policy,
                    routing_repository,
                )
            ):
                raise ValueError("routing configuration sources cannot be combined")
            routing_policies, model_profiles, evaluation_routing_policy = (
                load_routing_configuration(
                    configuration.routing_config_file,
                    enable_eval_hooks=configuration.enable_eval_hooks,
                )
            )
    elif file_backed_control_plane and configuration.enable_eval_hooks:
        raise ValueError("evaluation hooks require an evaluation routing configuration")
    if file_backed_control_plane:
        snapshot = control_plane_repository.require_snapshot()
        routing_policies = {
            team_id: team.routing_policy
            for team_id, team in snapshot.teams.items()
            if team.routing_policy is not None
        }
        model_profiles = {
            target: record.profile
            for target, record in snapshot.providers.items()
            if record.profile is not None
        }
        team_defaults = {
            team_id: team.default_target
            for team_id, team in snapshot.teams.items()
            if team.default_target is not None
        }
        if configuration.enable_eval_hooks and evaluation_routing_policy is None:
            raise ValueError("evaluation hooks require an evaluation routing policy")
    if routing_policies is not None and not isinstance(routing_policies, Mapping):
        raise ValueError("routing policies must be a trusted mapping")
    if model_profiles is not None and not isinstance(model_profiles, Mapping):
        raise ValueError("model profiles must be a trusted mapping")
    if routing_repository is not None and not isinstance(
        routing_repository, RoutingPolicyRepository
    ):
        raise ValueError("routing repository has an invalid type")
    if evaluation_routing_policy is not None and (
        type(evaluation_routing_policy) is not RoutingPolicy or not configuration.enable_eval_hooks
    ):
        raise ValueError("evaluation routing requires enabled hooks and a valid policy")
    deployment_accounting_enabled = configuration.enable_accounting_enforcement
    if deployment_accounting_enabled:
        if not configuration.enable_redis_foundation:
            raise ValueError("accounting enforcement requires enabled Redis")
        if not (
            configuration.enable_eval_hooks
            or control_plane is not None
            or rpm_policy_resolver is not None
        ):
            raise ValueError("accounting enforcement requires a trusted RPM policy source")
        if not model_profiles or any(
            not _has_accounting_profile(profile) for profile in model_profiles.values()
        ):
            raise ValueError("accounting enforcement requires positive, provenance-backed prices")
        accounting_enforcement_active = True
        if accounting_eligibility is None:

            def configured_accounting_eligibility(target: ResolvedTarget) -> bool:
                return _has_accounting_profile(model_profiles.get(target))

            accounting_eligibility = configured_accounting_eligibility
    if type(legacy_eval_compat) is not bool:
        raise ValueError("legacy evaluation compatibility must be boolean")
    if execution_policy is not None and type(execution_policy) is not ExecutionPolicy:
        raise ValueError("execution policy has an invalid type")
    if executor_factory is not None and not callable(executor_factory):
        raise ValueError("executor factory must be callable")
    if type(accounting_enforcement_active) is not bool:
        raise ValueError("accounting enforcement must be boolean")
    if rate_limit_service is not None and type(rate_limit_service) is not RateLimitService:
        raise ValueError("rate limit service must be trusted")
    if rpm_policy_resolver is not None and not callable(rpm_policy_resolver):
        raise ValueError("RPM policy resolver must be callable")
    if accounting is not None and not callable(getattr(accounting, "authorize", None)):
        raise ValueError("accounting dependency must implement ProviderAttemptAccounting")
    if accounting_eligibility is not None and not callable(accounting_eligibility):
        raise ValueError("accounting eligibility must be callable")
    if guardrail_integration is not None and not isinstance(
        guardrail_integration, GuardrailGatewayIntegration
    ):
        raise ValueError("guardrail integration must be a trusted composition")
    if trace_queue is not None and not isinstance(trace_queue, BoundedTraceQueue):
        raise ValueError("trace queue must be an application-scoped BoundedTraceQueue")
    if trace_persistence is not None and not isinstance(trace_persistence, TracePersistenceConfig):
        raise ValueError("trace persistence must be a validated TracePersistenceConfig")
    if trace_store is not None and not isinstance(trace_store, SQLiteTraceStore):
        raise ValueError("trace store must be an SQLiteTraceStore")
    if trace_persistence_worker is not None and not isinstance(
        trace_persistence_worker, TracePersistenceWorker
    ):
        raise ValueError("trace persistence worker must be a TracePersistenceWorker")
    if provider_metrics is not None and type(provider_metrics) is not ProviderMetrics:
        raise ValueError("provider metrics must be a trusted ProviderMetrics")
    if decision_metrics is not None and type(decision_metrics) is not DecisionMetrics:
        raise ValueError("decision metrics must be a trusted DecisionMetrics")
    if trace_retrieval is not None:
        if type(trace_retrieval) is not TraceRetrievalConfig:
            raise ValueError("trace retrieval must be a trusted TraceRetrievalConfig")
        trace_retrieval.__post_init__()
        writer_config = (
            trace_persistence
            or (trace_store.config if trace_store is not None else None)
            or (trace_persistence_worker.config if trace_persistence_worker is not None else None)
        )
        if writer_config is not None and (
            Path(trace_retrieval.database_path).resolve()
            != Path(writer_config.database_path).resolve()
        ):
            raise ValueError("trace retrieval and persistence paths disagree")
    if (
        decision_metrics is not None
        and decision_metrics.trace_queue is not None
        and decision_metrics.trace_queue is not trace_queue
    ):
        raise ValueError("decision metrics queue must match application trace queue")
    if (
        provider_metrics is not None
        and provider_metrics.trace_queue is not None
        and provider_metrics.trace_queue is not trace_queue
    ):
        raise ValueError("provider metrics queue must match the application trace queue")
    if (
        trace_persistence is not None
        or trace_store is not None
        or trace_persistence_worker is not None
    ) and trace_queue is None:
        raise ValueError("trace persistence requires an application trace queue")
    if accounting_enforcement_active and (
        (accounting is None and not deployment_accounting_enabled) or accounting_eligibility is None
    ):
        raise ValueError("active accounting requires accounting and eligibility dependencies")
    if not accounting_enforcement_active and (
        accounting is not None or accounting_eligibility is not None
    ):
        raise ValueError("disabled accounting cannot configure accounting dependencies")
    request_trace_queue = (
        trace_queue
        if trace_persistence is not None
        or trace_store is not None
        or trace_persistence_worker is not None
        else None
    )
    if accounting_enforcement_active and executor_factory is not None:
        raise ValueError("active accounting requires the application-owned executor")
    if chat_service is not None:
        if deployment_accounting_enabled:
            raise ValueError("deployment accounting requires the application-owned ChatService")
        if not isinstance(chat_service, ChatService):
            raise ValueError("chat service must be a trusted ChatService")
        if control_plane is not None:
            raise ValueError("control-plane integration requires application-owned ChatService")
        if guardrail_integration is not None and (
            getattr(chat_service, "_guardrail_integration", None) is not guardrail_integration
        ):
            raise ValueError("custom ChatService bypasses guardrail integration")
        if guardrail_integration is None and (
            getattr(chat_service, "_guardrail_integration", None) is not None
        ):
            raise ValueError("chat service integration is inconsistent with application")
        if accounting_enforcement_active:
            executor = getattr(chat_service, "_executor", None)
            if (
                not isinstance(executor, ResilienceExecutor)
                or not chat_service._strict_routing
                or not getattr(executor, "_accounting_enforcement_active", False)
                or getattr(executor, "_accounting", None) is not accounting
                or getattr(executor, "_accounting_eligibility", None) is not accounting_eligibility
            ):
                raise ValueError(
                    "active accounting requires a matching accounting-enabled ChatService"
                )
        if provider_metrics is not None and (
            getattr(chat_service._executor, "_provider_metrics", None) is not provider_metrics
        ):
            raise ValueError("custom ChatService must use the application provider metrics")
        if getattr(chat_service, "_decision_metrics", None) is not decision_metrics:
            raise ValueError("custom ChatService must use application decision metrics")
        if getattr(chat_service, "_trace_queue", None) is not request_trace_queue:
            raise ValueError("custom ChatService must use application request trace queue")

    trace_owner_token = object()

    @asynccontextmanager
    async def lifespan(application: FastAPI):
        client = http_client
        owns_client = client is None
        redis_foundation = None
        budget_reservation_service = None
        runtime_accounting = accounting
        persistence_store = None
        persistence_worker = None
        trace_reader = None
        evaluation_store = None
        evaluation_runs = None
        claimed_trace_queue = False
        claimed_persistence_store = False
        try:
            control_plane_snapshot = (
                control_plane.validate_startup() if control_plane is not None else None
            )
            has_budget_policy = control_plane_snapshot is not None and any(
                team.budget_policy is not None for team in control_plane_snapshot.teams.values()
            )
            if has_budget_policy and (not accounting_enforcement_active or redis_options is None):
                raise ValueError("control-plane budget policies require active Redis accounting")
            if trace_queue is not None:
                trace_queue.claim_application(trace_owner_token)
                claimed_trace_queue = True
            if provider_metrics is not None:
                provider_metrics.claim_application(trace_owner_token)
            if decision_metrics is not None:
                decision_metrics.claim_application(trace_owner_token)
            if client is None:
                client = (
                    _deterministic_transport(deterministic_failures)
                    if configuration.deterministic_provider_mode
                    else (client_factory or _new_client)()
                )
            if not isinstance(client, httpx.AsyncClient):
                raise TypeError("client_factory must return an HTTPX AsyncClient")
            repository = (
                auth_repository if auth_repository is not None else InMemoryAuthRepository()
            )
            try:
                auth_service = AuthService.from_settings(repository, configuration)
            except AuthenticationUnavailableError:
                auth_service = None
            if configuration.evaluator_api_key is not None:
                if (
                    auth_service is None
                    or control_plane_snapshot is None
                    or configuration.evaluator_team_id not in control_plane_snapshot.teams
                ):
                    raise ValueError("configured evaluator identity is unavailable")
                evaluator_record = control_plane_snapshot.teams[configuration.evaluator_team_id]
                if not evaluator_record.active or evaluator_record.budget_policy is None:
                    raise ValueError("configured evaluator must have an active budget policy")
                await auth_service.provision_credential(
                    Team(evaluator_record.team_id, evaluator_record.name),
                    configuration.evaluator_api_key,
                )
            registry = provider_registry if provider_registry is not None else ProviderRegistry()
            if provider_registry is None:
                if configuration.deterministic_provider_mode:
                    declarations = {
                        name: {
                            target.model: record.capabilities
                            for target, record in control_plane_snapshot.providers.items()
                            if target.provider == name and record.enabled
                        }
                        for name in ("gemini", "groq")
                    }
                else:
                    declarations = (
                        provider_capabilities
                        if provider_capabilities is not None
                        else {
                            "gemini": _configured_capabilities(
                                configuration.gemini_model_capabilities_json,
                                configuration.gemini_model,
                            ),
                            "groq": _configured_capabilities(
                                configuration.groq_model_capabilities_json,
                                configuration.groq_model,
                            ),
                        }
                    )
                gemini_caps = declarations.get("gemini", {})
                if (
                    gemini_caps
                    and (
                        configuration.deterministic_provider_mode
                        or (
                            configuration.gemini_api_key
                            and configuration.gemini_api_key.get_secret_value().strip()
                            and configuration.gemini_model
                            and configuration.gemini_model in gemini_caps
                        )
                    )
                ):
                    api_key = (
                        SecretStr("deterministic-test-provider")
                        if configuration.deterministic_provider_mode
                        else configuration.gemini_api_key
                    )
                    if api_key is None:
                        raise ValueError("Gemini API key is unavailable")
                    registry.register(
                        GeminiAdapter(client, api_key, gemini_caps)
                    )
                groq_caps = declarations.get("groq", {})
                if (
                    groq_caps
                    and (
                        configuration.deterministic_provider_mode
                        or (
                            configuration.groq_api_key
                            and configuration.groq_api_key.get_secret_value().strip()
                            and configuration.groq_model
                            and configuration.groq_model in groq_caps
                        )
                    )
                ):
                    api_key = (
                        SecretStr("deterministic-test-provider")
                        if configuration.deterministic_provider_mode
                        else configuration.groq_api_key
                    )
                    if api_key is None:
                        raise ValueError("Groq API key is unavailable")
                    registry.register(
                        GroqAdapter(client, api_key, groq_caps)
                    )
            if file_backed_control_plane and control_plane_snapshot is not None:
                for target, provider_record in control_plane_snapshot.providers.items():
                    if not provider_record.enabled:
                        continue
                    try:
                        adapter = registry.get(target.provider)
                    except LookupError:
                        raise ValueError("enabled control-plane provider is not registered") from None
                    if target.model not in adapter.supported_models:
                        raise ValueError("enabled control-plane model is not registered")
            if configuration.routing_config_file not in (None, ""):
                registered = set(registry.names())
                configured_policies = list((routing_policies or {}).values())
                if evaluation_routing_policy is not None:
                    configured_policies.append(evaluation_routing_policy)
                if any(
                    policy.allowed_providers is None
                    or not policy.allowed_providers.issubset(registered)
                    for policy in configured_policies
                ):
                    raise RoutingConfigurationError
            resolver = model_resolver or ModelResolver(registry, team_defaults or {})
            policies = routing_repository or InMemoryRoutingPolicyRepository()
            for team_id, policy in (routing_policies or {}).items():
                await policies.set(team_id, policy)
            discovery = CandidateDiscovery(registry, policies, model_profiles)
            if redis_options is not None:
                redis_foundation = (
                    RedisFoundation(redis_options, redis_client, owns_client=False)
                    if redis_client is not None
                    else RedisFoundation.create(redis_options)
                )
                await redis_foundation.check_connectivity()
                budget_reservation_service = BudgetReservationService(redis_foundation)
            if control_plane_snapshot is not None and accounting_enforcement_active:
                if budget_reservation_service is None:
                    raise ValueError("control-plane budgets require their Redis ledger")
                for team in control_plane_snapshot.teams.values():
                    if team.active and team.budget_policy is not None:
                        await budget_reservation_service.reconcile_limit(
                            team.team_id,
                            team.budget_policy.initial_budget_units,
                        )
            if deployment_accounting_enabled and runtime_accounting is None:
                if budget_reservation_service is None:
                    raise ValueError("accounting enforcement requires its Redis budget service")
                runtime_accounting = BudgetAttemptAccounting(budget_reservation_service)
            breaker = InMemoryCircuitBreaker(registry)
            if provider_metrics is not None:
                for target in provider_metrics.config.targets:
                    try:
                        adapter = registry.get(target.provider)
                    except LookupError:
                        raise ValueError("metric target is not registered") from None
                    if target.model not in adapter.supported_models:
                        raise ValueError("metric model is not registered")
            executor = (
                executor_factory(registry, breaker)
                if executor_factory is not None
                else ResilienceExecutor(
                    registry,
                    breaker,
                    execution_policy,
                    accounting=runtime_accounting,
                    accounting_enforcement_active=accounting_enforcement_active,
                    accounting_eligibility=accounting_eligibility,
                    provider_metrics=provider_metrics,
                    trace_queue=request_trace_queue,
                )
            )
            if not isinstance(executor, ResilienceExecutor):
                raise TypeError("executor factory must return ResilienceExecutor")
            if provider_metrics is not None and (
                getattr(executor, "_provider_metrics", None) is not provider_metrics
            ):
                raise ValueError("executor factory must use application provider metrics")
            if getattr(executor, "_accounting_enforcement_active", False) != (
                accounting_enforcement_active
            ):
                raise ValueError("accounting enforcement composition is inconsistent")
            strict_routing = control_plane is not None or any(
                item is not None
                for item in (
                    routing_policies,
                    model_profiles,
                    evaluation_routing_policy,
                    routing_repository,
                )
            )
            if guardrail_integration is not None and guardrail_integration.cache_enabled:
                if not strict_routing:
                    raise ValueError("cache integration requires strict routing")
                if not accounting_enforcement_active:
                    raise ValueError("cache integration requires active accounting")
            service = chat_service or ChatService(
                registry,
                resolver,
                policies=policies,
                discovery=discovery,
                executor=executor,
                auth_repository=repository,
                strict_routing=strict_routing,
                control_plane=control_plane,
                guardrail_integration=guardrail_integration,
                decision_metrics=decision_metrics,
                trace_queue=request_trace_queue,
            )
            application.state.http_client = client
            application.state.auth_repository = repository
            application.state.auth_service = auth_service
            application.state.provider_registry = registry
            application.state.provider_mode = (
                "deterministic_test"
                if configuration.deterministic_provider_mode
                else "external_configured"
            )
            application.state.model_resolver = resolver
            application.state.chat_service = service
            application.state.guardrail_integration = guardrail_integration
            application.state.gateway_control_plane = control_plane
            application.state.trace_queue = trace_queue
            application.state.routing_repository = policies
            application.state.candidate_discovery = discovery
            application.state.circuit_breaker = breaker
            application.state.resilience_executor = executor
            application.state.provider_metrics = provider_metrics
            application.state.decision_metrics = decision_metrics
            application.state.enable_eval_hooks = configuration.enable_eval_hooks
            application.state.evaluation_routing_policy = evaluation_routing_policy
            application.state.legacy_eval_compat = legacy_eval_compat
            if configuration.enable_eval_hooks:
                application.state.eval_policy_store = EvaluationPolicyStore()
                if (
                    configuration.evaluator_team_id is not None
                    and control_plane_snapshot is not None
                ):
                    evaluator_policy = control_plane_snapshot.teams[
                        configuration.evaluator_team_id
                    ].budget_policy
                    if evaluator_policy is None:
                        raise ValueError("configured evaluator must have a budget policy")
                    from services.gateway.api.eval_hooks import EvaluationPolicy

                    application.state.eval_policy_store.store(
                        configuration.evaluator_team_id,
                        EvaluationPolicy(
                            evaluator_policy.rpm,
                            evaluator_policy.budget_minor_inr,
                            (),
                        ),
                    )
                evaluation_store = EvaluationPersistenceStore(
                    configuration.evaluation_database_path
                )
                Path(configuration.evaluation_database_path).parent.mkdir(
                    parents=True, exist_ok=True
                )
                evaluation_store.initialize()
                application.state.evaluation_store = evaluation_store
                evaluation_runs = EvaluationRunRegistry()
                application.state.evaluation_runs = evaluation_runs
                configured_target = eval_default_target
                if (
                    configured_target is None
                    and configuration.eval_default_provider
                    and configuration.eval_default_model
                ):
                    try:
                        configured_target = ResolvedTarget(
                            configuration.eval_default_provider,
                            configuration.eval_default_model,
                        )
                    except ValueError:
                        _logger.error("Invalid evaluation default target; provisioning unavailable")
                if configured_target is not None:
                    try:
                        adapter = registry.get(configured_target.provider)
                        if configured_target.model not in adapter.supported_models:
                            raise LookupError
                    except LookupError:
                        _logger.error("Unregistered evaluation default; provisioning unavailable")
                        configured_target = None
                application.state.eval_default_target = configured_target
            application.state.redis_foundation = redis_foundation
            application.state.budget_reservation_service = budget_reservation_service
            application.state.rate_limit_service = (
                rate_limit_service
                if rate_limit_service is not None
                else (RateLimitService(redis_foundation) if redis_foundation is not None else None)
            )
            application.state.rpm_policy_resolver = rpm_policy_resolver
            application.state.accounting_enforcement_active = accounting_enforcement_active
            application.state.accounting_eligibility = accounting_eligibility

            if (
                trace_persistence is not None
                or trace_store is not None
                or trace_persistence_worker is not None
            ):
                if trace_queue is None:
                    raise ValueError("trace persistence requires an application trace queue")
                persistence_store = trace_store
                persistence_config = trace_persistence
                if persistence_store is None:
                    if persistence_config is None:
                        if trace_persistence_worker is not None:
                            persistence_config = trace_persistence_worker.config
                        else:
                            raise ValueError("trace persistence configuration unavailable")
                    persistence_store = SQLiteTraceStore(persistence_config)
                elif persistence_config is not None and (
                    persistence_store.config != persistence_config
                ):
                    raise ValueError("trace persistence store and configuration disagree")
                if persistence_config is None:
                    persistence_config = persistence_store.config
                persistence_store.claim_application(trace_owner_token)
                claimed_persistence_store = True
                if trace_persistence_worker is None:
                    persistence_worker = TracePersistenceWorker(
                        trace_queue,
                        persistence_store,
                        persistence_config,
                    )
                else:
                    if (
                        trace_persistence_worker.queue is not trace_queue
                        or trace_persistence_worker.store is not persistence_store
                        or trace_persistence_worker.config != persistence_config
                    ):
                        raise ValueError("trace persistence worker composition disagrees")
                    persistence_worker = trace_persistence_worker
                Path(persistence_config.database_path).parent.mkdir(
                    parents=True, exist_ok=True
                )
                await persistence_store.initialize_async()
                persistence_worker.start()
            application.state.trace_store = persistence_store
            application.state.trace_persistence_worker = persistence_worker
            if trace_retrieval is not None:
                trace_reader = SQLiteTraceReader(trace_retrieval)
            application.state.trace_reader = trace_reader
            application.state.trace_request_events = persistence_worker is not None
            yield
        finally:
            reader_cancellation = None
            if evaluation_runs is not None:
                try:
                    await evaluation_runs.shutdown()
                except Exception:
                    _logger.error("Evaluation run shutdown failed; internal_error")
            if evaluation_store is not None:
                try:
                    evaluation_store.close()
                except Exception:
                    _logger.error("Evaluation persistence shutdown failed; internal_error")
            if trace_reader is not None:
                try:
                    if not await trace_reader.close_async():
                        _logger.error("Trace retrieval shutdown deadline exhausted; internal_error")
                except asyncio.CancelledError as error:
                    reader_cancellation = error
                except Exception:
                    _logger.error("Trace retrieval shutdown failed; internal_error")
            if persistence_worker is not None and claimed_persistence_store:
                prior_failure = sys.exc_info()[0] is not None
                try:
                    await persistence_worker.shutdown()
                except asyncio.CancelledError:
                    if not prior_failure:
                        raise
                    _logger.error("Trace persistence worker shutdown failed; internal_error")
                except Exception:
                    _logger.error("Trace persistence worker shutdown failed; internal_error")
            elif persistence_store is not None and claimed_persistence_store:
                try:
                    await persistence_store.close_async(
                        deadline_seconds=persistence_store.config.shutdown_deadline_seconds
                    )
                except Exception:
                    _logger.error("Trace persistence shutdown failed; internal_error")
            application.state.chat_service = None
            application.state.auth_service = None
            application.state.guardrail_integration = None
            application.state.gateway_control_plane = None
            application.state.trace_queue = None
            application.state.trace_store = None
            application.state.trace_persistence_worker = None
            application.state.trace_reader = None
            application.state.trace_request_events = False
            application.state.provider_metrics = None
            application.state.decision_metrics = None
            application.state.evaluation_store = None
            application.state.evaluation_runs = None
            application.state.redis_foundation = None
            if trace_queue is not None and claimed_trace_queue:
                trace_queue.close()
            application.state.budget_reservation_service = None
            application.state.rate_limit_service = None
            application.state.rpm_policy_resolver = None
            failure_active = sys.exc_info()[0] is not None
            try:
                if redis_foundation is not None:
                    try:
                        await redis_foundation.aclose()
                    except Exception:
                        _logger.error("Redis cleanup failed; infrastructure_unavailable")
                        if not failure_active:
                            raise
            finally:
                if owns_client and client is not None:
                    await client.aclose()
            if reader_cancellation is not None and not failure_active:
                raise reader_cancellation

    application = GatewayApplication(title="Tomato AI Gateway", lifespan=lifespan)
    application.state.admin_api_key = configuration.admin_api_key
    install_auth_error_handler(application)
    install_chat_error_handlers(application)
    application.include_router(chat_router)
    application.include_router(dashboard_router)
    application.include_router(traces_router)
    application.include_router(refund_demo_router)
    if configuration.enable_eval_hooks:
        application.include_router(eval_router)
    dashboard_path = Path(__file__).resolve().parents[2] / "web"
    if not dashboard_path.is_dir():
        dashboard_path = Path.cwd() / "web"
    if dashboard_path.is_dir():
        application.mount(
            "/dashboard", StaticFiles(directory=dashboard_path, html=True), name="dashboard"
        )

    @application.get("/health/live")
    def live() -> dict[str, str]:
        return {"status": "live"}

    @application.get("/health/ready")
    def ready() -> dict[str, str]:
        # Readiness still covers only bootstrap, not auth or provider connectivity.
        return {"status": "ready", "scope": "bootstrap"}

    return application


app = create_app()
