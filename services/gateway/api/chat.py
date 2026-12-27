"""Authenticated Chat Completions HTTP endpoint."""

import asyncio
import inspect
from typing import Annotated

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse, Response

from services.gateway.accounting.rate_limit import (
    RateLimitDeniedError,
    RateLimitService,
    RateLimitUnavailableError,
    RatePolicy,
)
from services.gateway.api.chaos import authorize_chaos_header
from services.gateway.api.schemas import ChatCompletionRequest, ChatCompletionResponse
from services.gateway.api.streaming import STREAM_STATE_KEY, prepare_stream
from services.gateway.auth.dependencies import get_authenticated_team
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.control_plane import (
    ControlPlaneBudgetError,
    ControlPlaneRequestContext,
    ControlPlaneRequestError,
)
from services.gateway.chat.dependencies import get_chat_service
from services.gateway.chat.errors import ChatConfigurationError
from services.gateway.chat.service import ChatService
from services.gateway.observability.events import (
    ControlPlaneResolutionEvent,
    RPMAdmissionEvent,
    SyntheticDecisionEvent,
)
from services.gateway.observability.submission import submit_request_event
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.executor import ExecutionAccountingError

router = APIRouter()


async def _admit_authenticated_request(
    application_state,
    team: AuthenticatedTeam,
    scope,
    control_plane_context: ControlPlaneRequestContext | None = None,
) -> None:
    if not getattr(application_state, "accounting_enforcement_active", False):
        return
    service = getattr(application_state, "rate_limit_service", None)
    resolver = getattr(application_state, "rpm_policy_resolver", None)
    if type(service) is not RateLimitService:
        raise RateLimitUnavailableError
    policy = None
    budget_policy = (
        control_plane_context.resolved_team.budget_policy
        if control_plane_context is not None
        else None
    )
    if budget_policy is not None:
        policy = budget_policy.rate_policy
    elif callable(resolver):
        result = resolver(team)
        if inspect.isawaitable(result):
            result = await result
        policy = result
    else:
        eval_store = getattr(application_state, "eval_policy_store", None)
        from services.gateway.api.eval_hooks import EvaluationPolicyStore

        if isinstance(eval_store, EvaluationPolicyStore):
            eval_policy = eval_store.get(team.team_id)
            if eval_policy is not None:
                policy = RatePolicy(eval_policy.rpm)
    if type(policy) is not RatePolicy:
        raise RateLimitUnavailableError
    request_id = service.new_request_id()
    try:
        decision = await service.admit(team, policy, request_id)
    except asyncio.CancelledError:
        raise
    except BaseException:
        submit_request_event(scope, RPMAdmissionEvent, outcome="unavailable")
        raise RateLimitUnavailableError from None
    if type(decision.admitted) is not bool:
        raise RateLimitUnavailableError
    if not decision.admitted:
        if decision.retry_after_seconds is None:
            submit_request_event(scope, RPMAdmissionEvent, outcome="unavailable")
            raise RateLimitUnavailableError
        submit_request_event(scope, RPMAdmissionEvent, outcome="denied")
        raise RateLimitDeniedError(decision.retry_after_seconds)
    submit_request_event(scope, RPMAdmissionEvent, outcome="admitted")


@router.post("/v1/chat/completions", response_model=ChatCompletionResponse)
async def create_chat_completion(
    request: ChatCompletionRequest,
    team: Annotated[AuthenticatedTeam, Depends(get_authenticated_team)],
    service: Annotated[ChatService, Depends(get_chat_service)],
    http_request: Request,
) -> Response:
    state = http_request.scope.setdefault("state", {})
    http_request.scope["_tomato_response_committed"] = False
    raw_headers = list(http_request.scope.get("headers", ()))
    chaos = None
    application_state = getattr(http_request.scope.get("app"), "state", None)
    registry = getattr(application_state, "provider_registry", None)
    if isinstance(registry, ProviderRegistry):
        chaos = authorize_chaos_header(
            raw_headers,
            registry,
            enable_eval_hooks=getattr(application_state, "enable_eval_hooks", False),
            team=team,
            policies=getattr(application_state, "eval_policy_store", None),
        )
    elif any(
        isinstance(name, bytes) and name.lower().strip() == b"x-tomato-chaos"
        for name, _ in raw_headers
    ):
        raise ChatConfigurationError
    if getattr(application_state, "accounting_enforcement_active", False):
        if not isinstance(service, ChatService) or not service._strict_routing:
            raise ExecutionAccountingError
    control_plane_context = None
    effective_request = request
    control_plane = getattr(application_state, "gateway_control_plane", None)
    if control_plane is not None:
        try:
            effective_request, control_plane_context = await control_plane.resolve_request(
                team,
                request,
                budget_service=getattr(application_state, "budget_reservation_service", None),
            )
        except ControlPlaneRequestError:
            raise
        except ControlPlaneBudgetError:
            raise ExecutionAccountingError from None
        except asyncio.CancelledError:
            raise
        except Exception:
            raise ChatConfigurationError from None
        submit_request_event(
            http_request.scope,
            ControlPlaneResolutionEvent,
            snapshot_version=control_plane_context.snapshot_version,
            snapshot_digest=control_plane_context.snapshot_digest.value,
            prompt_id=(
                control_plane_context.prompt_identity.prompt_id
                if control_plane_context.prompt_identity is not None
                else None
            ),
            prompt_version=(
                control_plane_context.prompt_identity.version
                if control_plane_context.prompt_identity is not None
                else None
            ),
        )
        if control_plane_context.requires_budget_authorization and not getattr(
            application_state, "accounting_enforcement_active", False
        ):
            raise ExecutionAccountingError

    await _admit_authenticated_request(
        application_state,
        team,
        http_request.scope,
        control_plane_context,
    )
    execution_kwargs = None
    if isinstance(service, ChatService) and service._strict_routing:
        state["_tomato_execution_evidence"] = {"attempts": [], "synthetic": []}

        def record_execution(attempts, synthetic):
            state["_tomato_execution_evidence"]["attempts"] = attempts
            state["_tomato_execution_evidence"]["synthetic"] = list(synthetic)

        def record_synthetic(evidence):
            state["_tomato_execution_evidence"]["synthetic"].append(evidence)
            submit_request_event(
                http_request.scope,
                SyntheticDecisionEvent,
                provider=evidence.provider,
                outcome=evidence.outcome,
            )

        execution_kwargs = {
            "control_plane_context": control_plane_context,
            "chaos": chaos,
            "committed": lambda: http_request.scope["_tomato_response_committed"],
            "replay_permitted": (
                (lambda: application_state.eval_policy_store.get(team.team_id) is not None)
                if chaos is not None
                else True
            ),
            "on_execution": record_execution,
            "on_synthetic": record_synthetic,
        }
    elif chaos is not None:
        raise ChatConfigurationError
    if request.stream:
        response = await prepare_stream(
            service,
            effective_request,
            team=team,
            http_request=http_request,
            execution_kwargs=execution_kwargs,
        )
        try:
            http_request.scope.setdefault("state", {})[STREAM_STATE_KEY] = response
        except BaseException:
            await response.aclose()
            raise
        return response
    complete_kwargs = dict(execution_kwargs or {})
    if execution_kwargs is not None:
        complete_kwargs["on_attempt"] = state["_tomato_execution_evidence"]["attempts"].append
    response = await service.complete(effective_request, team=team, **complete_kwargs)
    return JSONResponse(
        status_code=200,
        content=response.model_dump(mode="json", by_alias=True, exclude_unset=True),
    )
