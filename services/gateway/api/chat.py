"""Authenticated Chat Completions HTTP endpoint."""

import asyncio
import inspect
import json
import logging
from typing import Annotated

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse, Response

from services.evaluation.receipts import (
    _AUTHORIZATION_SENTINEL,
    AuthorizedEvaluationRequest,
    EvaluationAuthorizationError,
    EvaluationExecutionCollector,
    EvaluationReceiptError,
    canonical_request_digest,
    decode_request_metadata,
    encode_evaluation_envelope,
    evaluation_error_response,
)
from services.gateway.accounting.rate_limit import (
    RateLimitDeniedError,
    RateLimitService,
    RateLimitUnavailableError,
    RatePolicy,
)
from services.gateway.api.chaos import authorize_chaos_header
from services.gateway.api.schemas import (
    ChatCompletionRequest,
    ChatCompletionResponse,
    ErrorDetail,
    ErrorResponse,
)
from services.gateway.api.streaming import STREAM_STATE_KEY, prepare_stream
from services.gateway.auth.dependencies import get_authenticated_team
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.control_plane import (
    ControlPlaneBudgetError,
    ControlPlaneRequestContext,
    ControlPlaneRequestError,
)
from services.gateway.chat.dependencies import get_chat_service
from services.gateway.chat.errors import ChatConfigurationError, ChatRequestError
from services.gateway.chat.service import ChatService
from services.gateway.observability.correlation import current_correlation
from services.gateway.observability.events import (
    ControlPlaneResolutionEvent,
    RPMAdmissionEvent,
    SyntheticDecisionEvent,
)
from services.gateway.observability.submission import submit_request_event
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.executor import ExecutionAccountingError

router = APIRouter()
_logger = logging.getLogger("tomato.gateway")
_EVALUATION_HEADER = b"x-tomato-evaluation"


def _evaluation_metadata(raw_headers: list[tuple[bytes, bytes]]):
    values = [value for name, value in raw_headers if name.lower().strip() == _EVALUATION_HEADER]
    if not values:
        return None
    if len(values) != 1:
        raise ChatRequestError
    try:
        return decode_request_metadata(values[0])
    except EvaluationReceiptError:
        raise ChatRequestError from None


def _evaluation_error(
    http_request: Request,
    *,
    status_code: int,
    code: str,
    message: str,
    type_: str = "invalid_request_error",
) -> Response:
    response = evaluation_error_response(
        http_request,
        status_code=status_code,
        message=message,
        type_=type_,
        code=code,
    )
    if response is not None:
        return response
    fallback = ErrorResponse(error=ErrorDetail(message=message, type=type_, code=code))
    return JSONResponse(
        status_code=status_code,
        content=fallback.model_dump(mode="json", by_alias=True),
    )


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
    evaluation_metadata = _evaluation_metadata(raw_headers)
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

    evaluation_request = None
    evaluation_collector = None
    if evaluation_metadata is not None:
        from services.gateway.api.eval_hooks import EvaluationPolicyStore

        eval_store = getattr(application_state, "eval_policy_store", None)
        if (
            not getattr(application_state, "enable_eval_hooks", False)
            or not isinstance(eval_store, EvaluationPolicyStore)
            or eval_store.get(team.team_id) is None
        ):
            raise EvaluationAuthorizationError
        correlation = current_correlation()
        if correlation is None or correlation.team_id != team.team_id:
            raise ChatConfigurationError
        try:
            request_digest = canonical_request_digest(request)
            evaluation_request = AuthorizedEvaluationRequest._issue(
                evaluation_metadata,
                team,
                request_digest,
                issuer=_AUTHORIZATION_SENTINEL,
            )
            evaluation_collector = EvaluationExecutionCollector(
                evaluation_request,
                team.team_id,
                bool(
                    isinstance(service, ChatService)
                    and getattr(service._executor, "_accounting", None) is not None
                ),
                request_id=correlation.request_id,
                trace_id=correlation.trace_id,
            )
        except (EvaluationReceiptError, ValueError, TypeError):
            raise ChatRequestError from None
        state["_tomato_evaluation_collector"] = evaluation_collector
        state["_tomato_evaluation_request"] = evaluation_request
        if (
            not isinstance(service, ChatService)
            or not service._strict_routing
            or getattr(application_state, "gateway_control_plane", None) is None
        ):
            return _evaluation_error(
                http_request,
                status_code=503,
                code="evaluation_configuration_unavailable",
                message="Trusted evaluation execution is unavailable.",
                type_="service_unavailable",
            )
        if request.stream:
            return _evaluation_error(
                http_request,
                status_code=400,
                code="streaming_not_supported",
                message="Evaluation requests must be non-streaming.",
            )
        requested_target = evaluation_metadata.requested_target
        if request.model != "auto" or requested_target is not None:
            matches = []
            try:
                for provider in registry.names():
                    if request.model in registry.get(provider).supported_models:
                        matches.append((provider, request.model))
            except (AttributeError, LookupError):
                return _evaluation_error(
                    http_request,
                    status_code=503,
                    code="evaluation_target_unavailable",
                    message="Requested evaluation target is unavailable.",
                    type_="service_unavailable",
                )
            mismatch = len(matches) != 1
            if requested_target is not None:
                mismatch = mismatch or (
                    request.model != requested_target.model
                    or matches[0] != (requested_target.provider, requested_target.model)
                )
            if mismatch:
                return _evaluation_error(
                    http_request,
                    status_code=409,
                    code="evaluation_target_mismatch",
                    message="Requested evaluation target does not resolve uniquely.",
                    type_="invalid_request_error",
                )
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
        if evaluation_collector is not None:
            evaluation_collector.capture_context(control_plane_context)
            requested_prompt = evaluation_metadata.requested_prompt
            if (
                requested_prompt is not None
                and control_plane_context.prompt_identity != requested_prompt
            ):
                return _evaluation_error(
                    http_request,
                    status_code=409,
                    code="evaluation_prompt_mismatch",
                    message="Requested evaluation prompt does not match captured policy.",
                    type_="invalid_request_error",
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
            if evaluation_collector is not None:
                try:
                    evaluation_collector.record_execution(attempts)
                except Exception:
                    evaluation_collector.attempts_complete = False
                    _logger.error("Evaluation execution observation failed; evidence incomplete")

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
        if evaluation_collector is not None:

            def record_actual_attempt(attempt):
                try:
                    evaluation_collector.record_attempt(attempt)
                except Exception:
                    evaluation_collector.attempts_complete = False
                    raise

            def record_attempt_result(record):
                try:
                    evaluation_collector.record_attempt_result(record)
                except Exception:
                    evaluation_collector.attempts_complete = False
                    raise

            def record_accounting_observation(observation):
                try:
                    evaluation_collector.record_accounting(observation)
                except Exception:
                    evaluation_collector.accounting_observation_complete = False
                    raise

            def record_cache_observation(operation, outcome):
                try:
                    evaluation_collector.record_cache(operation, outcome)
                except Exception:
                    evaluation_collector.cache_observation_complete = False
                    raise

            execution_kwargs["evaluation_request"] = evaluation_request
            execution_kwargs["on_actual_attempt"] = record_actual_attempt
            execution_kwargs["on_accounting_observation"] = record_accounting_observation
            execution_kwargs["on_cache_observation"] = record_cache_observation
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
    if evaluation_collector is not None:
        complete_kwargs["on_attempt"] = record_attempt_result
    response = await service.complete(effective_request, team=team, **complete_kwargs)
    execution_headers = {}
    execution_evidence = state.get("_tomato_execution_evidence", {})
    attempts = (
        execution_evidence.get("attempts", ()) if isinstance(execution_evidence, dict) else ()
    )
    if isinstance(attempts, (list, tuple)) and attempts:
        safe_attempts = [
            {
                "provider": item.provider,
                "model": item.model,
                "outcome": item.outcome,
                "retry": item.retry,
                "fallback": item.fallback,
            }
            for item in attempts[:32]
            if all(
                type(getattr(item, name, None)) is expected
                for name, expected in (
                    ("provider", str),
                    ("model", str),
                    ("outcome", str),
                    ("retry", bool),
                    ("fallback", bool),
                )
            )
        ]
        if safe_attempts:
            execution_headers["X-Tomato-Route-Attempts"] = json.dumps(
                safe_attempts,
                ensure_ascii=True,
                separators=(",", ":"),
            )
            successful = next(
                (
                    item["provider"]
                    for item in reversed(safe_attempts)
                    if item["outcome"] == "success"
                ),
                None,
            )
            if successful is not None:
                execution_headers["X-Tomato-Provider"] = successful
    if evaluation_collector is not None:
        try:
            receipt = evaluation_collector.build_receipt(response=response)
            content = encode_evaluation_envelope(
                completion=response,
                error=None,
                receipt=receipt,
            )
        except EvaluationReceiptError as error:
            if error.reason != "response_too_large":
                return JSONResponse(
                    status_code=502,
                    content=ErrorResponse(
                        error=ErrorDetail(
                            message="Evaluation execution evidence is unavailable.",
                            type_="provider_error",
                            code="evaluation_receipt_unavailable",
                        )
                    ).model_dump(mode="json", by_alias=True),
                )
            return _evaluation_error(
                http_request,
                status_code=502,
                code="evaluation_response_too_large",
                message="Evaluation response exceeded the supported size.",
                type_="provider_error",
            )
        return Response(
            content=content,
            status_code=200,
            headers={
                "Content-Type": "application/vnd.tomato.evaluation+json;version=1",
                "Cache-Control": "no-store",
                "X-Request-ID": receipt.evidence.request_id.value,
                "X-Trace-ID": receipt.evidence.trace_id.value,
                **execution_headers,
            },
        )
    headers = {}
    correlation = current_correlation()
    if correlation is not None:
        headers["X-Request-ID"] = correlation.request_id.value
        headers["X-Trace-ID"] = correlation.trace_id.value
    headers["X-Tomato-Team-ID"] = team.team_id
    if control_plane_context is not None and control_plane_context.prompt_identity is not None:
        headers["X-Prompt-ID"] = control_plane_context.prompt_identity.prompt_id
        headers["X-Prompt-Version"] = control_plane_context.prompt_identity.version
    headers.update(execution_headers)
    return JSONResponse(
        status_code=200,
        content=response.model_dump(mode="json", by_alias=True, exclude_unset=True),
        headers=headers,
    )
