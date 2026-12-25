"""Authenticated Chat Completions HTTP endpoint."""

from typing import Annotated

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse, Response

from services.gateway.api.chaos import authorize_chaos_header
from services.gateway.api.schemas import ChatCompletionRequest, ChatCompletionResponse
from services.gateway.api.streaming import STREAM_STATE_KEY, prepare_stream
from services.gateway.auth.dependencies import get_authenticated_team
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.dependencies import get_chat_service
from services.gateway.chat.errors import ChatConfigurationError
from services.gateway.chat.service import ChatService
from services.gateway.providers.registry import ProviderRegistry

router = APIRouter()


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
    execution_kwargs = None
    if isinstance(service, ChatService) and service._strict_routing:
        state["_tomato_execution_evidence"] = {"attempts": [], "synthetic": []}

        def record_execution(attempts, synthetic):
            state["_tomato_execution_evidence"]["attempts"] = attempts
            state["_tomato_execution_evidence"]["synthetic"] = list(synthetic)

        execution_kwargs = {
            "chaos": chaos,
            "committed": lambda: http_request.scope["_tomato_response_committed"],
            "replay_permitted": (
                (lambda: application_state.eval_policy_store.get(team.team_id) is not None)
                if chaos is not None
                else True
            ),
            "on_execution": record_execution,
            "on_synthetic": state["_tomato_execution_evidence"]["synthetic"].append,
        }
    elif chaos is not None:
        raise ChatConfigurationError
    if request.stream:
        response = await prepare_stream(
            service,
            request,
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
    response = await service.complete(request, team=team, **complete_kwargs)
    return JSONResponse(
        status_code=200,
        content=response.model_dump(mode="json", by_alias=True, exclude_unset=True),
    )
