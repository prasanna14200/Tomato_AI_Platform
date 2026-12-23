"""Authenticated non-streaming Chat Completions HTTP endpoint."""

from typing import Annotated

from fastapi import APIRouter, Depends
from fastapi.responses import JSONResponse

from services.gateway.api.schemas import ChatCompletionRequest, ChatCompletionResponse
from services.gateway.auth.dependencies import get_authenticated_team
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.dependencies import get_chat_service
from services.gateway.chat.errors import ChatRequestError
from services.gateway.chat.service import ChatService

router = APIRouter()


@router.post("/v1/chat/completions", response_model=ChatCompletionResponse)
async def create_chat_completion(
    request: ChatCompletionRequest,
    team: Annotated[AuthenticatedTeam, Depends(get_authenticated_team)],
    service: Annotated[ChatService, Depends(get_chat_service)],
) -> JSONResponse:
    if request.stream:
        raise ChatRequestError
    response = await service.complete(request, team=team)
    return JSONResponse(
        status_code=200,
        content=response.model_dump(mode="json", by_alias=True, exclude_unset=True),
    )
