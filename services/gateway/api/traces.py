"""Authenticated, tenant-scoped trace retrieval."""

from typing import Annotated

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, ConfigDict

from services.gateway.api.schemas import ErrorDetail, ErrorResponse
from services.gateway.auth.dependencies import get_authenticated_team
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.observability.correlation import CorrelationError, TraceId
from services.gateway.observability.retrieval import (
    SQLiteTraceReader,
    TraceRetrievalError,
    serialize_page,
)

router = APIRouter()


class TracePageResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    trace_id: str
    events: list[dict[str, object]]
    next_cursor: str | None
    has_more: bool


def _error(reason: str) -> JSONResponse:
    if reason == "invalid_parameter":
        status, message, type_, code = (
            400,
            "Invalid trace retrieval parameters.",
            "invalid_request_error",
            "invalid_trace_request",
        )
    elif reason == "not_found":
        status, message, type_, code = (
            404,
            "Trace not found.",
            "invalid_request_error",
            "trace_not_found",
        )
    elif reason == "disabled":
        status, message, type_, code = (
            503,
            "Trace retrieval is disabled.",
            "service_unavailable",
            "trace_retrieval_disabled",
        )
    elif reason == "corrupted":
        status, message, type_, code = (
            503,
            "Stored trace evidence is unavailable.",
            "service_unavailable",
            "trace_corrupted",
        )
    elif reason == "capacity":
        status, message, type_, code = (
            503,
            "Trace retrieval is busy.",
            "service_unavailable",
            "trace_retrieval_busy",
        )
    else:
        status, message, type_, code = (
            503,
            "Trace retrieval unavailable.",
            "service_unavailable",
            "trace_unavailable",
        )
    return JSONResponse(
        status_code=status,
        content=ErrorResponse(error=ErrorDetail(message=message, type=type_, code=code)).model_dump(
            mode="json", by_alias=True
        ),
    )


@router.get("/v1/traces/{trace_id}", response_model=TracePageResponse)
async def get_trace(
    trace_id: str,
    team: Annotated[AuthenticatedTeam, Depends(get_authenticated_team)],
    request: Request,
) -> Response:
    reader = getattr(request.app.state, "trace_reader", None)
    if type(reader) is not SQLiteTraceReader:
        return _error("disabled")
    params = request.query_params
    if any(key not in {"limit", "cursor"} for key in params):
        return _error("invalid_parameter")
    if len(params.getlist("limit")) > 1 or len(params.getlist("cursor")) > 1:
        return _error("invalid_parameter")
    try:
        trusted_trace = TraceId(trace_id)
        limit_raw = params.get("limit")
        if limit_raw is None:
            limit = None
        elif not limit_raw.isascii() or not limit_raw.isdecimal() or len(limit_raw) > 3:
            raise TraceRetrievalError("invalid_parameter")
        else:
            limit = int(limit_raw)
        page = await reader.fetch_page(
            team,
            trusted_trace,
            page_size=limit,
            cursor=params.get("cursor"),
        )
        return Response(
            content=serialize_page(page),
            media_type="application/json",
            headers={"Cache-Control": "no-store"},
        )
    except CorrelationError:
        return _error("invalid_parameter")
    except TraceRetrievalError as exc:
        return _error(exc.reason)
