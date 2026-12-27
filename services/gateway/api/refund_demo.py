"""Authenticated synthetic-only refund demonstration endpoint."""

import logging
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict

from agents.refund.demo import run_synthetic_refund_demo
from agents.refund.gateway import RefundGatewayError
from services.gateway.auth.dependencies import get_authenticated_team
from services.gateway.auth.models import AuthenticatedTeam, Team
from services.gateway.observability.queue import BoundedTraceQueue

router = APIRouter()
_logger = logging.getLogger("tomato.gateway.refund_demo")


class RefundDemoResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    synthetic: Literal[True]
    first_status: Literal["executed"]
    replay_status: Literal["replayed"]
    prompt_id: str
    prompt_version: str
    request_id: str
    trace_id: str
    replay_request_id: str
    replay_trace_id: str
    trace_prompt_verified: Literal[True]
    replay_trace_prompt_verified: Literal[True]
    trace_submitted: bool


@router.post(
    "/api/refunds/demo",
    response_model=RefundDemoResponse,
    include_in_schema=False,
)
async def create_refund_demo(
    team: Annotated[AuthenticatedTeam, Depends(get_authenticated_team)],
    request: Request,
    response: Response,
) -> RefundDemoResponse | JSONResponse:
    try:
        result = await run_synthetic_refund_demo(Team(team.team_id, team.team_name))
        trace_queue = getattr(request.app.state, "trace_queue", None)
        trace_reader = getattr(request.app.state, "trace_reader", None)
        trace_submitted = isinstance(trace_queue, BoundedTraceQueue) and trace_reader is not None
        if trace_submitted:
            for event in result.trace_events:
                if event.team_id != team.team_id or trace_queue.submit(event).outcome != "accepted":
                    raise RefundGatewayError("trace_unavailable")
    except RefundGatewayError as error:
        _logger.warning("Synthetic refund demonstration unavailable: %s", error.reason)
        return JSONResponse(
            status_code=503,
            content={
                "error": {
                    "message": "Synthetic refund demonstration unavailable.",
                    "type": "service_unavailable",
                    "code": "refund_demo_unavailable",
                }
            },
            headers={"Cache-Control": "no-store"},
        )
    response.headers["Cache-Control"] = "no-store"
    return RefundDemoResponse(
        synthetic=True,
        first_status=result.first_status,
        replay_status=result.replay_status,
        prompt_id=result.prompt_id,
        prompt_version=result.prompt_version,
        request_id=result.request_id,
        trace_id=result.trace_id,
        replay_request_id=result.replay_request_id,
        replay_trace_id=result.replay_trace_id,
        trace_prompt_verified=result.trace_prompt_verified,
        replay_trace_prompt_verified=result.replay_trace_prompt_verified,
        trace_submitted=trace_submitted,
    )
