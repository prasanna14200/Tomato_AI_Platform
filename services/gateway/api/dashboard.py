"""Authenticated read-only dashboard views over existing gateway state."""

import logging
from decimal import Decimal
from typing import Annotated

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse

from services.control_plane.errors import ControlPlaneError
from services.gateway.accounting.budget import BudgetContractError, BudgetReservationService
from services.gateway.auth.dependencies import get_authenticated_team
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.control_plane import GatewayControlPlane
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.providers.base import ModelCapabilities
from services.gateway.providers.registry import ProviderRegistry
from shared.redis.errors import RedisInfrastructureError

router = APIRouter()
_logger = logging.getLogger("tomato.gateway.dashboard")
_UNITS_PER_INR = Decimal(10**24)


def _money(units: int) -> str:
    return format(Decimal(units) / _UNITS_PER_INR, "f")


def _error(status: int, code: str, message: str) -> JSONResponse:
    error_type = (
        "invalid_request_error"
        if status == 400
        else "authentication_error"
        if status in {401, 403}
        else "not_found_error"
        if status == 404
        else "service_unavailable"
    )
    return JSONResponse(
        status_code=status,
        content={"error": {"message": message, "type": error_type, "code": code}},
        headers={"Cache-Control": "no-store"},
    )


def _capabilities(capabilities: ModelCapabilities) -> dict[str, bool]:
    return {name: getattr(capabilities, name) for name in ModelCapabilities.__dataclass_fields__}


def _visible(target: ResolvedTarget, team_config) -> bool:
    team = team_config.team
    if team.model_access is not None and not team.model_access.allows(target):
        return False
    policy = team.routing_policy
    return (
        policy is None
        or policy.allowed_providers is None
        or target.provider in policy.allowed_providers
    )


@router.get("/api/dashboard/providers")
async def get_dashboard_providers(
    request: Request,
    team: Annotated[AuthenticatedTeam, Depends(get_authenticated_team)],
) -> JSONResponse:
    registry = getattr(request.app.state, "provider_registry", None)
    if type(registry) is not ProviderRegistry:
        return _error(503, "provider_discovery_unavailable", "Provider discovery is unavailable.")

    control_plane = getattr(request.app.state, "gateway_control_plane", None)
    snapshot = None
    team_config = None
    if type(control_plane) is GatewayControlPlane:
        try:
            snapshot, team_config, _ = control_plane.dashboard_configuration(team)
        except ControlPlaneError:
            return _error(
                404, "team_configuration_unavailable", "Team configuration is unavailable."
            )

    models: list[dict[str, object]] = []
    if snapshot is not None and team_config is not None:
        for target, record in snapshot.providers.items():
            if not _visible(target, team_config):
                continue
            try:
                adapter = registry.get(target.provider)
                runtime_capabilities = (
                    adapter.capabilities_for(target.model)
                    if target.model in adapter.supported_models
                    else None
                )
            except LookupError:
                runtime_capabilities = None
            models.append(
                {
                    "provider": target.provider,
                    "model": target.model,
                    "configured": record.enabled,
                    "registered": runtime_capabilities is not None,
                    "capabilities": _capabilities(runtime_capabilities or record.capabilities),
                    "capability_source": (
                        "runtime_declaration"
                        if runtime_capabilities is not None
                        else "control_plane_declaration"
                    ),
                    "health": "not_verified",
                }
            )
    else:
        for provider in registry.names():
            adapter = registry.get(provider)
            for model, capabilities in sorted(adapter.model_capabilities.items()):
                models.append(
                    {
                        "provider": provider,
                        "model": model,
                        "configured": True,
                        "registered": True,
                        "capabilities": _capabilities(capabilities),
                        "capability_source": "runtime_declaration",
                        "health": "not_verified",
                    }
                )
    return JSONResponse(
        status_code=200,
        content={
            "status": "available" if models else "empty",
            "models": models,
            "live_health_checked": False,
            "provider_mode": getattr(request.app.state, "provider_mode", "external_configured"),
            "evaluation_hooks_enabled": bool(
                getattr(request.app.state, "enable_eval_hooks", False)
            ),
            "snapshot_version": snapshot.version if snapshot is not None else None,
        },
        headers={"Cache-Control": "no-store"},
    )


@router.get("/api/dashboard/configuration")
async def get_dashboard_configuration(
    request: Request,
    team: Annotated[AuthenticatedTeam, Depends(get_authenticated_team)],
) -> JSONResponse:
    control_plane = getattr(request.app.state, "gateway_control_plane", None)
    if type(control_plane) is not GatewayControlPlane:
        return JSONResponse(
            status_code=200,
            content={
                "status": "not_configured",
                "team_id": team.team_id,
                "snapshot_version": None,
                "team_policy": None,
                "providers": [],
                "prompt": {"status": "not_configured"},
                "budget_policy": {"status": "not_configured"},
                "accounting_enforcement": "enabled"
                if getattr(request.app.state, "accounting_enforcement_active", False)
                else "disabled",
            },
            headers={"Cache-Control": "no-store"},
        )
    try:
        snapshot, resolved, prompt = control_plane.dashboard_configuration(team)
    except ControlPlaneError:
        return _error(404, "team_configuration_unavailable", "Team configuration is unavailable.")

    team_record = resolved.team
    routing = team_record.routing_policy
    budget = team_record.budget_policy
    prompt_binding = team_record.prompt_binding
    content = {
        "status": "configured",
        "team_id": team.team_id,
        "team_name": team_record.name,
        "team_version": team_record.version,
        "active": team_record.active,
        "snapshot_version": snapshot.version,
        "snapshot_digest": snapshot.digest.value,
        "team_policy": {
            "default_target": (
                {
                    "provider": team_record.default_target.provider,
                    "model": team_record.default_target.model,
                }
                if team_record.default_target is not None
                else None
            ),
            "allowed_providers": (
                sorted(routing.allowed_providers)
                if routing is not None and routing.allowed_providers is not None
                else None
            ),
            "allowed_models": (
                [
                    {"provider": target.provider, "model": target.model}
                    for target in sorted(
                        team_record.model_access.allowed_models,
                        key=lambda item: (item.provider, item.model),
                    )
                ]
                if team_record.model_access is not None
                and team_record.model_access.allowed_models is not None
                else None
            ),
            "routing_strategy": routing.strategy if routing is not None else None,
            "routing_policy_configured": routing is not None,
            "model_access_configured": team_record.model_access is not None,
        },
        "providers": [
            {
                "provider": target.provider,
                "model": target.model,
                "enabled": record.enabled,
                "accounting_eligible": record.accounting_eligible,
            }
            for target, record in snapshot.providers.items()
            if _visible(target, resolved)
        ],
        "prompt": (
            {
                "status": "registered" if prompt is not None else "unavailable",
                "prompt_id": prompt_binding.identity.prompt_id,
                "version": prompt_binding.identity.version,
                "registered": prompt is not None,
            }
            if prompt_binding is not None
            else {"status": "not_configured", "registered": False}
        ),
        "budget_policy": (
            {
                "status": "configured",
                "rpm": budget.rpm,
                "budget_limit_inr": f"{Decimal(budget.budget_minor_inr) / Decimal(100):.2f}",
                "accounting_required": budget.accounting_required,
                "policy_version": budget.version,
            }
            if budget is not None
            else {"status": "not_configured"}
        ),
        "accounting_enforcement": "enabled"
        if getattr(request.app.state, "accounting_enforcement_active", False)
        else "disabled",
    }
    return JSONResponse(
        status_code=200,
        content=content,
        headers={"Cache-Control": "no-store"},
    )


@router.get("/api/dashboard/usage")
async def get_dashboard_usage(
    request: Request,
    team: Annotated[AuthenticatedTeam, Depends(get_authenticated_team)],
) -> JSONResponse:
    if not getattr(request.app.state, "accounting_enforcement_active", False):
        return JSONResponse(
            status_code=200,
            content={"status": "disabled", "data": None},
            headers={"Cache-Control": "no-store"},
        )
    service = getattr(request.app.state, "budget_reservation_service", None)
    if type(service) is not BudgetReservationService:
        return _error(503, "accounting_unavailable", "Accounting summary is unavailable.")
    try:
        summary = await service.usage_summary(team.team_id)
    except (BudgetContractError, RedisInfrastructureError):
        _logger.error("Dashboard accounting summary unavailable; infrastructure_unavailable")
        return _error(503, "accounting_unavailable", "Accounting summary is unavailable.")
    if summary is None:
        return JSONResponse(
            status_code=200,
            content={"status": "not_provisioned", "data": None},
            headers={"Cache-Control": "no-store"},
        )

    state = summary.state
    content = {
        "status": "available",
        "data": {
            "accounting_enforcement": "enabled",
            "reservation_count": summary.reservation_count,
            "request_count": None,
            "request_count_status": "not_available_from_team_scoped_accounting_records",
            "reservation_status_counts": dict(summary.status_counts),
            "budget_limit_inr": _money(state.limit_units),
            "settled_modeled_inr": _money(state.settled_units),
            "held_liability_inr": _money(state.held_units),
            "remaining_inr": _money(state.available_units),
            "input_tokens": summary.settled_prompt_tokens,
            "output_tokens": summary.settled_completion_tokens,
            "total_tokens": summary.settled_total_tokens,
            "token_usage_complete": summary.usage_complete,
            "cost_basis": "modeled_from_validated_provider_usage",
            "invoice_status": "not_available",
            "providers": [
                {
                    "provider": item.provider,
                    "model": item.model,
                    "attempt_count": item.attempt_count,
                    "settled_attempts": item.settled_attempts,
                    "uncertain_attempts": item.uncertain_attempts,
                    "settled_modeled_inr": _money(item.settled_units),
                    "input_tokens": item.prompt_tokens,
                    "output_tokens": item.completion_tokens,
                    "total_tokens": item.total_tokens,
                    "token_usage_complete": item.usage_complete,
                }
                for item in summary.providers
            ],
        },
    }
    return JSONResponse(
        status_code=200,
        content=content,
        headers={"Cache-Control": "no-store"},
    )
