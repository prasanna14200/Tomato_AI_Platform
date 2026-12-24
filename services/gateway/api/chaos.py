"""Trusted evaluation identity boundary for optional chaos requests."""

from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.chaos import ChaosDirective, parse_chaos_header

from .eval_hooks import EvaluationPolicyStore


class ChaosAuthorizationError(PermissionError):
    def __init__(self) -> None:
        super().__init__("Chaos injection is unavailable.")


def authorize_chaos_header(
    raw_headers: list[tuple[bytes, bytes]],
    registry: ProviderRegistry,
    *,
    enable_eval_hooks: bool,
    team: AuthenticatedTeam | None,
    policies: EvaluationPolicyStore | None,
) -> ChaosDirective | None:
    """Require authenticated membership in the trusted evaluation policy store."""
    directive = parse_chaos_header(raw_headers, registry)
    if directive is None:
        return None
    if (
        type(enable_eval_hooks) is not bool
        or not enable_eval_hooks
        or type(team) is not AuthenticatedTeam
        or not isinstance(policies, EvaluationPolicyStore)
        or policies.get(team.team_id) is None
    ):
        raise ChaosAuthorizationError
    return directive
