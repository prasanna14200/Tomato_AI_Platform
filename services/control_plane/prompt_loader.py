"""Strict loader for private prompt content referenced by a control-plane snapshot."""

from pathlib import Path

from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.guardrails.cache_identity import PromptIdentity

from .contracts import ControlPlaneSnapshot, validate_snapshot
from .errors import ControlPlaneError
from .prompt_registry import PromptDefinition, PromptRegistry
from .validation import parse_strict_json_file, require_team_id

_PROMPT_FILE_MAX_BYTES = 1_048_576
_PROMPT_KEYS = frozenset({"prompt_id", "version", "content", "owner_team_id", "metadata"})


def load_prompt_registry_file(
    path: str | Path,
    *,
    snapshot: ControlPlaneSnapshot,
) -> PromptRegistry:
    """Load bounded private prompt content and validate every referenced identity."""
    if type(snapshot) is not ControlPlaneSnapshot:
        raise ControlPlaneError("invalid_configuration")
    validate_snapshot(snapshot)
    document = parse_strict_json_file(path, max_bytes=_PROMPT_FILE_MAX_BYTES)
    if set(document) != {"schema_version", "prompts"}:
        raise ControlPlaneError("invalid_prompt_registry")
    if type(document["schema_version"]) is not int or document["schema_version"] != 1:
        raise ControlPlaneError("unsupported_schema_version")
    prompts = document["prompts"]
    if type(prompts) is not list or len(prompts) > 1024:
        raise ControlPlaneError("invalid_prompt_registry")

    registry = PromptRegistry()
    for item in prompts:
        if type(item) is not dict or not {"prompt_id", "version", "content"} <= set(item):
            raise ControlPlaneError("invalid_prompt_registry")
        if set(item) - _PROMPT_KEYS:
            raise ControlPlaneError("invalid_prompt_registry")
        owner = item.get("owner_team_id")
        if owner is not None:
            require_team_id(owner, reason="invalid_prompt_owner")
        metadata = item.get("metadata", {})
        if type(metadata) is not dict or any(
            type(key) is not str or type(value) is not str for key, value in metadata.items()
        ):
            raise ControlPlaneError("invalid_prompt_metadata")
        registry.register(
            PromptDefinition(
                identity=PromptIdentity(item["prompt_id"], item["version"]),
                content=item["content"],
                owner_team_id=owner,
                metadata=metadata,
            )
        )

    for team in snapshot.teams.values():
        binding = team.prompt_binding
        if binding is None:
            continue
        authenticated_team = AuthenticatedTeam(team.team_id, team.name, "bootstrap")
        registry.resolve_binding(binding, authenticated_team)
    return registry
