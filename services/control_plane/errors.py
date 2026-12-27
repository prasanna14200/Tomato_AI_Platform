"""Fixed, sanitized errors for Stage 7.2 control plane contracts."""

from __future__ import annotations

_ERROR_MESSAGES: dict[str, str] = {
    "invalid_configuration": "Invalid control plane configuration.",
    "invalid_identifier": "Invalid control plane identifier.",
    "invalid_version": "Invalid control plane revision version.",
    "invalid_access_policy": "Invalid model access policy.",
    "invalid_budget_policy": "Invalid budget policy specification.",
    "invalid_team_config": "Invalid team configuration record.",
    "invalid_provider_model": "Invalid provider model record.",
    "invalid_prompt_binding": "Invalid prompt binding metadata.",
    "invalid_prompt_definition": "Invalid prompt definition.",
    "invalid_prompt_owner": "Invalid prompt ownership metadata.",
    "invalid_prompt_content": "Invalid prompt content.",
    "invalid_prompt_metadata": "Invalid prompt metadata.",
    "invalid_prompt_registry": "Invalid prompt registry.",
    "prompt_revision_conflict": "Conflicting prompt revision identity.",
    "prompt_registry_full": "Prompt registry capacity is exhausted.",
    "prompt_registry_storage_full": "Prompt registry storage capacity is exhausted.",
    "prompt_not_found": "Prompt definition was not found.",
    "invalid_prompt_version_manager": "Invalid prompt version manager configuration.",
    "invalid_prompt_version": "Invalid prompt version lifecycle value.",
    "prompt_version_not_found": "Prompt version was not found.",
    "prompt_version_family_conflict": "Prompt version family ownership or identity conflicts.",
    "prompt_version_conflict": "Conflicting prompt version lifecycle reference.",
    "prompt_version_capacity": "Prompt version lifecycle capacity is exhausted.",
    "prompt_version_history_full": "Prompt version lifecycle history capacity is exhausted.",
    "prompt_version_not_active": "Prompt family has no active version.",
    "prompt_version_not_activated": "Prompt version was not previously activated.",
    "prompt_version_unauthorized": "Prompt version lifecycle operation is not authorized.",
    "invalid_digest": "Invalid control plane revision digest.",
    "digest_mismatch": "Control plane revision digest mismatch.",
    "target_mismatch": "Provider model target mismatch.",
    "cross_team_policy": "Nested policy belongs to a different team.",
    "duplicate_team": "Duplicate team identity in configuration snapshot.",
    "duplicate_provider_model": "Duplicate provider model target in configuration snapshot.",
    "mapping_key_mismatch": "Snapshot mapping key does not match record identity.",
    "missing_default_target": "Team default target is absent from provider catalog.",
    "disabled_default_target": "Team default target is disabled.",
    "disallowed_default_target": "Team default target violates access or routing policy.",
    "inconsistent_access_policy": "Provider and model access restrictions are inconsistent.",
    "invalid_accounting_configuration": "Accounting configuration is incompatible with target.",
    "invalid_json_file": "Invalid strict JSON configuration file.",
    "configuration_too_large": "Configuration file exceeds maximum byte bound.",
    "duplicate_json_key": "Configuration JSON contains duplicate object keys.",
    "nesting_depth_exceeded": "Configuration JSON exceeds maximum nesting depth.",
    "unsupported_schema_version": "Unsupported control plane schema version.",
    "unknown_configuration_field": "Configuration contains an unknown field.",
    "missing_required_field": "Configuration is missing a required field.",
    "invalid_credential_field": "Credentials are not permitted in control plane configuration.",
    "snapshot_not_initialized": "Control plane snapshot is not initialized.",
    "revision_conflict": "Control plane revision conflict.",
    "stale_revision": "Control plane activation expected a different active revision.",
    "team_not_found": "Team configuration was not found.",
    "team_inactive": "Team configuration is inactive.",
    "invalid_provider_policy": "Invalid provider policy decision.",
    "unsupported_routing_strategy": "Unsupported routing strategy.",
    "invalid_requested_target": "Requested provider target is invalid.",
}


class ControlPlaneError(ValueError):
    """Sanitized configuration error exposing only a fixed code and message."""

    def __init__(self, reason: str) -> None:
        code = (
            reason if type(reason) is str and reason in _ERROR_MESSAGES else "invalid_configuration"
        )
        self.reason = code
        super().__init__(_ERROR_MESSAGES[code])
