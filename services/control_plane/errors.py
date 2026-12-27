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
}


class ControlPlaneError(ValueError):
    """Sanitized configuration error exposing only a fixed code and message."""

    def __init__(self, reason: str) -> None:
        code = (
            reason if type(reason) is str and reason in _ERROR_MESSAGES else "invalid_configuration"
        )
        self.reason = code
        super().__init__(_ERROR_MESSAGES[code])
