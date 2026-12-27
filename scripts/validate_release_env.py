"""Operator preflight for the Stage 10 Compose profiles; never display secret values."""

import argparse
import json
from dataclasses import fields
from pathlib import Path

from dotenv import dotenv_values

from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.providers.base import ModelCapabilities
from services.gateway.routing.configuration import (
    RoutingConfigurationError,
    load_routing_configuration,
)


def validate_release_env(path: Path, *, evaluation: bool = False) -> list[str]:
    if not path.is_file():
        return ["Missing private .env file."]
    try:
        values = dotenv_values(path, encoding="utf-8")
    except (OSError, UnicodeError):
        return ["Private .env file cannot be read as UTF-8."]

    errors = []
    pepper = values.get("API_KEY_PEPPER") or ""
    if len(pepper.encode("utf-8")) < 32:
        errors.append("API_KEY_PEPPER must contain at least 32 UTF-8 bytes.")

    configured = {}
    capability_fields = {field.name for field in fields(ModelCapabilities)}
    for provider in ("GEMINI", "GROQ"):
        key = values.get(f"{provider}_API_KEY") or ""
        model = values.get(f"{provider}_MODEL") or ""
        raw = values.get(f"{provider}_MODEL_CAPABILITIES_JSON") or ""
        if not any((key, model, raw)):
            continue
        if not key.strip():
            errors.append(f"{provider}_API_KEY is required for the configured provider.")
        if not model.strip() or model == "auto":
            errors.append(f"{provider}_MODEL must name a concrete model.")
        try:
            capabilities = json.loads(raw)
        except (TypeError, ValueError):
            capabilities = None
        valid_capabilities = not (
            type(capabilities) is not dict
            or set(capabilities) != capability_fields
            or any(type(value) is not bool for value in capabilities.values())
            or capabilities["text_chat"] is not True
        )
        if not valid_capabilities:
            errors.append(f"{provider}_MODEL_CAPABILITIES_JSON needs eight booleans and text_chat.")
        if key.strip() and model.strip() and model != "auto" and valid_capabilities:
            configured[provider.lower()] = model
    if not configured:
        errors.append("Configure at least one complete Gemini or Groq provider.")

    if evaluation:
        if not (values.get("ADMIN_API_KEY") or "").strip():
            errors.append("ADMIN_API_KEY is required for authenticated evaluation provisioning.")
        if (values.get("ENABLE_ACCOUNTING_ENFORCEMENT") or "").casefold() != "true":
            errors.append("ENABLE_ACCOUNTING_ENFORCEMENT must be true for evaluation.")
        default_provider = values.get("EVAL_DEFAULT_PROVIDER") or ""
        default_model = values.get("EVAL_DEFAULT_MODEL") or ""
        if default_provider not in configured or configured.get(default_provider) != default_model:
            errors.append("EVAL_DEFAULT_PROVIDER and EVAL_DEFAULT_MODEL must match a provider.")
        routing_path = path.parent / "routing-config.local.json"
        if not routing_path.is_file():
            errors.append("Missing routing-config.local.json for evaluation.")
        else:
            try:
                _, profiles, policy = load_routing_configuration(
                    str(routing_path), enable_eval_hooks=True
                )
                if policy is None or not policy.allowed_providers:
                    errors.append("Evaluation routing policy must allow a registered provider.")
                elif not policy.allowed_providers.issubset(configured):
                    errors.append("Evaluation routing policy names an unconfigured provider.")
                if policy is not None:
                    for provider in policy.allowed_providers or ():
                        model = configured.get(provider)
                        profile = (
                            profiles.get(ResolvedTarget(provider, model))
                            if model is not None
                            else None
                        )
                        if (
                            profile is None
                            or profile.input_inr_per_million_tokens is None
                            or profile.input_inr_per_million_tokens <= 0
                            or profile.output_inr_per_million_tokens is None
                            or profile.output_inr_per_million_tokens <= 0
                            or not profile.metadata_provenance
                        ):
                            errors.append(
                                "Each allowed provider needs positive, provenance-backed "
                                "INR prices."
                            )
            except RoutingConfigurationError:
                errors.append("Invalid routing-config.local.json for evaluation.")
    return errors


def main() -> int:
    parser = argparse.ArgumentParser(description="Validate private Stage 10 deployment inputs.")
    parser.add_argument("--env-file", type=Path, default=Path(".env"))
    parser.add_argument("--evaluation", action="store_true")
    args = parser.parse_args()
    errors = validate_release_env(args.env_file, evaluation=args.evaluation)
    for error in errors:
        print(error)
    if errors:
        return 2
    print("Release environment preflight passed. Live provider access is unverified.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
