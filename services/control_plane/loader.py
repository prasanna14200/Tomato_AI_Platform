"""Strict versioned JSON configuration loader for Stage 7.3 control plane snapshots."""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import fields
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path

from services.gateway.accounting.rate_limit import RatePolicy
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.guardrails.cache_eligibility import CachePermissionPolicy
from services.gateway.guardrails.cache_identity import PromptIdentity
from services.gateway.guardrails.pii import PIICategory, PIIProtectionMode, PIIProtectionPolicy
from services.gateway.guardrails.policy import GuardrailPolicySnapshot
from services.gateway.guardrails.streaming_compatibility import StreamingProtectionRequirement
from services.gateway.providers.base import ModelCapabilities
from services.gateway.routing.models import ModelProfile, RoutingPolicy

from .contracts import (
    SNAPSHOT_SCHEMA_VERSION,
    BudgetPolicySpec,
    ControlPlaneSnapshot,
    ModelAccessPolicy,
    PromptBinding,
    ProviderModelRecord,
    RevisionDigest,
    TeamConfigRecord,
)
from .errors import ControlPlaneError
from .validation import (
    DEFAULT_MAX_CONFIG_BYTES,
    DEFAULT_MAX_JSON_DEPTH,
    MAX_JSON_NODES,
    MAX_PROVIDERS,
    MAX_TEAMS,
    parse_strict_json_bytes,
    parse_strict_json_file,
    require_bool,
    require_provider_name,
    require_strict_int,
    require_team_id,
    require_version,
)

CONFIG_SCHEMA_VERSION = SNAPSHOT_SCHEMA_VERSION

_CAPABILITY_KEYS = frozenset(item.name for item in fields(ModelCapabilities))
_DECIMAL_STRING = re.compile(r"[0-9]{1,32}(?:\.[0-9]{1,18})?\Z")
_ROOT_REQUIRED = frozenset({"schema_version", "version", "providers", "teams"})
_ROOT_OPTIONAL = frozenset({"digest", "created_at_utc"})
_PROVIDER_REQUIRED = frozenset({"provider", "model", "capabilities"})
_PROVIDER_OPTIONAL = frozenset({"profile", "enabled", "accounting_eligible", "version"})
_PROFILE_KEYS = frozenset(
    {
        "input_inr_per_million_tokens",
        "output_inr_per_million_tokens",
        "latency_estimate_ms",
        "quality_score",
        "metadata_provenance",
    }
)
_TEAM_REQUIRED = frozenset({"team_id", "name", "active", "version"})
_TEAM_OPTIONAL = frozenset(
    {
        "default_target",
        "routing_policy",
        "model_access",
        "budget_policy",
        "guardrail_policy",
        "input_pii_policy",
        "output_pii_policy",
        "streaming_requirement",
        "cache_permission",
        "prompt_binding",
    }
)
_TARGET_KEYS = frozenset({"provider", "model"})
_ROUTING_KEYS = frozenset({"strategy", "allowed_providers"})
_ACCESS_KEYS = frozenset({"allowed_providers", "allowed_models", "denied_models"})
_BUDGET_BASE_REQUIRED = frozenset({"rpm", "version", "accounting_required"})
_BUDGET_ALLOWED = _BUDGET_BASE_REQUIRED | {"budget_inr", "budget_minor_inr", "team_id"}
_GUARDRAIL_REQUIRED = frozenset({"blocked_topics"})
_GUARDRAIL_ALLOWED = _GUARDRAIL_REQUIRED | {"source_version", "team_id"}
_PII_REQUIRED = frozenset({"mode", "categories"})
_PII_ALLOWED = _PII_REQUIRED | {"source_version", "team_id"}
_STREAMING_REQUIRED = frozenset({"output_protection", "authority", "version", "pii_policy"})
_STREAMING_ALLOWED = _STREAMING_REQUIRED | {"team_id"}
_CACHE_REQUIRED = frozenset({"enabled", "version"})
_CACHE_ALLOWED = _CACHE_REQUIRED | {"team_id"}
_PROMPT_REQUIRED = frozenset({"prompt_id", "version"})
_PROMPT_ALLOWED = _PROMPT_REQUIRED | {"owner_team_id"}
_CREDENTIAL_MARKERS = (
    "api_key",
    "apikey",
    "secret",
    "password",
    "pepper",
    "credential",
    "authorization",
    "access_token",
    "auth_token",
    "private_key",
)


def _validate_direct_document(
    root: object,
    *,
    max_depth: int = DEFAULT_MAX_JSON_DEPTH,
    max_nodes: int = MAX_JSON_NODES,
) -> None:
    """Iteratively bound direct dicts: reject cycles, floats, bad types, depth, and nodes.

    Uses ancestor-only ``active_ids`` tracking so true cycles fail immediately while
    shared non-cyclic dict/list references (DAGs) remain accepted within bounds.
    """
    stack: list[tuple[object, int, bool]] = [(root, 1, False)]
    active_ids: set[int] = set()
    nodes = 0
    while stack:
        current, depth, leaving = stack.pop()
        if leaving:
            active_ids.discard(id(current))
            continue
        if depth > max_depth:
            raise ControlPlaneError("nesting_depth_exceeded")
        nodes += 1
        if nodes > max_nodes:
            raise ControlPlaneError("configuration_too_large")
        kind = type(current)
        if kind is float:
            raise ControlPlaneError("invalid_configuration")
        if kind is dict:
            obj_id = id(current)
            if obj_id in active_ids:
                raise ControlPlaneError("invalid_configuration")
            active_ids.add(obj_id)
            stack.append((current, depth, True))
            for key, item in current.items():  # type: ignore[union-attr]
                if type(key) is not str:
                    raise ControlPlaneError("invalid_configuration")
                try:
                    key.encode("utf-8", errors="strict")
                except UnicodeError:
                    raise ControlPlaneError("invalid_configuration") from None
                stack.append((item, depth + 1, False))
        elif kind is list:
            obj_id = id(current)
            if obj_id in active_ids:
                raise ControlPlaneError("invalid_configuration")
            active_ids.add(obj_id)
            stack.append((current, depth, True))
            for item in current:  # type: ignore[union-attr]
                stack.append((item, depth + 1, False))
        elif kind is str:
            try:
                current.encode("utf-8", errors="strict")  # type: ignore[union-attr]
            except UnicodeError:
                raise ControlPlaneError("invalid_configuration") from None
        elif kind not in (int, bool, type(None)):
            raise ControlPlaneError("invalid_configuration")


def _is_credential_key(key: str) -> bool:
    lowered = key.lower()
    return any(marker in lowered for marker in _CREDENTIAL_MARKERS)


def _require_object(
    raw: object,
    *,
    required: frozenset[str],
    allowed: frozenset[str],
    reason: str,
) -> dict[str, object]:
    if type(raw) is not dict:
        raise ControlPlaneError(reason)
    for key in raw:
        if type(key) is not str:
            raise ControlPlaneError(reason)
        if key not in allowed:
            if _is_credential_key(key):
                raise ControlPlaneError("invalid_credential_field")
            raise ControlPlaneError("unknown_configuration_field")
    if any(key not in raw for key in required):
        raise ControlPlaneError("missing_required_field")
    return raw


def _parse_nested_team_id(obj: dict[str, object], *, expected_team_id: str) -> str:
    if "team_id" not in obj:
        return expected_team_id
    nested = require_team_id(obj["team_id"], reason="invalid_team_config")
    if nested != expected_team_id:
        raise ControlPlaneError("cross_team_policy")
    return nested


def _parse_target(raw: object, *, reason: str) -> ResolvedTarget:
    obj = _require_object(raw, required=_TARGET_KEYS, allowed=_TARGET_KEYS, reason=reason)
    provider = require_provider_name(obj["provider"], reason=reason)
    model = obj["model"]
    if type(model) is not str:
        raise ControlPlaneError(reason)
    try:
        return ResolvedTarget(provider, model)
    except ValueError:
        raise ControlPlaneError(reason) from None


def _parse_provider_list(raw: object, *, allow_none: bool, reason: str) -> frozenset[str] | None:
    if raw is None:
        if allow_none:
            return None
        raise ControlPlaneError(reason)
    if type(raw) is not list:
        raise ControlPlaneError(reason)
    seen: list[str] = []
    for item in raw:
        name = require_provider_name(item, reason=reason)
        if name in seen:
            raise ControlPlaneError(reason)
        seen.append(name)
    return frozenset(seen)


def _parse_target_list(
    raw: object, *, allow_none: bool, reason: str
) -> frozenset[ResolvedTarget] | None:
    if raw is None:
        if allow_none:
            return None
        raise ControlPlaneError(reason)
    if type(raw) is not list:
        raise ControlPlaneError(reason)
    seen: list[ResolvedTarget] = []
    for item in raw:
        target = _parse_target(item, reason=reason)
        if target in seen:
            raise ControlPlaneError(reason)
        seen.append(target)
    return frozenset(seen)


def _parse_decimal_metric(raw: object, *, reason: str) -> Decimal | None:
    if raw is None:
        return None
    if type(raw) is not str or not _DECIMAL_STRING.fullmatch(raw):
        raise ControlPlaneError(reason)
    try:
        return Decimal(raw)
    except InvalidOperation:
        raise ControlPlaneError(reason) from None


def _parse_utc_timestamp(raw: object) -> datetime:
    if type(raw) is not str or not raw.strip():
        raise ControlPlaneError("invalid_configuration")
    normalized = raw[:-1] + "+00:00" if raw.endswith("Z") else raw
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        raise ControlPlaneError("invalid_configuration") from None
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise ControlPlaneError("invalid_configuration")
    return parsed.astimezone(UTC)


def _parse_capabilities(raw: object) -> ModelCapabilities:
    obj = _require_object(
        raw,
        required=_CAPABILITY_KEYS,
        allowed=_CAPABILITY_KEYS,
        reason="invalid_provider_model",
    )
    values = {
        key: require_bool(obj[key], reason="invalid_provider_model") for key in _CAPABILITY_KEYS
    }
    return ModelCapabilities(**values)


def _parse_profile(raw: object, *, target: ResolvedTarget) -> ModelProfile | None:
    if raw is None:
        return None
    obj = _require_object(
        raw,
        required=_PROFILE_KEYS,
        allowed=_PROFILE_KEYS,
        reason="invalid_provider_model",
    )
    provenance = obj["metadata_provenance"]
    if provenance is not None and type(provenance) is not str:
        raise ControlPlaneError("invalid_provider_model")
    try:
        return ModelProfile(
            target=target,
            input_inr_per_million_tokens=_parse_decimal_metric(
                obj["input_inr_per_million_tokens"], reason="invalid_provider_model"
            ),
            output_inr_per_million_tokens=_parse_decimal_metric(
                obj["output_inr_per_million_tokens"], reason="invalid_provider_model"
            ),
            latency_estimate_ms=_parse_decimal_metric(
                obj["latency_estimate_ms"], reason="invalid_provider_model"
            ),
            quality_score=_parse_decimal_metric(
                obj["quality_score"], reason="invalid_provider_model"
            ),
            metadata_provenance=provenance,
        )
    except ValueError:
        raise ControlPlaneError("invalid_provider_model") from None


def _parse_provider_record(raw: object) -> ProviderModelRecord:
    obj = _require_object(
        raw,
        required=_PROVIDER_REQUIRED,
        allowed=_PROVIDER_REQUIRED | _PROVIDER_OPTIONAL,
        reason="invalid_provider_model",
    )
    provider = require_provider_name(obj["provider"], reason="invalid_provider_model")
    model = obj["model"]
    if type(model) is not str:
        raise ControlPlaneError("invalid_provider_model")
    try:
        target = ResolvedTarget(provider, model)
    except ValueError:
        raise ControlPlaneError("invalid_provider_model") from None
    capabilities = _parse_capabilities(obj["capabilities"])
    profile = _parse_profile(obj["profile"], target=target) if "profile" in obj else None
    enabled = (
        require_bool(obj["enabled"], reason="invalid_provider_model") if "enabled" in obj else True
    )
    accounting_eligible = (
        require_bool(obj["accounting_eligible"], reason="invalid_provider_model")
        if "accounting_eligible" in obj
        else False
    )
    version = (
        require_version(obj["version"], reason="invalid_provider_model")
        if "version" in obj
        else "v1"
    )
    return ProviderModelRecord(
        target=target,
        capabilities=capabilities,
        profile=profile,
        enabled=enabled,
        accounting_eligible=accounting_eligible,
        version=version,
    )


def _parse_routing_policy(raw: object) -> RoutingPolicy | None:
    if raw is None:
        return None
    obj = _require_object(
        raw,
        required=_ROUTING_KEYS,
        allowed=_ROUTING_KEYS,
        reason="invalid_team_config",
    )
    strategy = obj["strategy"]
    allowed = _parse_provider_list(
        obj["allowed_providers"], allow_none=True, reason="invalid_team_config"
    )
    try:
        return RoutingPolicy(strategy=strategy, allowed_providers=allowed)  # type: ignore[arg-type]
    except ValueError:
        raise ControlPlaneError("invalid_team_config") from None


def _parse_model_access(raw: object) -> ModelAccessPolicy | None:
    if raw is None:
        return None
    obj = _require_object(
        raw,
        required=_ACCESS_KEYS,
        allowed=_ACCESS_KEYS,
        reason="invalid_access_policy",
    )
    allowed_providers = _parse_provider_list(
        obj["allowed_providers"], allow_none=True, reason="invalid_access_policy"
    )
    allowed_models = _parse_target_list(
        obj["allowed_models"], allow_none=True, reason="invalid_access_policy"
    )
    denied_models = _parse_target_list(
        obj["denied_models"], allow_none=False, reason="invalid_access_policy"
    )
    assert denied_models is not None
    return ModelAccessPolicy(
        allowed_providers=allowed_providers,
        allowed_models=allowed_models,
        denied_models=denied_models,
    )


def _parse_budget_policy(raw: object, *, team_id: str) -> BudgetPolicySpec | None:
    if raw is None:
        return None
    obj = _require_object(
        raw,
        required=_BUDGET_BASE_REQUIRED,
        allowed=_BUDGET_ALLOWED,
        reason="invalid_budget_policy",
    )
    owner = _parse_nested_team_id(obj, expected_team_id=team_id)
    has_inr = "budget_inr" in obj
    has_minor = "budget_minor_inr" in obj
    if has_inr == has_minor:
        raise ControlPlaneError("invalid_budget_policy")
    rpm = require_strict_int(obj["rpm"], minimum=1, maximum=10_000, reason="invalid_budget_policy")
    version = require_version(obj["version"], reason="invalid_budget_policy")
    accounting_required = require_bool(obj["accounting_required"], reason="invalid_budget_policy")
    if has_inr:
        amount = obj["budget_inr"]
        if type(amount) not in (str, int):
            raise ControlPlaneError("invalid_budget_policy")
        return BudgetPolicySpec.from_inr(
            team_id=owner,
            rpm=rpm,
            budget_inr=amount,  # type: ignore[arg-type]
            version=version,
            accounting_required=accounting_required,
        )
    minor = obj["budget_minor_inr"]
    return BudgetPolicySpec(
        team_id=owner,
        rate_policy=RatePolicy(rpm),
        budget_minor_inr=minor,  # type: ignore[arg-type]
        version=version,
        accounting_required=accounting_required,
    )


def _parse_guardrail_policy(raw: object, *, team_id: str) -> GuardrailPolicySnapshot | None:
    if raw is None:
        return None
    obj = _require_object(
        raw,
        required=_GUARDRAIL_REQUIRED,
        allowed=_GUARDRAIL_ALLOWED,
        reason="invalid_team_config",
    )
    owner = _parse_nested_team_id(obj, expected_team_id=team_id)
    topics_raw = obj["blocked_topics"]
    if type(topics_raw) is not list or any(type(item) is not str for item in topics_raw):
        raise ControlPlaneError("invalid_team_config")
    source_version = (
        require_strict_int(
            obj["source_version"], minimum=1, maximum=1, reason="invalid_team_config"
        )
        if "source_version" in obj
        else 1
    )
    try:
        return GuardrailPolicySnapshot.create(
            team_id=owner,
            source_version=source_version,
            blocked_topics=tuple(topics_raw),
        )
    except ValueError:
        raise ControlPlaneError("invalid_team_config") from None


def _parse_pii_policy(raw: object, *, team_id: str) -> PIIProtectionPolicy | None:
    if raw is None:
        return None
    obj = _require_object(
        raw,
        required=_PII_REQUIRED,
        allowed=_PII_ALLOWED,
        reason="invalid_team_config",
    )
    owner = _parse_nested_team_id(obj, expected_team_id=team_id)
    mode_raw = obj["mode"]
    if type(mode_raw) is not str:
        raise ControlPlaneError("invalid_team_config")
    try:
        mode = PIIProtectionMode(mode_raw)
    except ValueError:
        raise ControlPlaneError("invalid_team_config") from None
    categories_raw = obj["categories"]
    if type(categories_raw) is not list or not categories_raw:
        raise ControlPlaneError("invalid_team_config")
    categories: list[PIICategory] = []
    for item in categories_raw:
        if type(item) is not str:
            raise ControlPlaneError("invalid_team_config")
        try:
            category = PIICategory(item)
        except ValueError:
            raise ControlPlaneError("invalid_team_config") from None
        if category in categories:
            raise ControlPlaneError("invalid_team_config")
        categories.append(category)
    source_version = (
        require_strict_int(
            obj["source_version"], minimum=1, maximum=1, reason="invalid_team_config"
        )
        if "source_version" in obj
        else 1
    )
    try:
        return PIIProtectionPolicy.create(
            team_id=owner,
            mode=mode,
            source_version=source_version,
            categories=frozenset(categories),
        )
    except ValueError:
        raise ControlPlaneError("invalid_team_config") from None


def _parse_streaming_requirement(
    raw: object, *, team_id: str
) -> StreamingProtectionRequirement | None:
    if raw is None:
        return None
    obj = _require_object(
        raw,
        required=_STREAMING_REQUIRED,
        allowed=_STREAMING_ALLOWED,
        reason="invalid_team_config",
    )
    owner = _parse_nested_team_id(obj, expected_team_id=team_id)
    output_protection = obj["output_protection"]
    authority = obj["authority"]
    version = require_strict_int(obj["version"], minimum=1, maximum=1, reason="invalid_team_config")
    pii_policy = _parse_pii_policy(obj["pii_policy"], team_id=owner)
    try:
        return StreamingProtectionRequirement(
            team_id=owner,
            output_protection=output_protection,  # type: ignore[arg-type]
            authority=authority,  # type: ignore[arg-type]
            version=version,
            pii_policy=pii_policy,
        )
    except ValueError:
        raise ControlPlaneError("invalid_team_config") from None


def _parse_cache_permission(raw: object, *, team_id: str) -> CachePermissionPolicy | None:
    if raw is None:
        return None
    obj = _require_object(
        raw,
        required=_CACHE_REQUIRED,
        allowed=_CACHE_ALLOWED,
        reason="invalid_team_config",
    )
    owner = _parse_nested_team_id(obj, expected_team_id=team_id)
    enabled = require_bool(obj["enabled"], reason="invalid_team_config")
    version = require_version(obj["version"], reason="invalid_team_config")
    try:
        return CachePermissionPolicy(team_id=owner, enabled=enabled, version=version)
    except ValueError:
        raise ControlPlaneError("invalid_team_config") from None


def _parse_prompt_binding(raw: object, *, team_id: str) -> PromptBinding | None:
    if raw is None:
        return None
    obj = _require_object(
        raw,
        required=_PROMPT_REQUIRED,
        allowed=_PROMPT_ALLOWED,
        reason="invalid_prompt_binding",
    )
    prompt_id = obj["prompt_id"]
    version = obj["version"]
    owner_raw = obj.get("owner_team_id")
    owner = (
        None if owner_raw is None else require_team_id(owner_raw, reason="invalid_prompt_binding")
    )
    if owner is not None and owner != team_id:
        raise ControlPlaneError("cross_team_policy")
    try:
        identity = PromptIdentity(prompt_id=prompt_id, version=version)  # type: ignore[arg-type]
    except ValueError:
        raise ControlPlaneError("invalid_prompt_binding") from None
    return PromptBinding(identity=identity, owner_team_id=owner)


def _parse_team_record(raw: object) -> TeamConfigRecord:
    obj = _require_object(
        raw,
        required=_TEAM_REQUIRED,
        allowed=_TEAM_REQUIRED | _TEAM_OPTIONAL,
        reason="invalid_team_config",
    )
    team_id = require_team_id(obj["team_id"], reason="invalid_team_config")
    default_target = (
        _parse_target(obj["default_target"], reason="invalid_team_config")
        if "default_target" in obj and obj["default_target"] is not None
        else None
    )
    return TeamConfigRecord(
        team_id=team_id,
        name=obj["name"],  # type: ignore[arg-type]
        active=obj["active"],  # type: ignore[arg-type]
        version=obj["version"],  # type: ignore[arg-type]
        default_target=default_target,
        routing_policy=(
            _parse_routing_policy(obj["routing_policy"]) if "routing_policy" in obj else None
        ),
        model_access=_parse_model_access(obj["model_access"]) if "model_access" in obj else None,
        budget_policy=(
            _parse_budget_policy(obj["budget_policy"], team_id=team_id)
            if "budget_policy" in obj
            else None
        ),
        guardrail_policy=(
            _parse_guardrail_policy(obj["guardrail_policy"], team_id=team_id)
            if "guardrail_policy" in obj
            else None
        ),
        input_pii_policy=(
            _parse_pii_policy(obj["input_pii_policy"], team_id=team_id)
            if "input_pii_policy" in obj
            else None
        ),
        output_pii_policy=(
            _parse_pii_policy(obj["output_pii_policy"], team_id=team_id)
            if "output_pii_policy" in obj
            else None
        ),
        streaming_requirement=(
            _parse_streaming_requirement(obj["streaming_requirement"], team_id=team_id)
            if "streaming_requirement" in obj
            else None
        ),
        cache_permission=(
            _parse_cache_permission(obj["cache_permission"], team_id=team_id)
            if "cache_permission" in obj
            else None
        ),
        prompt_binding=(
            _parse_prompt_binding(obj["prompt_binding"], team_id=team_id)
            if "prompt_binding" in obj
            else None
        ),
    )


def load_control_plane_document(document: Mapping[str, object]) -> ControlPlaneSnapshot:
    """Strictly deserialize a parsed schema-v1 document into a validated snapshot."""
    if type(document) is not dict:
        raise ControlPlaneError("invalid_configuration")
    _validate_direct_document(document)
    obj = _require_object(
        document,
        required=_ROOT_REQUIRED,
        allowed=_ROOT_REQUIRED | _ROOT_OPTIONAL,
        reason="invalid_configuration",
    )
    schema_version = obj["schema_version"]
    if type(schema_version) is not int or schema_version != CONFIG_SCHEMA_VERSION:
        raise ControlPlaneError("unsupported_schema_version")
    version = require_version(obj["version"])
    providers_raw = obj["providers"]
    teams_raw = obj["teams"]
    if type(providers_raw) is not list or type(teams_raw) is not list:
        raise ControlPlaneError("invalid_configuration")
    if len(providers_raw) > MAX_PROVIDERS or len(teams_raw) > MAX_TEAMS:
        raise ControlPlaneError("configuration_too_large")
    digest = RevisionDigest(obj["digest"]) if "digest" in obj else None
    created_at_utc = (
        _parse_utc_timestamp(obj["created_at_utc"]) if "created_at_utc" in obj else None
    )

    providers = [_parse_provider_record(item) for item in providers_raw]
    teams = [_parse_team_record(item) for item in teams_raw]
    return ControlPlaneSnapshot.from_records(
        version=version,
        teams=teams,
        providers=providers,
        digest=digest,
        created_at_utc=created_at_utc,
    )


def load_control_plane_bytes(
    content: bytes,
    *,
    max_bytes: int = DEFAULT_MAX_CONFIG_BYTES,
    max_depth: int = DEFAULT_MAX_JSON_DEPTH,
    max_nodes: int = MAX_JSON_NODES,
) -> ControlPlaneSnapshot:
    """Parse bounded strict JSON bytes and deserialize into a validated snapshot."""
    document = parse_strict_json_bytes(
        content,
        max_bytes=max_bytes,
        max_depth=max_depth,
        max_nodes=max_nodes,
    )
    return load_control_plane_document(document)


def load_control_plane_file(
    path: str | Path,
    *,
    max_bytes: int = DEFAULT_MAX_CONFIG_BYTES,
    max_depth: int = DEFAULT_MAX_JSON_DEPTH,
    max_nodes: int = MAX_JSON_NODES,
) -> ControlPlaneSnapshot:
    """Read and parse a bounded strict JSON file into a validated snapshot."""
    document = parse_strict_json_file(
        path,
        max_bytes=max_bytes,
        max_depth=max_depth,
        max_nodes=max_nodes,
    )
    return load_control_plane_document(document)
