"""Strict operator-owned routing configuration file parser."""

import json
import re
from collections.abc import Mapping
from decimal import Decimal, InvalidOperation
from pathlib import Path

from services.gateway.auth.models import validate_identifier
from services.gateway.chat.resolver import ResolvedTarget

from .models import ModelProfile, RoutingPolicy
from .policies import MAX_PRICE_FRACTIONAL_DIGITS, MAX_PRICE_INR_PER_MILLION_TOKENS

_MAX_BYTES = 65536
_DECIMAL = re.compile(r"[0-9]{1,32}(?:\.[0-9]{1,18})?\Z")
_PROFILE_KEYS = frozenset(
    {
        "provider",
        "model",
        "input_inr_per_million_tokens",
        "output_inr_per_million_tokens",
        "latency_estimate_ms",
        "quality_score",
        "metadata_provenance",
    }
)


class RoutingConfigurationError(ValueError):
    def __init__(self) -> None:
        super().__init__("Invalid trusted routing configuration.")


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result = {}
    for key, value in pairs:
        if key in result:
            raise RoutingConfigurationError
        result[key] = value
    return result


def _policy(raw: object) -> RoutingPolicy:
    if type(raw) is not dict or set(raw) != {"strategy", "allowed_providers"}:
        raise RoutingConfigurationError
    allowed = raw["allowed_providers"]
    if type(allowed) is not list or len(allowed) > 16:
        raise RoutingConfigurationError
    if any(type(name) is not str for name in allowed) or len(set(allowed)) != len(allowed):
        raise RoutingConfigurationError
    return RoutingPolicy(raw["strategy"], frozenset(allowed))


def _metric(raw: object, *, price: bool = False) -> Decimal | None:
    if raw is None:
        return None
    if type(raw) is not str or not _DECIMAL.fullmatch(raw):
        raise RoutingConfigurationError
    try:
        value = Decimal(raw)
    except InvalidOperation:
        raise RoutingConfigurationError from None
    if price and (
        value > MAX_PRICE_INR_PER_MILLION_TOKENS
        or value.as_tuple().exponent < -MAX_PRICE_FRACTIONAL_DIGITS
    ):
        raise RoutingConfigurationError
    return value


def load_routing_configuration(
    path: str, *, enable_eval_hooks: bool
) -> tuple[
    Mapping[str, RoutingPolicy], Mapping[ResolvedTarget, ModelProfile], RoutingPolicy | None
]:
    """Read bounded UTF-8 JSON; expose only fixed diagnostics on invalid input."""
    try:
        if type(path) is not str or not path.strip() or type(enable_eval_hooks) is not bool:
            raise RoutingConfigurationError
        with Path(path).open("rb") as source:
            content = source.read(_MAX_BYTES + 1)
        if len(content) > _MAX_BYTES or content.startswith(b"\xef\xbb\xbf") or b"\x00" in content:
            raise RoutingConfigurationError
        document = json.loads(
            content.decode("utf-8"),
            object_pairs_hook=_unique_object,
            parse_float=lambda _value: _reject_number(),
            parse_int=lambda _value: _reject_number(),
            parse_constant=lambda _value: _reject_number(),
        )
        if type(document) is not dict or set(document) != {
            "evaluation_policy",
            "team_policies",
            "profiles",
        }:
            raise RoutingConfigurationError
        evaluation_raw = document["evaluation_policy"]
        if enable_eval_hooks and evaluation_raw is None:
            raise RoutingConfigurationError
        if not enable_eval_hooks and evaluation_raw is not None:
            raise RoutingConfigurationError
        evaluation = _policy(evaluation_raw) if evaluation_raw is not None else None
        teams_raw = document["team_policies"]
        if type(teams_raw) is not dict or len(teams_raw) > 256:
            raise RoutingConfigurationError
        teams = {}
        for team_id, raw in teams_raw.items():
            validate_identifier(team_id)
            teams[team_id] = _policy(raw)
        profiles_raw = document["profiles"]
        if type(profiles_raw) is not list or len(profiles_raw) > 256:
            raise RoutingConfigurationError
        profiles = {}
        for raw in profiles_raw:
            if type(raw) is not dict or set(raw) != _PROFILE_KEYS:
                raise RoutingConfigurationError
            target = ResolvedTarget(raw["provider"], raw["model"])
            if target in profiles:
                raise RoutingConfigurationError
            profiles[target] = ModelProfile(
                target,
                _metric(raw["input_inr_per_million_tokens"], price=True),
                _metric(raw["output_inr_per_million_tokens"], price=True),
                _metric(raw["latency_estimate_ms"]),
                _metric(raw["quality_score"]),
                raw["metadata_provenance"],
            )
        return teams, profiles, evaluation
    except (OSError, UnicodeError, ValueError, TypeError, AttributeError):
        raise RoutingConfigurationError from None


def _reject_number() -> None:
    raise RoutingConfigurationError
