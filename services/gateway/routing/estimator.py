"""Deterministic request-size heuristic, not a provider tokenizer."""

import json
from dataclasses import dataclass

from services.gateway.api.schemas import ChatCompletionRequest

MAX_ESTIMATED_TOKENS = 1_000_000_000
DEFAULT_OUTPUT_TOKEN_LIMIT = 256
_BYTES_PER_TOKEN = 4
_MESSAGE_OVERHEAD = 4
_REQUEST_OVERHEAD = 2
_MODEL_FACING_FIELDS = ("messages", "tools", "tool_choice", "response_format")


@dataclass(frozen=True, slots=True)
class TokenEstimate:
    """Input heuristic and output limit; neither is actual provider usage."""

    input_tokens: int
    output_token_limit: int

    def __post_init__(self) -> None:
        for value in (self.input_tokens, self.output_token_limit):
            if type(value) is not int or not 0 <= value <= MAX_ESTIMATED_TOKENS:
                raise ValueError("token estimate must be an integer within the supported range")


def estimate_tokens(
    request: ChatCompletionRequest, *, default_output_tokens: int = DEFAULT_OUTPUT_TOKEN_LIMIT
) -> TokenEstimate:
    """Count canonical model-facing UTF-8 JSON plus fixed message overhead."""
    if not isinstance(request, ChatCompletionRequest):
        raise TypeError("request must be ChatCompletionRequest")
    if (
        type(default_output_tokens) is not int
        or not 1 <= default_output_tokens <= MAX_ESTIMATED_TOKENS
    ):
        raise ValueError("default output limit must be a positive supported integer")
    payload = request.model_dump(mode="json", by_alias=True, exclude_none=True)
    model_facing = {name: payload[name] for name in _MODEL_FACING_FIELDS if name in payload}
    serialized = json.dumps(model_facing, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    content_tokens = (len(serialized.encode("utf-8")) + _BYTES_PER_TOKEN - 1) // _BYTES_PER_TOKEN
    input_tokens = content_tokens + _MESSAGE_OVERHEAD * len(request.messages) + _REQUEST_OVERHEAD
    output_limit = request.max_tokens or request.max_completion_tokens or default_output_tokens
    return TokenEstimate(input_tokens, output_limit)
