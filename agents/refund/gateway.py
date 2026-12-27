"""Trusted gateway adapter for the synthetic refund application."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Literal
from urllib.parse import urlsplit

import httpx
from pydantic import SecretStr

from agents.refund.contracts import (
    IdempotencyKey,
    Money,
    OrderId,
    RefundRequest,
    TrustedContext,
)
from agents.refund.execution import RefundExecutionEngine
from agents.refund.repository import SyntheticOrderRepository
from agents.refund.tools import (
    check_refund_eligibility_tool,
    lookup_order_tool,
)
from services.control_plane.prompt_registry import PromptDefinition, PromptRegistry
from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.auth.errors import AuthenticationError
from services.gateway.auth.keys import validate_credential
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.guardrails.cache_identity import PromptIdentity

REFUND_PROMPT = PromptIdentity("refund-agent", "v1")
REFUND_PROMPT_CONTENT = (
    "You are the Tomato synthetic refund application. "
    "Use lookup_order or check_refund_eligibility. "
    "Never claim or authorize an executed refund directly."
)


def register_refund_prompt(registry: PromptRegistry) -> PromptIdentity:
    """Register the one explicit refund prompt version; never infer a replacement."""
    if type(registry) is not PromptRegistry:
        raise RefundGatewayError("invalid_configuration")
    registry.register(PromptDefinition(REFUND_PROMPT, REFUND_PROMPT_CONTENT))
    return REFUND_PROMPT


REFUND_TOOLS = (
    {
        "type": "function",
        "function": {
            "name": "lookup_order",
            "description": "Look up a synthetic refund order.",
            "parameters": {
                "type": "object",
                "properties": {"order_id": {"type": "string"}},
                "required": ["order_id"],
                "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "check_refund_eligibility",
            "description": "Check synthetic refund eligibility without executing it.",
            "parameters": {
                "type": "object",
                "properties": {
                    "order_id": {"type": "string"},
                    "amount_paise": {"type": "integer"},
                    "idempotency_key": {"type": "string"},
                },
                "required": ["order_id", "amount_paise", "idempotency_key"],
                "additionalProperties": False,
            },
        },
    },
)


class RefundGatewayError(ValueError):
    def __init__(
        self,
        reason: Literal[
            "invalid_configuration",
            "invalid_request",
            "provider_failure",
            "timeout",
            "invalid_tool",
            "cancelled",
            "prompt_mismatch",
            "tenant_mismatch",
        ] = "invalid_request",
    ) -> None:
        if reason not in {
            "invalid_configuration",
            "invalid_request",
            "provider_failure",
            "timeout",
            "invalid_tool",
            "cancelled",
            "prompt_mismatch",
            "tenant_mismatch",
        }:
            reason = "invalid_request"
        super().__init__("Refund gateway execution failed.")
        self.reason = reason


@dataclass(frozen=True, slots=True, repr=False)
class RefundGatewayRequest:
    order_id: str
    amount_paise: int
    idempotency_key: str

    def __post_init__(self) -> None:
        if (
            type(self.order_id) is not str
            or type(self.amount_paise) is not int
            or type(self.idempotency_key) is not str
            or not 1 <= self.amount_paise <= 10_000_000
        ):
            raise RefundGatewayError("invalid_request")


@dataclass(frozen=True, slots=True, repr=False)
class RefundGatewayResult:
    status: Literal[
        "lookup",
        "executed",
        "replayed",
        "denied",
        "conflict",
        "infrastructure_failure",
    ]
    prompt: PromptIdentity
    request_id: str | None
    trace_id: str | None
    tool_name: str | None

    def __repr__(self) -> str:
        return (
            "RefundGatewayResult("
            f"status={self.status!r}, "
            f"prompt={self.prompt.prompt_id}:{self.prompt.version}, "
            "credentials_redacted=True)"
        )


def _validated_origin(origin: str, *, allow_insecure_local: bool) -> str:
    if type(origin) is not str:
        raise RefundGatewayError("invalid_configuration")
    try:
        parsed = urlsplit(origin)
    except ValueError as error:
        raise RefundGatewayError("invalid_configuration") from error
    if (
        parsed.scheme not in {"https", "http"}
        or not parsed.netloc
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
        or parsed.path not in ("", "/")
    ):
        raise RefundGatewayError("invalid_configuration")
    is_loopback = parsed.hostname in {"127.0.0.1", "::1", "localhost"}
    if parsed.scheme != "https" and not (allow_insecure_local and is_loopback):
        raise RefundGatewayError("invalid_configuration")
    return origin.rstrip("/")


def _unique_json_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _reject_json_constant(_value: str) -> None:
    raise ValueError("non-finite JSON value")


class RefundGatewayExecutor:
    """Execute synthetic refund tool turns through the authenticated chat gateway."""

    def __init__(
        self,
        *,
        gateway_origin: str,
        credential: SecretStr,
        allow_insecure_local_origin: bool = False,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        origin = _validated_origin(
            gateway_origin,
            allow_insecure_local=allow_insecure_local_origin,
        )
        if type(allow_insecure_local_origin) is not bool:
            raise RefundGatewayError("invalid_configuration")
        if not isinstance(credential, SecretStr):
            raise RefundGatewayError("invalid_configuration")
        try:
            validate_credential(credential.get_secret_value())
        except AuthenticationError as error:
            raise RefundGatewayError("invalid_configuration") from error
        self._origin = origin
        self._credential = credential
        self._allow_insecure_local_origin = allow_insecure_local_origin
        self._transport = transport
        self._client: httpx.AsyncClient | None = None

    async def __aenter__(self) -> RefundGatewayExecutor:
        self._client = httpx.AsyncClient(
            transport=self._transport,
            follow_redirects=False,
            trust_env=False,
            timeout=httpx.Timeout(10.0, connect=2.0),
        )
        return self

    async def aclose(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def __aexit__(self, *_exc: object) -> None:
        await self.aclose()

    def __repr__(self) -> str:
        return "RefundGatewayExecutor(origin_redacted=True, credentials_redacted=True)"

    async def execute(
        self,
        *,
        team: AuthenticatedTeam,
        context: TrustedContext,
        engine: RefundExecutionEngine,
        repository: SyntheticOrderRepository,
        request: RefundGatewayRequest,
    ) -> RefundGatewayResult:
        if type(request) is not RefundGatewayRequest:
            raise RefundGatewayError("invalid_request")
        try:
            request.__post_init__()
            if type(team) is not AuthenticatedTeam or type(context) is not TrustedContext:
                raise ValueError
            team.__post_init__()
            context.__post_init__()
            if context.tenant_id.value != team.team_id:
                raise ValueError
            order_id = OrderId(request.order_id)
            order_id.__post_init__()
            amount = Money(request.amount_paise)
            amount.__post_init__()
            idempotency_key = IdempotencyKey(request.idempotency_key)
            idempotency_key.__post_init__()
        except (AttributeError, TypeError, ValueError) as error:
            raise RefundGatewayError("invalid_request") from error

        if self._client is None:
            raise RefundGatewayError("invalid_configuration")
        chat_request = ChatCompletionRequest.model_validate(
            {
                "model": "auto",
                "messages": [
                    {
                        "role": "user",
                        "content": (
                            f"Check refund order={request.order_id} "
                            f"amount_paise={request.amount_paise}"
                        ),
                    },
                ],
                "tools": list(REFUND_TOOLS),
                "tool_choice": "required",
                "max_completion_tokens": 256,
            }
        )
        try:
            response = await self._client.post(
                f"{self._origin}/v1/chat/completions",
                headers={"Authorization": (f"Bearer {self._credential.get_secret_value()}")},
                json=chat_request.model_dump(
                    mode="json",
                    by_alias=True,
                    exclude_unset=True,
                ),
            )
        except httpx.TimeoutException as error:
            raise RefundGatewayError("timeout") from error
        except httpx.TransportError as error:
            raise RefundGatewayError("provider_failure") from error

        if response.status_code not in (200,):
            if response.status_code in (429, 502, 503, 504):
                raise RefundGatewayError("provider_failure")
            raise RefundGatewayError("invalid_request")

        if response.headers.get("x-tomato-team-id") != team.team_id:
            raise RefundGatewayError("tenant_mismatch")

        try:
            if len(response.content) > 64 * 1024:
                raise RefundGatewayError("invalid_tool")
            body = json.loads(
                response.content,
                object_pairs_hook=_unique_json_object,
                parse_constant=_reject_json_constant,
            )
            choices = body["choices"]
            if type(choices) is not list or len(choices) != 1:
                raise RefundGatewayError("invalid_tool")
            message = choices[0]["message"]
            tool_calls = message.get("tool_calls")
            if type(tool_calls) is not list or len(tool_calls) != 1:
                raise RefundGatewayError("invalid_tool")
            call = tool_calls[0]
            tool_name = call["function"]["name"]
            arguments = json.loads(
                call["function"]["arguments"],
                object_pairs_hook=_unique_json_object,
                parse_constant=_reject_json_constant,
            )
        except (KeyError, TypeError, ValueError, json.JSONDecodeError) as error:
            raise RefundGatewayError("invalid_tool") from error

        prompt_id = response.headers.get("x-prompt-id")
        prompt_version = response.headers.get("x-prompt-version")
        if (prompt_id, prompt_version) != (REFUND_PROMPT.prompt_id, REFUND_PROMPT.version):
            raise RefundGatewayError("prompt_mismatch")

        if tool_name == "lookup_order":
            if arguments != {"order_id": request.order_id}:
                raise RefundGatewayError("invalid_tool")
            result = lookup_order_tool(context, arguments, repository)
            status = "lookup" if result.status.value == "success" else "denied"
        elif tool_name == "check_refund_eligibility":
            if arguments != {
                "order_id": request.order_id,
                "amount_paise": request.amount_paise,
                "idempotency_key": request.idempotency_key,
            }:
                raise RefundGatewayError("invalid_tool")
            result = check_refund_eligibility_tool(context, arguments, repository)
            if result.status.value == "success":
                refund_request = RefundRequest(
                    context.tenant_id,
                    context.customer_id,
                    order_id,
                    amount,
                    idempotency_key,
                )
                execution = engine.execute(context, refund_request)
                status = execution.status.value
            else:
                status = "denied"
        else:
            raise RefundGatewayError("invalid_tool")

        request_id = response.headers.get("x-request-id")
        trace_id = response.headers.get("x-trace-id")
        if (
            type(request_id) is not str
            or not 1 <= len(request_id) <= 128
            or type(trace_id) is not str
            or not 1 <= len(trace_id) <= 128
        ):
            raise RefundGatewayError("invalid_request")
        return RefundGatewayResult(
            status=status,
            prompt=PromptIdentity(prompt_id, prompt_version),
            request_id=request_id,
            trace_id=trace_id,
            tool_name=tool_name,
        )
