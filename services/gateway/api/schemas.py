"""A strict, documented subset of OpenAI Chat Completions wire schemas.

Unknown fields are rejected. These models validate transport shape, not whether a
selected model or provider can perform the requested capability.
"""

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator


class WireModel(BaseModel):
    """Shared policy: reject unsupported fields and malformed scalar coercions."""

    model_config = ConfigDict(extra="forbid", strict=True)


class FunctionDefinition(WireModel):
    name: str = Field(min_length=1)
    description: str | None = None
    parameters: dict[str, Any] | None = None


class ToolDefinition(WireModel):
    type: Literal["function"]
    function: FunctionDefinition


class FunctionCall(WireModel):
    name: str = Field(min_length=1)
    arguments: str


class ToolCall(WireModel):
    id: str = Field(min_length=1)
    type: Literal["function"]
    function: FunctionCall


class ChatMessage(WireModel):
    role: Literal["system", "user", "assistant", "tool"]
    content: str | None = None
    tool_calls: list[ToolCall] | None = None
    tool_call_id: str | None = None

    @model_validator(mode="after")
    def validate_role_fields(self) -> "ChatMessage":
        if self.role in ("system", "user"):
            if self.content is None or self.tool_calls is not None or self.tool_call_id is not None:
                raise ValueError("system and user messages require text content only")
        elif self.role == "assistant":
            if self.tool_call_id is not None or (self.content is None and not self.tool_calls):
                raise ValueError("assistant messages require content or tool calls")
        elif self.content is None or not self.tool_call_id or self.tool_calls is not None:
            raise ValueError("tool messages require text content and tool_call_id")
        return self


class NamedFunctionChoice(WireModel):
    name: str = Field(min_length=1)


class NamedToolChoice(WireModel):
    type: Literal["function"]
    function: NamedFunctionChoice


class StreamOptions(WireModel):
    include_usage: bool


class TextResponseFormat(WireModel):
    type: Literal["text"]


class JSONObjectResponseFormat(WireModel):
    type: Literal["json_object"]


class JSONSchemaDefinition(WireModel):
    name: str = Field(min_length=1)
    schema_: dict[str, Any] = Field(alias="schema", min_length=1)
    strict: bool | None = None


class JSONSchemaResponseFormat(WireModel):
    type: Literal["json_schema"]
    json_schema: JSONSchemaDefinition


ResponseFormat = TextResponseFormat | JSONObjectResponseFormat | JSONSchemaResponseFormat
ToolChoice = Literal["auto", "none", "required"] | NamedToolChoice


class ChatCompletionRequest(WireModel):
    model: str = Field(min_length=1)
    messages: list[ChatMessage] = Field(min_length=1)
    temperature: float | None = Field(default=None, ge=0, le=2, allow_inf_nan=False)
    top_p: float | None = Field(default=None, ge=0, le=1, allow_inf_nan=False)
    max_tokens: int | None = Field(default=None, gt=0)
    max_completion_tokens: int | None = Field(default=None, gt=0)
    stream: bool = False
    stream_options: StreamOptions | None = None
    tools: list[ToolDefinition] | None = None
    tool_choice: ToolChoice | None = None
    response_format: ResponseFormat | None = Field(default=None, discriminator="type")

    @model_validator(mode="after")
    def validate_request(self) -> "ChatCompletionRequest":
        if not self.model.strip():
            raise ValueError("model must not be blank")
        if self.max_tokens is not None and self.max_completion_tokens is not None:
            raise ValueError("provide only one token limit field")
        if self.stream_options is not None and not self.stream:
            raise ValueError("stream_options requires stream=true")
        names = [tool.function.name for tool in self.tools or []]
        if len(names) != len(set(names)):
            raise ValueError("duplicate tool names")
        if isinstance(self.tool_choice, NamedToolChoice):
            if self.tool_choice.function.name not in names:
                raise ValueError("selected tool is not declared")
        elif self.tool_choice == "required" and not names:
            raise ValueError("tool_choice=required requires tools")
        return self


class TokenUsage(WireModel):
    prompt_tokens: int = Field(ge=0)
    completion_tokens: int = Field(ge=0)
    total_tokens: int = Field(ge=0)


class AssistantResponseMessage(WireModel):
    role: Literal["assistant"]
    content: str | None = None
    tool_calls: list[ToolCall] | None = None

    @model_validator(mode="after")
    def validate_content(self) -> "AssistantResponseMessage":
        if self.content is None and not self.tool_calls:
            raise ValueError("assistant response requires content or tool calls")
        return self


class ChatChoice(WireModel):
    index: int = Field(ge=0)
    message: AssistantResponseMessage
    finish_reason: str | None = None


class ChatCompletionResponse(WireModel):
    id: str = Field(min_length=1)
    object: Literal["chat.completion"]
    created: int = Field(ge=0)
    model: str = Field(min_length=1)
    choices: list[ChatChoice] = Field(min_length=1)
    usage: TokenUsage | None = None


class FunctionCallDelta(WireModel):
    name: str | None = None
    arguments: str | None = None


class ToolCallDelta(WireModel):
    index: int = Field(ge=0)
    id: str | None = None
    type: Literal["function"] | None = None
    function: FunctionCallDelta | None = None


class ChatDelta(WireModel):
    role: Literal["assistant"] | None = None
    content: str | None = None
    tool_calls: list[ToolCallDelta] | None = None


class ChatChunkChoice(WireModel):
    index: int = Field(ge=0)
    delta: ChatDelta
    finish_reason: str | None = None


class ChatCompletionChunk(WireModel):
    id: str = Field(min_length=1)
    object: Literal["chat.completion.chunk"]
    created: int = Field(ge=0)
    model: str = Field(min_length=1)
    choices: list[ChatChunkChoice]
    usage: TokenUsage | None = None

    @model_validator(mode="after")
    def validate_usage_only(self) -> "ChatCompletionChunk":
        if not self.choices and self.usage is None:
            raise ValueError("empty choices require usage")
        return self


class ErrorDetail(WireModel):
    message: str
    type: str
    param: str | None = None
    code: str | int | None = None


class ErrorResponse(WireModel):
    error: ErrorDetail
