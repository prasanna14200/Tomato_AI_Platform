"""Fixed safe chat failures independent of provider response content."""


class ChatConfigurationError(Exception):
    def __init__(self) -> None:
        super().__init__("Chat service configuration unavailable.")


class ChatRequestError(Exception):
    def __init__(self) -> None:
        super().__init__("Streaming is not available at this endpoint yet.")


class GuardrailBlockedInputError(Exception):
    def __init__(self) -> None:
        super().__init__("The request was blocked by trusted guardrail policy.")


class GuardrailPolicyFailureError(Exception):
    def __init__(self) -> None:
        super().__init__("Required guardrail policy is unavailable.")


class InputPIIRejectedError(Exception):
    def __init__(self) -> None:
        super().__init__("The request was rejected because it contains protected input.")


class OutputPIIRejectedError(Exception):
    def __init__(self) -> None:
        super().__init__("The provider response was rejected by trusted output protection.")


class StreamingProtectionUnsupportedError(Exception):
    def __init__(self) -> None:
        super().__init__("Streaming is incompatible with required output protection.")
