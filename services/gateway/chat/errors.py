"""Fixed safe chat failures independent of provider response content."""


class ChatConfigurationError(Exception):
    def __init__(self) -> None:
        super().__init__("Chat service configuration unavailable.")


class ChatRequestError(Exception):
    def __init__(self) -> None:
        super().__init__("Streaming is not available at this endpoint yet.")
