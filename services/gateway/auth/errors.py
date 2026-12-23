"""Fixed-message authentication failures; no credential-derived diagnostics."""


class AuthenticationError(Exception):
    def __init__(self) -> None:
        super().__init__("Invalid API key.")


class AuthenticationUnavailableError(Exception):
    def __init__(self) -> None:
        super().__init__("Authentication service unavailable.")


class DuplicateRecordError(Exception):
    def __init__(self) -> None:
        super().__init__("Authentication record already exists.")
