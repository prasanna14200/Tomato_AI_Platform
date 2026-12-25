"""Fixed, secret-safe Redis infrastructure failures."""


class RedisInfrastructureError(RuntimeError):
    """Base class for infrastructure failures; never wraps raw diagnostics."""


class RedisConfigurationError(RedisInfrastructureError):
    def __init__(self) -> None:
        super().__init__("Redis infrastructure configuration unavailable.")


class RedisConnectivityError(RedisInfrastructureError):
    def __init__(self) -> None:
        super().__init__("Redis infrastructure connection unavailable.")


class RedisOperationTimeout(RedisInfrastructureError):
    def __init__(self) -> None:
        super().__init__("Redis infrastructure operation timed out.")


class RedisInvalidResponse(RedisInfrastructureError):
    def __init__(self) -> None:
        super().__init__("Redis infrastructure response invalid.")


class RedisAtomicConflict(RedisInfrastructureError):
    def __init__(self) -> None:
        super().__init__("Redis atomic operation conflicted.")
