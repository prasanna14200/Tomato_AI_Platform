"""Trusted Lua script descriptors; script execution lives in the client foundation."""

import hashlib
import re
from collections.abc import Callable
from dataclasses import dataclass, field

_NAME = re.compile(r"[a-z][a-z0-9_]{0,63}\Z")


@dataclass(frozen=True, slots=True)
class TrustedScript:
    name: str
    source: str = field(repr=False)
    validate_response: Callable[[object], object] = field(repr=False)
    max_argument_bytes: int = 4096
    max_arguments_bytes: int = 131072

    def __post_init__(self) -> None:
        try:
            source_size = len(self.source.encode("utf-8")) if type(self.source) is str else 0
        except UnicodeEncodeError:
            source_size = 0
        if (
            type(self.name) is not str
            or not _NAME.fullmatch(self.name)
            or not 1 <= source_size <= 16384
            or not callable(self.validate_response)
            or type(self.max_argument_bytes) is not int
            or not 1 <= self.max_argument_bytes <= 65536
            or type(self.max_arguments_bytes) is not int
            or not self.max_argument_bytes <= self.max_arguments_bytes <= 131072
        ):
            raise ValueError("invalid trusted Redis script")

    @property
    def sha1(self) -> str:
        return hashlib.sha1(self.source.encode("utf-8"), usedforsecurity=False).hexdigest()
