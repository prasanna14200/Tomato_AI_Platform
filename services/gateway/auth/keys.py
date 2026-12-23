"""Team-key generation, format validation, and keyed one-way digests."""

import hashlib
import hmac
import re
import secrets

from pydantic import SecretStr

from .errors import AuthenticationError, AuthenticationUnavailableError

PREFIX = "tomato_"
MAX_CREDENTIAL_LENGTH = 50
_CREDENTIAL = re.compile(r"tomato_[A-Za-z0-9_-]{43}\Z")


def generate_credential() -> SecretStr:
    """Use 32 random bytes, encoded as 43 URL-safe characters plus a prefix."""
    return SecretStr(PREFIX + secrets.token_urlsafe(32))


def validate_credential(credential: str) -> None:
    if (
        not isinstance(credential, str)
        or len(credential) != MAX_CREDENTIAL_LENGTH
        or not _CREDENTIAL.fullmatch(credential)
    ):
        raise AuthenticationError


class CredentialHasher:
    """HMAC-SHA256 using a configured server-side pepper; never logs its material."""

    def __init__(self, pepper: SecretStr | None) -> None:
        if not isinstance(pepper, SecretStr):
            raise AuthenticationUnavailableError
        material = pepper.get_secret_value().encode("utf-8")
        if len(material) < 32:
            raise AuthenticationUnavailableError
        self._pepper = material

    def digest(self, credential: str) -> str:
        validate_credential(credential)
        return hmac.new(self._pepper, credential.encode("ascii"), hashlib.sha256).hexdigest()
