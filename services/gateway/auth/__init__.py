"""Internal team-key authentication contracts and implementation."""

from .errors import AuthenticationError, AuthenticationUnavailableError, DuplicateRecordError
from .keys import CredentialHasher, generate_credential, validate_credential
from .models import APIKeyRecord, AuthenticatedTeam, IssuedAPIKey, Team
from .repository import AuthRepository, InMemoryAuthRepository
from .service import AuthService

__all__ = [
    "APIKeyRecord",
    "AuthRepository",
    "AuthService",
    "AuthenticatedTeam",
    "AuthenticationError",
    "AuthenticationUnavailableError",
    "CredentialHasher",
    "DuplicateRecordError",
    "InMemoryAuthRepository",
    "IssuedAPIKey",
    "Team",
    "generate_credential",
    "validate_credential",
]
