"""Bootstrap configuration. Secrets stay wrapped in SecretStr."""

from functools import lru_cache

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore", hide_input_in_errors=True
    )

    app_env: str = "development"
    database_url: SecretStr | None = None
    redis_url: SecretStr | None = None
    enable_redis_foundation: bool = False
    redis_connect_timeout_seconds: str = "2"
    redis_operation_timeout_seconds: str = "2"
    redis_max_connections: str = "16"
    redis_accounting_namespace: str = "tomato:m3:v1"
    enable_accounting_enforcement: bool = False
    gemini_api_key: SecretStr | None = None
    gemini_model: str | None = None
    gemini_model_capabilities_json: str | None = None
    groq_api_key: SecretStr | None = None
    groq_model: str | None = None
    groq_model_capabilities_json: str | None = None
    admin_api_key: SecretStr | None = None
    api_key_pepper: SecretStr | None = None
    enable_eval_hooks: bool = False
    eval_default_provider: str | None = None
    eval_default_model: str | None = None
    evaluation_database_path: str = "evaluation.sqlite3"
    trace_database_path: str | None = None
    control_plane_config_file: str | None = None
    prompt_registry_file: str | None = None
    evaluator_team_id: str | None = None
    evaluator_api_key: SecretStr | None = None
    deterministic_provider_mode: bool = False
    deterministic_provider_failures: str | None = None
    routing_config_file: str | None = None
    embedding_model: str | None = None


@lru_cache
def get_settings() -> Settings:
    return Settings()
