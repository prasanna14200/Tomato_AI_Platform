import importlib
import sys

import httpx
from fastapi.testclient import TestClient

from shared.config import Settings


def test_config_defaults_and_optional_credentials(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    for name in ("APP_ENV", "ENABLE_EVAL_HOOKS", "GEMINI_API_KEY", "GROQ_API_KEY"):
        monkeypatch.delenv(name, raising=False)
    settings = Settings()
    assert settings.app_env == "development"
    assert settings.enable_eval_hooks is False
    assert settings.gemini_api_key is None
    assert settings.groq_api_key is None


def test_secret_representation(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("GEMINI_API_KEY", "secret-marker-123")
    monkeypatch.setenv("DATABASE_URL", "postgresql://secret-marker-123")
    settings = Settings()
    assert "secret-marker-123" not in repr(settings)
    assert "secret-marker-123" not in str(settings)


def test_health_routes():
    from services.gateway.main import app

    client = TestClient(app)
    assert client.get("/health/live").json() == {"status": "live"}
    assert client.get("/health/ready").json() == {"status": "ready", "scope": "bootstrap"}


def test_import_does_not_call_provider(monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("network call during import")

    monkeypatch.setattr(httpx.Client, "post", forbidden)
    monkeypatch.setattr(httpx.Client, "stream", forbidden)
    sys.modules.pop("services.gateway.main", None)
    importlib.import_module("services.gateway.main")

