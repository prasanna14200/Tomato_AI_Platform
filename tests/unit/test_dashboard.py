"""The static console must share the API origin without changing API routes."""

from fastapi.testclient import TestClient

from services.gateway import main as gateway_main
from services.gateway.main import app
from shared.config import Settings


def test_dashboard_assets_and_gateway_routes():
    client = TestClient(app)
    page = client.get("/dashboard/")
    assert page.status_code == 200
    assert "Gateway playground" in page.text
    script = client.get("/dashboard/app.js")
    assert script.status_code == 200
    assert "/v1/chat/completions" in script.text
    assert "localStorage" not in script.text
    assert "sessionStorage" not in script.text
    assert client.get("/health/ready").json() == {"status": "ready", "scope": "bootstrap"}
    assert client.get("/api/eval/providers").status_code == 404


def test_dashboard_mounts_from_working_directory_when_package_is_installed(monkeypatch, tmp_path):
    installed_path = tmp_path / "site-packages" / "services" / "gateway" / "main.py"
    monkeypatch.setattr(gateway_main, "__file__", str(installed_path))
    client = TestClient(gateway_main.create_app(settings=Settings(_env_file=None)))
    assert client.get("/dashboard/").status_code == 200
