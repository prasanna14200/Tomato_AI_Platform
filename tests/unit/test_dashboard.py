"""The static console must share the API origin without changing API routes."""

import json
import re

from fastapi.testclient import TestClient

from services.evaluation.datasets import load_dataset_bytes
from services.gateway import main as gateway_main
from services.gateway.api.eval_hooks import EvaluationRunRequest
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


def test_dashboard_evaluation_actions_match_enabled_gateway_routes():
    evaluation_app = gateway_main.create_app(
        settings=Settings(_env_file=None, enable_eval_hooks=True)
    )
    registered = {
        (method.upper(), path)
        for path, operations in evaluation_app.openapi()["paths"].items()
        for method in operations
    }
    assert {
        ("GET", "/api/eval/providers"),
        ("POST", "/api/eval/runs"),
        ("GET", "/api/eval/runs/{run_id}"),
        ("POST", "/api/eval/runs/{run_id}/cancel"),
    } <= registered


def test_dashboard_dataset_placeholder_matches_evaluation_request_contract():
    client = TestClient(app)
    page = client.get("/dashboard/").text
    placeholder_match = re.search(
        r"<textarea id=\"evaluation-dataset\"[^>]*placeholder='([^']*)'",
        page,
    )
    assert placeholder_match is not None
    dataset = json.loads(placeholder_match.group(1))
    load_dataset_bytes(json.dumps(dataset).encode("utf-8"))
    payload = EvaluationRunRequest.model_validate(
        {"dataset": dataset, "concurrency": 1, "cache_mode": "unknown"}
    )
    assert payload.dataset == dataset
