"""Deployment preflight rejects unusable profiles without exposing secret values."""

import json
from pathlib import Path

from scripts.validate_release_env import validate_release_env

CAPABILITIES = {
    "text_chat": True,
    "streaming": True,
    "function_tools": False,
    "streamed_tool_calls": False,
    "json_object_output": False,
    "json_schema_output": False,
    "token_usage_reporting": True,
    "streaming_usage_reporting": False,
}


def test_missing_file_fails_safely(tmp_path):
    assert validate_release_env(tmp_path / ".env") == ["Missing private .env file."]


def test_missing_pepper_or_provider_fails_without_secret_echo(tmp_path):
    path = tmp_path / ".env"
    path.write_text("API_KEY_PEPPER=short\nGEMINI_API_KEY=secret-marker\n", encoding="utf-8")
    errors = validate_release_env(path)
    assert any("API_KEY_PEPPER" in error for error in errors)
    assert any("GEMINI_MODEL" in error for error in errors)
    assert "secret-marker" not in repr(errors)


def test_complete_provider_passes_release_profile(tmp_path):
    path = tmp_path / ".env"
    path.write_text(
        "API_KEY_PEPPER="
        + "p" * 32
        + "\n"
        + "GEMINI_API_KEY=secret-marker\nGEMINI_MODEL=test-model\n"
        + "GEMINI_MODEL_CAPABILITIES_JSON="
        + json.dumps(CAPABILITIES)
        + "\n",
        encoding="utf-8",
    )
    assert validate_release_env(path) == []
    errors = validate_release_env(path, evaluation=True)
    assert any("EVAL_DEFAULT_PROVIDER" in error for error in errors)
    assert any("routing-config.local.json" in error for error in errors)
    assert any("ADMIN_API_KEY" in error for error in errors)
    assert any("ENABLE_ACCOUNTING_ENFORCEMENT" in error for error in errors)


def test_invalid_capabilities_do_not_count_as_configured(tmp_path):
    path = tmp_path / ".env"
    path.write_text(
        "API_KEY_PEPPER=" + "p" * 32 + "\n"
        "GEMINI_API_KEY=secret-marker\nGEMINI_MODEL=test-model\n"
        'GEMINI_MODEL_CAPABILITIES_JSON={"text_chat": true}\n',
        encoding="utf-8",
    )
    errors = validate_release_env(path)
    assert any("CAPABILITIES" in error for error in errors)
    assert any("at least one complete" in error for error in errors)


def test_evaluation_profile_accepts_matching_policy_and_target(tmp_path):
    path = tmp_path / ".env"
    path.write_text(
        "API_KEY_PEPPER="
        + "p" * 32
        + "\nGEMINI_API_KEY=secret-marker\nGEMINI_MODEL=test-model\n"
        + "GEMINI_MODEL_CAPABILITIES_JSON="
        + json.dumps(CAPABILITIES)
        + "\nEVAL_DEFAULT_PROVIDER=gemini\nEVAL_DEFAULT_MODEL=test-model\n"
        + "ADMIN_API_KEY=synthetic-admin-marker\nENABLE_ACCOUNTING_ENFORCEMENT=true\n",
        encoding="utf-8",
    )
    example = json.loads(
        (Path(__file__).resolve().parents[2] / "docs/routing-config.example.json").read_text(
            encoding="utf-8"
        )
    )
    example["evaluation_policy"]["allowed_providers"] = ["gemini"]
    example["profiles"] = [example["profiles"][0]]
    example["profiles"][0]["model"] = "test-model"
    example["profiles"][0]["input_inr_per_million_tokens"] = "1"
    example["profiles"][0]["output_inr_per_million_tokens"] = "1"
    example["profiles"][0]["metadata_provenance"] = "synthetic-validator-test"
    (tmp_path / "routing-config.local.json").write_text(json.dumps(example), encoding="utf-8")
    assert validate_release_env(path, evaluation=True) == []
