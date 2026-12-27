import json

import pytest

from services.control_plane.contracts import ControlPlaneSnapshot, PromptBinding, TeamConfigRecord
from services.control_plane.errors import ControlPlaneError
from services.control_plane.prompt_loader import load_prompt_registry_file
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.guardrails.cache_identity import PromptIdentity


def _snapshot() -> ControlPlaneSnapshot:
    identity = PromptIdentity("dashboard-assistant", "v1")
    team = TeamConfigRecord(
        team_id="team_a",
        name="Team A",
        active=True,
        version="team-v1",
        prompt_binding=PromptBinding(identity, owner_team_id="team_a"),
    )
    return ControlPlaneSnapshot.from_records(version="snapshot-v1", teams=[team], providers=[])


def _write_prompts(path, *, owner_team_id="team_a") -> None:
    path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "prompts": [
                    {
                        "prompt_id": "dashboard-assistant",
                        "version": "v1",
                        "content": "Private system prompt.",
                        "owner_team_id": owner_team_id,
                        "metadata": {"purpose": "dashboard"},
                    }
                ],
            }
        ),
        encoding="utf-8",
    )


def test_prompt_loader_registers_bound_private_prompt(tmp_path):
    path = tmp_path / "prompts.json"
    _write_prompts(path)

    registry = load_prompt_registry_file(path, snapshot=_snapshot())
    result = registry.resolve_binding(
        PromptBinding(PromptIdentity("dashboard-assistant", "v1"), "team_a"),
        AuthenticatedTeam("team_a", "Team A", "key_a"),
    )

    assert result.content == "Private system prompt."
    assert result.metadata["purpose"] == "dashboard"


@pytest.mark.parametrize("owner", ["team_b", None])
def test_prompt_loader_rejects_missing_or_cross_team_binding(tmp_path, owner):
    path = tmp_path / "prompts.json"
    _write_prompts(path, owner_team_id=owner)

    with pytest.raises(ControlPlaneError):
        load_prompt_registry_file(path, snapshot=_snapshot())
