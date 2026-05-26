"""Smoke tests over the Step Function JSON definitions: each file must
parse, and the top-level structure must be a valid Step Function spec."""

import json
from pathlib import Path

import pytest

STEPFUNCTION_DIR = Path(__file__).resolve().parents[2] / "step-functions"


@pytest.mark.parametrize("path", sorted(STEPFUNCTION_DIR.glob("*.json")))
def test_step_function_parses_and_has_expected_keys(path: Path):
    data = json.loads(path.read_text())
    assert "StartAt" in data, f"{path.name} missing StartAt"
    assert "States" in data, f"{path.name} missing States"
    assert data["StartAt"] in data["States"], f"{path.name} StartAt references unknown state"
    for state_name, state in data["States"].items():
        assert "Type" in state, f"{path.name}: state {state_name} missing Type"
