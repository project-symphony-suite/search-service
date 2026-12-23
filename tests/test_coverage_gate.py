"""Exercise the same stdin boundary used by make test."""

import json
import subprocess
import sys

import pytest


@pytest.mark.parametrize(
    "lines,branches,passes", [(95, 96, False), (96, 95, False), (96, 96, True)]
)
def test_coverage_requires_both_metrics_above_95(lines: int, branches: int, passes: bool) -> None:
    totals = {
        "covered_lines": lines,
        "num_statements": 100,
        "covered_branches": branches,
        "num_branches": 100,
    }
    result = subprocess.run(
        [sys.executable, "scripts/coverage_gate.py"],
        input=json.dumps({"totals": totals}),
        text=True,
        capture_output=True,
        check=False,
    )
    assert (result.returncode == 0) is passes, result.stderr
    if not passes:
        assert "must exceed 95%" in result.stderr
