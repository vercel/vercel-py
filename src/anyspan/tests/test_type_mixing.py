"""All nine wrong-world calls fail under strict static checking."""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path


def test_nine_world_mixups_are_type_errors() -> None:
    fixture = Path(__file__).parent / "fixtures" / "mixes.py"
    expected = {
        number
        for number, line in enumerate(fixture.read_text().splitlines(), 1)
        if "# error:" in line
    }
    result = subprocess.run(
        [sys.executable, "-m", "mypy", "--strict", str(fixture)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert len(expected) == 9
    assert result.returncode == 1, result.stdout + result.stderr
    actual = {
        int(match.group(1))
        for match in re.finditer(r"mixes\.py:(\d+): error:", result.stdout)
    }
    assert actual == expected, result.stdout + result.stderr
