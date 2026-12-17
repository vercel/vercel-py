"""The examples that need no extra package run and exit 0."""

import re
import shlex
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.examples

PACKAGE_DIR = Path(__file__).parent.parent
REPO_ROOT = PACKAGE_DIR.parent.parent
EXAMPLES = PACKAGE_DIR / "examples"
NO_EXTRAS = [
    "01_async_basics.py",
    "02_blocking_basics.py",
    "03_typed_span_data.py",
    "05_class_adapter_jsonl.py",
    "06_otel.py",
    "10_queue_trace_handoff.py",
    "11_blocking_thread_pool.py",
    "12_testing_spans.py",
    "13_slow_backends.py",
    "14_async_adapter.py",
]


@pytest.mark.parametrize("name", NO_EXTRAS)
def test_example_runs(name: str) -> None:
    result = subprocess.run(
        [sys.executable, f"examples/{name}"],
        cwd=PACKAGE_DIR,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_readme_commands_match_examples() -> None:
    readme = (EXAMPLES / "README.md").read_text(encoding="utf-8")
    m_dir = re.search(
        r"Run these commands from (?:`([^`]+)`|(the repository root))\.",
        readme,
    )
    assert m_dir is not None, "README must state the directory to run from"
    run_dir = REPO_ROOT if m_dir.group(2) else REPO_ROOT / m_dir.group(1)

    commands: dict[str, str] = {}
    for line in readme.splitlines():
        m = re.match(
            r"^\|\s*\[([^\]]+\.py)\]\([^)]+\)\s*\|[^|]+\|[^|]+\|\s*`([^`]+)`\s*\|",
            line,
        )
        if m:
            commands[m.group(1)] = m.group(2)

    expected = sorted(p.name for p in EXAMPLES.glob("*.py"))
    assert sorted(commands) == expected

    for name, cmd in commands.items():
        script_arg = shlex.split(cmd)[-1]
        assert (run_dir / script_arg).resolve() == (EXAMPLES / name).resolve()
        header = (EXAMPLES / name).read_text(encoding="utf-8").splitlines()[:10]
        run_lines = [
            line.split("Run:", 1)[1].strip()
            for line in header
            if "Run:" in line
        ]
        assert run_lines == [cmd]
