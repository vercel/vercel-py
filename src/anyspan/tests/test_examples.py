"""The examples that need no extra package run and exit 0."""

import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.examples

EXAMPLES = Path(__file__).parent.parent / "examples"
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
        [sys.executable, str(EXAMPLES / name)],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, result.stderr
