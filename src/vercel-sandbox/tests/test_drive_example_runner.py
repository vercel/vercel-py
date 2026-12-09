"""Keep the feature-flagged Drive example opt-in for the live example runner."""

from pathlib import Path

import pytest
from live import test_examples as runner


def test_drive_pipeline_live_requires_explicit_opt_in(monkeypatch: pytest.MonkeyPatch) -> None:
    launched: list[Path] = []
    monkeypatch.setattr(runner, "_run_example", launched.append)
    monkeypatch.delenv("VERCEL_DRIVE_FS_LIVE", raising=False)
    drive_example = Path("sandbox_11_drive_pipeline.py")
    with pytest.raises(pytest.skip.Exception, match="VERCEL_DRIVE_FS_LIVE"):
        runner.test_example(drive_example)
    assert not launched

    # Other Sandbox examples remain available without the Drive filesystem opt-in.
    sandbox_example = Path("sandbox_02_sync_script_runner.py")
    runner.test_example(sandbox_example)
    assert launched == [sandbox_example]

    monkeypatch.setenv("VERCEL_DRIVE_FS_LIVE", "1")
    runner.test_example(drive_example)
    assert launched == [sandbox_example, drive_example]
