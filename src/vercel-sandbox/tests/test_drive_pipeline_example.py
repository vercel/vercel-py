"""Exercise the standalone Drive pipeline without credentials or remote calls."""

import asyncio
import importlib.util
import subprocess
import sys
from contextlib import asynccontextmanager
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID

import httpx2 as httpx
import pytest

from vercel import drives, sandbox

EXAMPLE = Path(__file__).parents[1] / "examples" / "sandbox_11_drive_pipeline.py"


def fs_error(code: str) -> drives.DriveFsError:
    return drives.DriveFsError(httpx.Response(404, json={"error": {"code": code}}))


def sandbox_error(status: int) -> sandbox.SandboxApiError:
    return sandbox.SandboxApiError(httpx.Response(status), "sandbox failed")


@pytest.fixture
def example(monkeypatch: pytest.MonkeyPatch, mock_env_clear: None):
    spec = importlib.util.spec_from_file_location("drive_pipeline_example", EXAMPLE)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    uuids = iter(UUID(int=value) for value in (1, 2, 3))
    monkeypatch.setattr(module, "uuid4", lambda: next(uuids))
    return module


class Harness:
    def __init__(self, example, monkeypatch: pytest.MonkeyPatch):
        self.example = example
        self.events: list[Any] = []
        self.created = True
        self.input = ""
        self.script = None
        self.output = None
        self.read_results: list[Any] = []
        self.seed_error: Exception | None = None
        self.command_error: Exception | None = None
        self.enter_error: Exception | None = None
        self.exit_error: Exception | None = None
        self.recovery_error: Exception | None = None
        self.get_drive_error: Exception | None = None
        self.delete_error: Exception | None = None
        self.replacement = False
        self.owner = UUID(int=3).hex
        self.box: Any = SimpleNamespace(
            fs=SimpleNamespace(
                read_text=AsyncMock(side_effect=self.sandbox_read),
                write_text=AsyncMock(side_effect=self.sandbox_write),
            ),
            run_command=AsyncMock(side_effect=self.command),
            stop=AsyncMock(side_effect=self.stop),
            destroy=AsyncMock(side_effect=self.destroy),
            tags={"pipeline-owner": self.owner},
        )
        self.drive = SimpleNamespace(
            name=f"pipeline-drive-{UUID(int=1).hex}",
            id="drive-id",
            region="iad1",
            fs=self.fs,
            delete=AsyncMock(side_effect=self.delete),
        )
        monkeypatch.setattr(
            example.drives, "get_or_create_drive", AsyncMock(side_effect=self.create)
        )
        monkeypatch.setattr(example.drives, "get_drive", AsyncMock(side_effect=self.get_drive))
        monkeypatch.setattr(example.sandbox, "create_sandbox", self.create_sandbox)
        monkeypatch.setattr(example.sandbox, "get_sandbox", AsyncMock(side_effect=self.get_sandbox))
        self.sleep = AsyncMock(side_effect=self.record_sleep)
        monkeypatch.setattr(example.asyncio, "sleep", self.sleep)

    async def create(self, **kwargs):
        self.events.append(("create_drive", kwargs))
        return self.drive, self.created

    @asynccontextmanager
    async def fs(self):
        self.events.append("drive_enter")
        try:
            yield SimpleNamespace(
                open=self.drive_open,
                read_text=AsyncMock(side_effect=self.drive_read),
            )
        finally:
            self.events.append("drive_exit")

    def drive_open(self, path, mode, **kwargs):
        self.events.append(("drive_open", path, mode, kwargs))
        return self.drive_file_context()

    @asynccontextmanager
    async def drive_file_context(self):
        self.events.append("drive_file_enter")
        try:
            yield SimpleNamespace(write=AsyncMock(side_effect=self.drive_write))
        finally:
            self.events.append("drive_file_exit")

    async def drive_write(self, content):
        self.events.append(("drive_write", content))
        if self.seed_error:
            raise self.seed_error
        self.input += content

    async def drive_read(self, path):
        self.events.append(("drive_read", path))
        if self.read_results:
            result = self.read_results.pop(0)
            if isinstance(result, BaseException):
                raise result
            return result
        return self.output

    def create_sandbox(self, **kwargs):
        self.events.append(("create_sandbox", kwargs))
        return self.box_context()

    @asynccontextmanager
    async def box_context(self):
        self.events.append("sandbox_enter")
        if self.enter_error:
            raise self.enter_error
        try:
            yield self.box
        finally:
            self.events.append("sandbox_exit")
            if self.exit_error:
                raise self.exit_error

    async def sandbox_read(self, path):
        self.events.append(("sandbox_read", path))
        return self.input if path == "/data/orders.csv" else self.output

    async def sandbox_write(self, path, content):
        self.events.append(("sandbox_write", path, content))
        self.script = content

    async def command(self, *args, **kwargs):
        self.events.append(("command", args, kwargs))
        if self.command_error:
            raise self.command_error
        self.output = self.example.EXPECTED

    async def get_sandbox(self, **kwargs):
        self.events.append(("get_sandbox", kwargs))
        if self.recovery_error:
            raise self.recovery_error
        return self.box

    async def stop(self):
        self.events.append("stop")

    async def destroy(self):
        self.events.append("destroy")

    async def get_drive(self, **kwargs):
        self.events.append(("get_drive", kwargs))
        if self.get_drive_error:
            raise self.get_drive_error
        return SimpleNamespace(id="replacement" if self.replacement else self.drive.id)

    async def delete(self):
        self.events.append("delete_drive")
        if self.delete_error:
            raise self.delete_error

    async def record_sleep(self, seconds):
        self.events.append(("sleep", seconds))


@pytest.fixture
def harness(example, monkeypatch: pytest.MonkeyPatch) -> Harness:
    return Harness(example, monkeypatch)


@pytest.mark.asyncio
async def test_pipeline_api_calls_and_order(example, harness: Harness, capsys):
    await example.run_pipeline()
    assert harness.events == [
        ("create_drive", {"name": harness.drive.name, "region": "iad1", "max_size_bytes": 1024**3}),
        "drive_enter",
        ("drive_open", "orders.csv", "w", {"encoding": "utf-8"}),
        "drive_file_enter",
        ("drive_write", example.INPUT_HEADER),
        ("drive_write", example.INPUT_ROWS),
        "drive_file_exit",
        "drive_exit",
        (
            "create_sandbox",
            {
                "name": f"pipeline-box-{UUID(int=2).hex}",
                "region": "iad1",
                "mounts": {"/data": harness.drive},
                "execution_time_limit": timedelta(minutes=2),
                "tags": {"pipeline-owner": harness.owner},
            },
        ),
        "sandbox_enter",
        ("sandbox_read", "/data/orders.csv"),
        ("sandbox_write", "/vercel/sandbox/process_orders.py", example.SCRIPT),
        (
            "command",
            (
                "python",
                ["/vercel/sandbox/process_orders.py", "/data/orders.csv", "/data/result.json"],
            ),
            {"check": True},
        ),
        ("sandbox_read", "/data/result.json"),
        "sandbox_exit",
        "drive_enter",
        ("drive_read", "result.json"),
        "drive_exit",
        ("get_drive", {"name_or_id": harness.drive.name}),
        "delete_drive",
    ]
    assert capsys.readouterr().out == f"Order summary: {example.EXPECTED.strip()}\n"


def test_processor_independently_processes_csv(example, tmp_path: Path):
    script = tmp_path / "process.py"
    source = tmp_path / "orders.csv"
    result = tmp_path / "result.json"
    script.write_text(example.SCRIPT)
    source.write_text(example.INPUT)
    subprocess.run([sys.executable, str(script), str(source), str(result)], check=True)
    assert result.read_text() == example.EXPECTED
    source.write_text("sku,quantity,unit_price_cents\nthing,2,7\nother,1,9\n")
    subprocess.run([sys.executable, str(script), str(source), str(result)], check=True)
    assert result.read_text() == '{"items": 3, "revenue_cents": 23}\n'


@pytest.mark.asyncio
async def test_poll_retries_enoent_after_sandbox_exit(example, harness: Harness):
    harness.read_results = [fs_error("ENOENT"), fs_error("ENOENT"), example.EXPECTED]
    await example.run_pipeline()
    assert harness.sleep.await_count == 2
    assert harness.events.index("sandbox_exit") < harness.events.index(
        ("sleep", example.POLL_SECONDS)
    )
    assert harness.events.count(("drive_read", "result.json")) == 3
    assert harness.events[-1] == "delete_drive"


@pytest.mark.asyncio
async def test_poll_is_bounded_and_other_drive_errors_are_not_retried(example, harness: Harness):
    missing = fs_error("ENOENT")
    harness.read_results = [missing] * example.POLL_ATTEMPTS
    with pytest.raises(drives.DriveFsError) as caught:
        await example.run_pipeline()
    assert caught.value is missing
    assert harness.sleep.await_count == example.POLL_ATTEMPTS - 1
    assert harness.events[-1] == "delete_drive"


@pytest.mark.asyncio
async def test_non_enoent_error_is_not_retried(example, harness: Harness):
    failure = fs_error("EACCES")
    harness.read_results = [failure]
    with pytest.raises(drives.DriveFsError) as caught:
        await example.run_pipeline()
    assert caught.value is failure
    harness.sleep.assert_not_awaited()
    assert harness.events[-1] == "delete_drive"


@pytest.mark.asyncio
async def test_existing_drive_is_not_touched(example, harness: Harness):
    harness.created = False
    with pytest.raises(RuntimeError, match="already exists"):
        await example.run_pipeline()
    assert harness.events == [
        ("create_drive", {"name": harness.drive.name, "region": "iad1", "max_size_bytes": 1024**3})
    ]


@pytest.mark.asyncio
async def test_seed_failure_still_deletes_created_drive(example, harness: Harness):
    harness.seed_error = RuntimeError("seed failed")
    with pytest.raises(RuntimeError, match="seed failed") as caught:
        await example.run_pipeline()
    assert caught.value is harness.seed_error
    assert harness.events[-1] == "delete_drive"
    assert not any(
        isinstance(event, tuple) and event[0] == "create_sandbox" for event in harness.events
    )


@pytest.mark.asyncio
async def test_body_error_survives_sandbox_and_drive_cleanup_errors(example, harness: Harness):
    harness.command_error = ValueError("processing failed")
    harness.exit_error = RuntimeError("context cleanup failed")
    harness.delete_error = RuntimeError("deletion failed")
    with pytest.raises(ValueError, match="processing failed") as caught:
        await example.run_pipeline()
    assert caught.value is harness.command_error
    assert any("context cleanup failed" in note for note in caught.value.__notes__)
    assert any("deletion failed" in note for note in caught.value.__notes__)
    assert harness.events[-4:] == [
        "stop",
        "destroy",
        ("get_drive", {"name_or_id": harness.drive.name}),
        "delete_drive",
    ]


@pytest.mark.asyncio
async def test_uncertain_creation_recovers_only_owned_sandbox(example, harness: Harness):
    harness.enter_error = RuntimeError("uncertain creation")
    with pytest.raises(RuntimeError, match="uncertain creation") as caught:
        await example.run_pipeline()
    assert caught.value is harness.enter_error
    assert harness.events[-5:] == [
        ("get_sandbox", {"name": f"pipeline-box-{UUID(int=2).hex}"}),
        "stop",
        "destroy",
        ("get_drive", {"name_or_id": harness.drive.name}),
        "delete_drive",
    ]


@pytest.mark.asyncio
async def test_uncertain_creation_never_destroys_unowned_sandbox(example, harness: Harness):
    harness.enter_error = RuntimeError("uncertain creation")
    harness.box.tags = {"pipeline-owner": "someone-else"}
    with pytest.raises(RuntimeError, match="uncertain creation") as caught:
        await example.run_pipeline()
    assert any("ownership is unverified" in note for note in caught.value.__notes__)
    harness.box.stop.assert_not_awaited()
    harness.box.destroy.assert_not_awaited()
    harness.drive.delete.assert_not_awaited()


@pytest.mark.asyncio
async def test_uncertain_creation_lookup_failure_leaves_drive_for_reconciliation(
    example, harness: Harness
):
    harness.enter_error = RuntimeError("uncertain creation")
    harness.recovery_error = sandbox_error(404)
    with pytest.raises(RuntimeError, match="uncertain creation") as caught:
        await example.run_pipeline()
    assert any("not confirmed released" in note for note in caught.value.__notes__)
    harness.drive.delete.assert_not_awaited()


@pytest.mark.asyncio
async def test_sandbox_name_collision_is_not_touched(example, harness: Harness):
    harness.enter_error = sandbox_error(409)
    harness.box.tags = {"pipeline-owner": "someone-else"}
    with pytest.raises(sandbox.SandboxApiError) as caught:
        await example.run_pipeline()
    assert caught.value is harness.enter_error
    example.sandbox.get_sandbox.assert_awaited_once()
    harness.box.stop.assert_not_awaited()
    harness.box.destroy.assert_not_awaited()
    harness.drive.delete.assert_not_awaited()
    assert any("ownership is unverified" in note for note in caught.value.__notes__)


@pytest.mark.asyncio
async def test_conflict_after_allocation_still_recovers_owned_box(example, harness: Harness):
    harness.enter_error = sandbox_error(409)
    with pytest.raises(sandbox.SandboxApiError):
        await example.run_pipeline()
    harness.box.stop.assert_awaited_once()
    harness.box.destroy.assert_awaited_once()
    harness.drive.delete.assert_awaited_once()


@pytest.mark.asyncio
async def test_command_error_after_successful_context_exit_deletes_drive(example, harness: Harness):
    harness.command_error = ValueError("processing failed")
    with pytest.raises(ValueError) as caught:
        await example.run_pipeline()
    assert caught.value is harness.command_error
    example.sandbox.get_sandbox.assert_not_awaited()
    harness.drive.delete.assert_awaited_once()


@pytest.mark.asyncio
async def test_failed_sandbox_destroy_keeps_mounted_drive(example, harness: Harness):
    harness.enter_error = RuntimeError("uncertain creation")
    harness.box.destroy.side_effect = RuntimeError("destroy failed")
    with pytest.raises(RuntimeError, match="uncertain creation") as caught:
        await example.run_pipeline()
    assert any("destroy failed" in note for note in caught.value.__notes__)
    harness.drive.delete.assert_not_awaited()


@pytest.mark.asyncio
async def test_unexpected_reconciliation_error_does_not_mask_primary(example, harness: Harness):
    class BrokenBox:
        @property
        def tags(self):
            raise RuntimeError("cannot inspect tags")

    harness.enter_error = RuntimeError("uncertain creation")
    harness.box = BrokenBox()
    with pytest.raises(RuntimeError, match="uncertain creation") as caught:
        await example.run_pipeline()
    assert caught.value is harness.enter_error
    assert any("cannot inspect tags" in note for note in caught.value.__notes__)
    harness.drive.delete.assert_not_awaited()


@pytest.mark.asyncio
async def test_destroy_timeout_preserves_primary_and_keeps_drive(
    example, harness: Harness, monkeypatch: pytest.MonkeyPatch
):
    harness.enter_error = RuntimeError("uncertain creation")
    monkeypatch.setattr(example, "CLEANUP_TIMEOUT_SECONDS", 0.01)
    never = asyncio.Event()
    harness.box.destroy.side_effect = never.wait
    with pytest.raises(RuntimeError, match="uncertain creation") as caught:
        await example.run_pipeline()
    assert caught.value is harness.enter_error
    assert any("TimeoutError" in note for note in caught.value.__notes__)
    harness.drive.delete.assert_not_awaited()


@pytest.mark.asyncio
async def test_wrong_result_is_not_retried(example, harness: Harness):
    harness.read_results = ['{"wrong": true}']
    with pytest.raises(AssertionError):
        await example.run_pipeline()
    harness.sleep.assert_not_awaited()
    harness.drive.delete.assert_awaited_once()


@pytest.mark.asyncio
async def test_replaced_drive_is_not_deleted(example, harness: Harness):
    harness.replacement = True
    with pytest.raises(RuntimeError, match="was replaced; refusing deletion"):
        await example.run_pipeline()
    harness.drive.delete.assert_not_awaited()


@pytest.mark.asyncio
async def test_cleanup_is_shielded_from_cancellation(example, harness: Harness):
    entered = asyncio.Event()
    allow_delete = asyncio.Event()

    async def blocked_delete():
        entered.set()
        await allow_delete.wait()
        harness.events.append("delete_done")

    harness.drive.delete.side_effect = blocked_delete
    task = asyncio.create_task(example.run_pipeline())
    await entered.wait()
    task.cancel()
    allow_delete.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert harness.events[-1] == "delete_done"


@pytest.mark.asyncio
async def test_creation_error_reports_name_without_deleting_unknown_drive(
    example, harness: Harness
):
    failure = RuntimeError("creation failed")
    example.drives.get_or_create_drive.side_effect = failure
    with pytest.raises(RuntimeError, match="creation failed") as caught:
        await example.run_pipeline()
    assert caught.value is failure
    assert any(harness.drive.name in note for note in caught.value.__notes__)
    harness.drive.delete.assert_not_awaited()
    example.sandbox.get_sandbox.assert_not_awaited()


@pytest.mark.asyncio
async def test_poll_timeout_bounds_a_hung_read_and_cleans_up(
    example, harness: Harness, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setattr(example, "POLL_TIMEOUT_SECONDS", 0.01)
    never = asyncio.Event()

    async def stalled_read(path: str) -> str:
        await never.wait()
        raise AssertionError("unreachable")

    monkeypatch.setattr(harness, "drive_read", stalled_read)
    with pytest.raises(TimeoutError, match="Timed out waiting"):
        await example.run_pipeline()
    harness.drive.delete.assert_awaited_once()


def test_example_import_does_not_require_python_dotenv(monkeypatch: pytest.MonkeyPatch) -> None:
    import builtins

    original_import = builtins.__import__

    def without_dotenv(name: str, *args: Any, **kwargs: Any) -> Any:
        if name == "dotenv":
            raise ModuleNotFoundError("No module named 'dotenv'", name="dotenv")
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", without_dotenv)
    spec = importlib.util.spec_from_file_location("drive_pipeline_no_dotenv", EXAMPLE)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert callable(module.run_pipeline)


@pytest.mark.asyncio
async def test_main_works_without_optional_python_dotenv(example, monkeypatch: pytest.MonkeyPatch):
    import builtins

    original_import = builtins.__import__

    def without_dotenv(name: str, *args: Any, **kwargs: Any) -> Any:
        if name == "dotenv":
            raise ModuleNotFoundError("No module named 'dotenv'", name="dotenv")
        return original_import(name, *args, **kwargs)

    @asynccontextmanager
    async def fake_session():
        yield

    run = AsyncMock()
    monkeypatch.setattr(builtins, "__import__", without_dotenv)
    monkeypatch.setattr(example, "session", fake_session)
    monkeypatch.setattr(example, "run_pipeline", run)
    await example.main()
    run.assert_awaited_once()
