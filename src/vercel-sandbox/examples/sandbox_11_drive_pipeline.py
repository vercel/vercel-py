#!/usr/bin/env python3
"""Seed a Drive directly, process its data in a Sandbox, then read it directly.

Requires Sandbox and Drive access, including the Drive filesystem feature flag
and project permissions. Direct Drive writes are limited to 3.5 MiB per file.
The data here is deliberately small and the processor needs no network access.
"""

import asyncio
from datetime import timedelta
from uuid import uuid4

from vercel import drives, sandbox
from vercel.api import session

INPUT_HEADER = "sku,quantity,unit_price_cents\n"
INPUT_ROWS = "notebook,3,500\npen,4,125\n"
INPUT = INPUT_HEADER + INPUT_ROWS
EXPECTED = '{"items": 7, "revenue_cents": 2000}\n'
SCRIPT = """\
import csv
import json
import sys
from pathlib import Path

with Path(sys.argv[1]).open(newline="", encoding="utf-8") as source:
    rows = list(csv.DictReader(source))
items = sum(int(row["quantity"]) for row in rows)
revenue = sum(int(row["quantity"]) * int(row["unit_price_cents"]) for row in rows)
Path(sys.argv[2]).write_text(
    json.dumps({"items": items, "revenue_cents": revenue}, sort_keys=True) + "\\n",
    encoding="utf-8",
)
"""
POLL_ATTEMPTS = 16
POLL_SECONDS = 5
POLL_TIMEOUT_SECONDS = 120
CLEANUP_TIMEOUT_SECONDS = 10


async def main() -> None:
    try:
        from dotenv import load_dotenv
    except ModuleNotFoundError as error:
        if error.name != "dotenv":
            raise
    else:
        load_dotenv()
    async with session():
        await run_pipeline()


async def run_pipeline() -> None:
    drive_name = f"pipeline-drive-{uuid4().hex}"
    sandbox_name = f"pipeline-box-{uuid4().hex}"
    owner = uuid4().hex
    try:
        drive, created = await drives.get_or_create_drive(
            name=drive_name, region="iad1", max_size_bytes=1024**3
        )
    except BaseException as error:
        error.add_note(f"Drive creation outcome is unknown; check {drive_name!r} before retrying")
        raise
    if not created:
        raise RuntimeError(f"Drive {drive_name!r} already exists; refusing to use it")

    box: sandbox.Sandbox | None = None
    released = True
    body_error: BaseException | None = None
    original_error: BaseException | None = None
    try:
        # Stream the order feed directly to the Drive, without a Sandbox.
        # Exiting this scope flushes the write before mounting the Drive.
        async with drive.fs() as fs:
            async with fs.open("orders.csv", "w", encoding="utf-8") as file:
                await file.write(INPUT_HEADER)
                await file.write(INPUT_ROWS)

        try:
            released = False
            async with sandbox.create_sandbox(
                name=sandbox_name,
                region=drive.region,
                mounts={"/data": drive},
                execution_time_limit=timedelta(minutes=2),
                tags={"pipeline-owner": owner},
            ) as box:
                try:
                    assert await box.fs.read_text("/data/orders.csv") == INPUT
                    await box.fs.write_text("/vercel/sandbox/process_orders.py", SCRIPT)
                    await box.run_command(
                        "python",
                        [
                            "/vercel/sandbox/process_orders.py",
                            "/data/orders.csv",
                            "/data/result.json",
                        ],
                        check=True,
                    )
                    assert await box.fs.read_text("/data/result.json") == EXPECTED
                except BaseException as error:
                    body_error = error
                    raise
            released = True
        except BaseException as error:
            if body_error is error:
                released = True  # The managed context exited successfully.
            elif body_error is not None:
                body_error.add_note(f"Sandbox context cleanup failed: {error!r}")
                raise body_error from error
            raise

        result = await read_result(drive)
        assert result == EXPECTED
        print(f"Order summary: {result.strip()}")
    except BaseException as error:
        original_error = error
        raise
    finally:
        await cleanup(drive, sandbox_name, owner, box, released, original_error)


async def read_result(drive: drives.Drive) -> str:
    # Drive head can lag a stopped Sandbox's committed writes by about a minute.
    # This output path is new, so ENOENT is the only expected stale-head result.
    try:
        async with asyncio.timeout(POLL_TIMEOUT_SECONDS):
            for attempt in range(POLL_ATTEMPTS):
                try:
                    async with drive.fs() as fs:
                        return await fs.read_text("result.json")
                except drives.DriveFsError as error:
                    if error.code != "ENOENT" or attempt == POLL_ATTEMPTS - 1:
                        raise
                    await asyncio.sleep(POLL_SECONDS)
    except TimeoutError as error:
        raise TimeoutError("Timed out waiting for the Drive result") from error
    raise AssertionError("unreachable")


async def cleanup(
    drive: drives.Drive,
    sandbox_name: str,
    owner: str,
    box: sandbox.Sandbox | None,
    released: bool,
    original_error: BaseException | None,
) -> None:
    """Bound cleanup and retain the original exception, even on cancellation."""

    async def reconcile() -> list[Exception]:
        errors: list[Exception] = []
        nonlocal box, released
        if not released:
            recovered = box is None
            if recovered:
                try:
                    async with asyncio.timeout(CLEANUP_TIMEOUT_SECONDS):
                        box = await sandbox.get_sandbox(name=sandbox_name)
                except sandbox.SandboxTerminalStateError as error:
                    box = error.sandbox  # type: ignore[assignment]
                except Exception as error:
                    # Even a 404 may race an in-flight creation. Leave the Drive
                    # intact and report the name for manual reconciliation.
                    errors.append(error)
            if box is not None:
                # A fresh name alone is not proof that a recovered box is ours.
                if recovered and (box.tags or {}).get("pipeline-owner") != owner:
                    errors.append(RuntimeError(f"Sandbox {sandbox_name!r} ownership is unverified"))
                else:
                    try:
                        async with asyncio.timeout(CLEANUP_TIMEOUT_SECONDS):
                            await box.stop()
                    except Exception as error:
                        if (
                            not isinstance(error, sandbox.SandboxApiError)
                            or error.status_code != 404
                        ):
                            errors.append(error)
                    try:
                        async with asyncio.timeout(CLEANUP_TIMEOUT_SECONDS):
                            await box.destroy()
                        released = True
                    except sandbox.SandboxApiError as error:
                        if error.status_code == 404:
                            released = True
                        else:
                            errors.append(error)
                    except Exception as error:
                        errors.append(error)
        if released:
            try:
                async with asyncio.timeout(CLEANUP_TIMEOUT_SECONDS):
                    current = await drives.get_drive(name_or_id=drive.name)
                if current.id != drive.id:
                    raise RuntimeError(f"Drive {drive.name!r} was replaced; refusing deletion")
                async with asyncio.timeout(CLEANUP_TIMEOUT_SECONDS):
                    await drive.delete()
            except drives.DriveApiError as error:
                if error.status_code != 404:
                    errors.append(error)
            except Exception as error:
                errors.append(error)
        else:
            errors.append(RuntimeError(f"Sandbox {sandbox_name!r} not confirmed released"))
        return errors

    task = asyncio.create_task(reconcile())
    cancellation: asyncio.CancelledError | None = None
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError as error:
            cancellation = error
        except Exception:
            break  # Report unexpected cleanup failures without masking the workflow error.
    try:
        errors = task.result()
    except Exception as error:
        errors = [error]
    if errors:
        detail = (
            f"Cleanup incomplete for Drive {drive.name!r} and Sandbox {sandbox_name!r}: "
            + "; ".join(f"{type(error).__name__}: {error}" for error in errors)
        )
        if original_error is not None:
            original_error.add_note(detail)
        elif cancellation is not None:
            cancellation.add_note(detail)
        else:
            raise RuntimeError(detail) from errors[0]
    if cancellation is not None and original_error is None:
        raise cancellation


if __name__ == "__main__":
    asyncio.run(main())
