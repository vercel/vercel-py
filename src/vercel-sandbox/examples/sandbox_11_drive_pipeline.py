#!/usr/bin/env python3
"""Stream orders to a Drive, summarize them in a Sandbox, then read the result."""

import asyncio
from collections.abc import AsyncIterator
from datetime import timedelta
from uuid import uuid4

from dotenv import load_dotenv

from vercel import drives, sandbox
from vercel.api import session

load_dotenv()

ORDERS = "sku,quantity,unit_price_cents\nnotebook,3,500\npen,4,125\n"
PROCESS_ORDERS = """\
import csv
import json
import sys
from pathlib import Path

with Path(sys.argv[1]).open(newline="", encoding="utf-8") as source:
    rows = list(csv.DictReader(source))
summary = {
    "items": sum(int(row["quantity"]) for row in rows),
    "revenue_cents": sum(int(row["quantity"]) * int(row["unit_price_cents"]) for row in rows),
}
Path(sys.argv[2]).write_text(json.dumps(summary, sort_keys=True) + "\\n", encoding="utf-8")
"""
EXPECTED = '{"items": 7, "revenue_cents": 2000}\n'


async def order_rows() -> AsyncIterator[bytes]:
    for row in ORDERS.splitlines(keepends=True):
        yield row.encode("utf-8")


async def main() -> None:
    async with session():
        drive, created = await drives.get_or_create_drive(
            name=f"pipeline-drive-{uuid4().hex}", region="iad1", max_size_bytes=1024**3
        )
        if not created:
            raise RuntimeError("Drive already exists; refusing to modify it")

        try:
            # Send input directly to the Drive, without starting a Sandbox.
            async with drive.fs() as fs:
                await fs.write_byte_stream("orders.csv", order_rows())

            # Mount the Drive to run a processing job in a Sandbox.
            async with sandbox.create_sandbox(
                region=drive.region,
                mounts={"/data": drive},
                execution_time_limit=timedelta(minutes=2),
            ) as box:
                assert await box.fs.read_text("/data/orders.csv") == ORDERS
                await box.fs.write_text("process_orders.py", PROCESS_ORDERS)
                await box.run_command(
                    "python",
                    ["process_orders.py", "/data/orders.csv", "/data/result.json"],
                    check=True,
                )
                assert await box.fs.read_text("/data/result.json") == EXPECTED

            # Head reads can lag after the Sandbox stops and commits its changes.
            async with drive.fs() as fs:
                async with asyncio.timeout(90):
                    while True:
                        try:
                            async with fs.read_byte_stream("result.json") as stream:
                                result = (await stream.read()).decode("utf-8")
                            break
                        except drives.DriveFileNotFoundError:
                            await asyncio.sleep(2)
            assert result == EXPECTED
            print(f"Order summary: {result.strip()}")
        finally:
            await drive.delete()


if __name__ == "__main__":
    asyncio.run(main())
