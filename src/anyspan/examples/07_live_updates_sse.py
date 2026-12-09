"""Shows: A request-local sink streams span snapshots over SSE during work.
World: async
Run: uv run --frozen --with fastapi --with httpx python examples/07_live_updates_sse.py
"""

import asyncio
import json
import httpx
from fastapi import FastAPI
from fastapi.responses import StreamingResponse
import anyspan as telemetry

app = FastAPI()


@app.get("/live")
async def live():
    queue = asyncio.Queue()

    class Updates:
        async def on_push(self, span):
            phase = (
                "end" if span.ended_at else "event" if span.events else "start"
            )
            await queue.put((phase, span.model_dump(mode="json")))

    async def work():
        try:
            async with (
                telemetry.use_sink(Updates()),
                telemetry.span("answer") as span,
            ):
                await asyncio.sleep(0.01)
                span.add_event("first_token", text="Hello")
                await span.push()
                await asyncio.sleep(0.01)
        finally:
            await queue.put(None)

    async def events():
        task = asyncio.create_task(work())
        try:
            while (item := await queue.get()) is not None:
                phase, snapshot = item
                print(f"server emits {phase}; work_done={task.done()}")
                yield f"event: {phase}\ndata: {json.dumps(snapshot)}\n\n"
            await task
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    return StreamingResponse(events(), media_type="text/event-stream")


async def main():
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://test"
    ) as client:
        response = await client.get("/live")
    assert response.status_code == 200
    print(response.text, end="")
    assert [
        line for line in response.text.splitlines() if line.startswith("event:")
    ] == ["event: start", "event: event", "event: end"]


if __name__ == "__main__":
    asyncio.run(main())
