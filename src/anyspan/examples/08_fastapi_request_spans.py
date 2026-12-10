"""Shows: Middleware adds request metadata that nested handler spans inherit.
Code: async
Run: uv run --frozen --with fastapi --with httpx python examples/08_fastapi_request_spans.py
"""

import asyncio
import httpx
from fastapi import FastAPI, Request
import anyspan as telemetry
from anyspan.utils.console import ConsoleAdapter

app = FastAPI()


@app.middleware("http")
async def trace_request(request: Request, call_next):
    with telemetry.span(f"{request.method} {request.url.path}") as span:
        span.trace_attrs.update(request_id=request.headers["x-request-id"])
        response = await call_next(request)
        span.set_attrs(status=response.status_code)
        response.headers["x-trace-id"] = span.trace_id
        return response


@app.get("/answer")
async def answer():
    with telemetry.span("retrieve") as span:
        span.set_attrs(documents=3)
        return {
            "answer": "Paris",
            "request_id": span.trace_attrs["request_id"],
            "trace_id": span.trace_id,
            "parent_id": span.parent_id,
        }


async def main():
    adapter = ConsoleAdapter()
    telemetry.register(adapter)
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app), base_url="http://test"
        ) as client:
            response = await client.get(
                "/answer", headers={"x-request-id": "req_42"}
            )
        assert response.status_code == 200
        assert response.json()["request_id"] == "req_42"
        assert response.json()["trace_id"] == response.headers["x-trace-id"]
        telemetry.flush()
        print(response.json())
        print("header matches child trace:", response.headers["x-trace-id"])
    finally:
        telemetry.unregister(adapter)


if __name__ == "__main__":
    asyncio.run(main())
