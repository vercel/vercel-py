"""Shows: Typed payloads survive storage and let an adapter select its spans.
Code: async
Run: uv run --frozen python examples/03_typed_span_data.py
"""

import asyncio
from typing import Literal
import pydantic
import anyspan as telemetry


class SearchData(pydantic.BaseModel):
    kind: Literal["search"] = "search"
    query: str
    hits: int = 0


@telemetry.adapter
def searches(span):
    if not isinstance(span.data, SearchData):
        return
    while (yield) is not None:
        pass
    print(f"search adapter: query={span.data.query!r}, hits={span.data.hits}")


async def main():
    telemetry.register_span_data(SearchData)
    telemetry.register(searches)
    try:
        with telemetry.span(SearchData(query="tracing")) as span:
            span.data.hits = 3
        telemetry.flush()
        stored = span.model_dump(mode="json")
        typed = telemetry.Span[SearchData].model_validate(stored)
        restored = telemetry.Span.model_validate(stored)
        assert isinstance(restored.data, SearchData)
        print(
            f"restored {type(typed.data).__name__}: {typed.data.model_dump()}"
        )
        with telemetry.span("not a search"):
            pass
    finally:
        telemetry.unregister(searches)


if __name__ == "__main__":
    asyncio.run(main())
