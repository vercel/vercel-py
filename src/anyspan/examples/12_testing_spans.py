"""Shows: Deterministic span tests and an off path that reads no clock or IDs.
World: async
Run: uv run --frozen python examples/12_testing_spans.py
"""

import asyncio
import random
import pytest
import anyspan as telemetry

pytestmark = pytest.mark.anyio


async def instrumented():
    async with telemetry.span("search") as span:
        span.set_attrs(query="Paris")
        span.add_event("found", count=3)
    return 3


async def capture():
    sink = telemetry.DictSink()
    ticks = iter((100, 101, 102))
    async with (
        telemetry.use_sink(sink),
        telemetry.use_time(lambda: next(ticks)),
        telemetry.use_random(random.Random(42)),
    ):
        assert await instrumented() == 3
    return sink.finished_spans[0]


async def test_deterministic_spans():
    first, second = await capture(), await capture()
    assert first.model_dump() == second.model_dump()
    assert (first.started_at, first.events[0].time_ns, first.ended_at) == (
        100,
        101,
        102,
    )
    assert first.data.attrs == {"query": "Paris"}
    print("same record twice:", first.model_dump(mode="json"))


async def test_off_path_does_not_read_clock_or_random():
    def forbidden_clock():
        raise AssertionError("disabled telemetry read the clock")

    rng = random.Random(42)
    before = rng.getstate()
    assert not telemetry.is_enabled()
    async with telemetry.use_time(forbidden_clock), telemetry.use_random(rng):
        async with telemetry.span("disabled") as span:
            span.add_event("ignored")
            await span.push()
    assert (span.id, span.trace_id) == ("", "")
    assert span.started_at is span.ended_at is None
    assert rng.getstate() == before
    print("off path: empty IDs; no clock reads; random state unchanged")


if __name__ == "__main__":
    asyncio.run(test_deterministic_spans())
    asyncio.run(test_off_path_does_not_read_clock_or_random())
