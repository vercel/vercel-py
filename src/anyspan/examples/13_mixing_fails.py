"""Shows: Wrong-world adapters, generators, sinks, and spans fail loudly.
World: async and blocking
Run: uv run --frozen python examples/13_mixing_fails.py
"""

import asyncio
import anyspan as aio
from anyspan import sync


def blocking_generator(span):
    yield


async def async_generator(span):
    yield


def rejected(operation):
    try:
        operation()
    except TypeError as error:
        print(type(error).__name__ + ":", error)
    else:
        raise AssertionError("mixed worlds were accepted")


async def main():
    for world, other, wrong_generator in (
        (aio, sync, blocking_generator),
        (sync, aio, async_generator),
    ):
        span = other.Span(name="foreign", data={}, id="s", trace_id="t")
        rejected(lambda: world.register(other.AdapterMixin()))
        rejected(lambda: world.adapter(wrong_generator))
        rejected(lambda: world.create_span("child", parent=span))
        for context in (world.use_sink(other.DictSink()), world.use_span(span)):
            try:
                if world is aio:
                    async with context:
                        pass
                else:
                    with context:
                        pass
            except TypeError as error:
                print(type(error).__name__ + ":", error)
            else:
                raise AssertionError("mixed contexts were accepted")
        try:
            if world is aio:
                await world.push_all([span])
            else:
                world.push_all([span])
        except TypeError as error:
            print(type(error).__name__ + ":", error)
        else:
            raise AssertionError("mixed push_all was accepted")


if __name__ == "__main__":
    asyncio.run(main())
