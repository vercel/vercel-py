"""Shows: Nested work, live events, attributes, and a recorded error.
World: async
Run: uv run --frozen python examples/01_async_basics.py
"""

import asyncio
import anyspan as telemetry
from anyspan.utils.console import ConsoleAdapter


async def main():
    adapter = ConsoleAdapter()
    telemetry.register(adapter)
    try:
        async with telemetry.span("answer") as answer:
            answer.set_attrs(question="What is the weather?")
            async with telemetry.span("search") as search:
                search.set_attrs(city="Paris")
                search.add_event("cache_hit", count=1)
                await search.push()
            try:
                async with telemetry.span("weather_api"):
                    raise ValueError("upstream unavailable")
            except ValueError:
                answer.set_attrs(fallback="cached weather")
        print("User receives the cached answer despite the upstream error.")
    finally:
        telemetry.unregister(adapter)


if __name__ == "__main__":
    asyncio.run(main())
