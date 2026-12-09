"""Shows: The same nested work and error reporting without an event loop.
World: blocking
Run: uv run --frozen python examples/02_blocking_basics.py
"""

from anyspan import sync as telemetry
from anyspan.sync.utils.console import ConsoleAdapter


def main():
    adapter = ConsoleAdapter()
    telemetry.register(adapter)
    try:
        with telemetry.span("answer") as answer:
            answer.set_attrs(question="What is the weather?")
            with telemetry.span("search") as search:
                search.set_attrs(city="Paris")
                search.add_event("cache_hit", count=1)
                search.push()
            try:
                with telemetry.span("weather_api"):
                    raise ValueError("upstream unavailable")
            except ValueError:
                answer.set_attrs(fallback="cached weather")
        print("User receives the cached answer despite the upstream error.")
    finally:
        telemetry.unregister(adapter)


if __name__ == "__main__":
    main()
