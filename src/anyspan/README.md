# anyspan

anyspan records spans of work in Python 3.11+ and sends them to adapters that you register. A span is a Pydantic model, so you can store it as JSON and push it again later from another process. Blocking and async code use the same API, and anyspan starts no thread and no task of its own.

## Install

```sh
pip install anyspan
```

For the OpenTelemetry adapter, install the `otel` extra:

```sh
pip install "anyspan[otel]"
```

## Record your first spans

This script registers the console adapter and records a `search` span inside an `answer` span:

```python
import anyspan
from anyspan.utils.console import ConsoleAdapter


def search(query: str) -> list[str]:
    with anyspan.span("search") as span:
        span.set_attrs(query=query)
        results = ["Paris", "Lyon"]
        span.add_event("results_ready", count=len(results))
        return results


anyspan.register(ConsoleAdapter())
with anyspan.span("answer"):
    search("cities in France")
```

The console adapter prints one line when each span starts, one line for each event, and the tree when the root span ends:

```text
▸ answer
▸   search
·     results_ready +0ms (count=2)
trace trace_5ae1d8e59e3d
answer  0.00s
└─ search (query='cities in France')  0.00s
```

anyspan calls the adapters before the `with` block returns. Use the same `with` in async code. Nothing in anyspan needs `await`:

```python
import asyncio

import anyspan
from anyspan.utils.console import ConsoleAdapter


async def search(query: str) -> list[str]:
    with anyspan.span("search") as span:
        span.set_attrs(query=query)
        await asyncio.sleep(0.01)
        return ["Paris", "Lyon"]


async def main() -> None:
    anyspan.register(ConsoleAdapter())
    with anyspan.span("answer"):
        await search("cities in France")


asyncio.run(main())
```

Recording is off until you register an adapter or route a sink. A span made while recording is off has an empty `id` and reports nothing. For the rules, see [When spans record](https://anyspan.vercel.app/docs/when-spans-record).

## Documentation

- [Async code and slow adapters](https://anyspan.vercel.app/docs/slow-adapters) explains the three kinds of adapter and how to send spans to a slow backend.
- [When spans record](https://anyspan.vercel.app/docs/when-spans-record) explains the off path, sinks, and threads.
- [Write an adapter](https://anyspan.vercel.app/docs/write-an-adapter) shows how to send spans to your own backend.
- [Export to OpenTelemetry](https://anyspan.vercel.app/docs/opentelemetry) shows how to send spans to an OTLP endpoint.
- [API reference](https://anyspan.vercel.app/docs/reference) lists each public name.

The [examples](https://github.com/anbuzin/anyspan/blob/main/examples/README.md) are 13 scripts that run as written. They show typed span data, a JSONL exporter, server-sent events, FastAPI, Temporal, a queue handoff, thread pools, and tests.

## Contributing

Before you open a pull request, run these checks from the repository root:

```sh
uv sync --frozen
uv run --frozen ruff format --check src tests examples
uv run --frozen ruff check src tests examples
uv run --frozen mypy
uv run --frozen ty check
uv run --frozen pytest -q
```

The public API is in `src/anyspan/anyspan/_core.py`. `src/anyspan/anyspan/_delivery.py` holds `BlockingAdapter` and `NonBlockingAdapter`: a queue with a thread or a task for an adapter that is slow.

## License

MIT. See [LICENSE](https://github.com/anbuzin/anyspan/blob/main/LICENSE).
