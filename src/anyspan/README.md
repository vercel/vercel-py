# anyspan

anyspan records spans of work in Python 3.11+ and sends them to adapters that you register. A span is a Pydantic model, so you can store it as JSON and push it again later from another process. The library has two APIs with the same names: `anyspan` for async code and `anyspan.sync` for blocking code.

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
import asyncio

import anyspan
from anyspan.utils.console import ConsoleAdapter


async def search(query: str) -> list[str]:
    async with anyspan.span("search") as span:
        span.set_attrs(query=query)
        results = ["Paris", "Lyon"]
        span.add_event("results_ready", count=len(results))
        return results


async def main() -> None:
    anyspan.register(ConsoleAdapter())
    async with anyspan.span("answer"):
        await search("cities in France")


asyncio.run(main())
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

The blocking API has the same names. Use `with` in place of `async with`, and import the adapter from `anyspan.sync`. In the async API, `span.push()` needs `await`. Without it, the push delivers nothing. This is the blocking form of the script:

```python
from anyspan import sync
from anyspan.sync.utils.console import ConsoleAdapter


def search(query: str) -> list[str]:
    with sync.span("search") as span:
        span.set_attrs(query=query)
        results = ["Paris", "Lyon"]
        span.add_event("results_ready", count=len(results))
        return results


sync.register(ConsoleAdapter())
with sync.span("answer"):
    search("cities in France")
```

Recording is off until you register an adapter or route a sink. A span made while recording is off has an empty `id` and reports nothing. For the rules, see [When spans record](https://anyspan.vercel.app/docs/when-spans-record).

## Documentation

- [Two APIs: async and blocking](https://anyspan.vercel.app/docs/two-apis) explains what the two APIs share and what each one keeps apart.
- [When spans record](https://anyspan.vercel.app/docs/when-spans-record) explains the off path, sinks, and threads.
- [Write an adapter](https://anyspan.vercel.app/docs/write-an-adapter) shows how to send spans to your own backend.
- [Export to OpenTelemetry](https://anyspan.vercel.app/docs/opentelemetry) shows how to send spans to an OTLP endpoint.
- [API reference](https://anyspan.vercel.app/docs/reference) lists each public name of both APIs.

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

`src/anyspan/anyspan/_async.py` and `src/anyspan/anyspan/sync/__init__.py` declare the two public APIs: signatures, types, and docstrings. The behavior of both is in `src/anyspan/anyspan/_core.py`. Change behavior there, and change a signature or a docstring in both API files.

## License

MIT. See [LICENSE](https://github.com/anbuzin/anyspan/blob/main/LICENSE).
