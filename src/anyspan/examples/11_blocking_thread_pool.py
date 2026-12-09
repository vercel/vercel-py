"""Shows: Explicit parents connect thread-pool jobs without shared contexts.
World: blocking
Run: uv run --frozen python examples/11_blocking_thread_pool.py
"""

from concurrent.futures import ThreadPoolExecutor
from anyspan import sync as telemetry


def process(item, parent):
    assert telemetry.current_span() is None
    sink = telemetry.DictSink()
    with (
        telemetry.use_sink(sink),
        telemetry.span("process item", parent=parent) as span,
    ):
        span.set_attrs(item=item, result=item * 2)
        span.add_event("finished")
    return sink.finished_spans[0]


def main():
    with (
        telemetry.use_sink(telemetry.DictSink()),
        telemetry.span("batch") as parent,
    ):
        parent.trace_attrs["batch_id"] = "batch_42"
        with ThreadPoolExecutor(max_workers=3) as pool:
            futures = [pool.submit(process, item, parent) for item in (1, 2, 3)]
            children = [future.result() for future in futures]
    print(f"batch trace={parent.trace_id}, parent={parent.id}")
    for child in children:
        assert child.parent_id == parent.id
        assert child.trace_id == parent.trace_id
        assert child.trace_attrs == {"batch_id": "batch_42"}
        print(
            f"item={child.data.attrs['item']}, result={child.data.attrs['result']}, "
            f"parent={child.parent_id}, trace_matches={child.trace_id == parent.trace_id}"
        )


if __name__ == "__main__":
    main()
