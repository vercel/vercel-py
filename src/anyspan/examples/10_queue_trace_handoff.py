"""Shows: A queued JSON record links an async producer to a worker process.
Code: async producer and blocking consumer
Run: uv run --frozen python examples/10_queue_trace_handoff.py
"""

import asyncio
import json
import multiprocessing
import anyspan


async def produce(queue):
    with (
        anyspan.use_adapters([anyspan.DictAdapter()]),
        anyspan.span("enqueue") as parent,
    ):
        parent.trace_attrs["order_id"] = "order_42"
        message = {
            "span": parent.model_dump(mode="json"),
            "order_id": "order_42",
        }
        queue.put_nowait(json.dumps(message))
        print(f"producer trace={parent.trace_id}, span={parent.id}", flush=True)


def consume(queue):
    message = json.loads(queue.get(timeout=10))
    parent = anyspan.Span.model_validate(message["span"])
    collector = anyspan.DictAdapter()
    assert anyspan.current_span() is None
    with anyspan.use_adapters([collector]), anyspan.use_span(parent):
        with anyspan.span("ship order") as child:
            child.set_attrs(order_id=message["order_id"])
            assert child.parent_id == parent.id
            assert child.trace_id == parent.trace_id
            assert child.trace_attrs == {"order_id": "order_42"}
    finished = collector.finished_spans[0]
    print(
        f"consumer trace={finished.trace_id}, child.parent={finished.parent_id}"
    )
    print(
        f"different process={multiprocessing.current_process().name}; ended={finished.ended_at is not None}"
    )


if __name__ == "__main__":
    context = multiprocessing.get_context("spawn")
    queue = context.Queue()
    process = context.Process(
        target=consume, args=(queue,), name="shipping-worker"
    )
    process.start()
    asyncio.run(produce(queue))
    process.join(timeout=15)
    if process.is_alive():
        process.terminate()
        process.join()
        raise TimeoutError("consumer did not finish")
    queue.close()
    assert process.exitcode == 0, process.exitcode
