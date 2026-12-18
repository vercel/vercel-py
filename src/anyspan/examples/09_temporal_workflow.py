"""Shows: collect deterministic spans in a workflow and deliver once from an activity, not replay.
Code: async
Run: uv run --frozen --with temporalio python examples/09_temporal_workflow.py
"""

import asyncio
from datetime import timedelta

from temporalio import activity, workflow
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer, Worker

with workflow.unsafe.imports_passed_through():
    import anyspan as telemetry
    from anyspan.utils.console import ConsoleAdapter

batches = []


@activity.defn
async def deliver(spans: list[dict]) -> None:
    telemetry.push_all(spans)
    batches.append(spans)


@workflow.defn
class Checkout:
    @workflow.run
    @telemetry.use_random(workflow.random)
    @telemetry.use_time(workflow.time_ns)
    async def run(self) -> list[dict]:
        collector = telemetry.DictAdapter()
        with telemetry.use_adapters([collector]), telemetry.span("checkout"):
            with telemetry.span("price") as span:
                span.set_attrs(total=42)
        spans = [
            span.model_dump(mode="json") for span in collector.finished_spans
        ]
        await workflow.execute_activity(
            deliver, spans, start_to_close_timeout=timedelta(seconds=10)
        )
        return spans


async def main():
    telemetry.register(ConsoleAdapter())
    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(
            env.client,
            task_queue="telemetry",
            workflows=[Checkout],
            activities=[deliver],
        ):
            handle = await env.client.start_workflow(
                Checkout.run, id="checkout", task_queue="telemetry"
            )
            spans = await handle.result()
            history = await handle.fetch_history()
        assert len(batches) == 1 and batches[0] == spans
        print(
            "Activity span IDs = returned IDs:", [span["id"] for span in spans]
        )
        await Replayer(workflows=[Checkout]).replay_workflow(history)
        assert len(batches) == 1
        print(
            f"Real Temporal test server: {len(spans)} spans, 1 activity delivery; history replay: 0 extra deliveries"
        )


if __name__ == "__main__":
    asyncio.run(main())
