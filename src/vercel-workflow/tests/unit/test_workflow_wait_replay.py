"""A replayed wait must retain the deadline recorded in the event log."""

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest

from vercel.workflow import Workflows, sleep, start
from vercel.workflow._internal import duration, runtime, world as w
from vercel.workflow._internal.worlds.local import LocalWorld

REGISTRY = Workflows(as_vercel_job=False)


@REGISTRY.workflow
async def sleep_for(seconds: int) -> str:
    await sleep(timedelta(seconds=seconds))
    return "done"


@pytest.mark.parametrize("seconds", [960, runtime.WAIT_CONTINUATION_MAX_DELAY_SECONDS + 120])
async def test_wait_replay_preserves_recorded_deadline(tmp_path, monkeypatch, seconds: int) -> None:
    monkeypatch.setenv("WORKFLOW_LOCAL_DATA_DIR", str(tmp_path))
    began = datetime.now(UTC).replace(microsecond=0)
    now = began

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return now.astimezone(tz)

    monkeypatch.setattr(runtime, "datetime", Clock)
    monkeypatch.setattr(duration, "datetime", Clock)
    world = LocalWorld()
    queue = AsyncMock(return_value="msg_test")
    monkeypatch.setattr(world, "queue", queue)
    w.set_world(world)
    try:
        run = await start(sleep_for, seconds)
        assert queue.await_args is not None
        queue_name, payload = queue.await_args.args

        async def invoke():
            return await runtime.workflow_handler(
                payload.model_dump(),
                attempt=1,
                queue_name=queue_name,
                message_id="msg_test",
                registry=REGISTRY,
            )

        first = await invoke()
        assert first is not None
        assert first.delay_seconds == min(seconds, runtime.WAIT_CONTINUATION_MAX_DELAY_SECONDS)
        events = (await world.events_list(run.run_id)).data
        created = next(event for event in events if isinstance(event, w.WaitCreatedEvent))
        deadline = created.event_data.resume_at
        assert deadline == began + timedelta(seconds=seconds)

        # A continuation delivered before the recorded deadline must not restart
        # the original duration or reuse a deduplicated timer ID near the deadline.
        now = deadline - timedelta(seconds=60)
        middle = await invoke()
        assert middle is not None
        assert middle.delay_seconds == 60
        assert middle.idempotency_key == created.correlation_id
        now = deadline - timedelta(milliseconds=150)
        early = await invoke()
        assert early is not None
        assert early.delay_seconds == 1
        assert early.idempotency_key == f"{created.correlation_id}:{int(now.timestamp())}"
        assert early.idempotency_key != first.idempotency_key
        assert (await world.events_list(run.run_id)).data == events
        assert (await world.runs_get(run.run_id)).status == "running"

        now = deadline
        assert await invoke() is None
        completed = (await world.events_list(run.run_id)).data
        assert sum(event.event_type == "wait_created" for event in completed) == 1
        assert sum(event.event_type == "wait_completed" for event in completed) == 1
        assert (await world.runs_get(run.run_id)).status == "completed"
    finally:
        w.set_world(None)
        await world.aclose()
