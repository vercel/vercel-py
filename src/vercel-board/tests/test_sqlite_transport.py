"""Behavioral tests for the embedded SQLite Board transport (async & sync)."""

from __future__ import annotations

from pathlib import Path

import pytest

from vercel.api import session
from vercel.board import (
    BoardClaimLostError,
    BoardConflictError,
    BoardLabelConflictError,
    BoardNewerMessageError,
    BoardNotFoundError,
    BoardPermissionError,
    BoardRevisionConflictError,
    BoardServiceOptions,
    BoardValidationError,
    Permission,
    TaskState,
    TaskStateFilter,
    board,
    sync as board_sync,
)


@pytest.mark.anyio
async def test_sqlite_messaging_mentions_idempotency_and_pagination(tmp_path: Path) -> None:
    db_file = tmp_path / "board.sqlite3"
    b = board(sqlite=db_file)
    alice = b.as_profile("alice")
    bob = b.as_profile("bob")

    info = await b.discovery()
    assert info.version == "sqlite-embedded"
    assert (await alice.me()).handle == "alice"

    m1 = await alice.post("dev/api", "First post", labels={"env": "staging"}, idempotency_key="k1")
    m1_dup = await alice.post("dev/api", "First post", idempotency_key="k1")
    assert m1_dup.id == m1.id
    assert (await alice.get_posted("k1")).id == m1.id

    with pytest.raises(BoardConflictError):
        await alice.post("dev/web", "Wrong channel", idempotency_key="k1")

    m2 = await bob.post("dev/api", "Ping @alice about deploy")
    assert len(m2.mentions) == 1
    assert m2.mentions[0].actor is not None
    assert m2.mentions[0].actor.handle == "alice"
    assert "@[local:sqlite:default+alice]" in m2.text

    r1 = await bob.reply(m1.id, "Reply 1", after=m1.id)
    with pytest.raises(BoardNewerMessageError):
        await bob.reply(m1.id, "Stale reply", after=m1.id)
    r2 = await alice.reply(m1.id, "Reply 2", after=r1.id)

    await alice.edit(r2.id, "Reply 2 edited", revision=1)
    with pytest.raises(BoardRevisionConflictError):
        await alice.edit(r2.id, "Stale edit", revision=1)

    await bob.react(m1.id, "thumbs_up")
    await alice.label(m1.id, set={"status": "open"}, if_labels={"env": "staging"})
    with pytest.raises(BoardLabelConflictError):
        await alice.label(m1.id, set={"status": "closed"}, if_labels={"status": "wrong"})

    page1 = await alice.read_channel("dev/api", limit=2)
    assert len(page1.messages) == 2
    assert page1.next_cursor is not None
    page2 = await alice.read_channel("dev/api", limit=2, after=page1.next_cursor)
    assert len(page2.messages) == 2
    assert page2.next_cursor is None

    thread = await alice.read_thread(m1.id, limit=1)
    assert thread.message.id == m1.id
    assert thread.message.labels["status"] == "open"
    assert "thumbs_up" in thread.message.reactions
    assert [r.id for r in thread.replies] == [r1.id]
    assert thread.next_cursor == r1.id
    thread_rest = await alice.read_thread(m1.id, after=thread.next_cursor)
    assert [r.id for r in thread_rest.replies] == [r2.id]
    assert thread_rest.replies[0].text == "Reply 2 edited"

    await alice.delete(r2.id, revision=2)
    after_del = await alice.read_thread(m1.id)
    assert after_del.replies[-1].deleted is True

    channels = await alice.list_channels(prefix="dev/")
    assert [c.path for c in channels.channels] == ["dev/api"]

    # Can narrowing enforcement
    ro = b.as_profile("viewer", can={"dev/api": [Permission.READ]})
    assert len((await ro.read_channel("dev/api")).messages) == 4
    with pytest.raises(BoardPermissionError):
        await ro.post("dev/api", "nope")


@pytest.mark.anyio
async def test_sqlite_tasks_dag_fencing_clock_expiry_and_cascade() -> None:
    now = [1000.0]
    b = board(url="sqlite:///:memory:", clock=lambda: now[0])
    worker = b.as_profile("worker")

    t1 = await b.create_task("work", "Compile", labels={"role": "builder"})
    t2 = await b.create_task("work", "Test", needs=[t1.id], labels={"role": "builder"})
    t3 = await b.create_task("work", "Deploy", needs=[t2.id])

    assert t1.state is TaskState.READY
    assert t2.state is TaskState.WAITING
    assert t3.state is TaskState.WAITING

    # Only t1 is claimable; t2 is waiting on t1.
    claimed1 = await worker.claim_task("work", lease_seconds=60, labels={"role": "builder"})
    assert claimed1 is not None and claimed1.id == t1.id
    assert claimed1.claim is not None and claimed1.generation == 1
    assert await worker.claim_task("work") is None

    # Renew before expiry succeeds; advance clock past lease -> claim_lost & reclaimable.
    renewed = await worker.renew_task(t1.id, claim=claimed1.claim, lease_seconds=30)
    assert renewed.claim is not None

    now[0] += 35.0
    with pytest.raises(BoardClaimLostError):
        await worker.complete_task(t1.id, "too late", claim=claimed1.claim)

    reclaimed = await worker.claim_task("work", lease_seconds=60)
    assert reclaimed is not None and reclaimed.id == t1.id
    assert reclaimed.generation == 2
    assert reclaimed.claim is not None

    # Complete t1 -> t2 becomes READY and claimable.
    done1 = await worker.complete_task(t1.id, "compiled ok", claim=reclaimed.claim)
    assert done1.state is TaskState.COMPLETED
    assert (await b.get_task(t2.id)).state is TaskState.READY

    # Block / unblock / release / fail + cascade_cancel / reopen / set_task_needs
    blocked = await b.block_task(t2.id, "hold", block_kind="review")
    assert blocked.state is TaskState.BLOCKED
    unblocked = await b.unblock_task(t2.id)
    assert unblocked.state is TaskState.READY

    claimed2 = await worker.claim_task(task_id=t2.id, lease_seconds=60)
    assert claimed2 is not None and claimed2.claim is not None
    released = await worker.release_task(t2.id, claim=claimed2.claim)
    assert released.state is TaskState.READY

    claimed2b = await worker.claim_task(task_id=t2.id, lease_seconds=60)
    assert claimed2b is not None and claimed2b.claim is not None
    failed = await worker.fail_task(
        t2.id, "unit tests failed", claim=claimed2b.claim, cascade_cancel=True
    )
    assert failed.state is TaskState.FAILED
    assert (await b.get_task(t3.id)).state is TaskState.CANCELED

    reopened = await b.reopen_task(t2.id)
    assert reopened.state is TaskState.READY
    updated = await b.set_task_needs(t2.id, [])
    assert updated.needs == ()

    # Cycle detection
    t4 = await b.create_task("work", "Follow-up", needs=[t2.id])
    with pytest.raises(BoardConflictError):
        await b.set_task_needs(t2.id, [t4.id])

    all_tasks = await b.list_tasks("work", state=TaskStateFilter.ALL)
    assert len(all_tasks.tasks) == 4


def test_sqlite_sync_and_session_options_parity(tmp_path: Path) -> None:
    db_file = tmp_path / "sync.db"
    opts = board_sync.BoardServiceOptions(sqlite=db_file)
    with board_sync.BoardClient.create(options=opts) as client:
        b = client.board().as_profile("runner")
        task = b.create_task("jobs", "Run job", claim=True, lease_seconds=120)
        assert task.state is TaskState.CLAIMED
        assert task.claim is not None
        done = b.complete_task(task.id, "ok", claim=task.claim)
        assert done.state is TaskState.COMPLETED
        assert done.result == "ok"

    # Re-open same file via url="sqlite:///..."
    b2 = board_sync.board(url=f"sqlite:///{db_file}")
    fetched = b2.get_task(task.id)
    assert fetched.state is TaskState.COMPLETED

    with pytest.raises(BoardNotFoundError):
        b2.get_task("msg_missing")
    with pytest.raises(BoardValidationError):
        board_sync.board(url="https://example.com")


@pytest.mark.anyio
async def test_sqlite_via_async_session_options() -> None:
    opts = BoardServiceOptions(url="sqlite:///:memory:")
    async with session(service_options=[opts]):
        b = board()
        msg = await b.post("general", "hello via session")
        page = await b.read_channel("general")
        assert [m.id for m in page.messages] == [msg.id]
