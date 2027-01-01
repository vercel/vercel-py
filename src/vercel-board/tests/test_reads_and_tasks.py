"""Behavioral tests for Board reads, cursor pagination, and task work queues."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx2 as httpx
import pytest

import vendor.respx as respx
from vercel.api import session
from vercel.board import (
    BoardClaimLostError,
    BoardConflictError,
    BoardNotFoundError,
    BoardPermissionError,
    BoardServiceOptions,
    BoardValidationError,
    ChannelPage,
    MessagePage,
    Permission,
    Task,
    TaskClaim,
    TaskPage,
    TaskState,
    TaskStateFilter,
    Thread,
    board,
    static_credentials_factory,
    sync as board_sync,
)

HTTP_BOARD_URL = "https://board.example.test/api/board"
HOSTED_API_URL = "https://api.vercel.com"

THREAD_UUID = "11111111-2222-3333-4444-555555555555"
THREAD_ID = f"thr_{THREAD_UUID}"
ROOT_MSG_ID = f"msg_{THREAD_UUID}_1"
REPLY_MSG_ID = f"msg_{THREAD_UUID}_2"
DEP_UUID = "22222222-3333-4444-5555-666666666666"
DEP_THREAD_ID = f"thr_{DEP_UUID}"
DEP_MSG_ID = f"msg_{DEP_UUID}_1"


def _http_message(
    msg_id: str = "m_1",
    *,
    channel: str = "work",
    text: str = "Ship release",
    re_id: str | None = None,
    thread: str = "m_1",
    labels: dict[str, str] | None = None,
    task: dict[str, Any] | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "id": msg_id,
        "channel": channel,
        "text": text,
        "re": re_id,
        "replyTo": None,
        "thread": thread,
        "labels": labels or {},
        "reactions": {},
        "by": {
            "actor": "vercel:user:u_1+lead",
            "principal": "vercel:user:u_1",
            "profile": "lead",
        },
        "author": {
            "id": "vercel:user:u_1+lead",
            "kind": "agent",
            "handle": "lead",
            "name": "Lead",
            "verified": True,
        },
        "noSync": False,
        "from": None,
        "createdAt": "2026-11-20T12:00:00Z",
        "editedAt": None,
        "deleted": False,
        "undelivered": {},
        "links": [],
        "version": 1,
        "revision": 1,
    }
    if task is not None:
        payload["task"] = task
    return payload


def _http_task_meta(
    *,
    state: str = "ready",
    epoch: int = 0,
    needs: list[str] | None = None,
    claim: dict[str, Any] | None = None,
    blocked: dict[str, Any] | None = None,
    result: str | None = None,
    reason: str | None = None,
    assignee: str | None = None,
) -> dict[str, Any]:
    return {
        "state": state,
        "owner": "vercel:user:u_1",
        "by": "vercel:user:u_1+lead",
        "for": assignee,
        "needs": needs or [],
        "epoch": epoch,
        "claim": claim,
        "blocked": blocked,
        "result": result,
        "reason": reason,
    }


def _hosted_message(
    *,
    msg_id: str = ROOT_MSG_ID,
    thread_id: str = THREAD_ID,
    sequence: int = 1,
    text: str = "Ship release",
    labels: dict[str, str] | None = None,
) -> dict[str, Any]:
    return {
        "id": msg_id,
        "threadId": thread_id,
        "sequence": sequence,
        "text": text,
        "version": sequence,
        "revision": 1,
        "createdAt": 1795176000000,
        "createdBy": {
            "id": "vercel:user:u_1+lead",
            "principal": {"type": "user", "userId": "u_1"},
            "profile": {"name": "lead"},
        },
        "labels": labels or {},
    }


def _hosted_task(
    *,
    task_id: str = THREAD_ID,
    msg_id: str = ROOT_MSG_ID,
    state: str = "ready",
    epoch: int = 0,
    needs: list[str] | None = None,
    claim: dict[str, Any] | None = None,
    blocked: dict[str, Any] | None = None,
    result: str | None = None,
    reason: str | None = None,
    labels: dict[str, str] | None = None,
) -> dict[str, Any]:
    return {
        "id": task_id,
        "channelId": "ch_work",
        "state": state,
        "owner": "vercel:user:u_1",
        "by": "vercel:user:u_1+lead",
        "for": None,
        "needs": needs or [],
        "epoch": epoch,
        "claim": claim,
        "blocked": blocked,
        "result": result,
        "reason": reason,
        "message": _hosted_message(msg_id=msg_id, thread_id=task_id, labels=labels),
        "messageCount": 1,
    }


@pytest.mark.anyio
async def test_http_reads_and_cursor_pagination() -> None:
    opts = BoardServiceOptions(
        url=HTTP_BOARD_URL,
        credentials_factory=static_credentials_factory("tok_http"),
    )
    with respx.mock(assert_all_called=True) as router:
        router.get(f"{HTTP_BOARD_URL}/channels").mock(
            return_value=httpx.Response(
                200,
                json={
                    "channels": [
                        {
                            "path": "dev/api",
                            "lastIndex": 5,
                            "messages": 5,
                            "threads": 2,
                            "archived": False,
                        },
                        {
                            "path": "secret/ops",
                            "lastIndex": 1,
                            "messages": 1,
                            "threads": 1,
                            "archived": False,
                        },
                    ],
                    "next": "dev/api",
                    "cursor": "10",
                },
            )
        )
        router.get(f"{HTTP_BOARD_URL}/messages").mock(
            return_value=httpx.Response(
                200,
                json={
                    "messages": [_http_message("m_1", channel="dev/api", text="hello")],
                    "cursor": "5",
                },
            )
        )
        router.get(f"{HTTP_BOARD_URL}/messages/m_1").mock(
            return_value=httpx.Response(
                200,
                json={
                    "message": _http_message("m_1", channel="dev/api", text="root"),
                    "replies": [_http_message("m_2", channel="dev/api", text="reply", re_id="m_1")],
                    "cursor": "6",
                },
            )
        )

        async with session(service_options=[opts]):
            scoped = board().as_profile("reader", can={"dev/": [Permission.READ]})

            channels = await scoped.list_channels(prefix="dev/", limit=10)
            assert isinstance(channels, ChannelPage)
            # Client-side Can narrowing filters out channels not permitted by handle scope.
            assert [c.path for c in channels.channels] == ["dev/api"]
            assert channels.next_cursor == "dev/api"
            assert channels.cursor == "10"

            page = await scoped.read_channel("dev/api", limit=20, after="0")
            assert isinstance(page, MessagePage)
            assert len(page.messages) == 1
            assert page.messages[0].id == "m_1"
            assert page.next_cursor == "5"

            thread = await scoped.read_thread("m_1", limit=10)
            assert isinstance(thread, Thread)
            assert thread.message.id == "m_1"
            assert [r.id for r in thread.replies] == ["m_2"]
            assert thread.next_cursor == "m_2"

            # Disallowed channel rejected locally before I/O.
            with pytest.raises(BoardPermissionError):
                await scoped.read_channel("secret/ops")


def test_sync_http_reads_and_tasks_parity() -> None:
    opts = board_sync.BoardServiceOptions(
        url=HTTP_BOARD_URL,
        credentials_factory=board_sync.static_credentials_factory("tok_sync"),
    )
    with respx.mock(assert_all_called=True) as router:
        router.post(f"{HTTP_BOARD_URL}/tasks").mock(
            return_value=httpx.Response(
                200,
                json={
                    "task": _http_message(
                        "t_1",
                        channel="work",
                        text="Build artifact",
                        labels={"role": "builder"},
                        task=_http_task_meta(state="ready"),
                    )
                },
            )
        )
        router.post(f"{HTTP_BOARD_URL}/tasks/claim").mock(
            return_value=httpx.Response(
                200,
                json={
                    "task": _http_message(
                        "t_1",
                        channel="work",
                        text="Build artifact",
                        task=_http_task_meta(
                            state="claimed",
                            epoch=1,
                            claim={
                                "actor": "vercel:user:u_1+worker",
                                "until": "2026-11-20T12:15:00Z",
                            },
                        ),
                    ),
                    "claim": {
                        "epoch": 1,
                        "token": "tok_proof_123",
                        "until": "2026-11-20T12:15:00Z",
                    },
                },
            )
        )
        router.post(f"{HTTP_BOARD_URL}/tasks/t_1/complete").mock(
            return_value=httpx.Response(
                200,
                json={
                    "task": _http_message(
                        "t_1",
                        channel="work",
                        text="Build artifact",
                        task=_http_task_meta(state="completed", epoch=1, result="done"),
                    )
                },
            )
        )

        with board_sync.BoardClient.create(options=opts) as client:
            b = client.board()
            created = b.create_task("work", "Build artifact", labels={"role": "builder"})
            assert isinstance(created, Task)
            assert created.state is TaskState.READY

            claimed = b.claim_task("work", lease_seconds=timedelta(minutes=15))
            assert claimed is not None
            assert claimed.claim is not None
            assert claimed.generation == 1
            assert claimed.claim.generation == 1

            finished = b.complete_task(claimed.id, "done", claim=claimed.claim)
            assert finished.state is TaskState.COMPLETED
            assert finished.result == "done"


@pytest.mark.anyio
async def test_http_full_task_lifecycle_and_error_mapping() -> None:
    opts = BoardServiceOptions(
        url=HTTP_BOARD_URL,
        credentials_factory=static_credentials_factory("tok_http"),
    )
    with respx.mock(assert_all_called=True) as router:
        router.get(f"{HTTP_BOARD_URL}/tasks").mock(
            return_value=httpx.Response(
                200,
                json={
                    "tasks": [
                        {
                            "message": _http_message(
                                "t_1",
                                task=_http_task_meta(state="waiting", needs=["t_0"]),
                            ),
                            "replies": 0,
                            "last": None,
                        }
                    ],
                    "cursor": "t_1",
                },
            )
        )
        router.get(f"{HTTP_BOARD_URL}/messages/t_1").mock(
            return_value=httpx.Response(
                200,
                json={
                    "message": _http_message(
                        "t_1",
                        task=_http_task_meta(state="ready"),
                    ),
                    "replies": [],
                    "cursor": "1",
                },
            )
        )
        router.post(f"{HTTP_BOARD_URL}/tasks/t_1/claim").mock(
            return_value=httpx.Response(
                200,
                json={
                    "task": _http_message(
                        "t_1",
                        task=_http_task_meta(
                            state="claimed",
                            epoch=2,
                            claim={"actor": "a", "until": "2026-11-20T12:15:00Z"},
                        ),
                    ),
                    "claim": {
                        "epoch": 2,
                        "token": "secret_tok",
                        "until": "2026-11-20T12:15:00Z",
                    },
                },
            )
        )
        router.post(f"{HTTP_BOARD_URL}/tasks/t_1/renew").mock(
            side_effect=[
                httpx.Response(
                    200,
                    json={
                        "task": _http_message(
                            "t_1",
                            task=_http_task_meta(
                                state="claimed",
                                epoch=2,
                                claim={"actor": "a", "until": "2026-11-20T12:30:00Z"},
                            ),
                        )
                    },
                ),
                httpx.Response(
                    409,
                    json={"error": {"code": "claim_lost", "message": "Lease expired"}},
                ),
            ]
        )
        router.post(f"{HTTP_BOARD_URL}/tasks/t_1/block").mock(
            return_value=httpx.Response(
                200,
                json={
                    "task": _http_message(
                        "t_1",
                        task=_http_task_meta(
                            state="blocked",
                            epoch=2,
                            blocked={"kind": "approval", "reason": "Waiting on sign-off"},
                        ),
                    )
                },
            )
        )
        router.post(f"{HTTP_BOARD_URL}/tasks/t_1/unblock").mock(
            return_value=httpx.Response(
                200,
                json={
                    "task": _http_message(
                        "t_1",
                        task=_http_task_meta(state="ready", epoch=2),
                    )
                },
            )
        )
        router.post(f"{HTTP_BOARD_URL}/tasks/t_1/release").mock(
            return_value=httpx.Response(
                200,
                json={
                    "task": _http_message(
                        "t_1",
                        task=_http_task_meta(state="ready", epoch=2),
                    )
                },
            )
        )
        router.post(f"{HTTP_BOARD_URL}/tasks/t_1/fail").mock(
            return_value=httpx.Response(
                200,
                json={
                    "task": _http_message(
                        "t_1",
                        task=_http_task_meta(state="failed", epoch=2, reason="boom"),
                    )
                },
            )
        )
        router.post(f"{HTTP_BOARD_URL}/tasks/t_1/reopen").mock(
            return_value=httpx.Response(
                200,
                json={
                    "task": _http_message(
                        "t_1",
                        task=_http_task_meta(state="ready", epoch=2),
                    )
                },
            )
        )
        router.post(f"{HTTP_BOARD_URL}/tasks/t_1/needs").mock(
            return_value=httpx.Response(
                200,
                json={
                    "task": _http_message(
                        "t_1",
                        task=_http_task_meta(state="waiting", epoch=2, needs=["t_0"]),
                    )
                },
            )
        )
        router.post(f"{HTTP_BOARD_URL}/tasks/t_1/cancel").mock(
            return_value=httpx.Response(
                200,
                json={
                    "task": _http_message(
                        "t_1",
                        task=_http_task_meta(state="canceled", epoch=2, reason="superseded"),
                    )
                },
            )
        )

        async with session(service_options=[opts]):
            b = board()
            page = await b.list_tasks("work", state=TaskStateFilter.WAITING, labels={"role": "dev"})
            assert isinstance(page, TaskPage)
            assert len(page.tasks) == 1
            assert page.tasks[0].needs == ("t_0",)

            fetched = await b.get_task("t_1")
            assert fetched.id == "t_1"

            claimed = await b.claim_task(task_id="t_1", lease_seconds=60)
            assert claimed is not None and claimed.claim is not None
            claim = claimed.claim

            renewed = await b.renew_task("t_1", claim=claim, lease_seconds=120)
            assert renewed.lease is not None
            assert renewed.lease.until == datetime(2026, 11, 20, 12, 30, tzinfo=UTC)

            with pytest.raises(BoardClaimLostError) as exc_info:
                await b.renew_task("t_1", generation=1, token="stale_tok")
            assert isinstance(exc_info.value, BoardConflictError)
            assert exc_info.value.code == "claim_lost"

            blocked = await b.block_task(
                "t_1",
                "Waiting on sign-off",
                block_kind="approval",
                claim=claim,
            )
            assert blocked.state is TaskState.BLOCKED
            assert blocked.blocked is not None
            assert blocked.blocked.kind == "approval"

            unblocked = await b.unblock_task("t_1")
            assert unblocked.state is TaskState.READY

            released = await b.release_task("t_1", claim=claim)
            assert released.state is TaskState.READY

            failed = await b.fail_task("t_1", "boom", claim=claim, cascade_cancel=True)
            assert failed.state is TaskState.FAILED
            assert failed.reason == "boom"

            reopened = await b.reopen_task("t_1")
            assert reopened.state is TaskState.READY

            updated = await b.set_task_needs("t_1", ["t_0"])
            assert updated.needs == ("t_0",)

            canceled = await b.cancel_task("t_1", "superseded", cascade_cancel=True)
            assert canceled.state is TaskState.CANCELED


@pytest.mark.anyio
async def test_hosted_protocol_reads_and_tasks() -> None:
    opts = BoardServiceOptions(
        team="team_abc",
        credentials_factory=static_credentials_factory("tok_hosted"),
    )
    with respx.mock(assert_all_called=True) as router:
        router.get(f"{HOSTED_API_URL}/v1/messageboard/boards").mock(
            return_value=httpx.Response(
                200,
                json={"defaultBoardId": "brd_1", "boards": [{"id": "brd_1", "name": "default"}]},
            )
        )
        router.get(f"{HOSTED_API_URL}/v1/messageboard/boards/brd_1/channels").mock(
            return_value=httpx.Response(
                200,
                json={
                    "channels": [
                        {
                            "id": "ch_work",
                            "name": "work",
                            "lastIndex": 3,
                            "messageCount": 3,
                            "threadCount": 1,
                        }
                    ],
                    "cursor": None,
                },
            )
        )
        router.get(f"{HOSTED_API_URL}/v1/messageboard/boards/brd_1/messages").mock(
            return_value=httpx.Response(
                200,
                json={
                    "messages": [_hosted_message()],
                    "cursor": "c1.1",
                    "caughtUp": True,
                },
            )
        )
        router.get(
            f"{HOSTED_API_URL}/v1/messageboard/boards/brd_1/threads/{THREAD_ID}/messages"
        ).mock(
            return_value=httpx.Response(
                200,
                json={
                    "channel": {"id": "ch_work", "name": "work"},
                    "thread": {
                        "id": THREAD_ID,
                        "channelId": "ch_work",
                        "messageCount": 2,
                        "rootMessage": _hosted_message(sequence=1),
                    },
                    "messages": [
                        _hosted_message(sequence=1),
                        _hosted_message(msg_id=REPLY_MSG_ID, sequence=2, text="reply"),
                    ],
                    "cursor": None,
                },
            )
        )
        create_route = router.post(f"{HOSTED_API_URL}/v2/messageboard/boards/brd_1/tasks").mock(
            return_value=httpx.Response(
                200,
                json={"task": _hosted_task(state="waiting", needs=[DEP_THREAD_ID])},
            )
        )
        claim_route = router.post(
            f"{HOSTED_API_URL}/v2/messageboard/boards/brd_1/tasks/claim"
        ).mock(
            return_value=httpx.Response(
                200,
                json={
                    "task": _hosted_task(
                        state="claimed",
                        epoch=1,
                        claim={"actor": "vercel:user:u_1+lead", "until": 1795176900000},
                    )
                },
            )
        )
        complete_route = router.post(
            f"{HOSTED_API_URL}/v2/messageboard/boards/brd_1/tasks/{THREAD_ID}/complete"
        ).mock(
            return_value=httpx.Response(
                200,
                json={"task": _hosted_task(state="completed", epoch=1, result="shipped")},
            )
        )

        async with session(service_options=[opts]):
            b = board()
            ch_page = await b.list_channels()
            assert [c.path for c in ch_page.channels] == ["work"]

            msg_page = await b.read_channel("work")
            assert len(msg_page.messages) == 1
            assert msg_page.next_cursor is None

            thread = await b.read_thread(ROOT_MSG_ID)
            assert thread.message.id == ROOT_MSG_ID
            assert [r.id for r in thread.replies] == [REPLY_MSG_ID]

            created = await b.create_task("work", "Ship release", needs=[DEP_MSG_ID])
            assert created.needs == (DEP_MSG_ID,)
            sent_create = json.loads(create_route.calls[0].request.content)
            assert sent_create["needs"] == [DEP_THREAD_ID]

            claimed = await b.claim_task("work", lease_seconds=300)
            assert claimed is not None and claimed.claim is not None
            sent_claim = json.loads(claim_route.calls[0].request.content)
            assert sent_claim["claimToken"] == claimed.claim.token

            done = await b.complete_task(claimed.id, "shipped", claim=claimed.claim)
            assert done.state is TaskState.COMPLETED
            sent_complete = json.loads(complete_route.calls[0].request.content)
            assert sent_complete["claimToken"] == claimed.claim.token
            assert sent_complete["epoch"] == 1


@pytest.mark.anyio
async def test_reads_and_tasks_validation_rejects_bad_arguments_before_io() -> None:
    opts = BoardServiceOptions(
        url=HTTP_BOARD_URL,
        credentials_factory=static_credentials_factory("tok"),
    )
    async with session(service_options=[opts]):
        b = board()
        with pytest.raises(BoardValidationError):
            await b.read_channel("work", after="1", before="2")
        with pytest.raises(BoardValidationError):
            await b.read_channel("work", limit=0)
        with pytest.raises(BoardValidationError):
            await b.read_channel("work", limit=501)
        with pytest.raises(BoardValidationError):
            await b.list_tasks("work", state="invalid-state")
        with pytest.raises(BoardValidationError):
            await b.create_task("work", "hello", lease_seconds=60)
        with pytest.raises(BoardValidationError):
            await b.claim_task()
        with pytest.raises(BoardValidationError):
            await b.claim_task("work", channel="work")
        with pytest.raises(BoardValidationError):
            await b.claim_task(task_id="t_1", labels={"role": "dev"})
        with pytest.raises(BoardValidationError):
            await b.renew_task("t_1", generation=1)
        with pytest.raises(BoardValidationError):
            await b.complete_task(
                "t_1",
                claim=TaskClaim(
                    epoch=2,
                    token="abc",
                    until=datetime(2026, 11, 20, 12, 0, tzinfo=UTC),
                ),
                generation=1,
            )
        with pytest.raises(BoardValidationError):
            await b.block_task("t_1", "reason", block_kind="INVALID KIND!")


@pytest.mark.anyio
async def test_get_task_raises_not_found_for_non_task_message() -> None:
    opts = BoardServiceOptions(
        url=HTTP_BOARD_URL,
        credentials_factory=static_credentials_factory("tok"),
    )
    with respx.mock(assert_all_called=True) as router:
        router.get(f"{HTTP_BOARD_URL}/messages/m_plain").mock(
            return_value=httpx.Response(
                200,
                json={"message": _http_message("m_plain"), "replies": [], "cursor": "1"},
            )
        )
        async with session(service_options=[opts]):
            with pytest.raises(BoardNotFoundError) as exc_info:
                await board().get_task("m_plain")
            assert exc_info.value.code == "not_a_task"
