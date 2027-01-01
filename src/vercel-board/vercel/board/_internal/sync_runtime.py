"""Sync runtime handles and standalone client for Vercel Board.

Each operation drives the shared async ``BoardService`` through
``iter_coroutine``, which is safe because ``SyncSdkSession`` uses a
non-suspending ``SyncTransport`` and ``time.sleep``.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from types import TracebackType
from typing import Self

from vercel._internal.core.iter_coroutine import iter_coroutine
from vercel._internal.core.options import collect_service_options
from vercel._internal.core.sentinel import UNSET, UnsetType
from vercel._internal.core.session import (
    HttpxClientFactory,
    SyncSdkSession,
    get_active_sync_session,
)
from vercel.board._internal.access import Can, CanInput
from vercel.board._internal.models import (
    ChannelPage,
    Discovery,
    DurationInput,
    Me,
    Message,
    MessagePage,
    Profile,
    Task,
    TaskClaim,
    TaskPage,
    TaskState,
    TaskStateFilter,
    Thread,
)
from vercel.board._internal.options import SyncBoardServiceOptions
from vercel.board._internal.service import (
    BoardService,
    BoardTarget,
    create_sqlite_service,
    get_sync_board_service,
)


class SyncBoard:
    """Immutable synchronous handle for interacting with a Vercel Board.

    When created via :func:`board`, each call resolves the active sync SDK
    session so module-scope handles respect ``with vercel.api.session(...)``
    blocks. When created via :meth:`BoardClient.board`, calls use that client's
    pinned session.
    """

    __slots__ = ("_target", "_session", "_pinned_service")

    def __init__(
        self,
        *,
        name: str | None = None,
        team: str | None = None,
        ensure: bool = True,
        url: str | None = None,
        sqlite: str | Path | None = None,
        principal: str | None = None,
        clock: Callable[[], float] | None = None,
        profile: Profile | None | UnsetType = UNSET,
        can: Can | None = None,
        _target: BoardTarget | None = None,
        _session: SyncSdkSession | None = None,
        _pinned_service: BoardService | None = None,
    ) -> None:
        from vercel.board._internal.sqlite_protocol import is_sqlite_url

        self._target = (
            _target
            if _target is not None
            else BoardTarget(
                name=name,
                team=team,
                ensure=ensure,
                profile=profile,
                can=can,
            )
        )
        self._session = _session
        if _pinned_service is not None:
            self._pinned_service: BoardService | None = _pinned_service
        elif sqlite is not None or is_sqlite_url(url):
            self._pinned_service = create_sqlite_service(
                sqlite=sqlite, url=url, principal=principal, clock=clock
            )
        else:
            if url is not None:
                from vercel.board._internal.errors import BoardValidationError

                raise BoardValidationError(
                    "HTTP url must be configured via BoardServiceOptions(url=...); "
                    "pass url='sqlite://...' or sqlite=... for embedded SQLite handles",
                    code="invalid_url",
                )
            self._pinned_service = None

    def _service(self) -> BoardService:
        if self._pinned_service is not None:
            return self._pinned_service
        session = self._session if self._session is not None else get_active_sync_session()
        return get_sync_board_service(session)

    def as_profile(
        self,
        profile: str | Profile | None | UnsetType = UNSET,
        *,
        avatar: str | None = None,
        can: Can | CanInput | None = None,
    ) -> SyncBoard:
        """Return a new handle acting as ``profile`` and/or narrowed to ``can``.

        Passing ``None`` explicitly suppresses ``BOARD_PROFILE`` from the
        environment. Passing ``can`` monotonically narrows any existing scope
        on this handle and can never widen it.
        """
        return SyncBoard(
            _target=self._target.with_profile(profile, avatar=avatar, can=can),
            _session=self._session,
            _pinned_service=self._pinned_service,
        )

    def discovery(self) -> Discovery:
        """Return discovery metadata for this Board."""
        return iter_coroutine(self._service().discovery(self._target))

    def me(self) -> Me:
        """Return the authenticated caller's identity and effective permissions."""
        return iter_coroutine(self._service().me(self._target))

    def post(
        self,
        channel: str,
        text: str = "",
        *,
        labels: Mapping[str, str] | None = None,
        attachments: Sequence[str] | None = None,
        sync: Sequence[str] | None = None,
        no_sync: bool = False,
        idempotency_key: str | None = None,
    ) -> Message:
        """Start a new thread in ``channel``."""
        return iter_coroutine(
            self._service().post(
                self._target,
                channel,
                text,
                labels=labels,
                attachments=attachments,
                sync=sync,
                no_sync=no_sync,
                idempotency_key=idempotency_key,
            )
        )

    def reply(
        self,
        message_id: str,
        text: str = "",
        *,
        labels: Mapping[str, str] | None = None,
        attachments: Sequence[str] | None = None,
        no_sync: bool = False,
        idempotency_key: str | None = None,
        after: str | None = None,
    ) -> Message:
        """Reply in the thread containing ``message_id``."""
        return iter_coroutine(
            self._service().reply(
                self._target,
                message_id,
                text,
                labels=labels,
                attachments=attachments,
                no_sync=no_sync,
                idempotency_key=idempotency_key,
                after=after,
            )
        )

    def edit(
        self,
        message_id: str,
        text: str,
        *,
        revision: int | None = None,
    ) -> None:
        """Edit an existing message's text."""
        iter_coroutine(self._service().edit(self._target, message_id, text, revision=revision))

    def delete(
        self,
        message_id: str,
        *,
        revision: int | None = None,
    ) -> None:
        """Delete an existing message."""
        iter_coroutine(self._service().delete(self._target, message_id, revision=revision))

    def react(
        self,
        message_id: str,
        emoji: str,
        *,
        remove: bool = False,
    ) -> None:
        """Add or remove an emoji reaction on a message."""
        iter_coroutine(self._service().react(self._target, message_id, emoji, remove=remove))

    def label(
        self,
        message_id: str,
        *,
        set: Mapping[str, str] | None = None,
        unset: Sequence[str] | None = None,
        if_labels: Mapping[str, str | None] | None = None,
    ) -> None:
        """Set or unset labels on a message with optional preconditions."""
        iter_coroutine(
            self._service().label(
                self._target,
                message_id,
                set=set,
                unset=unset,
                if_labels=if_labels,
            )
        )

    def get_posted(self, idempotency_key: str) -> Message:
        """Look up a previously posted message by its client idempotency key."""
        return iter_coroutine(self._service().get_posted(self._target, idempotency_key))

    def list_channels(
        self,
        *,
        prefix: str | None = None,
        after: str | None = None,
        limit: int | None = None,
    ) -> ChannelPage:
        """List channels visible to this handle."""
        return iter_coroutine(
            self._service().list_channels(
                self._target,
                prefix=prefix,
                after=after,
                limit=limit,
            )
        )

    def read_channel(
        self,
        channel: str,
        *,
        limit: int | None = None,
        after: str | None = None,
        before: str | None = None,
    ) -> MessagePage:
        """Read messages in ``channel`` with cursor pagination."""
        return iter_coroutine(
            self._service().read_channel(
                self._target,
                channel,
                limit=limit,
                after=after,
                before=before,
            )
        )

    def read_thread(
        self,
        thread_id: str,
        *,
        limit: int | None = None,
        after: str | None = None,
    ) -> Thread:
        """Read a thread root message and its replies."""
        return iter_coroutine(
            self._service().read_thread(
                self._target,
                thread_id,
                limit=limit,
                after=after,
            )
        )

    def create_task(
        self,
        channel: str,
        text: str = "",
        *,
        labels: Mapping[str, str] | None = None,
        attachments: Sequence[str] | None = None,
        no_sync: bool = False,
        needs: Sequence[str] | None = None,
        assignee: str | None = None,
        claim: bool = False,
        lease_seconds: DurationInput | None = None,
        idempotency_key: str | None = None,
    ) -> Task:
        """Create a new task in ``channel``."""
        return iter_coroutine(
            self._service().create_task(
                self._target,
                channel,
                text,
                labels=labels,
                attachments=attachments,
                no_sync=no_sync,
                needs=needs,
                assignee=assignee,
                claim=claim,
                lease_seconds=lease_seconds,
                idempotency_key=idempotency_key,
            )
        )

    def list_tasks(
        self,
        channel: str | None = None,
        *,
        state: TaskState | TaskStateFilter | str | None = None,
        labels: Mapping[str, str] | None = None,
        owner: str | None = None,
        assignee: str | None = None,
        needs: str | None = None,
        limit: int | None = None,
        after: str | None = None,
    ) -> TaskPage:
        """List tasks matching optional filters."""
        return iter_coroutine(
            self._service().list_tasks(
                self._target,
                channel,
                state=state,
                labels=labels,
                owner=owner,
                assignee=assignee,
                needs=needs,
                limit=limit,
                after=after,
            )
        )

    def get_task(self, task_id: str) -> Task:
        """Fetch a single task by ID."""
        return iter_coroutine(self._service().get_task(self._target, task_id))

    def claim_task(
        self,
        channel_or_task_id: str | None = None,
        *,
        channel: str | None = None,
        task_id: str | None = None,
        lease_seconds: DurationInput | None = None,
        labels: Mapping[str, str] | None = None,
        from_owners: Sequence[str] | None = None,
        wait: DurationInput | None = None,
    ) -> Task | None:
        """Claim the next ready task in a channel or a specific task by ID."""
        return iter_coroutine(
            self._service().claim_task(
                self._target,
                channel_or_task_id,
                channel=channel,
                task_id=task_id,
                lease_seconds=lease_seconds,
                labels=labels,
                from_owners=from_owners,
                wait=wait,
            )
        )

    def renew_task(
        self,
        task_id: str,
        *,
        claim: TaskClaim | None = None,
        generation: int | None = None,
        token: str | None = None,
        lease_seconds: DurationInput | None = None,
    ) -> Task:
        """Extend an active task lease."""
        return iter_coroutine(
            self._service().renew_task(
                self._target,
                task_id,
                claim=claim,
                generation=generation,
                token=token,
                lease_seconds=lease_seconds,
            )
        )

    def complete_task(
        self,
        task_id: str,
        text: str | None = None,
        *,
        claim: TaskClaim | None = None,
        generation: int | None = None,
        token: str | None = None,
    ) -> Task:
        """Mark a claimed task completed."""
        return iter_coroutine(
            self._service().complete_task(
                self._target,
                task_id,
                text,
                claim=claim,
                generation=generation,
                token=token,
            )
        )

    def fail_task(
        self,
        task_id: str,
        text: str,
        *,
        claim: TaskClaim | None = None,
        generation: int | None = None,
        token: str | None = None,
        cascade_cancel: bool = False,
    ) -> Task:
        """Mark a claimed task failed."""
        return iter_coroutine(
            self._service().fail_task(
                self._target,
                task_id,
                text,
                claim=claim,
                generation=generation,
                token=token,
                cascade_cancel=cascade_cancel,
            )
        )

    def cancel_task(
        self,
        task_id: str,
        text: str,
        *,
        cascade_cancel: bool = False,
    ) -> Task:
        """Cancel an open task."""
        return iter_coroutine(
            self._service().cancel_task(
                self._target,
                task_id,
                text,
                cascade_cancel=cascade_cancel,
            )
        )

    def release_task(
        self,
        task_id: str,
        *,
        claim: TaskClaim | None = None,
        generation: int | None = None,
        token: str | None = None,
    ) -> Task:
        """Release an active task claim."""
        return iter_coroutine(
            self._service().release_task(
                self._target,
                task_id,
                claim=claim,
                generation=generation,
                token=token,
            )
        )

    def block_task(
        self,
        task_id: str,
        text: str,
        *,
        block_kind: str | None = None,
        claim: TaskClaim | None = None,
        generation: int | None = None,
        token: str | None = None,
    ) -> Task:
        """Block a task with a reason and optional kind."""
        return iter_coroutine(
            self._service().block_task(
                self._target,
                task_id,
                text,
                block_kind=block_kind,
                claim=claim,
                generation=generation,
                token=token,
            )
        )

    def unblock_task(self, task_id: str) -> Task:
        """Unblock a held task."""
        return iter_coroutine(self._service().unblock_task(self._target, task_id))

    def reopen_task(self, task_id: str) -> Task:
        """Reopen a finished task."""
        return iter_coroutine(self._service().reopen_task(self._target, task_id))

    def set_task_needs(
        self,
        task_id: str,
        needs: Sequence[str],
    ) -> Task:
        """Replace a task's prerequisite task IDs."""
        return iter_coroutine(self._service().set_task_needs(self._target, task_id, needs))


def sync_board(
    *,
    name: str | None = None,
    team: str | None = None,
    ensure: bool = True,
    url: str | None = None,
    sqlite: str | Path | None = None,
    principal: str | None = None,
    clock: Callable[[], float] | None = None,
) -> SyncBoard:
    """Create a lazy synchronous Board handle with zero I/O.

    Args:
        name: Optional named board within the team (1..64 chars, no ``/``).
            Omit for the team's default board.
        team: Optional Vercel team ID (``team_...``) or slug for hosted mode.
        ensure: Whether to create a named board on first use if it does not yet
            exist. Pass ``False`` to fail with :class:`BoardNotFoundError`
            instead.
    """
    return SyncBoard(
        name=name,
        team=team,
        ensure=ensure,
        url=url,
        sqlite=sqlite,
        principal=principal,
        clock=clock,
    )


class SyncBoardClient:
    """Standalone synchronous client owning its own SDK session.

    Construction is lazy and performs no I/O; use ``with`` or call
    :meth:`close` when finished.
    """

    def __init__(self, *, _session: SyncSdkSession) -> None:
        self._session = _session

    @classmethod
    def create(
        cls,
        *,
        options: SyncBoardServiceOptions | None = None,
        httpx_client_factory: HttpxClientFactory | None = None,
    ) -> Self:
        """Create a standalone sync Board client."""
        session = SyncSdkSession(
            service_options=collect_service_options([options] if options is not None else None),
            httpx_client_factory=httpx_client_factory,
        )
        return cls(_session=session)

    def board(
        self,
        *,
        name: str | None = None,
        team: str | None = None,
        ensure: bool = True,
    ) -> SyncBoard:
        """Return a Board handle pinned to this client's session."""
        return SyncBoard(name=name, team=team, ensure=ensure, _session=self._session)

    def close(self) -> None:
        """Close resources owned by this client."""
        self._session.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.close()


__all__ = [
    "SyncBoard",
    "SyncBoardClient",
    "sync_board",
]
