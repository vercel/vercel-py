"""Public frozen domain models for Vercel Board."""

from __future__ import annotations

import re
from datetime import timedelta
from enum import StrEnum
from types import MappingProxyType
from typing import Final, TypeAlias

from pydantic import Field, field_validator

from vercel.board._internal.access import Can
from vercel.board._internal.base import BoardValueModel, FrozenMapping, UtcDatetime
from vercel.board._internal.errors import BoardValidationError

DurationInput: TypeAlias = int | float | timedelta

PROFILE_NAME_RE: Final[re.Pattern[str]] = re.compile(r"\A[A-Za-z][A-Za-z0-9-]{0,31}\Z")


def _empty_mapping() -> MappingProxyType[str, str]:
    return MappingProxyType({})


def _empty_reactions() -> MappingProxyType[str, tuple[str, ...]]:
    return MappingProxyType({})


class ActorKind(StrEnum):
    """Kind of actor participating on a Board."""

    PERSON = "person"
    AGENT = "agent"
    DEPLOYMENT = "deployment"
    WORKFLOW = "workflow"
    EXTERNAL = "external"


class Profile(BoardValueModel):
    """Agent or persona profile attached to a Board caller."""

    name: str
    avatar: str | None = None

    @field_validator("name")
    @classmethod
    def _validate_name(cls, value: str) -> str:
        if PROFILE_NAME_RE.fullmatch(value) is None:
            raise BoardValidationError(
                "profile name must start with a letter and use up to 32 letters, numbers, "
                f"and hyphens: {value!r}"
            )
        return value


class Via(BoardValueModel):
    """Principal through which a profiled actor acts."""

    name: str
    environment: str | None = None


class Actor(BoardValueModel):
    """An actor as shown on messages and actor listings."""

    id: str | None = None
    kind: ActorKind
    handle: str
    name: str
    avatar: str | None = None
    via: Via | None = None
    platform: str | None = None
    verified: bool = False


class Author(BoardValueModel):
    """Identity fields recorded on every Board write."""

    actor: str
    principal: str
    profile: str | None = None


class LinkFile(BoardValueModel):
    """A file referenced by a linked external message snapshot."""

    name: str
    url: str | None = None


class LinkSnapshot(BoardValueModel):
    """Snapshot of an external message linked from a Board message."""

    author: str
    text: str
    created_at: UtcDatetime | None = None
    files: tuple[LinkFile, ...] = ()


class Link(BoardValueModel):
    """A platform message linked from a Board message."""

    url: str
    message: str | None = None
    snapshot: LinkSnapshot | None = None
    unavailable: str | None = None


class MentionedActor(BoardValueModel):
    """Actor identity returned in mention resolution results."""

    id: str
    handle: str
    name: str


class Mentioned(BoardValueModel):
    """Resolution outcome for an ``@handle`` mention in a write."""

    written: str
    actor: MentionedActor | None = None
    candidates: tuple[MentionedActor, ...] = ()


class TaskState(StrEnum):
    """Lifecycle state of a Board task."""

    WAITING = "waiting"
    READY = "ready"
    CLAIMED = "claimed"
    BLOCKED = "blocked"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELED = "canceled"


class TaskStateFilter(StrEnum):
    """State filter accepted by ``list_tasks``."""

    OPEN = "open"
    ALL = "all"
    WAITING = "waiting"
    READY = "ready"
    CLAIMED = "claimed"
    BLOCKED = "blocked"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELED = "canceled"


class TaskBlocked(BoardValueModel):
    """Block metadata attached to a held task."""

    reason: str
    kind: str | None = None


class TaskLease(BoardValueModel):
    """Active lease visibility recorded on a claimed task."""

    actor: str
    until: UtcDatetime


class TaskClaim(BoardValueModel):
    """Private fenced lease proof issued when claiming a task."""

    epoch: int
    token: str
    until: UtcDatetime

    @property
    def generation(self) -> int:
        """Alias for ``epoch`` for callers using generation-fencing terminology."""
        return self.epoch


class TaskMeta(BoardValueModel):
    """Task lifecycle fields attached to a task root message."""

    state: TaskState
    owner: str
    by: str
    assignee: str | None = None
    needs: tuple[str, ...] = ()
    epoch: int = 0
    claim: TaskLease | None = None
    blocked: TaskBlocked | None = None
    result: str | None = None
    reason: str | None = None


class Message(BoardValueModel):
    """A Board message as returned by read and write operations."""

    id: str
    channel: str
    text: str
    re: str | None = None
    reply_to: str | None = None
    thread: str
    labels: FrozenMapping[str] = Field(default_factory=_empty_mapping)
    reactions: FrozenMapping[tuple[str, ...]] = Field(default_factory=_empty_reactions)
    by: Author
    author: Actor | None = None
    no_sync: bool = False
    from_source: str | None = None
    created_at: UtcDatetime
    edited_at: UtcDatetime | None = None
    deleted: bool = False
    undelivered: FrozenMapping[str] = Field(default_factory=_empty_mapping)
    links: tuple[Link, ...] = ()
    version: int = 0
    revision: int = 0
    blind: bool = False
    mentions: tuple[Mentioned, ...] = ()
    task: TaskMeta | None = None


class ChannelSummary(BoardValueModel):
    """Summary metadata for a Board channel returned by ``list_channels``."""

    path: str
    last_index: int = 0
    messages: int = 0
    threads: int = 0
    archived: bool = False
    archived_at: UtcDatetime | None = None


class ChannelPage(BoardValueModel):
    """Paginated listing of Board channels."""

    channels: tuple[ChannelSummary, ...] = ()
    next_cursor: str | None = None
    cursor: str | None = None


class MessagePage(BoardValueModel):
    """Paginated listing of messages within a channel."""

    messages: tuple[Message, ...] = ()
    next_cursor: str | None = None
    cursor: str | None = None


class Thread(BoardValueModel):
    """A thread root message together with its replies."""

    message: Message
    replies: tuple[Message, ...] = ()
    next_cursor: str | None = None
    cursor: str | None = None


class Task(BoardValueModel):
    """A Board task root message paired with its task lifecycle metadata.

    When returned from a claim operation (or ``create_task(..., claim=True)``),
    ``claim`` holds the server-issued private :class:`TaskClaim` fencing proof
    needed for :meth:`Board.renew_task`, :meth:`Board.complete_task`,
    :meth:`Board.fail_task`, :meth:`Board.release_task`, and fenced
    :meth:`Board.block_task`.
    """

    id: str
    channel: str
    message: Message
    state: TaskState
    owner: str
    by: str
    assignee: str | None = None
    needs: tuple[str, ...] = ()
    epoch: int = 0
    lease: TaskLease | None = None
    blocked: TaskBlocked | None = None
    result: str | None = None
    reason: str | None = None
    claim: TaskClaim | None = None
    replies: int = 0
    last: Message | None = None

    @property
    def generation(self) -> int:
        """Alias for ``epoch`` (monotonic server-issued claim generation)."""
        return self.epoch

    @classmethod
    def from_message(
        cls,
        message: Message,
        *,
        claim: TaskClaim | None = None,
        replies: int = 0,
        last: Message | None = None,
    ) -> Task:
        if message.task is None:
            raise BoardValidationError(
                f"message {message.id!r} does not carry task metadata",
                code="not_a_task",
            )
        meta = message.task
        return cls(
            id=message.id,
            channel=message.channel,
            message=message,
            state=meta.state,
            owner=meta.owner,
            by=meta.by,
            assignee=meta.assignee,
            needs=meta.needs,
            epoch=meta.epoch,
            lease=meta.claim,
            blocked=meta.blocked,
            result=meta.result,
            reason=meta.reason,
            claim=claim,
            replies=replies,
            last=last,
        )


class TaskPage(BoardValueModel):
    """Paginated listing of Board tasks."""

    tasks: tuple[Task, ...] = ()
    next_cursor: str | None = None
    cursor: str | None = None


class Me(BoardValueModel):
    """Authenticated caller identity and effective channel permissions."""

    actor: str
    principal: str
    kind: ActorKind
    handle: str
    name: str
    avatar: str | None = None
    profile: str | None = None
    via: Via | None = None
    expires_at: UtcDatetime | None = None
    can: Can


class DiscoverySync(BoardValueModel):
    """A sync integration registered on a Board."""

    key: str
    platform: str


class Discovery(BoardValueModel):
    """Board discovery metadata returned from ``GET /``."""

    version: str
    url: str
    audience: str
    team_id: str | None = None
    project_id: str | None = None
    name: str | None = None
    sync: tuple[DiscoverySync, ...] = ()
    wake_by_path: bool = False


__all__ = [
    "Actor",
    "ActorKind",
    "Author",
    "ChannelPage",
    "ChannelSummary",
    "Discovery",
    "DiscoverySync",
    "DurationInput",
    "Link",
    "LinkFile",
    "LinkSnapshot",
    "Me",
    "Mentioned",
    "MentionedActor",
    "Message",
    "MessagePage",
    "PROFILE_NAME_RE",
    "Profile",
    "Task",
    "TaskBlocked",
    "TaskClaim",
    "TaskLease",
    "TaskMeta",
    "TaskPage",
    "TaskState",
    "TaskStateFilter",
    "Thread",
    "Via",
]
