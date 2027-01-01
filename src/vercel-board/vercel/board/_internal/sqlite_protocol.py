"""Embedded SQLite local transport for Vercel Board."""

from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import sqlite3
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Final
from urllib.parse import unquote, urlparse

from vercel.board._internal.access import Can, Permission
from vercel.board._internal.api_client import RequestContext, _BoardProtocol
from vercel.board._internal.errors import (
    BoardClaimLostError,
    BoardConflictError,
    BoardLabelConflictError,
    BoardNewerMessageError,
    BoardNotFoundError,
    BoardPermissionError,
    BoardRevisionConflictError,
    BoardValidationError,
    ErrorOrigin,
)
from vercel.board._internal.models import (
    Actor,
    ActorKind,
    Author,
    ChannelPage,
    ChannelSummary,
    Discovery,
    Me,
    Mentioned,
    MentionedActor,
    Message,
    MessagePage,
    Profile,
    Task,
    TaskBlocked,
    TaskClaim,
    TaskLease,
    TaskMeta,
    TaskPage,
    TaskState,
    Thread,
    Via,
)

DEFAULT_SQLITE_PRINCIPAL: Final[str] = "local:sqlite:default"
DEFAULT_LEASE_SECONDS: Final[float] = 900.0
_MENTION_RE: Final[re.Pattern[str]] = re.compile(
    r"```[\s\S]*?```|`[^`\n]*`|(?<![\w@.-])@([A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?)"
    r"(?!:\S|[A-Za-z0-9_/-])"
)

_SCHEMA: Final[str] = """
CREATE TABLE IF NOT EXISTS board_channels (
    path TEXT PRIMARY KEY,
    archived_at TEXT
);
CREATE TABLE IF NOT EXISTS board_messages (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT UNIQUE NOT NULL,
    channel TEXT NOT NULL,
    text TEXT NOT NULL,
    re TEXT,
    reply_to TEXT,
    thread TEXT NOT NULL,
    labels_json TEXT NOT NULL,
    reactions_json TEXT NOT NULL,
    attachments_json TEXT NOT NULL,
    no_sync INTEGER NOT NULL DEFAULT 0,
    principal TEXT NOT NULL,
    profile TEXT,
    avatar TEXT,
    idempotency_key TEXT UNIQUE,
    created_at TEXT NOT NULL,
    edited_at TEXT,
    deleted INTEGER NOT NULL DEFAULT 0,
    version INTEGER NOT NULL DEFAULT 1,
    revision INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS ix_board_messages_channel_seq ON board_messages(channel, seq);
CREATE INDEX IF NOT EXISTS ix_board_messages_thread_seq ON board_messages(thread, seq);
CREATE TABLE IF NOT EXISTS board_tasks (
    id TEXT PRIMARY KEY REFERENCES board_messages(id),
    channel TEXT NOT NULL,
    owner TEXT NOT NULL,
    by_actor TEXT NOT NULL,
    assignee TEXT,
    needs_json TEXT NOT NULL,
    state TEXT NOT NULL,
    epoch INTEGER NOT NULL DEFAULT 0,
    claim_actor TEXT,
    claim_token_hash TEXT,
    lease_expires_at REAL,
    block_kind TEXT,
    block_reason TEXT,
    result TEXT,
    reason TEXT
);
CREATE INDEX IF NOT EXISTS ix_board_tasks_channel_state ON board_tasks(channel, state);
"""


def parse_sqlite_target(value: str | Path) -> str:
    """Normalize a SQLite path or ``sqlite://`` URL to a ``sqlite3.connect`` target."""
    if isinstance(value, Path):
        return str(value)
    raw = value.strip()
    if not raw:
        raise BoardValidationError("sqlite target must not be empty", code="invalid_sqlite")
    if raw == ":memory:":
        return ":memory:"
    if raw.startswith("sqlite:"):
        if raw in ("sqlite:///:memory:", "sqlite://:memory:", "sqlite::memory:"):
            return ":memory:"
        parsed = urlparse(raw)
        if parsed.scheme != "sqlite":
            raise BoardValidationError(f"invalid sqlite URL: {value!r}", code="invalid_sqlite")
        path = unquote(parsed.path)
        if raw.startswith("sqlite:////"):
            target = path[1:]
        elif raw.startswith("sqlite:///"):
            target = path[1:]
        else:
            raise BoardValidationError(f"invalid sqlite URL: {value!r}", code="invalid_sqlite")
        if not target:
            raise BoardValidationError(f"invalid sqlite URL: {value!r}", code="invalid_sqlite")
        return target
    return raw


def is_sqlite_url(url: str | None) -> bool:
    return isinstance(url, str) and url.strip().startswith("sqlite:")


def _iso_utc(ts: float) -> str:
    return datetime.fromtimestamp(ts, UTC).isoformat()


def _parse_dt(raw: str) -> datetime:
    return datetime.fromisoformat(raw).astimezone(UTC)


def _hash_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _channel_matches(channel: str, filter_channel: str | None) -> bool:
    if filter_channel is None:
        return True
    if filter_channel.endswith("/"):
        return channel == filter_channel[:-1] or channel.startswith(filter_channel)
    return channel == filter_channel


def _actor_parts(principal: str, profile: Profile | None) -> tuple[Author, Actor]:
    profile_name = profile.name if profile is not None else None
    avatar = profile.avatar if profile is not None else None
    actor_id = f"{principal}+{profile_name.lower()}" if profile_name else principal
    handle = profile_name or principal.rsplit(":", 1)[-1]
    author = Author(actor=actor_id, principal=principal, profile=profile_name)
    actor = Actor(
        id=actor_id,
        kind=ActorKind.AGENT if profile_name else ActorKind.PERSON,
        handle=handle,
        name=handle,
        avatar=avatar,
        via=Via(name=principal, environment=None) if profile_name else None,
        verified=True,
    )
    return author, actor


def _require_can(ctx: RequestContext, permission: Permission, channel: str) -> None:
    if ctx.can is not None and not ctx.can.allows(permission, channel):
        raise BoardPermissionError(
            f"handle scope denies {permission.value!r} on channel {channel!r}",
            code="forbidden",
            status_code=403,
            origin=ErrorOrigin.BOARD,
        )


def _idempotency_key(principal: str, profile: Profile | None, raw_key: str) -> str:
    profile_name = profile.name if profile is not None else None
    digest = hashlib.sha256(json.dumps([principal, profile_name, raw_key]).encode()).hexdigest()
    return f"sqlite-idem:{digest}"


class _SqliteBoardProtocol(_BoardProtocol):
    """Embedded SQLite implementation of ``_BoardProtocol``."""

    def __init__(
        self,
        *,
        database: str,
        principal: str = DEFAULT_SQLITE_PRINCIPAL,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self._database = database
        self._principal = principal
        self._clock = clock or time.time
        self._lock = threading.RLock()
        if database != ":memory:":
            parent = os.path.dirname(os.path.abspath(database))
            if parent:
                os.makedirs(parent, exist_ok=True)
        self._conn = sqlite3.connect(database, check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA foreign_keys = ON")
        if database != ":memory:":
            self._conn.execute("PRAGMA journal_mode = WAL")
        self._conn.executescript(_SCHEMA)
        row = self._conn.execute("SELECT COALESCE(MAX(version), 0) FROM board_messages").fetchone()
        self._version_seq = int(row[0]) if row is not None else 0

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _next_version(self) -> int:
        self._version_seq += 1
        return self._version_seq

    def _now(self) -> float:
        return float(self._clock())

    def _dependencies_satisfied(self, needs: Sequence[str]) -> bool:
        if not needs:
            return True
        placeholders = ",".join("?" for _ in needs)
        rows = self._conn.execute(
            f"SELECT id, state FROM board_tasks WHERE id IN ({placeholders})",
            tuple(needs),
        ).fetchall()
        states = {str(r["id"]): str(r["state"]) for r in rows}
        return all(states.get(dep) == TaskState.COMPLETED.value for dep in needs)

    def _effective_task_state(self, task_row: sqlite3.Row, *, now: float) -> TaskState:
        raw_state = str(task_row["state"])
        if raw_state in (
            TaskState.COMPLETED.value,
            TaskState.FAILED.value,
            TaskState.CANCELED.value,
            TaskState.BLOCKED.value,
        ):
            return TaskState(raw_state)
        if raw_state == TaskState.CLAIMED.value:
            expires = task_row["lease_expires_at"]
            if expires is not None and float(expires) > now:
                return TaskState.CLAIMED
        needs = json.loads(task_row["needs_json"])
        return TaskState.READY if self._dependencies_satisfied(needs) else TaskState.WAITING

    def _row_to_task_meta(self, task_row: sqlite3.Row, *, now: float) -> TaskMeta:
        needs = tuple(json.loads(task_row["needs_json"]))
        state = self._effective_task_state(task_row, now=now)
        claim: TaskLease | None = None
        if state is TaskState.CLAIMED and task_row["claim_actor"] is not None:
            expires_at = task_row["lease_expires_at"]
            if expires_at is not None:
                claim = TaskLease(
                    actor=str(task_row["claim_actor"]),
                    until=datetime.fromtimestamp(float(expires_at), UTC),
                )
        blocked: TaskBlocked | None = None
        if state is TaskState.BLOCKED and task_row["block_reason"] is not None:
            blocked = TaskBlocked(
                reason=str(task_row["block_reason"]),
                kind=task_row["block_kind"],
            )
        return TaskMeta(
            state=state,
            owner=str(task_row["owner"]),
            by=str(task_row["by_actor"]),
            assignee=task_row["assignee"],
            needs=needs,
            epoch=int(task_row["epoch"]),
            claim=claim,
            blocked=blocked,
            result=task_row["result"],
            reason=task_row["reason"],
        )

    def _row_to_message(
        self,
        row: sqlite3.Row,
        *,
        mentions: Sequence[Mentioned] = (),
        now: float | None = None,
    ) -> Message:
        profile_name = row["profile"]
        profile = Profile(name=profile_name, avatar=row["avatar"]) if profile_name else None
        author, actor = _actor_parts(str(row["principal"]), profile)
        deleted = bool(row["deleted"])
        raw_labels = {} if deleted else json.loads(row["labels_json"])
        raw_reactions = {} if deleted else json.loads(row["reactions_json"])
        task_meta: TaskMeta | None = None
        if row["re"] is None:
            task_row = self._conn.execute(
                "SELECT * FROM board_tasks WHERE id = ?",
                (row["id"],),
            ).fetchone()
            if task_row is not None:
                task_meta = self._row_to_task_meta(
                    task_row, now=self._now() if now is None else now
                )
        return Message(
            id=str(row["id"]),
            channel=str(row["channel"]),
            text="" if deleted else str(row["text"]),
            re=row["re"],
            reply_to=row["reply_to"],
            thread=str(row["thread"]),
            labels=MappingProxyType(dict(raw_labels)),
            reactions=MappingProxyType({k: tuple(v) for k, v in raw_reactions.items()}),
            by=author,
            author=actor,
            no_sync=bool(row["no_sync"]),
            created_at=_parse_dt(str(row["created_at"])),
            edited_at=_parse_dt(str(row["edited_at"])) if row["edited_at"] else None,
            deleted=deleted,
            version=int(row["version"]),
            revision=int(row["revision"]),
            mentions=tuple(mentions),
            task=task_meta,
        )

    def _extract_mentions(
        self, text: str, ctx: RequestContext
    ) -> tuple[str, tuple[Mentioned, ...]]:
        if "@" not in text:
            return text, ()
        rows = self._conn.execute(
            "SELECT DISTINCT channel, principal, profile, avatar FROM board_messages"
        ).fetchall()
        by_handle: dict[str, dict[str, MentionedActor]] = {}
        for r in rows:
            if ctx.can is not None and not ctx.can.allows(Permission.READ, str(r["channel"])):
                continue
            prof = Profile(name=r["profile"], avatar=r["avatar"]) if r["profile"] else None
            _, actor = _actor_parts(str(r["principal"]), prof)
            assert actor.id is not None
            by_handle.setdefault(actor.handle.lower(), {})[actor.id] = MentionedActor(
                id=actor.id, handle=actor.handle, name=actor.name
            )
        found: dict[str, Mentioned] = {}

        def _replace(match: re.Match[str]) -> str:
            handle = match.group(1)
            if handle is None:
                return match.group(0)
            written = match.group(0)
            candidates = tuple(by_handle.get(handle.lower(), {}).values())
            resolved = candidates[0] if len(candidates) == 1 else None
            found.setdefault(
                written.lower(),
                Mentioned(
                    written=written,
                    actor=resolved,
                    candidates=() if resolved is not None else candidates,
                ),
            )
            return f"@[{resolved.id}]" if resolved is not None else written

        return _MENTION_RE.sub(_replace, text), tuple(found.values())

    def _ensure_channel(self, channel: str) -> None:
        self._conn.execute("INSERT OR IGNORE INTO board_channels(path) VALUES (?)", (channel,))

    def _get_message_row(self, message_id: str) -> sqlite3.Row:
        row = self._conn.execute(
            "SELECT * FROM board_messages WHERE id = ?", (message_id,)
        ).fetchone()
        if row is None:
            raise BoardNotFoundError(
                f"Message {message_id!r} not found",
                code="message_not_found",
                status_code=404,
                origin=ErrorOrigin.BOARD,
            )
        return row

    def _get_task_rows(self, task_id: str) -> tuple[sqlite3.Row, sqlite3.Row]:
        task_row = self._conn.execute(
            "SELECT * FROM board_tasks WHERE id = ?", (task_id,)
        ).fetchone()
        if task_row is None:
            raise BoardNotFoundError(
                f"Task {task_id!r} not found",
                code="not_a_task",
                status_code=404,
                origin=ErrorOrigin.BOARD,
            )
        return self._get_message_row(task_id), task_row

    def _build_task(
        self,
        msg_row: sqlite3.Row,
        *,
        claim: TaskClaim | None = None,
        now: float | None = None,
    ) -> Task:
        ts = self._now() if now is None else now
        msg = self._row_to_message(msg_row, now=ts)
        reply_rows = self._conn.execute(
            "SELECT * FROM board_messages WHERE re = ? AND deleted = 0 ORDER BY seq ASC",
            (msg.id,),
        ).fetchall()
        last_msg = self._row_to_message(reply_rows[-1], now=ts) if reply_rows else None
        return Task.from_message(msg, claim=claim, replies=len(reply_rows), last=last_msg)

    def _validate_needs_dag(self, task_id: str, needs: Sequence[str], ctx: RequestContext) -> None:
        for dep_id in needs:
            if dep_id == task_id:
                raise BoardValidationError("a task cannot depend on itself", code="invalid_needs")
            dep = self._conn.execute(
                "SELECT channel, state FROM board_tasks WHERE id = ?", (dep_id,)
            ).fetchone()
            if dep is None or str(dep["state"]) == TaskState.CANCELED.value:
                raise BoardValidationError(
                    f"invalid prerequisite task {dep_id!r}", code="invalid_needs"
                )
            _require_can(ctx, Permission.READ, str(dep["channel"]))
        stack = list(needs)
        visited: set[str] = set()
        while stack:
            current = stack.pop()
            if current == task_id:
                raise BoardConflictError(
                    "task dependency cycle detected",
                    code="invalid_needs",
                    status_code=409,
                    origin=ErrorOrigin.BOARD,
                )
            if current in visited:
                continue
            visited.add(current)
            row = self._conn.execute(
                "SELECT needs_json FROM board_tasks WHERE id = ?", (current,)
            ).fetchone()
            if row is not None:
                stack.extend(json.loads(row["needs_json"]))

    def _cascade_cancel_dependents(self, root_id: str, *, reason: str) -> None:
        queue = [root_id]
        seen: set[str] = {root_id}
        while queue:
            dep_id = queue.pop(0)
            rows = self._conn.execute(
                "SELECT id, needs_json FROM board_tasks "
                "WHERE state NOT IN ('completed', 'failed', 'canceled')"
            ).fetchall()
            for row in rows:
                tid = str(row["id"])
                if tid not in seen and dep_id in json.loads(row["needs_json"]):
                    seen.add(tid)
                    self._conn.execute(
                        "UPDATE board_tasks SET state = 'canceled', claim_actor = NULL, "
                        "claim_token_hash = NULL, lease_expires_at = NULL, "
                        "block_kind = NULL, block_reason = NULL, reason = ? WHERE id = ?",
                        (reason, tid),
                    )
                    queue.append(tid)

    def _verify_active_claim(
        self, task_row: sqlite3.Row, *, generation: int, token: str, now: float
    ) -> None:
        expires = task_row["lease_expires_at"]
        if (
            str(task_row["state"]) != TaskState.CLAIMED.value
            or int(task_row["epoch"]) != generation
            or task_row["claim_token_hash"] != _hash_token(token)
            or expires is None
            or float(expires) <= now
        ):
            raise BoardClaimLostError(
                f"Task {task_row['id']!r} claim is no longer active",
                code="claim_lost",
                status_code=409,
                origin=ErrorOrigin.BOARD,
            )

    def _parse_seq_cursor(self, cursor: str) -> int:
        if cursor.isascii() and cursor.isdecimal():
            return int(cursor)
        row = self._conn.execute(
            "SELECT seq FROM board_messages WHERE id = ?", (cursor,)
        ).fetchone()
        if row is not None:
            return int(row["seq"])
        raise BoardValidationError(f"invalid cursor {cursor!r}", code="invalid_cursor")

    async def discovery(self, ctx: RequestContext) -> Discovery:
        url = (
            "sqlite:///:memory:" if self._database == ":memory:" else f"sqlite:///{self._database}"
        )
        return Discovery(
            version="sqlite-embedded",
            url=url,
            audience=url,
            name=ctx.board_name or "local",
        )

    async def me(self, ctx: RequestContext) -> Me:
        author, actor = _actor_parts(self._principal, ctx.profile)
        return Me(
            actor=author.actor,
            principal=author.principal,
            kind=actor.kind,
            handle=actor.handle,
            name=actor.name,
            avatar=actor.avatar,
            profile=author.profile,
            via=actor.via,
            can=ctx.can if ctx.can is not None else Can.from_input("all"),
        )

    async def post(
        self,
        ctx: RequestContext,
        *,
        channel: str,
        text: str,
        labels: Mapping[str, str],
        attachments: Sequence[str],
        sync: Sequence[str],
        no_sync: bool,
        idempotency_key: str | None,
    ) -> Message:
        del sync
        _require_can(ctx, Permission.POST, channel)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                idem = (
                    _idempotency_key(self._principal, ctx.profile, idempotency_key)
                    if idempotency_key is not None
                    else None
                )
                if idem is not None:
                    prior = self._conn.execute(
                        "SELECT * FROM board_messages WHERE idempotency_key = ?", (idem,)
                    ).fetchone()
                    if prior is not None:
                        if str(prior["channel"]) != channel or prior["re"] is not None:
                            raise BoardConflictError(
                                "idempotency key belongs to a different write",
                                code="duplicate_id",
                                status_code=409,
                                origin=ErrorOrigin.BOARD,
                            )
                        self._conn.execute("COMMIT")
                        return self._row_to_message(prior)
                settled_text, mentions = self._extract_mentions(text, ctx)
                msg_id = f"msg_{secrets.token_hex(12)}"
                self._ensure_channel(channel)
                self._conn.execute(
                    "INSERT INTO board_messages "
                    "(id, channel, text, re, reply_to, thread, labels_json, reactions_json, "
                    "attachments_json, no_sync, principal, profile, avatar, idempotency_key, "
                    "created_at, version, revision) "
                    "VALUES (?, ?, ?, NULL, NULL, ?, ?, '{}', ?, ?, ?, ?, ?, ?, ?, ?, 1)",
                    (
                        msg_id,
                        channel,
                        settled_text,
                        msg_id,
                        json.dumps(dict(labels)),
                        json.dumps(list(attachments)),
                        int(no_sync),
                        self._principal,
                        ctx.profile.name if ctx.profile else None,
                        ctx.profile.avatar if ctx.profile else None,
                        idem,
                        _iso_utc(self._now()),
                        self._next_version(),
                    ),
                )
                row = self._get_message_row(msg_id)
                self._conn.execute("COMMIT")
                return self._row_to_message(row, mentions=mentions)
            except BaseException:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    async def reply(
        self,
        ctx: RequestContext,
        *,
        message_id: str,
        text: str,
        labels: Mapping[str, str],
        attachments: Sequence[str],
        no_sync: bool,
        idempotency_key: str | None,
        after: str | None,
    ) -> Message:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                target_row = self._get_message_row(message_id)
                channel = str(target_row["channel"])
                _require_can(ctx, Permission.READ, channel)
                _require_can(ctx, Permission.POST, channel)
                root_id = str(target_row["thread"])
                reply_to = None if message_id == root_id else message_id
                idem = (
                    _idempotency_key(self._principal, ctx.profile, idempotency_key)
                    if idempotency_key is not None
                    else None
                )
                if idem is not None:
                    prior = self._conn.execute(
                        "SELECT * FROM board_messages WHERE idempotency_key = ?", (idem,)
                    ).fetchone()
                    if prior is not None:
                        if str(prior["channel"]) != channel or prior["re"] != root_id:
                            raise BoardConflictError(
                                "idempotency key belongs to a different write",
                                code="duplicate_id",
                                status_code=409,
                                origin=ErrorOrigin.BOARD,
                            )
                        self._conn.execute("COMMIT")
                        return self._row_to_message(prior)
                if after is not None:
                    latest = self._conn.execute(
                        "SELECT id FROM board_messages WHERE thread = ? ORDER BY seq DESC LIMIT 1",
                        (root_id,),
                    ).fetchone()
                    if latest is not None and str(latest["id"]) != after:
                        raise BoardNewerMessageError(
                            "thread has newer messages",
                            code="newer_message",
                            status_code=409,
                            origin=ErrorOrigin.BOARD,
                        )
                settled_text, mentions = self._extract_mentions(text, ctx)
                msg_id = f"msg_{secrets.token_hex(12)}"
                self._conn.execute(
                    "INSERT INTO board_messages "
                    "(id, channel, text, re, reply_to, thread, labels_json, reactions_json, "
                    "attachments_json, no_sync, principal, profile, avatar, idempotency_key, "
                    "created_at, version, revision) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, '{}', ?, ?, ?, ?, ?, ?, ?, ?, 1)",
                    (
                        msg_id,
                        channel,
                        settled_text,
                        root_id,
                        reply_to,
                        root_id,
                        json.dumps(dict(labels)),
                        json.dumps(list(attachments)),
                        int(no_sync),
                        self._principal,
                        ctx.profile.name if ctx.profile else None,
                        ctx.profile.avatar if ctx.profile else None,
                        idem,
                        _iso_utc(self._now()),
                        self._next_version(),
                    ),
                )
                row = self._get_message_row(msg_id)
                self._conn.execute("COMMIT")
                return self._row_to_message(row, mentions=mentions)
            except BaseException:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    async def edit(
        self, ctx: RequestContext, *, message_id: str, text: str, revision: int | None
    ) -> None:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._get_message_row(message_id)
                channel = str(row["channel"])
                _require_can(ctx, Permission.READ, channel)
                _require_can(ctx, Permission.POST, channel)
                if revision is not None and int(row["revision"]) != revision:
                    raise BoardRevisionConflictError(
                        "message revision mismatch",
                        code="revision_conflict",
                        status_code=409,
                        origin=ErrorOrigin.BOARD,
                    )
                settled_text, _ = self._extract_mentions(text, ctx)
                self._conn.execute(
                    "UPDATE board_messages SET text = ?, edited_at = ?, "
                    "revision = revision + 1, version = ? WHERE id = ?",
                    (settled_text, _iso_utc(self._now()), self._next_version(), message_id),
                )
                self._conn.execute("COMMIT")
            except BaseException:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    async def delete(self, ctx: RequestContext, *, message_id: str, revision: int | None) -> None:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._get_message_row(message_id)
                channel = str(row["channel"])
                _require_can(ctx, Permission.READ, channel)
                _require_can(ctx, Permission.POST, channel)
                if revision is not None and int(row["revision"]) != revision:
                    raise BoardRevisionConflictError(
                        "message revision mismatch",
                        code="revision_conflict",
                        status_code=409,
                        origin=ErrorOrigin.BOARD,
                    )
                self._conn.execute(
                    "UPDATE board_messages SET deleted = 1, text = '', "
                    "revision = revision + 1, version = ? WHERE id = ?",
                    (self._next_version(), message_id),
                )
                self._conn.execute("COMMIT")
            except BaseException:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    async def react(
        self, ctx: RequestContext, *, message_id: str, emoji: str, remove: bool
    ) -> None:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._get_message_row(message_id)
                _require_can(ctx, Permission.REACT, str(row["channel"]))
                author, _ = _actor_parts(self._principal, ctx.profile)
                reactions: dict[str, list[str]] = json.loads(row["reactions_json"])
                actors = reactions.get(emoji, [])
                if remove:
                    actors = [a for a in actors if a != author.actor]
                    if actors:
                        reactions[emoji] = actors
                    else:
                        reactions.pop(emoji, None)
                elif author.actor not in actors:
                    actors.append(author.actor)
                    reactions[emoji] = actors
                self._conn.execute(
                    "UPDATE board_messages SET reactions_json = ?, version = ? WHERE id = ?",
                    (json.dumps(reactions), self._next_version(), message_id),
                )
                self._conn.execute("COMMIT")
            except BaseException:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    async def label(
        self,
        ctx: RequestContext,
        *,
        message_id: str,
        set_labels: Mapping[str, str],
        unset_keys: Sequence[str],
        if_labels: Mapping[str, str | None],
    ) -> None:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._get_message_row(message_id)
                _require_can(ctx, Permission.LABEL, str(row["channel"]))
                labels: dict[str, str] = json.loads(row["labels_json"])
                for key, expected in if_labels.items():
                    if labels.get(key) != expected:
                        raise BoardLabelConflictError(
                            f"label precondition failed for {key!r}",
                            code="label_conflict",
                            status_code=409,
                            origin=ErrorOrigin.BOARD,
                        )
                for key in unset_keys:
                    labels.pop(key, None)
                labels.update(set_labels)
                self._conn.execute(
                    "UPDATE board_messages SET labels_json = ?, version = ? WHERE id = ?",
                    (json.dumps(labels), self._next_version(), message_id),
                )
                self._conn.execute("COMMIT")
            except BaseException:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    async def get_posted(self, ctx: RequestContext, *, idempotency_key: str) -> Message:
        with self._lock:
            idem = _idempotency_key(self._principal, ctx.profile, idempotency_key)
            row = self._conn.execute(
                "SELECT * FROM board_messages WHERE idempotency_key = ?", (idem,)
            ).fetchone()
            if row is None:
                raise BoardNotFoundError(
                    f"No post found for idempotency key {idempotency_key!r}",
                    code="post_not_found",
                    status_code=404,
                    origin=ErrorOrigin.BOARD,
                )
            _require_can(ctx, Permission.READ, str(row["channel"]))
            return self._row_to_message(row)

    async def list_channels(
        self,
        ctx: RequestContext,
        *,
        prefix: str | None,
        after: str | None,
        limit: int | None,
    ) -> ChannelPage:
        page_limit = limit if limit is not None else 100
        with self._lock:
            rows = self._conn.execute(
                "SELECT path, archived_at FROM board_channels ORDER BY path ASC"
            ).fetchall()
            filtered = [
                r
                for r in rows
                if (ctx.can is None or ctx.can.allows(Permission.READ, str(r["path"])))
                and _channel_matches(str(r["path"]), prefix)
                and (after is None or str(r["path"]) > after)
            ]
            summaries: list[ChannelSummary] = []
            for r in filtered[:page_limit]:
                path = str(r["path"])
                stats = self._conn.execute(
                    "SELECT COALESCE(MAX(seq), 0), COUNT(*), "
                    "SUM(CASE WHEN re IS NULL THEN 1 ELSE 0 END) "
                    "FROM board_messages WHERE channel = ?",
                    (path,),
                ).fetchone()
                summaries.append(
                    ChannelSummary(
                        path=path,
                        last_index=int(stats[0]) if stats else 0,
                        messages=int(stats[1]) if stats else 0,
                        threads=int(stats[2] or 0) if stats else 0,
                        archived=r["archived_at"] is not None,
                        archived_at=_parse_dt(str(r["archived_at"])) if r["archived_at"] else None,
                    )
                )
            next_cursor = summaries[-1].path if len(filtered) > page_limit else None
            return ChannelPage(
                channels=tuple(summaries), next_cursor=next_cursor, cursor=str(self._version_seq)
            )

    async def read_channel(
        self,
        ctx: RequestContext,
        *,
        channel: str,
        limit: int | None,
        after: str | None,
        before: str | None,
    ) -> MessagePage:
        _require_can(ctx, Permission.READ, channel)
        page_limit = limit if limit is not None else 50
        with self._lock:
            now = self._now()
            if after is not None:
                after_seq = self._parse_seq_cursor(after)
                rows = self._conn.execute(
                    "SELECT * FROM board_messages WHERE channel = ? AND seq > ? "
                    "ORDER BY seq ASC LIMIT ?",
                    (channel, after_seq, page_limit + 1),
                ).fetchall()
                has_more = len(rows) > page_limit
                page_rows = rows[:page_limit]
                next_cursor = str(page_rows[-1]["seq"]) if has_more and page_rows else None
                cursor = str(page_rows[-1]["seq"]) if page_rows else after
            elif before is not None:
                before_seq = self._parse_seq_cursor(before)
                rows = self._conn.execute(
                    "SELECT * FROM board_messages WHERE channel = ? AND seq < ? "
                    "ORDER BY seq DESC LIMIT ?",
                    (channel, before_seq, page_limit + 1),
                ).fetchall()
                has_more = len(rows) > page_limit
                page_rows = list(reversed(rows[:page_limit]))
                next_cursor = str(page_rows[0]["seq"]) if has_more and page_rows else None
                cursor = str(page_rows[-1]["seq"]) if page_rows else before
            else:
                rows = self._conn.execute(
                    "SELECT * FROM board_messages WHERE channel = ? ORDER BY seq ASC LIMIT ?",
                    (channel, page_limit + 1),
                ).fetchall()
                has_more = len(rows) > page_limit
                page_rows = rows[:page_limit]
                next_cursor = str(page_rows[-1]["seq"]) if has_more and page_rows else None
                cursor = str(page_rows[-1]["seq"]) if page_rows else "0"
            return MessagePage(
                messages=tuple(self._row_to_message(r, now=now) for r in page_rows),
                next_cursor=next_cursor,
                cursor=cursor,
            )

    async def read_thread(
        self,
        ctx: RequestContext,
        *,
        thread_id: str,
        limit: int | None,
        after: str | None,
    ) -> Thread:
        page_limit = limit if limit is not None else 500
        with self._lock:
            now = self._now()
            target = self._get_message_row(thread_id)
            _require_can(ctx, Permission.READ, str(target["channel"]))
            root_id = str(target["thread"])
            root_row = self._get_message_row(root_id)
            after_seq = 0
            if after is not None:
                after_row = self._conn.execute(
                    "SELECT seq, thread FROM board_messages WHERE id = ?", (after,)
                ).fetchone()
                if after_row is None or str(after_row["thread"]) != root_id:
                    raise BoardValidationError(
                        "after cursor does not belong to this thread", code="invalid_after"
                    )
                after_seq = int(after_row["seq"])
            rows = self._conn.execute(
                "SELECT * FROM board_messages WHERE re = ? AND seq > ? ORDER BY seq ASC LIMIT ?",
                (root_id, after_seq, page_limit + 1),
            ).fetchall()
            has_more = len(rows) > page_limit
            replies = tuple(self._row_to_message(r, now=now) for r in rows[:page_limit])
            return Thread(
                message=self._row_to_message(root_row, now=now),
                replies=replies,
                next_cursor=replies[-1].id if has_more and replies else None,
                cursor=str(self._version_seq),
            )

    async def create_task(
        self,
        ctx: RequestContext,
        *,
        channel: str | None,
        text: str | None,
        thread_id: str | None,
        labels: Mapping[str, str],
        attachments: Sequence[str],
        no_sync: bool,
        needs: Sequence[str],
        assignee: str | None,
        claim: bool,
        lease_seconds: float | None,
        idempotency_key: str | None,
    ) -> Task:
        assert channel is not None and text is not None
        del thread_id
        _require_can(ctx, Permission.POST, channel)
        _require_can(ctx, Permission.LABEL, channel)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                now = self._now()
                author, _ = _actor_parts(self._principal, ctx.profile)
                if claim and assignee is not None and assignee != author.actor:
                    raise BoardConflictError(
                        "task is assigned to another actor",
                        code="task_assigned",
                        status_code=409,
                        origin=ErrorOrigin.BOARD,
                    )
                idem = (
                    _idempotency_key(self._principal, ctx.profile, idempotency_key)
                    if idempotency_key is not None
                    else None
                )
                if idem is not None:
                    prior = self._conn.execute(
                        "SELECT * FROM board_messages WHERE idempotency_key = ?", (idem,)
                    ).fetchone()
                    if prior is not None:
                        prior_task = self._conn.execute(
                            "SELECT id FROM board_tasks WHERE id = ?", (prior["id"],)
                        ).fetchone()
                        if (
                            str(prior["channel"]) != channel
                            or prior["re"] is not None
                            or prior_task is None
                        ):
                            raise BoardConflictError(
                                "idempotency key belongs to a different write",
                                code="duplicate_id",
                                status_code=409,
                                origin=ErrorOrigin.BOARD,
                            )
                        self._conn.execute("COMMIT")
                        return self._build_task(prior, now=now)
                msg_id = f"msg_{secrets.token_hex(12)}"
                self._validate_needs_dag(msg_id, needs, ctx)
                ready = self._dependencies_satisfied(needs)
                if claim and not ready:
                    raise BoardConflictError(
                        "task is waiting on incomplete prerequisites",
                        code="task_waiting",
                        status_code=409,
                        origin=ErrorOrigin.BOARD,
                    )
                settled_text, mentions = self._extract_mentions(text, ctx)
                self._ensure_channel(channel)
                self._conn.execute(
                    "INSERT INTO board_messages "
                    "(id, channel, text, re, reply_to, thread, labels_json, reactions_json, "
                    "attachments_json, no_sync, principal, profile, avatar, idempotency_key, "
                    "created_at, version, revision) "
                    "VALUES (?, ?, ?, NULL, NULL, ?, ?, '{}', ?, ?, ?, ?, ?, ?, ?, ?, 1)",
                    (
                        msg_id,
                        channel,
                        settled_text,
                        msg_id,
                        json.dumps(dict(labels)),
                        json.dumps(list(attachments)),
                        int(no_sync),
                        self._principal,
                        ctx.profile.name if ctx.profile else None,
                        ctx.profile.avatar if ctx.profile else None,
                        idem,
                        _iso_utc(now),
                        self._next_version(),
                    ),
                )
                claim_proof: TaskClaim | None = None
                if claim:
                    token = secrets.token_urlsafe(32)
                    lease = lease_seconds if lease_seconds is not None else DEFAULT_LEASE_SECONDS
                    expires = now + lease
                    self._conn.execute(
                        "INSERT INTO board_tasks "
                        "(id, channel, owner, by_actor, assignee, needs_json, state, epoch, "
                        "claim_actor, claim_token_hash, lease_expires_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, 'claimed', 1, ?, ?, ?)",
                        (
                            msg_id,
                            channel,
                            author.principal,
                            author.actor,
                            assignee,
                            json.dumps(list(needs)),
                            author.actor,
                            _hash_token(token),
                            expires,
                        ),
                    )
                    claim_proof = TaskClaim(
                        epoch=1, token=token, until=datetime.fromtimestamp(expires, UTC)
                    )
                else:
                    initial_state = TaskState.READY.value if ready else TaskState.WAITING.value
                    self._conn.execute(
                        "INSERT INTO board_tasks "
                        "(id, channel, owner, by_actor, assignee, needs_json, state, epoch) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, 0)",
                        (
                            msg_id,
                            channel,
                            author.principal,
                            author.actor,
                            assignee,
                            json.dumps(list(needs)),
                            initial_state,
                        ),
                    )
                msg = self._row_to_message(
                    self._get_message_row(msg_id), mentions=mentions, now=now
                )
                self._conn.execute("COMMIT")
                return Task.from_message(msg, claim=claim_proof)
            except BaseException:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    async def list_tasks(
        self,
        ctx: RequestContext,
        *,
        channel: str | None,
        state: str | None,
        labels: Mapping[str, str],
        owner: str | None,
        assignee: str | None,
        needs: str | None,
        limit: int | None,
        after: str | None,
    ) -> TaskPage:
        page_limit = limit if limit is not None else 50
        effective_state = state or "open"
        with self._lock:
            now = self._now()
            after_seq = self._parse_seq_cursor(after) if after is not None and after != "0" else 0
            rows = self._conn.execute(
                "SELECT m.* FROM board_messages m JOIN board_tasks t ON t.id = m.id "
                "WHERE m.seq > ? ORDER BY m.seq ASC",
                (after_seq,),
            ).fetchall()
            matched: list[Task] = []
            for row in rows:
                ch = str(row["channel"])
                if (
                    ctx.can is not None and not ctx.can.allows(Permission.READ, ch)
                ) or not _channel_matches(ch, channel):
                    continue
                msg_labels: dict[str, str] = json.loads(row["labels_json"])
                if any(
                    k not in msg_labels or (v != "" and msg_labels[k] != v)
                    for k, v in labels.items()
                ):
                    continue
                task = self._build_task(row, now=now)
                if effective_state == "open":
                    if task.state not in (
                        TaskState.WAITING,
                        TaskState.READY,
                        TaskState.CLAIMED,
                        TaskState.BLOCKED,
                    ):
                        continue
                elif effective_state != "all" and task.state.value != effective_state:
                    continue
                if owner is not None and task.owner != owner:
                    continue
                if assignee is not None and task.assignee != assignee:
                    continue
                if needs is not None and needs not in task.needs:
                    continue
                matched.append(task)
                if len(matched) > page_limit:
                    break
            has_more = len(matched) > page_limit
            page_items = tuple(matched[:page_limit])
            return TaskPage(
                tasks=page_items,
                next_cursor=page_items[-1].id if has_more and page_items else None,
                cursor=page_items[-1].id if page_items else (after or "0"),
            )

    async def get_task(self, ctx: RequestContext, *, task_id: str) -> Task:
        with self._lock:
            msg_row, _ = self._get_task_rows(task_id)
            _require_can(ctx, Permission.READ, str(msg_row["channel"]))
            return self._build_task(msg_row)

    async def claim_task(
        self,
        ctx: RequestContext,
        *,
        channel: str | None,
        task_id: str | None,
        lease_seconds: float | None,
        labels: Mapping[str, str],
        from_owners: Sequence[str],
        wait: float | None,
    ) -> Task | None:
        del wait
        lease = lease_seconds if lease_seconds is not None else DEFAULT_LEASE_SECONDS
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                now = self._now()
                author, _ = _actor_parts(self._principal, ctx.profile)
                candidate_row: sqlite3.Row | None = None
                if task_id is not None:
                    msg_row, task_row = self._get_task_rows(task_id)
                    ch = str(msg_row["channel"])
                    _require_can(ctx, Permission.READ, ch)
                    _require_can(ctx, Permission.LABEL, ch)
                    state = self._effective_task_state(task_row, now=now)
                    if state in (TaskState.COMPLETED, TaskState.FAILED, TaskState.CANCELED):
                        raise BoardConflictError(
                            "task is already finished",
                            code="task_finished",
                            status_code=409,
                            origin=ErrorOrigin.BOARD,
                        )
                    if state is TaskState.BLOCKED:
                        raise BoardConflictError(
                            "task is blocked",
                            code="task_blocked",
                            status_code=409,
                            origin=ErrorOrigin.BOARD,
                        )
                    if state is TaskState.CLAIMED:
                        raise BoardConflictError(
                            "task already has an active claim",
                            code="task_claimed",
                            status_code=409,
                            origin=ErrorOrigin.BOARD,
                        )
                    if state is TaskState.WAITING:
                        raise BoardConflictError(
                            "task is waiting on incomplete prerequisites",
                            code="task_waiting",
                            status_code=409,
                            origin=ErrorOrigin.BOARD,
                        )
                    if task_row["assignee"] not in (None, author.actor):
                        raise BoardConflictError(
                            "task is assigned to someone else",
                            code="task_assigned",
                            status_code=409,
                            origin=ErrorOrigin.BOARD,
                        )
                    candidate_row = msg_row
                else:
                    assert channel is not None
                    rows = self._conn.execute(
                        "SELECT m.* FROM board_messages m JOIN board_tasks t ON t.id = m.id "
                        "ORDER BY m.seq ASC"
                    ).fetchall()
                    allowed_owners = set(from_owners) if from_owners else None
                    for row in rows:
                        ch = str(row["channel"])
                        if not _channel_matches(ch, channel):
                            continue
                        if ctx.can is not None and not (
                            ctx.can.allows(Permission.READ, ch)
                            and ctx.can.allows(Permission.LABEL, ch)
                        ):
                            continue
                        task_row = self._conn.execute(
                            "SELECT * FROM board_tasks WHERE id = ?", (row["id"],)
                        ).fetchone()
                        assert task_row is not None
                        if self._effective_task_state(task_row, now=now) is not TaskState.READY:
                            continue
                        if task_row["assignee"] not in (None, author.actor):
                            continue
                        if (
                            allowed_owners is not None
                            and str(task_row["owner"]) not in allowed_owners
                        ):
                            continue
                        msg_labels: dict[str, str] = json.loads(row["labels_json"])
                        if any(
                            k not in msg_labels or (v != "" and msg_labels[k] != v)
                            for k, v in labels.items()
                        ):
                            continue
                        candidate_row = row
                        break
                if candidate_row is None:
                    self._conn.execute("COMMIT")
                    return None
                target_id = str(candidate_row["id"])
                token = secrets.token_urlsafe(32)
                expires = now + lease
                updated = self._conn.execute(
                    "UPDATE board_tasks SET state = 'claimed', epoch = epoch + 1, "
                    "claim_actor = ?, claim_token_hash = ?, lease_expires_at = ? "
                    "WHERE id = ? RETURNING epoch",
                    (author.actor, _hash_token(token), expires, target_id),
                ).fetchone()
                assert updated is not None
                claim_proof = TaskClaim(
                    epoch=int(updated["epoch"]),
                    token=token,
                    until=datetime.fromtimestamp(expires, UTC),
                )
                result = self._build_task(candidate_row, claim=claim_proof, now=now)
                self._conn.execute("COMMIT")
                return result
            except BaseException:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    async def renew_task(
        self,
        ctx: RequestContext,
        *,
        task_id: str,
        generation: int,
        token: str,
        lease_seconds: float | None,
    ) -> Task:
        lease = lease_seconds if lease_seconds is not None else DEFAULT_LEASE_SECONDS
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                now = self._now()
                msg_row, task_row = self._get_task_rows(task_id)
                _require_can(ctx, Permission.LABEL, str(msg_row["channel"]))
                self._verify_active_claim(task_row, generation=generation, token=token, now=now)
                expires = now + lease
                self._conn.execute(
                    "UPDATE board_tasks SET lease_expires_at = ? WHERE id = ?",
                    (expires, task_id),
                )
                result = self._build_task(
                    msg_row,
                    claim=TaskClaim(
                        epoch=generation,
                        token=token,
                        until=datetime.fromtimestamp(expires, UTC),
                    ),
                    now=now,
                )
                self._conn.execute("COMMIT")
                return result
            except BaseException:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    async def complete_task(
        self,
        ctx: RequestContext,
        *,
        task_id: str,
        generation: int,
        token: str,
        text: str | None,
    ) -> Task:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                now = self._now()
                msg_row, task_row = self._get_task_rows(task_id)
                _require_can(ctx, Permission.LABEL, str(msg_row["channel"]))
                self._verify_active_claim(task_row, generation=generation, token=token, now=now)
                self._conn.execute(
                    "UPDATE board_tasks SET state = 'completed', claim_actor = NULL, "
                    "claim_token_hash = NULL, lease_expires_at = NULL, result = ?, reason = NULL "
                    "WHERE id = ?",
                    (text, task_id),
                )
                result = self._build_task(msg_row, now=now)
                self._conn.execute("COMMIT")
                return result
            except BaseException:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    async def fail_task(
        self,
        ctx: RequestContext,
        *,
        task_id: str,
        generation: int,
        token: str,
        text: str,
        cascade_cancel: bool,
    ) -> Task:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                now = self._now()
                msg_row, task_row = self._get_task_rows(task_id)
                _require_can(ctx, Permission.LABEL, str(msg_row["channel"]))
                self._verify_active_claim(task_row, generation=generation, token=token, now=now)
                self._conn.execute(
                    "UPDATE board_tasks SET state = 'failed', claim_actor = NULL, "
                    "claim_token_hash = NULL, lease_expires_at = NULL, reason = ? WHERE id = ?",
                    (text, task_id),
                )
                if cascade_cancel:
                    self._cascade_cancel_dependents(
                        task_id, reason=f"prerequisite {task_id} failed: {text}"
                    )
                result = self._build_task(msg_row, now=now)
                self._conn.execute("COMMIT")
                return result
            except BaseException:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    async def cancel_task(
        self, ctx: RequestContext, *, task_id: str, text: str, cascade_cancel: bool
    ) -> Task:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                now = self._now()
                msg_row, task_row = self._get_task_rows(task_id)
                _require_can(ctx, Permission.LABEL, str(msg_row["channel"]))
                state = self._effective_task_state(task_row, now=now)
                if state in (TaskState.COMPLETED, TaskState.FAILED, TaskState.CANCELED):
                    raise BoardConflictError(
                        "task is already finished",
                        code="task_finished",
                        status_code=409,
                        origin=ErrorOrigin.BOARD,
                    )
                self._conn.execute(
                    "UPDATE board_tasks SET state = 'canceled', claim_actor = NULL, "
                    "claim_token_hash = NULL, lease_expires_at = NULL, "
                    "block_kind = NULL, block_reason = NULL, reason = ? WHERE id = ?",
                    (text, task_id),
                )
                if cascade_cancel:
                    self._cascade_cancel_dependents(
                        task_id, reason=f"prerequisite {task_id} canceled: {text}"
                    )
                result = self._build_task(msg_row, now=now)
                self._conn.execute("COMMIT")
                return result
            except BaseException:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    async def release_task(
        self, ctx: RequestContext, *, task_id: str, generation: int, token: str
    ) -> Task:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                now = self._now()
                msg_row, task_row = self._get_task_rows(task_id)
                _require_can(ctx, Permission.LABEL, str(msg_row["channel"]))
                self._verify_active_claim(task_row, generation=generation, token=token, now=now)
                needs = json.loads(task_row["needs_json"])
                next_state = (
                    TaskState.READY.value
                    if self._dependencies_satisfied(needs)
                    else TaskState.WAITING.value
                )
                self._conn.execute(
                    "UPDATE board_tasks SET state = ?, claim_actor = NULL, "
                    "claim_token_hash = NULL, lease_expires_at = NULL WHERE id = ?",
                    (next_state, task_id),
                )
                result = self._build_task(msg_row, now=now)
                self._conn.execute("COMMIT")
                return result
            except BaseException:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    async def block_task(
        self,
        ctx: RequestContext,
        *,
        task_id: str,
        text: str,
        block_kind: str | None,
        generation: int | None,
        token: str | None,
    ) -> Task:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                now = self._now()
                msg_row, task_row = self._get_task_rows(task_id)
                _require_can(ctx, Permission.LABEL, str(msg_row["channel"]))
                state = self._effective_task_state(task_row, now=now)
                if state in (TaskState.COMPLETED, TaskState.FAILED, TaskState.CANCELED):
                    raise BoardConflictError(
                        "task is already finished",
                        code="task_finished",
                        status_code=409,
                        origin=ErrorOrigin.BOARD,
                    )
                if generation is not None and token is not None:
                    self._verify_active_claim(task_row, generation=generation, token=token, now=now)
                elif state is TaskState.CLAIMED:
                    raise BoardConflictError(
                        "task has an active claim; pass claim proof to block it",
                        code="task_claimed",
                        status_code=409,
                        origin=ErrorOrigin.BOARD,
                    )
                self._conn.execute(
                    "UPDATE board_tasks SET state = 'blocked', claim_actor = NULL, "
                    "claim_token_hash = NULL, lease_expires_at = NULL, "
                    "block_kind = ?, block_reason = ? WHERE id = ?",
                    (block_kind, text, task_id),
                )
                result = self._build_task(msg_row, now=now)
                self._conn.execute("COMMIT")
                return result
            except BaseException:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    async def unblock_task(self, ctx: RequestContext, *, task_id: str) -> Task:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                now = self._now()
                msg_row, task_row = self._get_task_rows(task_id)
                _require_can(ctx, Permission.LABEL, str(msg_row["channel"]))
                if str(task_row["state"]) != TaskState.BLOCKED.value:
                    raise BoardConflictError(
                        "task is not blocked",
                        code="task_not_blocked",
                        status_code=409,
                        origin=ErrorOrigin.BOARD,
                    )
                needs = json.loads(task_row["needs_json"])
                next_state = (
                    TaskState.READY.value
                    if self._dependencies_satisfied(needs)
                    else TaskState.WAITING.value
                )
                self._conn.execute(
                    "UPDATE board_tasks SET state = ?, block_kind = NULL, block_reason = NULL "
                    "WHERE id = ?",
                    (next_state, task_id),
                )
                result = self._build_task(msg_row, now=now)
                self._conn.execute("COMMIT")
                return result
            except BaseException:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    async def reopen_task(self, ctx: RequestContext, *, task_id: str) -> Task:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                now = self._now()
                msg_row, task_row = self._get_task_rows(task_id)
                _require_can(ctx, Permission.LABEL, str(msg_row["channel"]))
                state = self._effective_task_state(task_row, now=now)
                if state not in (TaskState.COMPLETED, TaskState.FAILED, TaskState.CANCELED):
                    raise BoardConflictError(
                        "only finished tasks can be reopened",
                        code="task_not_finished",
                        status_code=409,
                        origin=ErrorOrigin.BOARD,
                    )
                needs = json.loads(task_row["needs_json"])
                next_state = (
                    TaskState.READY.value
                    if self._dependencies_satisfied(needs)
                    else TaskState.WAITING.value
                )
                self._conn.execute(
                    "UPDATE board_tasks SET state = ?, result = NULL, reason = NULL, "
                    "claim_actor = NULL, claim_token_hash = NULL, lease_expires_at = NULL "
                    "WHERE id = ?",
                    (next_state, task_id),
                )
                result = self._build_task(msg_row, now=now)
                self._conn.execute("COMMIT")
                return result
            except BaseException:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    async def set_task_needs(
        self, ctx: RequestContext, *, task_id: str, needs: Sequence[str]
    ) -> Task:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                now = self._now()
                msg_row, task_row = self._get_task_rows(task_id)
                _require_can(ctx, Permission.LABEL, str(msg_row["channel"]))
                state = self._effective_task_state(task_row, now=now)
                if state in (TaskState.COMPLETED, TaskState.FAILED, TaskState.CANCELED):
                    raise BoardConflictError(
                        "cannot update needs on a finished task",
                        code="task_finished",
                        status_code=409,
                        origin=ErrorOrigin.BOARD,
                    )
                if state is TaskState.CLAIMED:
                    raise BoardConflictError(
                        "cannot update needs while task is claimed",
                        code="task_claimed",
                        status_code=409,
                        origin=ErrorOrigin.BOARD,
                    )
                self._validate_needs_dag(task_id, needs, ctx)
                next_state = (
                    TaskState.BLOCKED.value
                    if state is TaskState.BLOCKED
                    else (
                        TaskState.READY.value
                        if self._dependencies_satisfied(needs)
                        else TaskState.WAITING.value
                    )
                )
                self._conn.execute(
                    "UPDATE board_tasks SET needs_json = ?, state = ? WHERE id = ?",
                    (json.dumps(list(needs)), next_state, task_id),
                )
                result = self._build_task(msg_row, now=now)
                self._conn.execute("COMMIT")
                return result
            except BaseException:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise


__all__ = [
    "DEFAULT_SQLITE_PRINCIPAL",
    "_SqliteBoardProtocol",
    "is_sqlite_url",
    "parse_sqlite_target",
]
