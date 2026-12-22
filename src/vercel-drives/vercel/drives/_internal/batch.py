"""Shared staging and validation for Drive filesystem batches."""

import base64
from collections.abc import Callable, Mapping, Sequence
from enum import Enum, auto
from typing import Any, Protocol

from vercel.drives._internal.filesystem import DriveFsFlushResult, _compact, _mkdir_op, _mode
from vercel.drives._internal.scope import RemotePath


class _State(Enum):
    CREATED = auto()
    ACTIVE = auto()
    CLOSED = auto()


class _SubmitBatch(Protocol):
    async def __call__(
        self,
        ops: Sequence[Mapping[str, Any]],
        *,
        flush: bool,
        if_revision: str | None,
    ) -> DriveFsFlushResult | None: ...


class BatchCore:
    """Stage operations for a single, non-atomic server batch.

    Paths are resolved at staging time. The optional revision is checked by the
    server at the start, and flush is performed after the operations. A server
    failure can leave partial changes; no retry or rollback is performed here.
    ``last_flush`` is set only after a successful requested flush.
    """

    def __init__(
        self,
        submit: _SubmitBatch,
        resolve_path: Callable[[RemotePath], str],
        *,
        flush: bool = False,
        if_revision: str | None = None,
    ) -> None:
        if not isinstance(flush, bool):
            raise TypeError("flush must be a bool")
        if if_revision is not None and not isinstance(if_revision, str):
            raise TypeError("if_revision must be a str or None")
        self._submit = submit
        self._resolve_path = resolve_path
        self._flush = flush
        self._if_revision = if_revision
        self._state = _State.CREATED
        self._ops: list[Mapping[str, Any]] = []
        self.last_flush: DriveFsFlushResult | None = None

    def _ensure_active(self) -> None:
        if self._state is not _State.ACTIVE:
            raise RuntimeError("filesystem batch staging is only allowed inside its context")

    def write_bytes(self, path: RemotePath, data: bytes, *, mode: int | None = None) -> None:
        """Stage bytes for writing on successful context exit."""
        self._ensure_active()
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError("data must be bytes-like")
        self._ops.append(
            _compact(
                op="write",
                path=self._resolve_path(path),
                content=base64.b64encode(bytes(data)).decode("ascii"),
                mode=_mode(mode),
            )
        )

    def write_text(
        self,
        path: RemotePath,
        text: str,
        *,
        encoding: str = "utf-8",
        errors: str = "strict",
        mode: int | None = None,
    ) -> None:
        """Encode and stage text for writing on successful context exit."""
        self._ensure_active()
        if not isinstance(text, str):
            raise TypeError("text must be str")
        self.write_bytes(path, text.encode(encoding, errors), mode=mode)

    def mkdir(self, path: RemotePath, *, recursive: bool = True, mode: int | None = None) -> None:
        """Stage a directory creation."""
        self._ensure_active()
        self._ops.append(_mkdir_op(self._resolve_path(path), recursive, mode))

    def remove(self, path: RemotePath, *, recursive: bool = False) -> None:
        """Stage a file or directory removal."""
        self._ensure_active()
        if not isinstance(recursive, bool):
            raise TypeError("recursive must be a bool")
        self._ops.append({"op": "rm", "path": self._resolve_path(path), "recursive": recursive})

    def rename(self, source: RemotePath, destination: RemotePath) -> None:
        """Stage a rename."""
        self._ensure_active()
        self._ops.append(
            {
                "op": "rename",
                "from": self._resolve_path(source),
                "to": self._resolve_path(destination),
            }
        )

    def _enter(self) -> None:
        if self._state is not _State.CREATED:
            raise RuntimeError("filesystem batch contexts can only be entered once")
        self._state = _State.ACTIVE

    async def _exit(self, exc_type: type[BaseException] | None) -> None:
        if self._state is not _State.ACTIVE:
            raise RuntimeError("filesystem batch context is not active")
        self._state = _State.CLOSED
        ops, self._ops = self._ops, []
        if exc_type is None and ops:
            result = await self._submit(ops, flush=self._flush, if_revision=self._if_revision)
            if self._flush:
                self.last_flush = result
