"""Shared staging and validation for Drive filesystem batches."""

import json
from collections.abc import Callable, Mapping, Sequence
from enum import Enum, auto
from typing import Any, Protocol

from vercel.drives._internal.filesystem import DriveFsFlushResult, _path, _wire_op
from vercel.drives._internal.scope import RemotePath

_MAX_OPS = 50
_MAX_BODY_BYTES = 16 * 1024 * 1024
_MAX_WRITE_BYTES = 7 * 1024 * 1024 // 2


class _State(Enum):
    CREATED = auto()
    ACTIVE = auto()
    CLOSED = auto()


def _json_size(value: object) -> int:
    # Match the encoding used by httpx2 for JSONBody requests.
    return len(
        json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode(
            "utf-8"
        )
    )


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
        body: dict[str, Any] = {"ops": [], "flush": flush}
        if if_revision is not None:
            body["ifRevision"] = if_revision
        self._body_size = _json_size(body)

    def _ensure_active(self) -> None:
        if self._state is not _State.ACTIVE:
            raise RuntimeError("filesystem batch staging is only allowed inside its context")

    def _stage(self, op: Mapping[str, Any]) -> None:
        self._ensure_active()
        if len(self._ops) >= _MAX_OPS:
            raise ValueError("batch cannot contain more than 50 operations")
        size = _json_size(_wire_op(op)) + (1 if self._ops else 0)
        if self._body_size + size > _MAX_BODY_BYTES:
            raise ValueError("batch JSON body cannot exceed 16 MiB")
        self._ops.append(op)
        self._body_size += size

    def write_bytes(self, path: RemotePath, data: bytes, *, mode: int | None = None) -> None:
        """Stage bytes for writing on successful context exit."""
        self._ensure_active()
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError("data must be bytes-like")
        data = bytes(data)
        if len(data) > _MAX_WRITE_BYTES:
            raise ValueError("batch write cannot exceed 3.5 MiB")
        self._stage(
            {"op": "write", "path": _path(self._resolve_path(path)), "data": data, "mode": mode}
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
        if not isinstance(recursive, bool):
            raise TypeError("recursive must be a bool")
        self._stage(
            {
                "op": "mkdir",
                "path": _path(self._resolve_path(path)),
                "recursive": recursive,
                "mode": mode,
            }
        )

    def remove(self, path: RemotePath, *, recursive: bool = False) -> None:
        """Stage a file or directory removal."""
        self._ensure_active()
        if not isinstance(recursive, bool):
            raise TypeError("recursive must be a bool")
        self._stage({"op": "rm", "path": _path(self._resolve_path(path)), "recursive": recursive})

    def rename(self, source: RemotePath, destination: RemotePath) -> None:
        """Stage a rename."""
        self._ensure_active()
        self._stage(
            {
                "op": "rename",
                "old_path": _path(self._resolve_path(source)),
                "new_path": _path(self._resolve_path(destination)),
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
