"""Shared staging and validation for Drive filesystem batches."""

import json
from collections.abc import Awaitable, Callable, Mapping, Sequence
from enum import Enum, auto
from typing import Any

from vercel.drives._internal.filesystem import RemotePath, _path, _wire_op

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


class BatchCore:
    """Stage operations for a single, non-atomic server batch.

    ``resolve_path`` resolves each path at staging time. ``submit`` must call
    ``FilesystemCore.batch(ops)`` without extra request fields; no flush, retry,
    or rollback is performed here. A server failure can leave partial changes.
    """

    def __init__(
        self,
        submit: Callable[[Sequence[Mapping[str, Any]]], Awaitable[object]],
        resolve_path: Callable[[RemotePath], str],
    ) -> None:
        self._submit = submit
        self._resolve_path = resolve_path
        self._state = _State.CREATED
        self._ops: list[Mapping[str, Any]] = []
        self._body_size = _json_size({"ops": [], "flush": False})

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
            await self._submit(ops)
