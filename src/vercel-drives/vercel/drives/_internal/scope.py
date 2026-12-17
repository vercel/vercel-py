"""Path handling and lifecycle for a Drive filesystem handle."""

import os
import posixpath
from collections.abc import Sequence
from typing import Literal, Protocol

from pydantic import BaseModel, ConfigDict

from vercel.drives._internal.errors import DriveResponseError
from vercel.drives._internal.filesystem import (
    DriveFsFlushResult,
    DriveFsStat,
    FilesystemCore,
    RemotePath,
)


class DriveDirectoryEntry(BaseModel):
    """A path relative to the listed directory and its entry kind."""

    model_config = ConfigDict(frozen=True)
    path: str
    kind: Literal["file", "directory", "symlink", "other"]


def resolve_path(path: RemotePath, cwd: RemotePath | None = None) -> str:
    """Resolve paths inside the Drive without collapsing unsafe parent segments."""

    def check(value: RemotePath) -> str:
        text = os.fspath(value)
        if not isinstance(text, str):
            raise TypeError("Drive paths must be strings or string-valued path-like objects")
        if "\x00" in text or ".." in text.split("/"):
            raise ValueError("Drive paths must not contain NUL or '..' components")
        return text

    name = check(path)
    base = "/" if cwd is None else check(cwd)
    # Relative cwd and path both resolve within the Drive root.
    base = "/" + base.lstrip("/")
    result = posixpath.normpath(posixpath.join(base, name))
    return "/" + result.lstrip("/")


def directory_entries(
    directory: str, entries: Sequence[DriveFsStat], error: type[DriveResponseError]
) -> list[DriveDirectoryEntry]:
    """Convert API stat records to Sandbox-style relative directory entries."""
    result = []
    for entry in entries:
        if not entry.path.startswith("/") or "\x00" in entry.path or ".." in entry.path.split("/"):
            raise error("Drive listing contained an invalid path")
        relative = posixpath.relpath(entry.path, directory)
        if relative in (".", "..") or relative.startswith("../"):
            raise error("Drive listing contained an entry outside the directory")
        result.append(
            DriveDirectoryEntry(
                path=relative, kind="directory" if entry.type == "dir" else entry.type
            )
        )
    return result


class _Abortable(Protocol):
    succeeded: bool

    async def abort(self) -> None: ...


class ScopeState:
    """Track local lifecycle and mutations, without claiming remote isolation."""

    def __init__(self, core: FilesystemCore) -> None:
        self.core = core
        self._phase = "fresh"
        self._generation = 0
        self._flush_requested_through = 0
        self._inflight = 0
        self.last_flush: DriveFsFlushResult | None = None
        self._writers: list[_Abortable] = []

    def check(self) -> None:
        if self._phase in ("closing", "closed"):
            raise RuntimeError("Drive filesystem scope is closed")

    def enter(self) -> None:
        if self._phase != "fresh":
            raise RuntimeError("Drive filesystem scopes can only be entered once")
        self._phase = "active"

    def attempted(self, *, snapshot: bool = False) -> int | None:
        """Track an in-flight mutation and optionally snapshot confirmed changes."""
        self.check()
        self._inflight += 1
        return self._generation if snapshot else None

    def writer_attempted(self) -> None:
        self.attempted()

    def writer_opened(self, writer: _Abortable) -> None:
        self.check()
        self._writers.append(writer)

    def completed(
        self,
        *,
        succeeded: bool,
        flushed: DriveFsFlushResult | None = None,
        dirty_before: int | None = None,
    ) -> None:
        """Record confirmed changes and only flush coverage that is certain."""
        self._inflight -= 1
        if flushed is not None:
            self.last_flush = flushed
            if dirty_before is not None:
                self._flush_requested_through = max(self._flush_requested_through, dirty_before)
        elif succeeded:
            self._generation += 1

    @property
    def has_inflight(self) -> bool:
        return self._inflight > 0

    def writer_closed(self, writer: _Abortable) -> None:
        if writer in self._writers:
            self._writers.remove(writer)
            self.completed(succeeded=writer.succeeded)

    async def flush(self) -> DriveFsFlushResult:
        self.check()
        self._inflight += 1
        try:
            return await self._flush()
        finally:
            self._inflight -= 1

    async def _flush(self) -> DriveFsFlushResult:
        # A failed request may have persisted writes. Never retry it on exit.
        self._flush_requested_through = self._generation
        result = await self.core.flush()
        self.last_flush = result
        return result

    def begin_close(self) -> bool:
        if self._phase != "active":
            raise RuntimeError("Drive filesystem scope is not active")
        self._phase = "closing"
        return bool(self._writers)

    async def abort_writers(self) -> None:
        # Release the most recently opened writers first.
        error: BaseException | None = None
        for writer in reversed(self._writers.copy()):
            try:
                await writer.abort()
            except BaseException as exc:
                if error is None:
                    error = exc
        if error is not None:
            raise error

    async def flush_pending(self) -> None:
        if self._generation > self._flush_requested_through:
            await self._flush()

    def end_close(self) -> None:
        self._phase = "closed"


__all__ = ["DriveDirectoryEntry", "ScopeState", "resolve_path"]
