"""Synchronous Drive filesystem batch context."""

from types import TracebackType

from vercel._internal.core.iter_coroutine import iter_coroutine
from vercel.drives._internal.batch import BatchCore


class SyncDriveBatch(BatchCore):
    """Stage synchronous operations and submit once on successful exit."""

    def __enter__(self) -> "SyncDriveBatch":
        self._enter()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        iter_coroutine(self._exit(exc_type))
