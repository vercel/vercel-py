"""Async Drive filesystem batch context."""

from types import TracebackType

from vercel.drives._internal.batch import BatchCore


class DriveBatch(BatchCore):
    """Stage synchronous operations and submit once on successful async exit."""

    async def __aenter__(self) -> "DriveBatch":
        self._enter()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self._exit(exc_type)
