"""Independent, loop-affine ownership of one async streaming write."""

import contextvars
import threading
from collections.abc import Callable
from dataclasses import dataclass, field

import anyio
from anyio.lowlevel import EventLoopToken

from vercel.drives._internal.drive_file_handles import (
    WriterCallback,
    WriterCore,
)
from vercel.drives._internal.fs_api import DriveFilesystemAPI

_CLEANUP_TIMEOUT = 15


@dataclass
class _Command:
    operation: str
    data: object = None
    done: anyio.Event = field(default_factory=anyio.Event)
    result: int = 0
    error: BaseException | None = None


class AsyncWriteOwner(WriterCore):
    """Run the request scope in one independent task on the caller's loop.

    A bridge thread schedules that task using the loop token and stays alive
    until the write's request scope finishes; it never runs the HTTP client
    itself. Commands and acknowledgements stay on the original loop and the
    zero-buffer command channel applies backpressure.
    """

    def __init__(
        self,
        api: DriveFilesystemAPI,
        path: str,
        mode: str,
        encoding: str,
        errors: str,
        newline: str | None,
        size: int | None,
        permissions: int | None,
        if_revision: str | None,
        on_write_attempt: Callable[[], None],
        on_open: WriterCallback | None,
        on_close: WriterCallback | None,
    ) -> None:
        super().__init__(
            api,
            path,
            mode,
            encoding,
            errors,
            newline,
            size,
            permissions,
            if_revision,
            on_write_attempt,
            on_open,
            on_close,
        )
        self._ready = anyio.Event()
        self._done = anyio.Event()
        self._send_commands, self._receive_commands = anyio.create_memory_object_stream[_Command](0)
        self._lock = anyio.Lock()
        # A caller may already hold every token in AnyIO's default worker
        # limiter while synchronously calling back into this loop.
        self._join_limiter = anyio.CapacityLimiter(1)
        self._scope: anyio.CancelScope | None = None
        self._abort_requested = False
        self._error: BaseException | None = None
        self._thread: threading.Thread | None = None
        self._token: EventLoopToken | None = None

    async def enter(self) -> None:
        self._enter()
        context = contextvars.copy_context()
        try:
            self._register()
            token = anyio.lowlevel.current_token()
            self._token = token
            self._thread = threading.Thread(
                target=context.run,
                args=(self._bridge, token),
                daemon=True,
                name="drive-async-write-owner",
            )
            self._thread.start()
            await self._ready.wait()
            if self._error is not None:
                await self._join()
                raise self._error
            if self.closed:
                await self._join()
                raise anyio.BrokenResourceError
        except BaseException:
            if self._thread is not None and self._thread.is_alive():
                try:
                    await self.abort()
                except BaseException:
                    pass
            else:
                self.closed = True
                self._unregister()
            raise

    def _bridge(self, token: EventLoopToken) -> None:
        try:
            anyio.from_thread.run(self._run, token=token)
        except BaseException as error:
            # A stopped event loop cannot be notified; if it is still alive,
            # surface a bridge failure to whichever operation is waiting.
            try:
                anyio.from_thread.run_sync(self._bridge_failed, error, token=token)
            except BaseException:
                pass

    def _bridge_failed(self, error: BaseException) -> None:
        self._error = error
        self.closed = True
        try:
            self._unregister()
        finally:
            self._ready.set()
            self._done.set()

    def _check_loop(self) -> None:
        if self._token is not None:
            current = anyio.lowlevel.current_token()
            if current.native_token is not self._token.native_token:
                raise RuntimeError("Drive writer must be used on its original event loop")

    async def _run(self) -> None:
        current: _Command | None = None
        try:
            # The bridge starts an independent task, while its control scope
            # permits out-of-band abort and still allows loop shutdown.
            with anyio.CancelScope() as scope:
                self._scope = scope
                if self._abort_requested:
                    scope.cancel()
                context = await self._api.open_write_stream(params=self._params)
                async with context as request:
                    self._ready.set()
                    async with self._receive_commands:
                        async for current in self._receive_commands:
                            try:
                                if current.operation == "write":
                                    current.result = await self._write(request, current.data)
                                elif current.operation == "flush":
                                    pass
                                else:
                                    await self._finish(request)
                                    break
                            except BaseException as error:
                                current.error = (
                                    anyio.BrokenResourceError()
                                    if self._abort_requested
                                    and isinstance(error, anyio.get_cancelled_exc_class())
                                    else error
                                )
                                raise
                            else:
                                current.done.set()
                                current = None
        except BaseException as error:
            self._error = error
        finally:
            self.closed = True
            with anyio.CancelScope(shield=True):
                await self._receive_commands.aclose()
            try:
                self._unregister()
            except BaseException as error:
                if self._error is None:
                    self._error = error
            if current is not None:
                current.error = current.error or self._error
                if self._abort_requested and current.error is None:
                    current.error = anyio.BrokenResourceError()
                current.done.set()
            self._ready.set()
            self._done.set()

    async def _join(self) -> None:
        with anyio.fail_after(_CLEANUP_TIMEOUT):
            await self._done.wait()
            if self._thread is not None:
                await anyio.to_thread.run_sync(
                    self._thread.join, abandon_on_cancel=True, limiter=self._join_limiter
                )

    async def _abort_after_error(self) -> None:
        with anyio.CancelScope(shield=True):
            try:
                await self.abort()
            except BaseException:
                pass

    async def _command(self, operation: str, data: bytes | str | None = None) -> int:
        self._check_loop()
        checked = False
        try:
            async with self._lock:
                self._check()
                checked = True
                command = _Command(operation, data)
                await self._send_commands.send(command)
                await command.done.wait()
                if operation == "close" or command.error is not None:
                    await self._join()
                if command.error is not None:
                    raise command.error
                if self._error is not None:
                    raise self._error
                if operation == "close" and not self.closed:
                    raise anyio.BrokenResourceError
                return command.result
        except BaseException as error:
            if checked or isinstance(error, anyio.get_cancelled_exc_class()):
                await self._abort_after_error()
            raise

    async def write(self, data: bytes | str) -> int:
        return await self._command("write", data)

    async def flush(self) -> None:
        await self._command("flush")

    async def close(self) -> None:
        self._check_loop()
        if self.closed:
            try:
                if self._thread is not None:
                    await self._join()
                if self._error is not None:
                    raise self._error
                return
            except anyio.get_cancelled_exc_class():
                await self._abort_after_error()
                raise
        await self._command("close")

    async def abort(self) -> None:
        self._check_loop()
        self._abort_requested = True
        if self._scope is not None:
            self._scope.cancel()
        with anyio.CancelScope(shield=True):
            if self._thread is not None:
                await self._join()
            elif not self.closed:
                self.closed = True
                self._unregister()
