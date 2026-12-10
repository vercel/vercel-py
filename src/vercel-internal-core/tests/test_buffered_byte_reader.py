import io
from array import array
from collections.abc import Sequence
from typing import cast

import anyio
import pytest
from hypothesis import given, strategies as st

from vercel._internal.core._buffered_byte_reader import (
    BufferedByteReader,
    close_byte_source_inline,
    close_byte_source_shielded,
)
from vercel._internal.core.iter_coroutine import iter_coroutine


class _Source:
    def __init__(
        self,
        chunks: Sequence[bytes | BaseException],
        *,
        suspend: bool = False,
        close_error: BaseException | None = None,
    ) -> None:
        self._chunks = iter(chunks)
        self._suspend = suspend
        self._close_error = close_error
        self.pulls = 0
        self.close_calls = 0
        self.closed = False

    async def __anext__(self) -> bytes:
        assert not self.close_calls
        self.pulls += 1
        if self._suspend:
            await anyio.lowlevel.checkpoint()
        chunk = next(self._chunks, None)
        if chunk is None:
            raise StopAsyncIteration
        if isinstance(chunk, BaseException):
            raise chunk
        return chunk

    async def aclose(self) -> None:
        self.close_calls += 1
        if self._suspend:
            await anyio.lowlevel.checkpoint()
        if self._close_error is not None:
            raise self._close_error
        self.closed = True


async def _assert_mixed_reads(*, suspend: bool) -> None:
    source = _Source([b"", b"abc\r", b"\n123\nxy", b"", b"z"], suspend=suspend)
    close_source = close_byte_source_shielded if suspend else close_byte_source_inline
    reader = BufferedByteReader(source, close_source=close_source)
    assert await reader.read(0) == b""
    assert await reader.readline(0) == b""
    assert await reader.readinto(bytearray()) == 0
    assert source.pulls == 0

    assert await reader.read(2) == b"ab"
    assert source.pulls == 2
    assert await reader.readline() == b"c\r\n"
    assert source.pulls == 3
    target = bytearray(2)
    assert await reader.readinto(target) == 2
    assert target == b"12"
    assert await reader.readline(1) == b"3"
    assert await reader.readline() == b"\n"
    assert source.pulls == 3
    tail = bytearray(b"????")
    assert await reader.readinto(tail) == 3
    assert tail == b"xyz?"
    assert source.pulls == 6
    assert source.closed
    assert await reader.readline() == b""
    assert await reader.read() == b""
    assert await reader.readinto(target) == 0
    assert source.pulls == 6
    await reader.aclose()
    await reader.aclose()
    assert source.close_calls == 1


def test_mixed_reads_without_an_event_loop() -> None:
    iter_coroutine(_assert_mixed_reads(suspend=False))


@pytest.mark.anyio
async def test_mixed_reads_with_a_suspending_source() -> None:
    await _assert_mixed_reads(suspend=True)


def test_validates_sizes_without_pulling_or_consuming() -> None:
    source = _Source([b"abc"])
    reader = BufferedByteReader(source, close_source=close_byte_source_inline)
    for operation in (reader.read, reader.readline):
        with pytest.raises(TypeError, match="size must be an integer"):
            iter_coroutine(operation(cast(int, 1.5)))
        with pytest.raises(ValueError, match="size must be -1 or non-negative"):
            iter_coroutine(operation(-2))
    assert source.pulls == 0
    assert iter_coroutine(reader.read(True)) == b"a"
    with pytest.raises(ValueError):
        iter_coroutine(reader.readline(-2))
    assert iter_coroutine(reader.read()) == b"bc"


def test_validates_readinto_destinations_before_pulling_or_consuming() -> None:
    source = _Source([b"0123456789"])
    reader = BufferedByteReader(source, close_source=close_byte_source_inline)
    released = memoryview(bytearray(1))
    released.release()
    backing = bytearray(b"????")
    with memoryview(backing)[::2] as strided:
        for invalid, error in (
            (object(), TypeError),
            (b"", TypeError),
            (released, ValueError),
            (strided, TypeError),
        ):
            with pytest.raises(error):
                iter_coroutine(reader.readinto(invalid))
        assert source.pulls == 0
        assert iter_coroutine(reader.read(1)) == b"0"
        with pytest.raises(TypeError):
            iter_coroutine(reader.readinto(strided))
    assert backing == b"????"

    words = array("H", [0, 0])
    assert iter_coroutine(reader.readinto(words)) == 4
    assert words.tobytes() == b"1234"
    with memoryview(backing).cast("B", (2, 2)) as matrix:
        assert iter_coroutine(reader.readinto(matrix)) == 4
    assert backing == b"5678"
    assert iter_coroutine(reader.read()) == b"9"


def test_readline_handles_a_long_fragmented_line_without_reading_ahead() -> None:
    count = 4096
    source = _Source([b"x"] * count + [b"\nlast", b" line"])
    reader = BufferedByteReader(source, close_source=close_byte_source_inline)
    assert iter_coroutine(reader.readline()) == b"x" * count + b"\n"
    assert source.pulls == count + 1
    assert iter_coroutine(reader.readline(2)) == b"la"
    assert source.pulls == count + 1
    assert iter_coroutine(reader.readline()) == b"st line"
    assert iter_coroutine(reader.readline()) == b""
    assert source.closed


def test_early_close_releases_source_once_even_if_close_raises() -> None:
    cleanup = OSError("close failed")
    source = _Source([b"abc"], close_error=cleanup)
    reader = BufferedByteReader(source, close_source=close_byte_source_inline)
    with pytest.raises(OSError) as exc:
        iter_coroutine(reader.aclose())
    assert exc.value is cleanup
    iter_coroutine(reader.aclose())
    assert source.close_calls == 1
    assert source.pulls == 0


def test_pull_failure_keeps_buffered_bytes_and_preserves_original_exception() -> None:
    failure = OSError("pull failed")
    source = _Source([b"abc", b"", failure], close_error=ValueError("close failed"))
    reader = BufferedByteReader(source, close_source=close_byte_source_inline)
    destination = bytearray(b"????")
    with pytest.raises(OSError) as exc:
        iter_coroutine(reader.readinto(destination))
    assert exc.value is failure
    assert destination == b"????"
    destination.append(0)
    assert iter_coroutine(reader.readline()) == b"abc"
    assert iter_coroutine(reader.read()) == b""
    iter_coroutine(reader.aclose())
    assert source.close_calls == 1
    assert source.pulls == 3


def test_close_failure_at_eof_is_reported_and_does_not_discard_tail() -> None:
    failure = OSError("close failed")
    source = _Source([b"abc"], close_error=failure)
    reader = BufferedByteReader(source, close_source=close_byte_source_inline)
    with pytest.raises(OSError) as exc:
        iter_coroutine(reader.readline())
    assert exc.value is failure
    assert iter_coroutine(reader.read()) == b"abc"
    assert iter_coroutine(reader.read()) == b""
    iter_coroutine(reader.aclose())
    assert source.close_calls == 1
    assert source.pulls == 2


@pytest.mark.anyio
async def test_cancelled_pull_waits_for_checkpointing_cleanup() -> None:
    started = anyio.Event()

    class _BlockedSource(_Source):
        async def __anext__(self) -> bytes:
            started.set()
            await anyio.sleep_forever()
            raise AssertionError("unreachable")

    source = _BlockedSource([], suspend=True)
    reader = BufferedByteReader(source, close_source=close_byte_source_shielded)
    observed_cancellation = anyio.Event()

    async def read() -> None:
        with pytest.raises(anyio.get_cancelled_exc_class()):
            await reader.read(1)
        observed_cancellation.set()

    with anyio.fail_after(5):
        async with anyio.create_task_group() as group:
            group.start_soon(read)
            await started.wait()
            group.cancel_scope.cancel()
    assert source.closed
    assert observed_cancellation.is_set()
    assert await reader.read() == b""
    await reader.aclose()
    assert source.close_calls == 1


@pytest.mark.anyio
async def test_close_runs_under_an_already_cancelled_scope() -> None:
    source = _Source([], suspend=True)
    reader = BufferedByteReader(source, close_source=close_byte_source_shielded)
    with anyio.CancelScope() as scope:
        scope.cancel()
        await reader.aclose()
    assert source.closed
    assert source.pulls == 0


@given(
    chunks=st.lists(st.binary(max_size=8), max_size=15),
    operations=st.lists(
        st.tuples(st.sampled_from(("read", "readline", "readinto")), st.integers(0, 12)),
        max_size=25,
    ),
)
def test_chunk_partitions_and_operations_match_bytes_io(
    chunks: list[bytes], operations: list[tuple[str, int]]
) -> None:
    source = _Source(chunks)
    expected = io.BytesIO(b"".join(chunks))
    reader = BufferedByteReader(source, close_source=close_byte_source_inline)
    for operation, size in operations:
        if operation == "read":
            assert iter_coroutine(reader.read(size)) == expected.read(size)
        elif operation == "readline":
            assert iter_coroutine(reader.readline(size)) == expected.readline(size)
        else:
            actual_buffer = bytearray(b"?" * size)
            expected_buffer = actual_buffer[:]
            assert iter_coroutine(reader.readinto(actual_buffer)) == expected.readinto(
                expected_buffer
            )
            assert actual_buffer == expected_buffer
    assert iter_coroutine(reader.read()) == expected.read()
    assert source.closed
