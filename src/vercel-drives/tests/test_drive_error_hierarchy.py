"""Public Drive errors retain server diagnostics across filesystem operations."""

import httpx2 as httpx
import pytest
from conftest import DRIVES_URL, DriveApi, drive_json
from hypothesis import given, strategies as st

import vendor.respx as respx
import vercel.drives as drives
from vercel.drives import sync as sync_drives

CODES = [
    ("ENOSPC", drives.DriveNoSpaceError),
    ("drive_busy", drives.DriveBusyError),
    ("throttled", drives.DriveThrottledError),
    ("new_server_code", drives.DriveFsError),
]


@pytest.mark.parametrize(("code", "error_type"), CODES)
@respx.mock
async def test_write_error_preserves_server_diagnostics(
    api: DriveApi, code: str, error_type: type[Exception]
) -> None:
    body = {"error": {"code": code, "message": "server message"}}
    respx.get(f"{DRIVES_URL}/cache").respond(200, json=drive_json())
    write = respx.post(f"{DRIVES_URL}/cache/fs/write").respond(
        409, json=body, headers={"Retry-After": "4"}
    )
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        with pytest.raises(error_type, match="server message") as caught:
            await api.call(fs.write_bytes, path="out", data=b"data")
    error = caught.value
    assert isinstance(error, drives.DriveFsError)
    assert isinstance(error, drives.DriveApiError)
    assert getattr(sync_drives, error_type.__name__) is error_type
    assert error.code == code and error.data == body
    assert error.status_code == 409 and error.retry_after == 4
    assert write.call_count == 1


@respx.mock
async def test_rejected_stream_is_not_a_confirmed_write(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").respond(200, json=drive_json())
    respx.post(f"{DRIVES_URL}/cache/fs/write").respond(
        409, json={"error": {"code": "revision_conflict", "pending": True}}
    )
    flush = respx.post(f"{DRIVES_URL}/cache/fs/flush").respond(200, json={"revision": "unexpected"})
    async with api.session():
        fs = (await api.call("get_drive", name_or_id="cache")).fs()
        with pytest.raises(drives.DriveRevisionConflictError) as caught:
            if api.sync:
                with fs, fs.open("out", "wb", if_revision="old") as writer:
                    writer.write(b"data")
            else:
                async with fs, fs.open("out", "wb", if_revision="old") as writer:
                    await writer.write(b"data")
        assert caught.value.pending is True and writer.closed
        assert not flush.called and fs.last_flush is None


@given(pending=st.none() | st.booleans() | st.integers() | st.text() | st.lists(st.integers()))
def test_revision_conflict_only_accepts_boolean_pending(pending: object) -> None:
    body = {"error": {"pending": pending}}
    error = drives.DriveRevisionConflictError(httpx.Response(409, json=body))
    assert error.pending is (pending if isinstance(pending, bool) else None)
    assert not error.revision_present and error.revision is None
    assert error.data == body
