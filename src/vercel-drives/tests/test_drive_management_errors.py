"""Drive lifecycle errors use API codes rather than HTTP status."""

from typing import cast

import httpx2 as httpx
import pytest
from conftest import DRIVES_URL, DriveApi, drive_json

import vendor.respx as respx
from vercel import drives
from vercel.drives import sync as sync_drives


@pytest.mark.parametrize(
    ("code", "status", "error_type"),
    [
        ("drive_not_initialized", 400, drives.DriveNotInitializedError),
        ("drive_not_initialized", 409, drives.DriveNotInitializedError),
        ("drive_attached", 409, drives.DriveAttachedError),
        ("drive_busy", 409, drives.DriveBusyError),
        ("drive_create_failed", 400, drives.DriveCreateFailedError),
        ("drive_fork_failed", 400, drives.DriveForkFailedError),
        ("payment_required", 402, drives.DrivePaymentRequiredError),
        ("not_found", 404, drives.DriveApiError),
        ("conflict", 409, drives.DriveApiError),
        ("a_new_code", 409, drives.DriveApiError),
    ],
)
@respx.mock
async def test_fork_dispatches_from_code(
    api: DriveApi, code: str, status: int, error_type: type[drives.DriveApiError]
) -> None:
    body = {"error": {"code": code, "message": "rejected", "detail": {"reason": "example"}}}
    respx.post(f"{DRIVES_URL}/cache/fork").mock(
        return_value=httpx.Response(status, json=body, headers={"Retry-After": "4"})
    )
    async with api.session():
        with pytest.raises(error_type) as caught:
            await api.call("fork_drive", source="cache", name="copy")
    error = caught.value
    assert type(error) is error_type
    assert isinstance(error, drives.DriveApiError)
    assert not isinstance(error, drives.DriveFsError)
    assert error.code == code
    assert error.data == body
    assert error.status == error.status_code == status
    assert error.response.status_code == status
    assert error.response.headers["retry-after"] == "4"
    assert error.retry_after == 4
    assert "rejected" in str(error)
    assert getattr(sync_drives, error_type.__name__) is error_type


@respx.mock
async def test_uninitialized_snapshot_400(api: DriveApi) -> None:
    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(200, json=drive_json()))
    respx.post(f"{DRIVES_URL}/cache/snapshots").mock(
        return_value=httpx.Response(
            400, json={"error": {"code": "drive_not_initialized", "message": "not yet"}}
        )
    )
    async with api.session():
        drive = await api.call("get_drive", name_or_id="cache")
        with pytest.raises(drives.DriveNotInitializedError) as caught:
            await api.call(drive.create_snapshot, name="backup")
    assert caught.value.status_code == 400
    assert caught.value.retry_after is None


@pytest.mark.parametrize("content", [b"not json", b"[]", b'{"error":{"code":42}}'])
@respx.mock
async def test_unstructured_errors_fall_back(api: DriveApi, content: bytes) -> None:
    respx.get(f"{DRIVES_URL}/cache").mock(return_value=httpx.Response(409, content=content))
    async with api.session():
        with pytest.raises(drives.DriveApiError) as caught:
            await api.call("get_drive", name_or_id="cache")
    assert type(caught.value) is drives.DriveApiError
    assert caught.value.code is None
    assert caught.value.response.content == content


@respx.mock
async def test_retries_preserve_the_final_typed_error(api: DriveApi, delays: list[float]) -> None:
    body = {"error": {"code": "drive_create_failed", "message": "creation failed"}}
    route = respx.post(f"{DRIVES_URL}/cache").mock(
        return_value=httpx.Response(503, json=body, headers={"Retry-After": "5"})
    )
    async with api.session():
        with pytest.raises(drives.DriveCreateFailedError) as caught:
            await api.call("get_or_create_drive", name="cache")
    assert route.call_count == 3
    assert len(delays) == 2
    assert caught.value.status_code == 503
    assert caught.value.retry_after == 5
    assert caught.value.data == body


@pytest.mark.parametrize("header", ["", "-2", "2.5", "Wed, 21 Oct 2015 07:28:00 GMT", "9" * 5000])
@respx.mock
async def test_uninterpretable_retry_after_is_retained_on_response(
    api: DriveApi, header: str
) -> None:
    respx.get(f"{DRIVES_URL}/cache").mock(
        return_value=httpx.Response(
            409,
            json={"error": {"code": "drive_busy"}},
            headers={"Retry-After": header},
        )
    )
    async with api.session():
        with pytest.raises(drives.DriveBusyError) as caught:
            await api.call("get_drive", name_or_id="cache")
    assert caught.value.retry_after is None
    assert caught.value.response.headers["retry-after"] == header


def test_error_type_composition_caches_and_handles_existing_subclasses() -> None:
    class EmbeddingError(drives.DriveApiError):
        pass

    class AlreadyBusy(EmbeddingError, drives.DriveBusyError):
        pass

    assert drives.DriveApiError._for_code("drive_busy") is drives.DriveBusyError
    assert EmbeddingError._for_code(None) is EmbeddingError
    assert EmbeddingError._for_code("new_code") is EmbeddingError
    assert AlreadyBusy._for_code("drive_busy") is AlreadyBusy
    composed = EmbeddingError._for_code("drive_busy")
    assert composed is EmbeddingError._for_code("drive_busy")
    assert composed is not EmbeddingError
    assert issubclass(composed, EmbeddingError)
    assert issubclass(composed, drives.DriveBusyError)
    assert composed.__bases__ == (EmbeddingError, drives.DriveBusyError)
    another = AlreadyBusy._for_code("drive_attached")
    assert issubclass(another, AlreadyBusy)
    assert issubclass(another, drives.DriveAttachedError)


def test_error_type_composition_cache_is_bounded() -> None:
    from vercel.drives._internal.errors import _compose_error_types

    errors = [
        cast(type[drives.DriveApiError], type(f"Embedding{index}", (drives.DriveApiError,), {}))
        for index in range(130)
    ]
    first = errors[0]._for_code("drive_busy")
    for error in errors[1:]:
        error._for_code("drive_busy")
    assert _compose_error_types.cache_info().maxsize == 128
    assert _compose_error_types.cache_info().currsize <= 128
    after_eviction = errors[0]._for_code("drive_busy")
    assert after_eviction is not first
    assert issubclass(after_eviction, errors[0])
    assert issubclass(after_eviction, drives.DriveBusyError)
