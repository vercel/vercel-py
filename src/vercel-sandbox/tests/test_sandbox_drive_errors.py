"""Sandbox's Drive facade retains both error hierarchies."""

import httpx2 as httpx
import pytest
from sandbox_fixtures import sandbox_service_options

import vendor.respx as respx
from vercel import drives, sandbox
from vercel.api import session
from vercel.sandbox import sync as sandbox_sync
from vercel.sandbox._internal.errors import SandboxDriveApiError


@pytest.mark.parametrize("sync", [False, True])
@pytest.mark.parametrize(
    ("code", "error_type"),
    [
        ("drive_busy", drives.DriveBusyError),
        ("new_code", drives.DriveApiError),
    ],
)
@respx.mock
async def test_sandbox_facade_preserves_both_hierarchies(
    mock_env_clear: None, sync: bool, code: str, error_type: type[drives.DriveApiError]
) -> None:
    body = {"error": {"code": code, "message": "no", "detail": "preserved"}}
    respx.get("https://sandbox.test/v1/drives/cache").mock(
        return_value=httpx.Response(409, json=body, headers={"Retry-After": "7"})
    )
    options = sandbox_service_options(sync=sync)
    errors: list[SandboxDriveApiError] = []
    for _ in range(2):
        with pytest.raises(SandboxDriveApiError) as caught:
            if sync:
                with session(service_options=options):
                    sandbox_sync.get_drive(name_or_id="cache")
            else:
                async with session(service_options=options):
                    await sandbox.get_drive(name_or_id="cache")
        errors.append(caught.value)
    assert type(errors[0]) is type(errors[1])
    error = errors[0]
    assert isinstance(error, sandbox.SandboxApiError)
    assert isinstance(error, error_type)
    assert not isinstance(error, drives.DriveFsError)
    assert error.code == code and error.data == body
    assert error.status == error.status_code == error.response.status_code == 409
    assert error.retry_after == 7
    if error_type is drives.DriveApiError:
        assert type(error) is SandboxDriveApiError


def test_sandbox_errors_do_not_require_new_drive_symbols(monkeypatch: pytest.MonkeyPatch) -> None:
    """Sandbox remains importable with the declared older Drive SDK."""
    import importlib.util
    import sys
    from pathlib import Path
    from types import ModuleType

    from vercel.sandbox._internal import errors as sandbox_errors

    legacy = ModuleType("vercel.drives")
    legacy.DriveApiError = drives.DriveApiError  # type: ignore[attr-defined]
    legacy.DriveResponseError = drives.DriveResponseError  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "vercel.drives", legacy)
    spec = importlib.util.spec_from_file_location(
        "sandbox_legacy_drive_compat", Path(sandbox_errors.__file__)
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert issubclass(module.SandboxDriveApiError, drives.DriveApiError)
    assert issubclass(module.SandboxDriveResponseError, drives.DriveResponseError)
