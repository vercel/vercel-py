"""Shared fixtures for Drive tests."""

import inspect
from collections.abc import AsyncIterator, Callable, Generator
from contextlib import asynccontextmanager
from types import ModuleType
from typing import Any

import pytest

from vercel import drives
from vercel._internal.core.session import SdkSession, SyncSdkSession
from vercel.api import session
from vercel.drives import DriveCredentials, RegionInput, sync as drives_sync

pytest_plugins = ["vendor.respx.plugin"]

TEST_BASE_URL = "https://drive.test"
DRIVES_URL = f"{TEST_BASE_URL}/v1/drives"
SCOPE = {"teamId": "team_123", "projectId": "prj_123"}


def drive_json(**overrides: Any) -> dict[str, Any]:
    """A `{"drive": ...}` response body, as the Drives API returns it."""
    fields = {
        "id": "drive_123",
        "name": "cache",
        "projectId": "prj_123",
        "region": "iad1",
        "maxSizeBytes": 1024**3,
        "workloadType": "sandbox",
        "currentSessionId": "sbx_123",
        "currentSandboxName": "preview",
        "createdAt": 1,
        "updatedAt": 2,
        **overrides,
    }
    return {"drive": {key: value for key, value in fields.items() if value is not None}}


def snapshot_json(**overrides: Any) -> dict[str, Any]:
    """A `{"snapshot": ...}` response body, as the Drives API returns it."""
    fields = {
        "id": "drive_snap_123",
        "name": "backup",
        "driveId": "drive_123",
        "driveName": "cache",
        "projectId": "prj_123",
        "region": "iad1",
        "maxSizeBytes": 1024**3,
        "sizeBytes": 512,
        "createdAt": 3,
        **overrides,
    }
    return {"snapshot": {key: value for key, value in fields.items() if value is not None}}


@pytest.fixture
def mock_env_clear(monkeypatch: pytest.MonkeyPatch) -> Generator[None, None, None]:
    """Prevent tests from resolving credentials from the developer environment."""
    for name in (
        "VERCEL_TOKEN",
        "VERCEL_TEAM_ID",
        "VERCEL_PROJECT_ID",
        "VERCEL_OIDC_TOKEN",
        "VERCEL_OIDC_TOKEN_HEADER",
        "VERCEL_REGION",
    ):
        monkeypatch.delenv(name, raising=False)

    from vercel.oidc.token import _clear_cached_oidc_token

    _clear_cached_oidc_token()
    yield
    _clear_cached_oidc_token()


@pytest.fixture
def delays(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Record retry waits instead of sleeping."""
    recorded: list[float] = []

    async def sleep(self: object, seconds: float) -> None:
        recorded.append(seconds)

    monkeypatch.setattr(SdkSession, "sleep", sleep)
    monkeypatch.setattr(SyncSdkSession, "sleep", sleep)
    return recorded


class DriveApi:
    """Run one scenario against `vercel.drives` or `vercel.drives.sync`.

    Every call is awaitable, so a test reads the same in both modes.
    """

    def __init__(self, *, sync: bool) -> None:
        self.sync = sync
        self.module: ModuleType = drives_sync if sync else drives
        self.handle_type: type = drives_sync.SyncDrive if sync else drives.Drive
        self.snapshot_handle_type: type = (
            drives_sync.SyncDriveSnapshot if sync else drives.DriveSnapshot
        )

    def options(
        self,
        *,
        region: RegionInput = None,
        credentials_factory: Callable[[], DriveCredentials] | None = None,
    ) -> Any:
        def resolve() -> DriveCredentials:
            if credentials_factory is not None:
                return credentials_factory()
            return DriveCredentials(token="token", team_id="team_123", project_id="prj_123")

        if self.sync:
            return drives_sync.DriveServiceOptions(
                base_url=TEST_BASE_URL, credentials_factory=resolve, region=region
            )

        async def resolve_async() -> DriveCredentials:
            return resolve()

        return drives.DriveServiceOptions(
            base_url=TEST_BASE_URL, credentials_factory=resolve_async, region=region
        )

    @asynccontextmanager
    async def session(self, *, options: Any = None) -> AsyncIterator[None]:
        service_options = [self.options() if options is None else options]
        if self.sync:
            with session(service_options=service_options):
                yield
        else:
            async with session(service_options=service_options):
                yield

    async def call(self, operation: Any, /, **kwargs: Any) -> Any:
        """Call a module function by name, or a bound handle method."""
        if isinstance(operation, str):
            operation = getattr(self.module, operation)
        result = operation(**kwargs)
        return await result if inspect.isawaitable(result) else result

    async def query(self, **kwargs: Any) -> list[Any]:
        drives = self.module.query_drives(**kwargs)
        if self.sync:
            return list(drives)
        return [item async for item in drives]

    async def query_snapshots(self, source: Any = None, /, **kwargs: Any) -> list[Any]:
        snapshots = (
            self.module.query_drive_snapshots(**kwargs)
            if source is None
            else source.query_snapshots(**kwargs)
        )
        if self.sync:
            return list(snapshots)
        return [item async for item in snapshots]


@pytest.fixture(params=["async", "sync"])
def api(request: pytest.FixtureRequest, mock_env_clear: None) -> DriveApi:
    return DriveApi(sync=request.param == "sync")
