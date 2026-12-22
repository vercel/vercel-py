"""Vercel Drives SDK surface.

A Drive is a named persistent filesystem that belongs to one project and one
region. Create or look up Drives here, then mount them into a sandbox with
`vercel.sandbox`.

Requests authenticate with the deployment's Vercel OIDC token, or with
`VERCEL_TOKEN`, `VERCEL_TEAM_ID`, and `VERCEL_PROJECT_ID`. To supply
credentials yourself, pass `DriveServiceOptions(credentials_factory=...)` in a
session.
"""

from collections.abc import AsyncIterator

from vercel._internal.core.region import CURRENT_REGION, CurrentRegion, RegionInput
from vercel._internal.core.session import get_active_session
from vercel.drives._internal.async_batch import DriveBatch
from vercel.drives._internal.async_drive_file import DriveReader, DriveWriter
from vercel.drives._internal.async_filesystem import DriveFilesystem, DriveReadStream
from vercel.drives._internal.async_runtime import (
    Drive,
    DriveSnapshot,
    create_drive_snapshot as _create_drive_snapshot,
    delete_drive as _delete_drive,
    delete_drive_snapshot as _delete_drive_snapshot,
    fork_drive as _fork_drive,
    get_drive as _get_drive,
    get_drive_snapshot as _get_drive_snapshot,
    get_or_create_drive as _get_or_create_drive,
    query_drive_snapshots as _query_drive_snapshots,
    query_drives as _query_drives,
)
from vercel.drives._internal.errors import (
    DriveApiError,
    DriveAttachedError,
    DriveBusyError,
    DriveCreateFailedError,
    DriveCredentialsError,
    DriveError,
    DriveForkFailedError,
    DriveNotInitializedError,
    DrivePaymentRequiredError,
    DriveResponseError,
)
from vercel.drives._internal.filesystem import (
    DriveFsCapabilities,
    DriveFsExport,
    DriveFsFlushResult,
    DriveFsStat,
)
from vercel.drives._internal.fs_errors import (
    DriveBadRequestError,
    DriveDirectoryNotEmptyError,
    DriveFileExistsError,
    DriveFileNotFoundError,
    DriveFileTooLargeError,
    DriveForbiddenError,
    DriveFsError,
    DriveIsADirectoryError,
    DriveNoSpaceError,
    DriveNotADirectoryError,
    DriveNotReadyError,
    DriveNotSupportedError,
    DrivePermissionError,
    DriveRangeNotSatisfiableError,
    DriveRateLimitError,
    DriveReadOnlyError,
    DriveRequestTimeoutError,
    DriveRevisionConflictError,
    DriveSnapshotDeletedError,
    DriveThrottledError,
    DriveUnsupportedFormatError,
)
from vercel.drives._internal.models import (
    MAX_QUERY_DRIVES_PAGE_SIZE,
    DriveHandle,
    DriveMount,
    DriveMountMode,
    DriveQuery,
    DriveQueryByCreatedAt,
    DriveQueryByName,
    DriveQueryByUpdatedAt,
    DriveReference,
    DriveSnapshotHandle,
    DriveSnapshotQuery,
    DriveSnapshotQueryByCreatedAt,
    DriveSnapshotQueryByName,
)
from vercel.drives._internal.options import (
    DEFAULT_DRIVE_API_BASE_URL,
    DriveCredentials,
    DriveCredentialsFactory,
    DriveServiceOptions,
)
from vercel.drives._internal.scope import DriveDirectoryEntry
from vercel.drives._internal.service import DriveService, get_drive_service
from vercel.drives.version import __version__

from . import sync


def _service() -> DriveService:
    return get_drive_service(get_active_session())


async def get_drive(*, name_or_id: str) -> Drive:
    """Look up a Drive by name or ID without creating it.

    Raises:
        DriveApiError: With status code 404 if the Drive does not exist.
    """
    return await _get_drive(_service(), name_or_id=name_or_id)


async def get_or_create_drive(
    *,
    name: str,
    max_size_bytes: int | None = None,
    region: RegionInput = None,
) -> tuple[Drive, bool]:
    """Return a named Drive, creating it when necessary.

    Args:
        name: Project-local Drive name.
        max_size_bytes: Maximum size for a new Drive. Uses the project's default
            when omitted.
        region: Storage region for a new Drive. Uses `DriveServiceOptions.region`
            when omitted. Pass `CURRENT_REGION` to use the current function's
            region if available. An existing Drive must use the requested region.

    Returns:
        A `(drive, created)` tuple. `created` is true when this call created
        the Drive, and false when it returned an existing Drive.
    """
    return await _get_or_create_drive(
        _service(),
        name=name,
        max_size_bytes=max_size_bytes,
        region=region,
    )


async def fork_drive(*, source: str, name: str, snapshot: str | None = None) -> Drive:
    """Fork a Drive or named Drive snapshot without fetching it first.

    The new Drive inherits the source's committed data, region, and maximum
    size.

    Args:
        source: Project-local source Drive name.
        name: Project-local name for the new Drive.
        snapshot: Optional named snapshot on the source Drive to fork from.

    Raises:
        DriveApiError: With status code 404 if the source does not exist, or
            409 if the name is taken or the source is uninitialized.
    """
    return await _fork_drive(_service(), source=source, name=name, snapshot=snapshot)


async def delete_drive(*, name: str) -> Drive:
    """Delete a Drive by project-local name.

    Use this when no Drive handle is available, such as cleanup after a partial
    creation failure. Otherwise, prefer `await drive.delete()`. A Drive must
    be unmounted before it can be deleted.

    Args:
        name: Project-local Drive name.

    Returns:
        The Drive returned by the deletion request.
    """
    return await _delete_drive(_service(), name=name)


def query_drives(
    *,
    query: DriveQuery | None = None,
    page_size: int | None = None,
    cursor: str | None = None,
) -> AsyncIterator[Drive]:
    """Iterate over Drives in a project.

    Args:
        query: Ordering and optional name-prefix filter.
        page_size: Maximum number of Drives fetched per API request.
        cursor: Cursor at which to begin pagination.

    Returns:
        An async iterator that transparently follows pagination cursors.
    """
    return _query_drives(
        _service(),
        query=query,
        page_size=page_size,
        cursor=cursor,
    )


async def create_drive_snapshot(*, drive: str, name: str) -> DriveSnapshot:
    """Create a named, long-lived read-only snapshot of a Drive.

    Args:
        drive: Project-local Drive name.
        name: Snapshot name, unique within the Drive.
    """
    return await _create_drive_snapshot(_service(), drive=drive, name=name)


async def get_drive_snapshot(*, drive: str, name: str) -> DriveSnapshot:
    """Look up a named snapshot of a Drive without creating it.

    Args:
        drive: Project-local Drive name.
        name: Snapshot name within the Drive.

    Raises:
        DriveApiError: With status code 404 if the Drive or snapshot does not exist.
    """
    return await _get_drive_snapshot(_service(), drive=drive, name=name)


async def delete_drive_snapshot(*, drive_id: str, snapshot_id: str) -> DriveSnapshot:
    """Delete a named snapshot of a Drive by drive ID and snapshot ID.

    Args:
        drive_id: Unique ID of the Drive that owns the snapshot.
        snapshot_id: Unique ID of the snapshot to delete.

    Returns:
        The DriveSnapshot returned by the deletion request.
    """
    return await _delete_drive_snapshot(_service(), drive_id=drive_id, snapshot_id=snapshot_id)


def query_drive_snapshots(
    *,
    drive: str,
    query: DriveSnapshotQuery | None = None,
    page_size: int | None = None,
    cursor: str | None = None,
) -> AsyncIterator[DriveSnapshot]:
    """Iterate over named snapshots of a Drive.

    Args:
        drive: Project-local Drive name.
        query: Ordering for the snapshot listing.
        page_size: Maximum number of snapshots fetched per API request.
        cursor: Cursor at which to begin pagination.

    Returns:
        An async iterator that transparently follows pagination cursors.
    """
    return _query_drive_snapshots(
        _service(),
        drive=drive,
        query=query,
        page_size=page_size,
        cursor=cursor,
    )


__all__ = [
    "CURRENT_REGION",
    "DEFAULT_DRIVE_API_BASE_URL",
    "MAX_QUERY_DRIVES_PAGE_SIZE",
    "CurrentRegion",
    "Drive",
    "DriveBatch",
    "DriveFilesystem",
    "DriveReader",
    "DriveReadStream",
    "DriveWriter",
    "DriveApiError",
    "DriveAttachedError",
    "DriveCreateFailedError",
    "DriveForkFailedError",
    "DriveNotInitializedError",
    "DrivePaymentRequiredError",
    "DriveCredentials",
    "DriveCredentialsError",
    "DriveCredentialsFactory",
    "DriveError",
    "DriveDirectoryEntry",
    "DriveFsCapabilities",
    "DriveFsError",
    "DriveFileNotFoundError",
    "DriveFileExistsError",
    "DriveNotADirectoryError",
    "DriveIsADirectoryError",
    "DriveDirectoryNotEmptyError",
    "DriveNoSpaceError",
    "DrivePermissionError",
    "DriveReadOnlyError",
    "DriveNotSupportedError",
    "DriveFileTooLargeError",
    "DriveRevisionConflictError",
    "DriveSnapshotDeletedError",
    "DriveBusyError",
    "DriveNotReadyError",
    "DriveUnsupportedFormatError",
    "DriveRangeNotSatisfiableError",
    "DriveRequestTimeoutError",
    "DriveBadRequestError",
    "DriveForbiddenError",
    "DriveRateLimitError",
    "DriveThrottledError",
    "DriveFsExport",
    "DriveFsFlushResult",
    "DriveFsStat",
    "DriveHandle",
    "DriveMount",
    "DriveMountMode",
    "DriveQuery",
    "DriveQueryByCreatedAt",
    "DriveQueryByName",
    "DriveQueryByUpdatedAt",
    "DriveReference",
    "DriveResponseError",
    "DriveServiceOptions",
    "DriveSnapshot",
    "DriveSnapshotHandle",
    "DriveSnapshotQuery",
    "DriveSnapshotQueryByCreatedAt",
    "DriveSnapshotQueryByName",
    "RegionInput",
    "__version__",
    "create_drive_snapshot",
    "delete_drive",
    "delete_drive_snapshot",
    "fork_drive",
    "get_drive",
    "get_drive_snapshot",
    "get_or_create_drive",
    "query_drive_snapshots",
    "query_drives",
    "sync",
]
