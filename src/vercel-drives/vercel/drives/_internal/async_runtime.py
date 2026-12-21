"""Async runtime entry points for Drive operations."""

from collections.abc import AsyncIterator
from typing import Self

from vercel._internal.core.region import RegionInput, resolve_region
from vercel.drives._internal.async_filesystem import DriveFilesystem
from vercel.drives._internal.handle import DriveHandleBase, DriveSnapshotHandleBase
from vercel.drives._internal.models import (
    DriveQuery,
    DriveSnapshotQuery,
    QueryDriveSnapshotsPage,
    QueryDriveSnapshotsParams,
    QueryDrivesPage,
    QueryDrivesParams,
)
from vercel.drives._internal.service import DriveService


class DriveSnapshot(DriveSnapshotHandleBase):
    """Operate on a named, long-lived read-only snapshot of a Drive."""

    __slots__ = ()

    async def fork(self, *, name: str) -> "Drive":
        """Create a read-write Drive forked from this snapshot.

        Return a new Drive handle using the same service without changing this
        snapshot.
        """
        return await fork_drive(
            self._service, source=self.drive_name, name=name, snapshot=self.name
        )

    async def delete(self) -> Self:
        """Delete this snapshot by drive ID and snapshot ID, then refresh this handle."""
        payload = await self._service.delete_drive_snapshot(
            drive_id=self.drive_id,
            snapshot_id=self.id,
        )
        self._apply_payload(payload)
        return self


class Drive(DriveHandleBase):
    """Operate on a project-local persistent Drive."""

    __slots__ = ()

    def fs(self) -> DriveFilesystem:
        """Return a new filesystem handle for this Drive.

        The handle is not thread-safe; create one handle per thread.
        """
        return DriveFilesystem(self._service.filesystem(self.name, project_id=self.project_id))

    async def fork(self, *, name: str) -> "Drive":
        """Fork this Drive's committed data, inheriting its region and maximum size.

        Return a new handle using the same service without changing this Drive.
        API failures propagate as DriveApiError, including missing source
        (404) and conflicting or uninitialized Drives (409).
        """
        return await fork_drive(self._service, source=self.name, name=name)

    async def create_snapshot(self, *, name: str) -> DriveSnapshot:
        """Create a named, long-lived read-only snapshot of this Drive."""
        return await create_drive_snapshot(self._service, drive=self.name, name=name)

    async def get_snapshot(self, *, name: str) -> DriveSnapshot:
        """Look up a named snapshot of this Drive."""
        return await get_drive_snapshot(self._service, drive=self.name, name=name)

    def query_snapshots(
        self,
        *,
        query: DriveSnapshotQuery | None = None,
        page_size: int | None = None,
        cursor: str | None = None,
    ) -> AsyncIterator[DriveSnapshot]:
        """Iterate over named snapshots of this Drive."""
        return query_drive_snapshots(
            self._service,
            drive=self.name,
            query=query,
            page_size=page_size,
            cursor=cursor,
        )

    async def delete(self) -> Self:
        """Delete by project and name, then refresh this handle from the response.

        Deletion does not use the Drive ID. If the name now refers to a replacement
        Drive, this method deletes that replacement and updates this handle to it.
        """
        payload = await self._service.delete_drive(name=self.name)
        self._apply_payload(payload)
        return self


async def fork_drive(
    service: DriveService,
    *,
    source: str,
    name: str,
    snapshot: str | None = None,
) -> Drive:
    return Drive(
        payload=await service.fork_drive(name=source, fork_name=name, snapshot_name=snapshot),
        service=service,
    )


async def get_drive(service: DriveService, *, name_or_id: str) -> Drive:
    return Drive(
        payload=await service.get_drive(name_or_id=name_or_id),
        service=service,
    )


async def get_or_create_drive(
    service: DriveService,
    *,
    name: str,
    max_size_bytes: int | None = None,
    region: RegionInput = None,
) -> tuple[Drive, bool]:
    state, created = await service.get_or_create_drive(
        name=name,
        max_size_bytes=max_size_bytes,
        region=resolve_region(region, fallback=service.region),
    )
    return Drive(payload=state, service=service), created


async def delete_drive(service: DriveService, *, name: str) -> Drive:
    return Drive(
        payload=await service.delete_drive(name=name),
        service=service,
    )


async def query_drives_page(
    service: DriveService,
    *,
    query: DriveQuery | None = None,
    page_size: int | None = None,
    cursor: str | None = None,
) -> QueryDrivesPage[Drive]:
    page = await service.query_drives_page(query=query, page_size=page_size, cursor=cursor)
    return QueryDrivesPage(
        drives=[Drive(payload=state, service=service) for state in page.drives],
        next_cursor=page.next_cursor,
    )


def query_drives(
    service: DriveService,
    *,
    query: DriveQuery | None = None,
    page_size: int | None = None,
    cursor: str | None = None,
) -> AsyncIterator[Drive]:
    async def iterate() -> AsyncIterator[Drive]:
        params = QueryDrivesParams(page_size=page_size, cursor=cursor)
        while True:
            page = await query_drives_page(
                service,
                query=query,
                page_size=params.page_size,
                cursor=params.cursor,
            )
            for drive in page.drives:
                yield drive
            if page.next_cursor is None or not page.drives:
                return
            params = params.with_cursor(page.next_cursor)

    return iterate()


async def create_drive_snapshot(
    service: DriveService,
    *,
    drive: str,
    name: str,
) -> DriveSnapshot:
    return DriveSnapshot(
        payload=await service.create_drive_snapshot(drive_name=drive, snapshot_name=name),
        service=service,
    )


async def get_drive_snapshot(
    service: DriveService,
    *,
    drive: str,
    name: str,
) -> DriveSnapshot:
    return DriveSnapshot(
        payload=await service.get_drive_snapshot(drive_name=drive, snapshot_name=name),
        service=service,
    )


async def delete_drive_snapshot(
    service: DriveService,
    *,
    drive_id: str,
    snapshot_id: str,
) -> DriveSnapshot:
    return DriveSnapshot(
        payload=await service.delete_drive_snapshot(drive_id=drive_id, snapshot_id=snapshot_id),
        service=service,
    )


async def query_drive_snapshots_page(
    service: DriveService,
    *,
    drive: str,
    query: DriveSnapshotQuery | None = None,
    page_size: int | None = None,
    cursor: str | None = None,
) -> QueryDriveSnapshotsPage[DriveSnapshot]:
    page = await service.query_drive_snapshots_page(
        drive_name=drive,
        query=query,
        page_size=page_size,
        cursor=cursor,
    )
    return QueryDriveSnapshotsPage(
        snapshots=[DriveSnapshot(payload=state, service=service) for state in page.snapshots],
        next_cursor=page.next_cursor,
    )


def query_drive_snapshots(
    service: DriveService,
    *,
    drive: str,
    query: DriveSnapshotQuery | None = None,
    page_size: int | None = None,
    cursor: str | None = None,
) -> AsyncIterator[DriveSnapshot]:
    async def iterate() -> AsyncIterator[DriveSnapshot]:
        params = QueryDriveSnapshotsParams(page_size=page_size, cursor=cursor)
        while True:
            page = await query_drive_snapshots_page(
                service,
                drive=drive,
                query=query,
                page_size=params.page_size,
                cursor=params.cursor,
            )
            for snapshot in page.snapshots:
                yield snapshot
            if page.next_cursor is None or not page.snapshots:
                return
            params = params.with_cursor(page.next_cursor)

    return iterate()


__all__ = [
    "Drive",
    "DriveSnapshot",
    "create_drive_snapshot",
    "delete_drive",
    "delete_drive_snapshot",
    "fork_drive",
    "get_drive",
    "get_drive_snapshot",
    "get_or_create_drive",
    "query_drive_snapshots",
    "query_drive_snapshots_page",
    "query_drives",
    "query_drives_page",
]
