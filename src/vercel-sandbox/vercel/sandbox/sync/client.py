"""Standalone synchronous Sandbox service client."""

from collections.abc import Iterator, Mapping
from typing import Self

from vercel._internal.core.options import collect_service_options
from vercel._internal.core.region import RegionInput
from vercel._internal.core.session import HttpxClientFactory, SyncSdkSession
from vercel.drives import DriveQuery as _AnyDriveQuery
from vercel.drives._internal.sync_runtime import (
    SyncDrive,
    delete_drive as _delete_sync_drive,
    fork_drive as _fork_sync_drive,
    get_drive as _get_sync_drive,
    get_or_create_drive as _get_or_create_sync_drive,
    query_drives as _query_sync_drives,
)
from vercel.sandbox._internal.models import (
    DriveMountsInput,
    DurationInput,
    FailoverRegionsInput,
    JSONValue as _JSONValue,
    NetworkPolicy,
    SandboxArchitecture,
    SandboxManagedCredentials,
    SandboxPersistence,
    SandboxQuery,
    SandboxResources,
    SandboxSource,
    SnapshotExpirationInput,
    SnapshotRetention,
    _RemotePathT,
    normalize_private_parameters as _normalize_private_parameters,
)
from vercel.sandbox._internal.options import SyncSandboxServiceOptions
from vercel.sandbox._internal.service import SandboxService, get_sync_sandbox_service
from vercel.sandbox._internal.sync_runtime import (
    SyncSandbox,
    SyncSandboxRuntimeSession,
    SyncSnapshot,
    _ManagedSyncSandbox,
    create_sandbox as _create_sync_sandbox,
    fork_sandbox as _fork_sync_sandbox,
    get_or_create_sandbox as _get_or_create_sync_sandbox,
    get_sandbox as _get_sync_sandbox,
    get_snapshot as _get_sync_snapshot,
    query_sandboxes as _query_sync_sandboxes,
    query_sessions as _query_sync_sessions,
    query_snapshots as _query_sync_snapshots,
    resume_sandbox as _resume_sync_sandbox,
)


class SyncSandboxClient:
    """Standalone synchronous client for Sandbox service operations.

    The client owns an SDK session without making it active. Construction is
    lazy and performs no I/O; call :meth:`close` when the client is no longer
    needed.
    """

    def __init__(self, *, _session: SyncSdkSession) -> None:
        self._session = _session

    @property
    def _service(self) -> SandboxService:
        return get_sync_sandbox_service(self._session)

    @classmethod
    def create(
        cls,
        *,
        options: SyncSandboxServiceOptions | None = None,
        httpx_client_factory: HttpxClientFactory | None = None,
    ) -> Self:
        """Create a standalone client with lazy transport initialization."""
        session = SyncSdkSession(
            service_options=collect_service_options([options] if options is not None else None),
            httpx_client_factory=httpx_client_factory,
        )
        return cls(_session=session)

    def close(self) -> None:
        """Close resources owned by this client."""
        self._session.close()

    def create_sandbox(
        self,
        *,
        name: str | None = None,
        image: str | None = None,
        architecture: SandboxArchitecture | None = None,
        source: SandboxSource | None = None,
        ports: list[int] | None = None,
        execution_time_limit: DurationInput = None,
        resources: SandboxResources | None = None,
        persistent: SandboxPersistence | None = None,
        credentials: SandboxManagedCredentials | None = None,
        network_policy: NetworkPolicy | None = None,
        network_id: str | None = None,
        env: Mapping[str, str] | None = None,
        tags: Mapping[str, str] | None = None,
        mounts: DriveMountsInput[_RemotePathT] | None = None,
        snapshot_expiration: SnapshotExpirationInput = None,
        snapshot_retention: SnapshotRetention | None = None,
        region: RegionInput = None,
        failover_regions: FailoverRegionsInput = None,
        expiry_notification_lead_time: DurationInput = None,
        destroy: bool = True,
        **private_parameters: _JSONValue,
    ) -> _ManagedSyncSandbox:
        return _create_sync_sandbox(
            self._service,
            name=name,
            image=image,
            architecture=architecture,
            source=source,
            ports=ports,
            execution_time_limit=execution_time_limit,
            resources=resources,
            persistent=persistent,
            credentials=credentials,
            network_policy=network_policy,
            network_id=network_id,
            env=env,
            tags=tags,
            mounts=mounts,
            snapshot_expiration=snapshot_expiration,
            snapshot_retention=snapshot_retention,
            region=region,
            failover_regions=failover_regions,
            expiry_notification_lead_time=expiry_notification_lead_time,
            destroy=destroy,
            private_parameters=_normalize_private_parameters("create_sandbox", private_parameters),
        )

    def fork_sandbox(
        self,
        *,
        source_sandbox: str,
        name: str | None = None,
        ports: list[int] | None = None,
        execution_time_limit: DurationInput = None,
        resources: SandboxResources | None = None,
        image: str | None = None,
        persistent: SandboxPersistence | None = None,
        network_policy: NetworkPolicy | None = None,
        network_id: str | None = None,
        env: Mapping[str, str] | None = None,
        tags: Mapping[str, str] | None = None,
        mounts: DriveMountsInput[_RemotePathT] | None = None,
        snapshot_expiration: SnapshotExpirationInput = None,
        snapshot_retention: SnapshotRetention | None = None,
        region: RegionInput = None,
        failover_regions: FailoverRegionsInput = None,
        expiry_notification_lead_time: DurationInput = None,
        destroy: bool = True,
        **private_parameters: _JSONValue,
    ) -> _ManagedSyncSandbox:
        return _fork_sync_sandbox(
            self._service,
            source_sandbox=source_sandbox,
            name=name,
            ports=ports,
            execution_time_limit=execution_time_limit,
            resources=resources,
            image=image,
            persistent=persistent,
            network_policy=network_policy,
            network_id=network_id,
            env=env,
            tags=tags,
            mounts=mounts,
            snapshot_expiration=snapshot_expiration,
            snapshot_retention=snapshot_retention,
            region=region,
            failover_regions=failover_regions,
            expiry_notification_lead_time=expiry_notification_lead_time,
            destroy=destroy,
            private_parameters=_normalize_private_parameters("fork_sandbox", private_parameters),
        )

    def get_or_create_sandbox(
        self,
        *,
        name: str,
        resume: bool = True,
        include_system_routes: bool | None = None,
        image: str | None = None,
        architecture: SandboxArchitecture | None = None,
        source: SandboxSource | None = None,
        ports: list[int] | None = None,
        execution_time_limit: DurationInput = None,
        resources: SandboxResources | None = None,
        persistent: SandboxPersistence | None = None,
        credentials: SandboxManagedCredentials | None = None,
        network_policy: NetworkPolicy | None = None,
        network_id: str | None = None,
        env: Mapping[str, str] | None = None,
        tags: Mapping[str, str] | None = None,
        mounts: DriveMountsInput[_RemotePathT] | None = None,
        snapshot_expiration: SnapshotExpirationInput = None,
        snapshot_retention: SnapshotRetention | None = None,
        region: RegionInput = None,
        failover_regions: FailoverRegionsInput = None,
        expiry_notification_lead_time: DurationInput = None,
        **private_parameters: _JSONValue,
    ) -> tuple[SyncSandbox, bool]:
        return _get_or_create_sync_sandbox(
            self._service,
            name=name,
            resume=resume,
            include_system_routes=include_system_routes,
            image=image,
            architecture=architecture,
            source=source,
            ports=ports,
            execution_time_limit=execution_time_limit,
            resources=resources,
            persistent=persistent,
            credentials=credentials,
            network_policy=network_policy,
            network_id=network_id,
            env=env,
            tags=tags,
            mounts=mounts,
            snapshot_expiration=snapshot_expiration,
            snapshot_retention=snapshot_retention,
            region=region,
            failover_regions=failover_regions,
            expiry_notification_lead_time=expiry_notification_lead_time,
            private_parameters=_normalize_private_parameters(
                "get_or_create_sandbox", private_parameters
            ),
        )

    def get_sandbox(
        self,
        *,
        name: str,
        include_system_routes: bool | None = None,
        **private_parameters: _JSONValue,
    ) -> SyncSandbox:
        return _get_sync_sandbox(
            self._service,
            name=name,
            include_system_routes=include_system_routes,
            private_parameters=_normalize_private_parameters("get_sandbox", private_parameters),
        )

    def resume_sandbox(
        self,
        *,
        name: str,
        include_system_routes: bool | None = None,
        **private_parameters: _JSONValue,
    ) -> _ManagedSyncSandbox:
        return _resume_sync_sandbox(
            self._service,
            name=name,
            include_system_routes=include_system_routes,
            private_parameters=_normalize_private_parameters("resume_sandbox", private_parameters),
        )

    def fork_drive(self, *, source: str, name: str) -> SyncDrive:
        """Fork a Drive by project-local name without fetching it first.

        The new Drive inherits the source's committed data, region, and maximum
        size. API failures propagate as SandboxApiError (404 or 409).

        Args:
            source: Project-local source Drive name.
            name: Project-local name for the new Drive.
        """
        return _fork_sync_drive(self._service.drive_service, source=source, name=name)

    def get_drive(self, *, name_or_id: str) -> SyncDrive:
        """Look up a Drive by name or ID without creating it.

        Raises SandboxApiError with status code 404 if the Drive does not exist.
        """
        return _get_sync_drive(self._service.drive_service, name_or_id=name_or_id)

    def get_or_create_drive(
        self,
        *,
        name: str,
        max_size_bytes: int | None = None,
        region: RegionInput = None,
    ) -> tuple[SyncDrive, bool]:
        return _get_or_create_sync_drive(
            self._service.drive_service,
            name=name,
            max_size_bytes=max_size_bytes,
            region=region,
        )

    def delete_drive(self, *, name: str) -> SyncDrive:
        return _delete_sync_drive(self._service.drive_service, name=name)

    def query_drives(
        self,
        *,
        query: _AnyDriveQuery | None = None,
        page_size: int | None = None,
        cursor: str | None = None,
    ) -> Iterator[SyncDrive]:
        return _query_sync_drives(
            self._service.drive_service,
            query=query,
            page_size=page_size,
            cursor=cursor,
        )

    def query_sandboxes(
        self,
        *,
        query: SandboxQuery | None = None,
        page_size: int | None = None,
        cursor: str | None = None,
    ) -> Iterator[SyncSandbox]:
        return _query_sync_sandboxes(
            self._service,
            query=query,
            page_size=page_size,
            cursor=cursor,
        )

    def query_sessions(
        self,
        *,
        name: str | None = None,
        page_size: int | None = None,
        cursor: str | None = None,
        sort_order: str | None = None,
    ) -> Iterator[SyncSandboxRuntimeSession]:
        return _query_sync_sessions(
            self._service,
            name=name,
            page_size=page_size,
            cursor=cursor,
            sort_order=sort_order,
        )

    def query_snapshots(
        self,
        *,
        name: str | None = None,
        page_size: int | None = None,
        cursor: str | None = None,
        sort_order: str | None = None,
    ) -> Iterator[SyncSnapshot]:
        return _query_sync_snapshots(
            self._service,
            name=name,
            page_size=page_size,
            cursor=cursor,
            sort_order=sort_order,
        )

    def get_snapshot(self, *, snapshot_id: str) -> SyncSnapshot:
        return _get_sync_snapshot(self._service, snapshot_id=snapshot_id)


__all__ = ["SyncSandboxClient"]
