"""Sandbox SDK surface."""

from collections.abc import AsyncIterator, Mapping

from vercel._internal.core.region import CURRENT_REGION, CurrentRegion, RegionInput
from vercel._internal.core.session import get_active_session
from vercel.drives import (
    DriveHandle,
    DriveMount,
    DriveQuery as _AnyDriveQuery,
    DriveReference,
    DriveSnapshotHandle,
)
from vercel.drives._internal.async_runtime import (
    Drive,
    DriveSnapshot,
    delete_drive as _delete_drive,
    fork_drive as _fork_drive,
    get_drive as _get_drive,
    get_or_create_drive as _get_or_create_drive,
    query_drives as _query_drives,
)
from vercel.sandbox._internal.async_filesystem_handle import (
    SandboxBinaryReader,
    SandboxBinaryWriter,
    SandboxTextReader,
    SandboxTextWriter,
)
from vercel.sandbox._internal.async_runtime import (
    Command,
    CreateSandboxOperation,
    ForkSandboxOperation,
    InteractiveSession,
    InteractiveSessionOperation,
    InteractiveStream,
    ResumeSandboxOperation,
    Sandbox,
    SandboxFilesystem,
    SandboxFilesystemBatch,
    SandboxRuntimeSession,
    SandboxSessionOperation,
    Snapshot,
    create_sandbox_operation as _create_sandbox_operation,
    fork_sandbox_operation as _fork_sandbox_operation,
    get_or_create_sandbox as _get_or_create_sandbox,
    get_sandbox as _get_sandbox,
    get_snapshot as _get_snapshot,
    query_sandboxes as _query_sandboxes,
    query_sessions as _query_sessions,
    query_snapshots as _query_snapshots,
    resume_sandbox_operation as _resume_sandbox_operation,
)
from vercel.sandbox._internal.byte_reader import ByteReader
from vercel.sandbox._internal.errors import (
    SandboxApiError,
    SandboxCleanupError,
    SandboxCredentialsError,
    SandboxError,
    SandboxFilesystemCommandError,
    SandboxFilesystemError,
    SandboxFilesystemTransferError,
    SandboxFilesystemWriteError,
    SandboxInteractiveError,
    SandboxInvalidHandleError,
    SandboxPathNotFoundError,
    SandboxResponseError,
    SandboxStdinError,
    SandboxStreamError,
    SandboxTerminalStateError,
    SandboxTimeoutError as SandboxTimeoutError,
    SandboxUploadSizeMismatchError,
    SandboxUserAlreadyExistsError,
)
from vercel.sandbox._internal.models import (
    SANDBOX_GITHUB_CREDENTIAL_ACTIONS,
    CommandSignal,
    CommandStatus,
    CompletedCommand,
    DirectoryEntry,
    DriveMountsInput,
    DriveQuery,
    DriveQueryByCreatedAt,
    DriveQueryByName,
    DriveQueryByUpdatedAt,
    DurationInput,
    FailoverRegionsInput,
    GitSource,
    JSONValue as _JSONValue,
    NetworkPolicy,
    NetworkPolicyForwardRuleSummary,
    NetworkPolicyInjectionRuleSummary,
    NetworkPolicyKeyValueMatcher,
    NetworkPolicyMatcher,
    NetworkPolicyReadback,
    NetworkPolicyRequestMatcher,
    NetworkPolicyResponse,
    NetworkPolicyResponseRuleSummary,
    NetworkPolicyRule,
    NetworkPolicySubnets,
    NetworkPolicyTransform,
    SandboxArchitecture,
    SandboxGitHubCredential,
    SandboxGitHubCredentialAction,
    SandboxManagedCredentials,
    SandboxMount,
    SandboxPersistence,
    SandboxQuery,
    SandboxQueryByCreatedAt,
    SandboxQueryByCurrentSnapshotId,
    SandboxQueryByName,
    SandboxQueryByStatusUpdatedAt,
    SandboxResources,
    SandboxSource,
    SandboxStatus,
    SessionStopReason,
    SnapshotExpiration,
    SnapshotExpirationInput,
    SnapshotRetention,
    SnapshotSource,
    TagFilter,
    TarballSource,
    _RemotePathT,
    normalize_private_parameters as _normalize_private_parameters,
)
from vercel.sandbox._internal.options import (
    SandboxCredentials,
    SandboxCredentialsFactory,
    SandboxServiceOptions,
)
from vercel.sandbox._internal.process_stdin import CommandStdin
from vercel.sandbox._internal.service import SandboxService, get_sandbox_service
from vercel.sandbox._internal.state import SnapshotRetentionState
from vercel.sandbox.protocols import (
    SandboxExecution,
    SandboxFilesystemOperations,
    SyncSandboxExecution,
    SyncSandboxFilesystemOperations,
)
from vercel.sandbox.user import SandboxUser

from . import sync
from .client import SandboxClient


def _service() -> SandboxService:
    return get_sandbox_service(get_active_session())


def create_sandbox(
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
) -> CreateSandboxOperation:
    """Prepare an asynchronous sandbox creation operation.

    Region selection is resolved immediately and captured by the operation.

    Awaiting the returned operation performs no automatic cleanup. Using it as
    an async context manager stops the sandbox on exit, then destroys it and
    any snapshots that no other sandbox uses by default.

    Args:
        name: Requested sandbox name. The service generates one when omitted.
        image: Vercel Container Registry image reference. The backend validates
            and resolves the reference.
        architecture: CPU architecture of the sandbox. The service chooses one when omitted.
        source: Git, tarball, or snapshot source used to initialize the sandbox.
        ports: Ports to expose from the sandbox.
        execution_time_limit: Maximum session runtime in seconds or as a
            duration.
        resources: Requested CPU and memory resources.
        persistent: Whether the sandbox persists beyond its current session.
            Pass ``"processes"`` to also preserve running processes across
            stops (beta).
        credentials: Vercel-managed credentials to inject into the sandbox's
            network policy.
        network_policy: Network access policy sent to the Sandbox API.
        network_id: Secure Compute network ID to attach to the sandbox.
        env: Environment variables for the sandbox.
        tags: Metadata tags used to organize and query sandboxes.
        mounts: Drive names or handles keyed by absolute mount path.
        snapshot_expiration: Default lifetime for snapshots created from this
            sandbox.
        snapshot_retention: Automatic snapshot retention policy.
        region: Preferred region for the sandbox. Uses the service option when omitted.
            Pass ``CURRENT_REGION`` to use the current function's region if available.
        failover_regions: Regions available if creation in ``region`` fails.
        expiry_notification_lead_time: How long before the session timeout to send the
            ``sandbox.session.expiring`` webhook, in seconds or as a duration.
        destroy: Whether context-manager exit destroys the sandbox and its
            orphaned snapshots after stopping it. Awaiting the operation never
            triggers cleanup.

    Returns:
        A single-use awaitable and async context manager for the new sandbox.

    Raises:
        SandboxTerminalStateError: If creation reaches a terminal failure
            state. Raised when the operation is awaited or entered.
    """
    return _create_sandbox_operation(
        _service(),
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
) -> ForkSandboxOperation:
    """Prepare an asynchronous sandbox fork operation.

    The server initializes the fork from the source sandbox's current snapshot,
    or from its runtime or image when it has no snapshot. Configuration is
    inherited from the source; values supplied here replace the corresponding
    inherited values.

    Awaiting the returned operation performs no automatic cleanup. Using it as
    an async context manager stops the fork on exit and destroys it by default.

    Region selection is resolved immediately and captured by the operation.

    Args:
        source_sandbox: Name of the sandbox to fork.
        name: Requested name for the fork. The service generates one when
            omitted.
        ports: Ports to expose instead of the source sandbox's ports.
        execution_time_limit: Maximum session runtime override.
        resources: CPU and memory resource override.
        image: Vercel Container Registry image override.
        persistent: Persistence override. Pass ``"processes"`` to preserve
            running processes across stops (beta). Passing explicit ``True`` or
            ``False`` disables process preservation instead of inheriting it
            from the source sandbox.
        network_policy: Network access policy override.
        network_id: Secure Compute network ID override.
        env: Environment variable override.
        tags: Metadata tag override.
        mounts: Drives to attach explicitly to the fork. Forks never inherit
            source mounts; omit this argument or pass an empty mapping for an
            unmounted fork.
        snapshot_expiration: Default snapshot lifetime override.
        snapshot_retention: Automatic snapshot retention override.
        region: Preferred region override. Uses the service option when omitted.
            Pass ``CURRENT_REGION`` to use the current function's region if available.
        failover_regions: Failover region override.
        expiry_notification_lead_time: Expiry webhook lead time override.
        destroy: Whether context-manager exit destroys the fork after stopping
            it. Awaiting the operation never triggers cleanup.

    Returns:
        A single-use awaitable and async context manager for the fork.

    Raises:
        SandboxTerminalStateError: If the fork reaches a terminal failure state.
    """
    return _fork_sandbox_operation(
        _service(),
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


async def get_or_create_sandbox(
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
) -> tuple[Sandbox, bool]:
    """Get a named sandbox or create it when it does not exist.

    The existing-sandbox lookup resumes by default. If its latest snapshot is
    missing, the stale named sandbox is destroyed and recreated.
    Creation options are used only when the sandbox must be created or
    recreated.

    Args:
        name: Sandbox name to retrieve or create.
        resume: Whether to resume an existing stopped sandbox during lookup.
        include_system_routes: Whether to include platform-managed routes.
        image: Vercel Container Registry image reference. The backend validates
            and resolves the reference.
        architecture: CPU architecture of the sandbox. The service chooses one when omitted.
        source: Git, tarball, or snapshot source used to initialize the sandbox.
        ports: Ports to expose from the sandbox.
        execution_time_limit: Maximum session runtime in seconds or as a
            duration.
        resources: Requested CPU and memory resources.
        persistent: Whether the sandbox persists beyond its current session.
            Pass ``"processes"`` to also preserve running processes across
            stops (beta).
        credentials: Vercel-managed credentials used only when creating the
            sandbox.
        network_policy: Network access policy sent to the Sandbox API.
        network_id: Secure Compute network ID to attach to the sandbox.
        env: Environment variables for the sandbox.
        tags: Metadata tags used to organize and query sandboxes.
        mounts: Drive names or handles keyed by absolute mount path.
        snapshot_expiration: Default lifetime for snapshots created from this
            sandbox.
        snapshot_retention: Automatic snapshot retention policy.
        region: Preferred region for a newly created sandbox. Uses the service option when omitted.
            Pass ``CURRENT_REGION`` to use the current function's region if available.
        failover_regions: Failover regions for a newly created sandbox.
        expiry_notification_lead_time: Expiry webhook lead time for a newly created
            sandbox.

    Returns:
        A ``(sandbox, created)`` tuple. ``created`` is true when this call
        created or recreated the sandbox, and false when it returned an
        existing sandbox.
    """
    return await _get_or_create_sandbox(
        _service(),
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


async def get_sandbox(
    *,
    name: str,
    include_system_routes: bool | None = None,
    **private_parameters: _JSONValue,
) -> Sandbox:
    """Fetch a sandbox by name without resuming it.

    Session-bound operations on the returned handle resume lazily when needed.
    Use ``current_session`` for passive inspection or ``session()`` for an
    authoritative exact-session acquisition and optional managed scope.

    Args:
        name: Sandbox name.
        include_system_routes: Whether to include platform-managed routes.

    Returns:
        A handle for the requested sandbox.

    Raises:
        SandboxApiError: If the sandbox cannot be retrieved.
    """
    return await _get_sandbox(
        _service(),
        name=name,
        include_system_routes=include_system_routes,
        private_parameters=_normalize_private_parameters("get_sandbox", private_parameters),
    )


def resume_sandbox(
    *,
    name: str,
    include_system_routes: bool | None = None,
    **private_parameters: _JSONValue,
) -> ResumeSandboxOperation:
    """Prepare an asynchronous sandbox resume operation.

    Awaiting the returned operation performs no automatic cleanup. Using it as
    an async context manager stops the active session on exit.

    Args:
        name: Sandbox name.
        include_system_routes: Whether to include platform-managed routes.

    Returns:
        A single-use awaitable and async context manager for the sandbox.

    Raises:
        SandboxApiError: If the sandbox cannot be resumed. Raised when the
            operation is awaited or entered.
    """
    return _resume_sandbox_operation(
        _service(),
        name=name,
        include_system_routes=include_system_routes,
        private_parameters=_normalize_private_parameters("resume_sandbox", private_parameters),
    )


async def fork_drive(*, source: str, name: str) -> Drive:
    """Fork a Drive by project-local name without fetching it first.

    The new Drive inherits the source's committed data, region, and maximum
    size. API failures propagate as SandboxApiError (404 or 409).

    Args:
        source: Project-local source Drive name.
        name: Project-local name for the new Drive.
    """
    return await _fork_drive(_service().drive_service, source=source, name=name)


async def get_drive(*, name_or_id: str) -> Drive:
    """Look up a Drive by name or ID without creating it.

    Raises SandboxApiError with status code 404 if the Drive does not exist.
    """
    return await _get_drive(_service().drive_service, name_or_id=name_or_id)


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
        region: Storage region for a new Drive. Uses ``SandboxServiceOptions.region``
            when omitted. Pass ``CURRENT_REGION`` to use the current function's
            region if available. An existing Drive must use the requested region.

    Returns:
        A ``(drive, created)`` tuple. ``created`` is true when this call created
        the Drive, and false when it returned an existing Drive.
    """
    return await _get_or_create_drive(
        _service().drive_service,
        name=name,
        max_size_bytes=max_size_bytes,
        region=region,
    )


async def delete_drive(*, name: str) -> Drive:
    """Delete a Drive by project-local name.

    Use this function when no handle is available, such as after an uncertain
    creation failure. Otherwise, prefer ``await drive.delete()``.

    Args:
        name: Project-local Drive name.

    Returns:
        The Drive returned by the deletion request.
    """
    return await _delete_drive(_service().drive_service, name=name)


def query_drives(
    *,
    query: _AnyDriveQuery | None = None,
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
        _service().drive_service,
        query=query,
        page_size=page_size,
        cursor=cursor,
    )


def query_sandboxes(
    *,
    query: SandboxQuery | None = None,
    page_size: int | None = None,
    cursor: str | None = None,
) -> AsyncIterator[Sandbox]:
    """Iterate over sandboxes matching a query.

    Args:
        query: Ordering and filtering options.
        page_size: Maximum number of sandboxes fetched per API request.
        cursor: Cursor at which to begin pagination.

    Returns:
        An async iterator that transparently follows pagination cursors.
    """
    return _query_sandboxes(
        _service(),
        query=query,
        page_size=page_size,
        cursor=cursor,
    )


def query_sessions(
    *,
    name: str | None = None,
    page_size: int | None = None,
    cursor: str | None = None,
    sort_order: str | None = None,
) -> AsyncIterator[SandboxRuntimeSession]:
    """Iterate over runtime sessions.

    Args:
        name: Sandbox name used to restrict the results.
        page_size: Maximum number of sessions fetched per API request.
        cursor: Cursor at which to begin pagination.
        sort_order: Result order by creation time, either ``"asc"`` or
            ``"desc"``.

    Returns:
        An async iterator that transparently follows pagination cursors.
    """
    return _query_sessions(
        _service(),
        name=name,
        page_size=page_size,
        cursor=cursor,
        sort_order=sort_order,
    )


def query_snapshots(
    *,
    name: str | None = None,
    page_size: int | None = None,
    cursor: str | None = None,
    sort_order: str | None = None,
) -> AsyncIterator[Snapshot]:
    """Iterate over snapshots.

    Args:
        name: Sandbox name used to restrict the results.
        page_size: Maximum number of snapshots fetched per API request.
        cursor: Cursor at which to begin pagination.
        sort_order: Result order by creation time, either ``"asc"`` or
            ``"desc"``.

    Returns:
        An async iterator that transparently follows pagination cursors.
    """
    return _query_snapshots(
        _service(),
        name=name,
        page_size=page_size,
        cursor=cursor,
        sort_order=sort_order,
    )


async def get_snapshot(*, snapshot_id: str) -> Snapshot:
    """Get a snapshot by identifier.

    Args:
        snapshot_id: Snapshot identifier.

    Returns:
        A handle for the requested snapshot.

    Raises:
        SandboxApiError: If the snapshot cannot be retrieved.
    """
    return await _get_snapshot(_service(), snapshot_id=snapshot_id)


# Compatibility aliases for the former public process names.
Process = Command
CompletedProcess = CompletedCommand
ProcessStdin = CommandStdin
ProcessStatus = CommandStatus
ProcessSignal = CommandSignal


__all__ = [
    "CURRENT_REGION",
    "SANDBOX_GITHUB_CREDENTIAL_ACTIONS",
    "CurrentRegion",
    "RegionInput",
    "SandboxUser",
    "SandboxExecution",
    "SandboxFilesystemOperations",
    "SyncSandboxExecution",
    "SyncSandboxFilesystemOperations",
    "SandboxBinaryReader",
    "SandboxBinaryWriter",
    "SandboxClient",
    "SandboxTextReader",
    "SandboxTextWriter",
    "Drive",
    "DriveHandle",
    "DriveMount",
    "DriveReference",
    "DriveSnapshot",
    "DriveSnapshotHandle",
    "SandboxMount",
    "DriveQuery",
    "DriveQueryByCreatedAt",
    "DriveQueryByName",
    "DriveQueryByUpdatedAt",
    "Sandbox",
    "CreateSandboxOperation",
    "ForkSandboxOperation",
    "SandboxApiError",
    "SandboxCleanupError",
    "CommandStatus",
    "ProcessStatus",
    "CommandSignal",
    "ProcessSignal",
    "InteractiveSession",
    "InteractiveSessionOperation",
    "InteractiveStream",
    "Command",
    "Process",
    "CommandStdin",
    "ProcessStdin",
    "CompletedCommand",
    "CompletedProcess",
    "SandboxCredentials",
    "SandboxCredentialsError",
    "SandboxCredentialsFactory",
    "SandboxError",
    "SandboxFilesystem",
    "SandboxFilesystemBatch",
    "SandboxFilesystemCommandError",
    "SandboxFilesystemError",
    "SandboxFilesystemTransferError",
    "SandboxFilesystemWriteError",
    "SandboxInvalidHandleError",
    "SandboxPathNotFoundError",
    "SandboxUploadSizeMismatchError",
    "SandboxUserAlreadyExistsError",
    "NetworkPolicy",
    "NetworkPolicyForwardRuleSummary",
    "NetworkPolicyInjectionRuleSummary",
    "NetworkPolicyKeyValueMatcher",
    "NetworkPolicyMatcher",
    "NetworkPolicyRequestMatcher",
    "NetworkPolicyReadback",
    "NetworkPolicyResponse",
    "NetworkPolicyResponseRuleSummary",
    "NetworkPolicyRule",
    "NetworkPolicySubnets",
    "NetworkPolicyTransform",
    "SandboxResources",
    "SandboxQuery",
    "SandboxQueryByCreatedAt",
    "SandboxQueryByCurrentSnapshotId",
    "SandboxQueryByName",
    "SandboxQueryByStatusUpdatedAt",
    "SandboxResponseError",
    "ResumeSandboxOperation",
    "SandboxInteractiveError",
    "SandboxArchitecture",
    "SandboxGitHubCredential",
    "SandboxGitHubCredentialAction",
    "SandboxManagedCredentials",
    "SandboxStdinError",
    "SandboxStreamError",
    "SandboxRuntimeSession",
    "SandboxSessionOperation",
    "SandboxServiceOptions",
    "SandboxSource",
    "SandboxStatus",
    "SessionStopReason",
    "SandboxTerminalStateError",
    "DirectoryEntry",
    "GitSource",
    "Snapshot",
    "SnapshotExpiration",
    "SnapshotRetention",
    "SnapshotRetentionState",
    "SnapshotSource",
    "TagFilter",
    "TarballSource",
    "ByteReader",
    "create_sandbox",
    "delete_drive",
    "fork_drive",
    "fork_sandbox",
    "get_or_create_sandbox",
    "get_sandbox",
    "get_drive",
    "get_or_create_drive",
    "get_snapshot",
    "query_sandboxes",
    "query_drives",
    "query_sessions",
    "query_snapshots",
    "resume_sandbox",
    "sync",
]
