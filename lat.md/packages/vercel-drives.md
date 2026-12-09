# vercel-drives

Client for Vercel Drives: named persistent filesystems that belong to one project and region, and that sandboxes mount.

Lives in [[src/vercel-drives]] and is exposed as [[src/vercel-drives/vercel/drives/__init__.py|vercel.drives]] (async) and [[src/vercel-drives/vercel/drives/sync.py|vercel.drives.sync]], which use identical names and arguments. It was extracted from [[vercel-sandbox]], as the TypeScript `@vercel/drives` was from `@vercel/sandbox`, and Sandbox depends on it for [[vercel-sandbox#Drives]].

## Layering

Drives follows [[runtime#Service packages]]: one async-only service, thin sync and async runtimes, and an API client that owns the wire format.

[[src/vercel-drives/vercel/drives/_internal/api_client.py#DriveApiClient]] speaks the public Drives API under `/v1/drives`: list, get by name or ID, get-or-create by name, fork (from a Drive or a named snapshot), delete, and named snapshot create, get, list, and delete under `/v1/drives/:driveName/snapshots`. Its request models render camelCase names and turn a [[src/vercel-drives/vercel/drives/_internal/models.py#DriveQuery]] or [[src/vercel-drives/vercel/drives/_internal/models.py#DriveSnapshotQuery]] into `sortBy`, `sortOrder`, and `namePrefix`. Every request carries the team and project of its credentials, so Drives always belong to the project the credentials resolve to. The API answers get-or-create with 201 only when it created the Drive, which is how callers learn `created`.

[[src/vercel-drives/vercel/drives/_internal/service.py#DriveService]] rejects names that URL parsing would redirect to another route, then returns [[src/vercel-drives/vercel/drives/_internal/models.py#DriveState]] and [[src/vercel-drives/vercel/drives/_internal/models.py#DriveSnapshotState]] records. [[src/vercel-drives/vercel/drives/_internal/async_runtime.py#Drive]] and [[src/vercel-drives/vercel/drives/_internal/sync_runtime.py#SyncDrive]] wrap Drive state with [[src/vercel-drives/vercel/drives/_internal/handle.py#DriveHandleBase]]; [[src/vercel-drives/vercel/drives/_internal/async_runtime.py#DriveSnapshot]] and [[src/vercel-drives/vercel/drives/_internal/sync_runtime.py#SyncDriveSnapshot]] wrap named snapshot state with [[src/vercel-drives/vercel/drives/_internal/handle.py#DriveSnapshotHandleBase]]. Timestamps stay millisecond integers, matching the other Sandbox handles these were extracted from.

The feature-flagged filesystem routes let callers transfer files directly without starting compute. [[src/vercel-drives/vercel/drives/_internal/async_runtime.py#Drive#fs]] and [[src/vercel-drives/vercel/drives/_internal/sync_runtime.py#SyncDrive#fs]] make matching handles over [[src/vercel-drives/vercel/drives/_internal/filesystem.py#FilesystemCore]] and [[src/vercel-drives/vercel/drives/_internal/fs_api.py#DriveFilesystemAPI]]. [[src/vercel-drives/vercel/drives/_internal/scope.py#resolve_path]] resolves relative paths within the Drive and rejects parent traversal. Reads can use a snapshot ref; mutations target head.

The single-use managed handle flushes attempted mutations on both normal and exceptional exit, while a manual handle requires an explicit flush. [[src/vercel-drives/vercel/drives/_internal/scope.py#ScopeState]] tracks local attempts and open writers; a Drive-wide flush is not isolation or rollback. Outstanding writers are aborted before flushing. Async cancellation gets a bounded shielded flush attempt.

[[src/vercel-drives/vercel/drives/_internal/drive_file_handles.py#WriterCore]] and [[src/vercel-drives/vercel/drives/_internal/async_write_owner.py#AsyncWriteOwner]] stream octet-stream requests while data is produced, within the per-write size limit; an aborted or failed request can have an uncertain outcome. The async owner keeps the HTTP request on its original event loop and bridges lifetime ownership through a thread, so file handles may close in any order. [[src/vercel-drives/vercel/drives/_internal/batch.py#BatchCore]] stages ordered writes, directory creation, removal and rename, submitting once on successful batch exit. Server batches are not atomic, and partial results may be flushed by the outer scope.

Head reads can lag and listing pages may represent different versions. Read and flush requests retry transient errors; mutations, imports, and exports do not, because they may already have changed state. [[src/vercel-drives/vercel/drives/_internal/fs_api.py#DriveFsError]] retains partial-progress metadata. Export creates a snapshot and streams a tar archive; import streams a tar and flushes its changes. Callers own the input and output streams.

## Handles and mounts

A handle is a snapshot of Drive metadata bound to the service that fetched it, and is what a sandbox mount accepts.

[[src/vercel-drives/vercel/drives/_internal/async_runtime.py#Drive#fork]] copies committed data into an independent Drive with a new name, inheriting the source's region and maximum size; `fork_drive` does the same from a source name, without a lookup. Handles expose the immediate-parent and root Drive IDs for lineage.

[[src/vercel-drives/vercel/drives/_internal/async_runtime.py#Drive#delete]] deletes by project and name, not by Drive ID, then refreshes the handle from the response. If the name now refers to a replacement Drive, that Drive is deleted and the handle becomes it. A response for another name or project raises [[src/vercel-drives/vercel/drives/_internal/errors.py#DriveResponseError]] and leaves the handle unchanged.

[[src/vercel-drives/vercel/drives/_internal/models.py#DriveMount]] pairs a Drive, or a Drive name, with a `read-write` or `snapshot` mode and an optional named `snapshot`, and [[src/vercel-drives/vercel/drives/_internal/handle.py#DriveHandleBase#snapshot]] builds the ephemeral snapshot form. Named snapshots are created via [[src/vercel-drives/vercel/drives/_internal/async_runtime.py#Drive#create_snapshot]] (or top-level `create_drive_snapshot`), deleted by drive and snapshot ID via [[src/vercel-drives/vercel/drives/_internal/async_runtime.py#DriveSnapshot#delete]] (or `delete_drive_snapshot`), forked into read-write Drives via [[src/vercel-drives/vercel/drives/_internal/async_runtime.py#DriveSnapshot#fork]] (or `fork_drive(..., snapshot=...)`), and satisfy [[src/vercel-drives/vercel/drives/_internal/models.py#DriveSnapshotHandle]] so [[vercel-sandbox]] can mount them directly. The mount types live here because handles produce them; [[vercel-sandbox]] validates and serializes the mount map.

## Configuration

A session configures Drives with its own options, independent of the Sandbox options.

[[src/vercel-drives/vercel/drives/_internal/options.py#DriveServiceOptions]] takes an async credentials factory and [[src/vercel-drives/vercel/drives/_internal/options.py#SyncDriveServiceOptions]] a plain one, which `vercel.drives.sync` exports as `DriveServiceOptions`. Both return [[src/vercel-drives/vercel/drives/_internal/options.py#DriveCredentials]]: a token, team, and project. The default comes from [[vercel-oidc#Credentials]], and a failure to resolve it raises [[src/vercel-drives/vercel/drives/_internal/errors.py#DriveCredentialsError]].

Creation omits region unless the call or the service option requests one. [[src/vercel-internal-core/vercel/_internal/core/region.py#CURRENT_REGION]] opts into the current function's region, resolved once in the runtime entry points before the service runs.

[[src/vercel-drives/vercel/drives/_internal/service.py#create_drive_service]] builds a service on a session's transport without caching it. [[vercel-sandbox]] calls it with its own options and error types; see [[vercel-sandbox#Drives#Drive operations]].

## Errors and retries

Requests retry transient failures with the Sandbox policy, and error responses keep the API's status, code, and body.

[[src/vercel-drives/vercel/drives/_internal/retry.py#with_request_retries]] retries transport failures, HTTP 429, and HTTP 5xx twice, with randomized exponential backoff and short numeric `Retry-After` waits, including for mutations. The policy is a copy of the Sandbox one, keyed on this package's error type. Requests have no read timeout unless the options set one.

A non-2xx response raises [[src/vercel-drives/vercel/drives/_internal/errors.py#DriveApiError]], so a missing Drive is `status_code == 404`. [[src/vercel-drives/vercel/drives/_internal/api_client.py#DriveApiClient]] takes the error classes it raises, which lets Sandbox substitute subclasses from its own hierarchy.

## Tests

The public-flow tests run each scenario against both APIs over a mocked network.

[[src/vercel-drives/tests/conftest.py#DriveApi]] awaits either surface, so one test covers `vercel.drives` and `vercel.drives.sync`. [[src/vercel-drives/tests/test_drive_public_flow.py]] covers lifecycle and credentials. [[src/vercel-drives/tests/test_drive_filesystem.py]], [[src/vercel-drives/tests/test_drive_scope.py]], and [[src/vercel-drives/tests/test_drive_batch.py]] exercise both filesystem modes, managed and manual flushes, staging, and partial failures. [[src/vercel-drives/tests/test_drive_file_handles.py]] tests streaming and cancellation with a local HTTP server and both AnyIO backends. [[src/vercel-drives/tests/test_drive_async_write_owner.py#test_abandoned_writer_does_not_block_loop_or_process_shutdown]] separates subprocess startup from shutdown and verifies owner cleanup; its negative control detects an actual process-lifetime leak. [[src/vercel-drives/tests/test_drive_fs_api.py]] checks wire details, cleanup, and retry safety. [[src/vercel-drives/tests/test_drive_sync_async_parity.py]] keeps the two surfaces' names and signatures identical. [[src/vercel-drives/tests/live/test_drive_live.py#test_drive_lifecycle]] runs the lifecycle against the real API when credentials are present.
