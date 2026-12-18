# vercel-drives

Python SDK for Vercel Drives: named persistent filesystems that belong to one
project and one region, and mount into sandboxes created with
[`vercel-sandbox`](https://pypi.org/project/vercel-sandbox/).

```sh
pip install vercel-drives
```

## Manage Drives

```python
import asyncio

from vercel import drives


async def main() -> None:
    cache, created = await drives.get_or_create_drive(
        name="cache",
        region="sfo1",
        max_size_bytes=10 * 1024**3,
    )
    print(cache.id, cache.region, created)

    # Look up an existing Drive by project-local name or Drive ID.
    cache = await drives.get_drive(name_or_id="cache")

    async for item in drives.query_drives(query=drives.DriveQueryByName(name_prefix="cache")):
        print(item.name, item.max_size_bytes)

    await cache.delete()


asyncio.run(main())
```

`get_or_create_drive` omits `region` by default, leaving placement to the API.
Pass `CURRENT_REGION` to use the current Vercel Function's region.

A missing Drive raises `DriveApiError` with `status_code == 404`. Known
management error codes also have subclasses, including `DriveNotInitializedError`,
`DriveAttachedError`, and `DriveBusyError`; unknown codes retain `DriveApiError`.
A Drive must be unmounted before it can be deleted.

## Read and write files without a sandbox

Use `drive.fs()` to access files without a sandbox. Handles share the Drive's
writer. The service serializes mutation requests, not entire Python contexts.
A batch prevents other API mutations from interleaving during submission, but
it can partially succeed. An exception while building a batch discards only
its unsubmitted operations.

Writes are submitted immediately and the service may persist them automatically.
A flush requests persistence of pending changes across the Drive, including
other clients' writes. Head reads can still lag. Skipping a flush is not rollback.

On exit, the context requests a flush for confirmed changes not covered by a
previous flush request, even when the block raises an ordinary exception.
Cancellation, open writers, or unfinished mutations prevent automatic flushing.
A failed flush is not automatically retried. On normal exit it raises; if the
block already raised, the original exception retains a note about the failure.

```python
import asyncio

from vercel import drives


async def main() -> None:
    drive, _ = await drives.get_or_create_drive(name="files")
    async with drive.fs() as fs:
        await fs.write_text("hello.txt", "Hello from Python!\n")
        async with fs.batch(cwd="data") as batch:
            batch.mkdir("reports")
            batch.write_bytes("reports/today.bin", b"data")
            batch.rename("reports/today.bin", "reports/archive.bin")
        async with fs.open("upload.bin", "wb") as file:
            await file.write(b"first chunk")
            await file.write(b"second chunk")
    print(fs.last_flush.revision if fs.last_flush else None)


asyncio.run(main())
```

Use `vercel.drives.sync` for the same interface without `await`:

```python
from vercel.drives import sync as drives

drive, _ = drives.get_or_create_drive(name="files")
with drive.fs() as fs:
    fs.write_bytes("data.bin", b"some bytes")
    with fs.open("upload.bin", "wb") as file:
        file.write(b"a chunk")
```

For manual control, use `fs = drive.fs()` without entering it, then call
`fs.flush()` explicitly. `last_flush` records the last successful explicit,
batch, import, or scope-exit flush; it is `None` if this handle hasn't flushed.
Writable files must be closed and concurrent work joined before their enclosing
filesystem scope exits. An unfinished write is aborted, and a clean scope exit
with an open writer, in-flight mutation, or in-flight flush raises an error
without automatically flushing.

A caught error lets the scope exit normally. If no write succeeded, it will not
flush; if an earlier write succeeded, it will flush that and any other pending
Drive changes. Catch `DriveRevisionConflictError` to distinguish a conditional
write conflict without inspecting an error-code string.

Paths may be absolute within the Drive or relative to its root or an explicit
`cwd`. Parent traversal (`..`) is rejected by the Drive API. `open()` supports
sequential `r`, `rb`, `w`, and `wb` modes. Writable handles send chunks to the
direct write API as they are produced; the server buffers the complete body,
and each write is limited to 3.5 MiB. If the file block raises, its unfinished
request is aborted. A network failure can leave the write outcome uncertain;
an early server rejection may surface as a transport error if the HTTP client
cannot recover the response.

A batch stages synchronous calls, even in async code, and sends one ordered
request on successful batch exit. It supports `write_bytes`, `write_text`,
`mkdir`, `remove`, and `rename`. Pass `if_revision=` to check a revision at
batch start, and `flush=True` to ask the server to flush after the last
operation; the result is available as `batch.last_flush`. The enclosing scope
records that flush and does not repeat it unless other writes need flushing.
A batch is not atomic: earlier operations may have been applied on failure,
and the server or another caller may flush them. The limit is 50 operations,
3.5 MiB per file, and 16 MiB per encoded request. `DriveFsError` exposes
partial progress when provided by the API. A batch on a manual filesystem
handle does not flush unless explicitly requested.

```python
from vercel import drives


async def publish_report(drive: drives.Drive, revision: str) -> None:
    async with drive.fs() as fs:
        try:
            async with fs.batch(if_revision=revision, flush=True) as batch:
                batch.write_text("report.txt", "updated report\n")
        except drives.DriveRevisionConflictError as error:
            # pending=True means the Drive has unflushed writes; don't flush them
            # without deciding how to handle the conflict.
            print(f"Revision conflict (pending={error.pending})")
        else:
            print(f"Committed: {batch.last_flush}")
```

Filesystem API codes also map to specific catchable types, such as
`DriveFileNotFoundError`, `DrivePermissionError`, `DriveBusyError`, and
`DriveRateLimitError`. All filesystem responses remain catchable as
`DriveFsError`; `DriveBusyError` also covers Drive management operations. Errors
keep the server's status, code, response, and any partial-progress details.
Unknown or ambiguous codes fall back to `DriveFsError`; transport errors remain
distinct when no response is available.

Head reads can lag writes by about a minute, even after a flush; pages of a
listing can come from different versions. Pass a snapshot ID as `ref` to read
operations for a stable view. `stat` describes a symlink itself; file reads
follow symlinks within the Drive. `listdir` follows all pages and returns paths
relative to the listed directory. `remove` does not accept `missing_ok`.

`export()` streams a tar archive and returns its `snapshot_id` for incremental
exports. Flush first to include pending changes. `import_archive()` accepts
bytes or a readable byte stream, merges the tar into head, and flushes it.
An import failure can leave partial changes. Pass an asynchronous reader to the
async API and a blocking reader to the sync API; close input streams yourself.
Exports create and prune snapshots and require additional permissions. The
filesystem API requires the corresponding Drive feature flag and project
permissions.

## Fork a Drive

A fork copies a Drive's committed data into an independent Drive, inheriting
its region and maximum size.

```python
import asyncio

from vercel import drives


async def main() -> None:
    cache = await drives.get_drive(name_or_id="cache")
    forked = await cache.fork(name="cache-fork")
    print(forked.parent_drive_id, forked.root_drive_id)

    # Or fork by name, without a lookup.
    other = await drives.fork_drive(source="cache", name="cache-fork-2")


asyncio.run(main())
```

## Mount a Drive in a sandbox

`vercel-sandbox` accepts Drive handles, Drive names, and `DriveMount` values as
mounts. A mount is read-write unless it is a snapshot.

```python
import asyncio

from vercel import drives, sandbox


async def main() -> None:
    cache, _ = await drives.get_or_create_drive(name="cache")
    async with sandbox.create_sandbox(
        region=cache.region,
        mounts={
            "/cache": cache,
            # A point-in-time, read-only view of a Drive.
            "/readonly": drives.DriveMount("shared-source", mode="snapshot"),
        },
    ) as box:
        await box.fs.write_text("/cache/message.txt", "hello\n")


asyncio.run(main())
```

## Synchronous API

`vercel.drives.sync` mirrors every function without `await` and returns
`SyncDrive` handles.

```python
from vercel.drives import sync as drives

cache, _ = drives.get_or_create_drive(name="cache")
for item in drives.query_drives():
    print(item.name)
```

## Credentials

Requests use the Vercel OIDC token of the deployment, or `VERCEL_TOKEN`,
`VERCEL_TEAM_ID`, and `VERCEL_PROJECT_ID`. Locally, `vercel env pull` provides
an OIDC token for a linked project. Drives always belong to the project the
credentials resolve to.

To supply credentials yourself, configure the session:

```python
import asyncio

from vercel import drives
from vercel.api import session
from vercel.drives import DriveCredentials, DriveServiceOptions


async def credentials() -> DriveCredentials:
    return DriveCredentials(token="...", team_id="team_...", project_id="prj_...")


async def main() -> None:
    options = DriveServiceOptions(credentials_factory=credentials)
    async with session(service_options=[options]):
        async for item in drives.query_drives():
            print(item.name)


asyncio.run(main())
```
