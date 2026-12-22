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

Use `drive.fs()` to work with files directly. Paths are relative to the Drive
root unless you specify `cwd`.

For type annotations, import `DriveFilesystem`, `DriveBatch`, `DriveReadStream`,
`DriveReader`, and `DriveWriter` from `vercel.drives`. Their counterparts in
`vercel.drives.sync` use the `Sync` prefix, as in `SyncDriveReader[bytes]`.

```python
import asyncio
from collections.abc import AsyncIterator
from datetime import date
from hashlib import sha256

from vercel import drives, sandbox


async def report_rows() -> AsyncIterator[bytes]:
    yield b"sku,quantity\n"
    yield b"notebook,3\n"
    yield b"pen,4\n"


async def main() -> None:
    drive, _ = await drives.get_or_create_drive(name="reports")
    report_dir = f"reports/{date.today().isoformat()}"

    # A manual handle doesn't reserve the writer or flush on scope exit.
    fs = drive.fs()
    await fs.mkdir(report_dir)
    await fs.write_byte_stream("report.csv", report_rows(), cwd=report_dir)

    # This Drive-wide flush can include other clients' writes.
    checkpoint = await fs.flush()
    if checkpoint.revision is None:
        raise RuntimeError("No revision available to guard the batch")

    # Hash the committed report without loading the whole file into memory.
    digest = sha256()
    async with fs.read_byte_stream(
        "report.csv", cwd=report_dir, ref=checkpoint.revision
    ) as report:
        async for chunk in report:
            digest.update(chunk)

    # Stage locally (no await). If the block raises, nothing here is submitted.
    # On clean exit the server requires the same revision and no pending writes.
    async with fs.batch(
        cwd=report_dir, if_revision=checkpoint.revision, flush=True
    ) as batch:
        batch.write_text("manifest.sha256", f"{digest.hexdigest()}  report.csv\n")
        batch.write_text("status.txt", "ready\n")

    # flush=True requested a flush after both operations; no extra fs.flush()
    # is needed. Once submitted, a batch can partially apply if an operation fails.

    async with sandbox.create_sandbox(
        region=drive.region, mounts={"/data": drive}
    ) as box:
        print(await box.fs.read_text(f"/data/{report_dir}/manifest.sha256"))


asyncio.run(main())
```

`write_bytes` accepts bytes-like data. To upload incrementally, pass a byte
reader or iterable to `write_byte_stream`. The async API accepts an async reader
or async iterable; the sync API accepts a blocking reader or iterable. Readers
are consumed with bounded `read(size)` calls, and the caller owns the source:

```python
import anyio

# fs is an async Drive filesystem handle.
async with await anyio.open_file("local.bin", "rb") as source:
    await fs.write_byte_stream("remote.bin", source, mode=0o600)

# The end offset is inclusive; ref optionally selects a snapshot.
async with fs.read_byte_stream("remote.bin", start=0, end=1023, ref="snapshot") as source:
    first_kib = await source.read()
```

The synchronous equivalent uses `with open("local.bin", "rb") as source:` and
`fs.write_byte_stream("remote.bin", source)`, with `with fs.read_byte_stream(...)`
for reads. Streams are lazy and should be closed using their context managers.
Uploads are pulled as the transport consumes them; an error or cancellation may
leave the remote result unknown. Server-side file size limits still apply.

Writable `fs.open(..., "w" or "wb")` handles stage data in a temporary file and
upload only on successful close; `flush()` flushes local staging, not the Drive.
An exception in the file's context or `abort()` discards the staged data. The
optional binary `size` is an exact byte count. A successful file close finishes
the upload, but does not flush the Drive.

Other direct writes are submitted immediately. On exit, a filesystem context
requests a Drive-wide flush for confirmed changes, even if the block raises an
ordinary exception. This is not a transaction: a batch can partially succeed,
and skipping a flush does not undo writes. Reads can lag even after a flush. Use
a snapshot `ref` for a stable view.

The API checks batch operation counts, request sizes, and file sizes when the
batch is submitted on context exit. Catch `DriveFsError` around the whole
`with` or `async with` block to inspect the server's `code` and `status_code`.

Filesystem failures raise `DriveFsError` subclasses such as
`DriveFileNotFoundError`; unknown codes retain `DriveFsError`. Filesystem, file,
and stream handles are not thread-safe; create one handle per thread with
`drive.fs()`.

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
