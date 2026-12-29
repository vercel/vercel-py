# Vercel Sandbox Python SDK

Create and manage Vercel Sandboxes with synchronous and asynchronous APIs.

```python
import subprocess

from vercel import sandbox
from vercel.api import session

async with session():
    async with sandbox.create_sandbox() as instance:
        process = await instance.run_command("echo", ["hello"], capture_output=True)
        print(process.stdout.decode())

        # Pass input to run_command, or keep stdin open with stdin=subprocess.PIPE.
        result = await instance.run_command("sort", input=b"b\na\n", capture_output=True)
        server = await instance.create_command("cat", stdin=subprocess.PIPE)
        await server.stdin.send(b"ping\n")
        print((await server.stdout.readline()).decode())
        print(await server.communicate())  # Close stdin, read the rest, and wait.
```

The package can be installed independently with `pip install vercel-sandbox`.

Use `run_command()` to run a command to completion and `create_command()` to
start one and return a `Command` handle (`SyncCommand` synchronously).
`run_command()` returns a `CompletedCommand`. Use `get_command(command_id)`
or `query_commands()` on a sandbox or runtime session to retrieve commands.
`CommandStatus`, `CommandSignal`, `CommandStdin`, and `SyncCommandStdin`
describe their status, signals, and input streams.

The execution names apply to sandbox, runtime session, and user handles in
both APIs. The former `Process`, `SyncProcess`, `CompletedProcess`,
`ProcessStatus`, `ProcessSignal`, `ProcessStdin`, and `SyncProcessStdin` names
remain aliases of the corresponding command classes. `run_process()`,
`create_process()`, `get_process()`, and `query_processes()` remain available
as deprecated wrappers and emit `DeprecationWarning`.

If your team has managed AI Gateway credentials enabled, pass
`credentials=sandbox.SandboxManagedCredentials(ai_gateway=True)` to `create_sandbox()`.
You can also set `npm=True` on the same credentials object.

To attach a sandbox to a Secure Compute private network, pass its connect
network ID at creation:

```python
async with session():
    instance = await sandbox.create_sandbox(network_id="network_123")
    print(instance.network_id)
    await instance.update(network_id=None)  # Disconnect from Secure Compute
```

`network_id` is also accepted by `fork_sandbox()` and the synchronous APIs.

To request managed credentials, pass only the providers and repository actions your sandbox needs:

```python
credentials = sandbox.SandboxManagedCredentials(
    github=[sandbox.SandboxGitHubCredential(repositories=["acme/docs"], actions=["git:read"])],
)
async with session():
    async with sandbox.create_sandbox(credentials=credentials) as instance:
        ...
```

With an HTTPS GitHub source, omit `repositories` to let the API infer the source repository. Otherwise, provide a nonempty list of `owner/repository` names. The API returns HTTP 400 for `repositories=[]` or omission without an eligible source. Use `github=[]` to create no grants.

Managed GitHub grants are experimental and can be combined with `npm=True`. When a user creates the sandbox, for example with `VERCEL_TOKEN`, omit `act_as` to use that user's connected GitHub account. A caller that is not a user, such as one using a project OIDC token (`VERCEL_OIDC_TOKEN`), must pass `act_as` for any action other than `git:read`.

`sandbox.SANDBOX_GITHUB_CREDENTIAL_ACTIONS` lists every supported action. Request only what the task needs: `git:write` lets the sandbox push, but not change GitHub Actions workflow files (`.github/workflows`) and not force-push. Those need `git:write-workflows` and `git:force-push`, each of which includes `git:write`. Every write action includes `git:read`.

When proxy-injected Git read credentials are enabled, the server rejects a **create** requesting Git access with an `execution_time_limit` over one hour (HTTP 400). Exactly one hour is allowed. GitHub API-only grants do not trigger this check. Resuming or extending a session does not trigger it either, but the Git credential can expire. The SDK imposes no timeout cap.

When no image is provided, the Sandbox API uses
`vercel/sandbox/universal:latest`.

The same promoted API is available synchronously:

```python
from vercel.api import session
from vercel.sandbox import sync as sandbox

with session():
    with sandbox.create_sandbox() as instance:
        process = instance.run_command("echo", ["hello"], capture_output=True)
        print(process.stdout.decode())
```

Command input and output use bytes: live `stdout`/`stderr` readers,
`communicate()`, and captured `CompletedCommand` output all return bytes.
Encode text input explicitly and use `.decode()` when you need text output.
`run_command()` destinations must be writable binary streams, such as
`io.BytesIO` or files opened with `"wb"`; inherited output uses the local
stdout/stderr binary buffers. Uncaptured result streams are `None`.

The async `ByteReader` implements `anyio.abc.ByteReceiveStream`:
`await process.stdout.receive(max_bytes)` returns available bytes without
waiting for a newline, and async iteration yields byte chunks. Wrap it with
`anyio.streams.text.TextReceiveStream` to decode chunks, or use
`await process.stdout.readline()` for byte lines. The sync `SyncByteReader`
supports `read(size)`, `readline()`, and iteration over byte lines. Read sizes
count bytes in both APIs.

Command APIs follow `subprocess`. Asynchronously, `process.stdin` is an
`anyio.abc.ByteSendStream`, so it works with `TextSendStream` under asyncio or
Trio. Synchronously it is a writable `io.RawIOBase`; wrap it in
`io.TextIOWrapper` for text. For a long-running stdio server, see
[`examples/sandbox_10_mcp_everything.py`](examples/sandbox_10_mcp_everything.py).

## Inputs and outputs

The SDK uses Pydantic models for configuration and returned data. Pass
configuration objects to SDK methods, then use the results directly in your
application logic:

```python
from vercel import sandbox
from vercel.sandbox import SandboxResources

async with sandbox.create_sandbox(
    resources=SandboxResources(vcpus=2, memory=4096),
) as instance:
    result = await instance.run_command(
        "echo", ["hello"], capture_output=True,
    )

    if result.returncode == 0:
        output = result.stdout

    # Prepare the result for a JSON response.
    response_data = result.model_dump(mode="json")
```

Returned data objects such as process results and directory entries are
read-only. To change sandbox configuration, call `await instance.update(...)`.

Sandbox, process, and user handles provide methods for further operations,
such as running commands and accessing files. Keep the handle while working
with the resource. To retrieve a sandbox in a later request, save its name
and call `await sandbox.get_sandbox(name=...)`. Serialized data does not
recreate a working handle.

The synchronous API follows the same conventions.

## Standalone clients

Applications that use dependency injection can create a service-specific
client without configuring the ambient `vercel.api.session` context:

```python
from vercel.sandbox import SandboxClient, SandboxServiceOptions

client = SandboxClient.create(
    options=SandboxServiceOptions(region="iad1"),
)

try:
    async with client.create_sandbox() as instance:
        ...
finally:
    await client.aclose()
```

Client construction is synchronous and performs no I/O. The client can be
stored and shared by application components; the application that creates it
must call `aclose()` during shutdown. The synchronous API follows the same
ownership model:

```python
from vercel.sandbox.sync import SandboxServiceOptions, SyncSandboxClient

client = SyncSandboxClient.create(options=SandboxServiceOptions(region="iad1"))
try:
    with client.create_sandbox() as instance:
        ...
finally:
    client.close()
```

Standalone clients expose the same service operations as their module-level
counterparts. They do not read or modify the active SDK session.

Transient request failures are retried automatically. See the
[standalone-client example](examples/sandbox_08_standalone_client.py) for
request timeouts and an overall deadline for a command.

## Region placement

Sandbox and Drive creation omit `region` by default, leaving placement to the
API, as in the TypeScript SDK. Setting `VERCEL_REGION` alone does not change
this behavior. Pass a region string such as `"iad1"` to choose a region.

To place resources in the same region as the current Vercel Function, pass
`CURRENT_REGION` explicitly:

```python
from vercel import sandbox
from vercel.api import session
from vercel.sandbox import CURRENT_REGION, SandboxServiceOptions

async with session():
    instance = await sandbox.create_sandbox(region=CURRENT_REGION)
    cache, created = await sandbox.get_or_create_drive(name="cache", region=CURRENT_REGION)

# Opt in for all creation calls in a session or standalone client instead.
async with session(service_options=[SandboxServiceOptions(region=CURRENT_REGION)]):
    instance = await sandbox.create_sandbox()
```

`CURRENT_REGION` is a sentinel object, distinct from region strings. It reads
`VERCEL_REGION` once at the public API boundary, before the internal service
runs. Deferred creation and fork operations capture the region when the
operation is created. Outside a Vercel Function, where the variable is unset,
it omits `region` and leaves placement to the API. Environment values are passed
through unchanged, including an empty string.
This replaces the previous automatic environment fallback; use the sentinel
to retain that placement behavior.

The same sentinel and `RegionInput` type are exported from
`vercel.sandbox.sync`. Both APIs and standalone clients accept it for
`create_sandbox`, `get_or_create_sandbox`, `fork_sandbox`,
`get_or_create_drive`, and explicit `Sandbox.update(region=...)` calls.
Call-level regions override `SandboxServiceOptions.region`; passing `None`
uses the service option for creation. Updates only send an explicitly supplied
region and do not use the service option.

## Custom images

Create a sandbox from a Vercel Container Registry (VCR) image with the
`image` keyword. The image reference is sent to the Sandbox API unchanged;
the backend validates access, resolves the image, and waits for it to be
ready.

```python
from vercel import sandbox
from vercel.api import session

async with session():
    async with sandbox.create_sandbox(image="my-repository:latest") as instance:
        result = await instance.run_command("my-command", capture_output=True)
        print(result.stdout.decode())
        print(instance.image)  # The resolved digest-pinned image reference
```

The same option is available synchronously:

```python
from vercel.api import session
from vercel.sandbox import sync as sandbox

with session():
    with sandbox.create_sandbox(image="my-repository:latest") as instance:
        result = instance.run_command("my-command", capture_output=True)
        print(result.stdout.decode())
        print(instance.image)  # The resolved digest-pinned image reference
```

Image references may be a bare repository (`my-repository`), a tagged image
(`my-repository:latest`), a digest-pinned image
(`my-repository@sha256:<digest>`), or a fully qualified VCR reference such as
`vcr.vercel.com/team-slug/project-slug/my-repository:latest`. The backend
resolves the selected image, and `Sandbox.image` contains the resolved image
reference.

Installing this package also provides the `vercel-sandbox` and `sandbox`
console commands. Both are aliases that delegate all arguments to `npx sandbox`;
they require Node.js with npm and `npx` installed. Node.js is not required when
using the Python API directly.

## Creating, forking, and restoring

Create a sandbox from a runtime, Git repository, tarball, or snapshot with
`create_sandbox(...)`. A snapshot source restores that snapshot's filesystem
into a new sandbox:

```python
from vercel import sandbox
from vercel.sandbox import SnapshotSource

restored = await sandbox.create_sandbox(
    name="restored-workspace",
    source=SnapshotSource(snapshot_id="snap_123"),
)
```

Use `fork_sandbox(...)` when the source is an existing named sandbox. The
server restores the fork from the source's current snapshot, or from its
runtime or image when no snapshot exists. It also copies the source's ports,
execution time limit, resources, image, persistence, network policy,
environment variables, tags, snapshot expiration, and snapshot retention.
Only pass values that should override the inherited configuration:

```python
forked = await sandbox.fork_sandbox(
    source_sandbox="production-agent",
    name="debug-agent",
    resources=sandbox.SandboxResources(vcpus=4, memory=8192),
    tags={"purpose": "debug"},
)
```

Both creation and fork operations can be used as async context managers for
automatic stop and destroy. The synchronous mirror uses the same arguments:

```python
from vercel.sandbox import sync as sandbox

with sandbox.fork_sandbox(source_sandbox="production-agent") as forked:
    result = forked.run_command("python", ["script.py"], capture_output=True)
```

## Sandbox Drives

Drives are named persistent filesystems. A Drive belongs to one project and one
region. Manage them with [`vercel-drives`](https://pypi.org/project/vercel-drives/),
which is installed with this package, then mount them when you create a sandbox:

```python
import asyncio
from pathlib import PurePosixPath

from vercel import drives, sandbox


async def main() -> None:
    cache, _ = await drives.get_or_create_drive(
        name="cache",
        region="sfo1",
        max_size_bytes=10 * 1024**3,
    )
    async with sandbox.create_sandbox(
        region=cache.region,
        mounts={
            # Mount a read-write drive
            "/cache": cache,
            # You can mount an existing drive by name as a point-in-time read-only snapshot
            "/readonly": drives.DriveMount("shared-source", mode="snapshot"),
            # You can also provide a PurePosixPath as the mount point
            PurePosixPath("/scratch"): "scratch",
        },
    ) as workspace:
        print(cache.id)
        print(workspace.mounts)

    await cache.delete()


asyncio.run(main())
```

By default, a `Drive` handle or Drive name mounts it read-write. Use a
handle's `snapshot()` or `DriveMount(name, mode="snapshot")` for a point-in-time
read-only mount. Drives must be unmounted from any running Sandbox before they
can be deleted.

Forks cannot inherit the source sandbox's mounts. Pass a non-empty mapping to
attach Drives explicitly to the fork. A read-write Drive still attached to
another sandbox causes the API to return `409 drive_attached`.

`get_or_create_sandbox(..., mounts=...)` uses `mounts` only when it creates or
recreates the sandbox. If the sandbox already exists, the call leaves its mounts
unchanged. Use `await box.update(mounts=...)` to replace the mount map for the
next session. Pass `None` to leave mounts unchanged or `{}` to remove all mounts.

The SDK canonicalizes repeated slashes, trailing slashes, and `.` components.
Paths must be absolute and non-overlapping. They cannot contain `..` or NUL
characters, target `/`, or exceed 256 characters after canonicalization. Each
Drive name may appear only once. Mounted sandboxes cannot use failover regions,
and each Drive must use the sandbox region. The API defaults new Drives to
`iad1` when no region is requested by the call or service options.

To fork a Drive, mount the source read-write and stop its session to commit
data first. See [the Drive fork example](examples/sandbox_10_drive_fork.py).

The [Drive data pipeline example](examples/sandbox_11_drive_pipeline.py) writes
input directly to a Drive, processes it in a Sandbox, and reads the result back
from the Drive after the Sandbox stops.

`vercel.sandbox` also exposes `get_drive`, `get_or_create_drive`, `fork_drive`,
`delete_drive`, and `query_drives`, on both APIs and the standalone clients.
They return the same `Drive` and `SyncDrive` handles as `vercel.drives`, use the
project resolved by the configured Sandbox credentials, and raise
`SandboxApiError`. With `vercel-drives` 0.3 or newer, known Drive management
error codes can also be caught using the corresponding `vercel.drives` error
subclass.

## Interactive PTY sessions

`open_interactive(...)` starts a process attached to a pseudo-terminal and
scopes the connection to a context manager. Terminal I/O is a standard byte
stream on `session.stream`, so it can be handed to anything that consumes one;
the session itself carries the controls that are not part of the stream:

```python
import asyncio

from vercel import sandbox


async def main() -> None:
    async with sandbox.create_sandbox() as box:
        async with box.open_interactive("/bin/bash", cols=100, rows=30) as pty:
            await pty.stream.send(b"tty\n")
            async for chunk in pty.stream:
                print(chunk.decode(errors="replace"), end="")
                break

            await pty.resize(120, 40)
            await pty.stream.send(b"exit 0\n")
            print(await pty.wait())


asyncio.run(main())
```

The asynchronous `stream` is an `anyio.abc.ByteStream`; the synchronous one is
an `io.RawIOBase`, so each matches the conventions of its own ecosystem:

```python
from vercel.sandbox import sync as sandbox

with sandbox.create_sandbox() as box:
    with box.open_interactive("/bin/bash") as pty:
        pty.stream.write(b"tty\n")
        print(pty.stream.read(1024))
        pty.stream.write(b"exit 0\n")
        print(pty.wait(timeout=30))
```

`TERM` defaults to `xterm-256color` so full-screen programs render correctly;
override it through `env`. The stream ends when the process exits, and
`wait()` returns its exit code. If the connection ends before the process
reports its exit, even cleanly, reading the stream and `wait()` both raise
(`anyio.BrokenResourceError` asynchronously, `ConnectionError`
synchronously) rather than looking like a normal end. Output that arrives while waiting is kept for the stream, up
to a bounded buffer; with more pending than that, `wait()` blocks until the
stream is read, so sequential code should read to the end of the stream
before waiting.

The session is bound to one connection: it cannot be reattached after the
context exits, and the stream carries raw terminal bytes including escape
sequences. Programs that repaint the screen need a terminal emulator on the
consuming side to interpret those sequences.

## Session lifecycles

Sandbox-level process and filesystem operations resume a stopped sandbox
lazily. The original sandbox handle adopts the replacement current session:

```python
box = await sandbox.get_sandbox(name="workspace")
result = await box.run_command("python", ["script.py"])
```

Use `box.session()` when the session boundary should be explicit. Direct
acquisition leaves the acquired session running, while managed acquisition
stops exactly the session it yielded:

```python
active = await box.session()

async with box.session() as exact_session:
    await exact_session.run_command("python", ["script.py"])
```

The synchronous forms are `active = box.session()` and
`with box.session() as exact_session:`. Operations through an explicit session
remain pinned to its identity and never auto-resume. Operations through `box`
may adopt a replacement; that replacement is not stopped by an older managed
session scope.

Managed sandbox and session exit does not wait for concurrent operations.
Callers must join sandbox work before leaving a context when deterministic
cleanup is required.

## Isolated users and shared capabilities

Create a Linux account with a private home directory, or select an existing
account without creating it:

```python
alice = await instance.create_user("alice")
bob = instance.as_user("bob")  # Synchronous selection, including on the async API

await alice.fs.write_text("secret.txt", "private", mode=0o600)
result = await alice.run_command("whoami", capture_output=True, check=True)
assert result.stdout == b"alice\n"
assert alice.home_dir == "/home/alice"
```

`SandboxUser` and `SyncSandboxUser` expose read-only `username`, `home_dir`,
and `.fs` properties, plus `run_command()` and `create_command()`. Their command and
filesystem options match the session APIs. Usernames must match
`[a-z_][a-z0-9_-]*` and contain at most 32 characters; invalid names fail
immediately. `create_user()` raises `SandboxUserAlreadyExistsError` if the account
already exists. Catch it and pass its `username` to `as_user()` to select that
account. Other provisioning failures, including occupied home paths, raise
`SandboxError`. Successful creation provisions
`/bin/bash` and `/home/<username>` owned by the user and the sandbox default
group with mode `0770`, and returns a handle.
It rejects existing home paths, including symlinks, before creating an account.
`as_user()` performs no I/O. It resolves the actual existing account's home
on first use, so `home_dir` is initially `None`, except for `root` (`/root`).
A missing account fails on first use. Selecting an account never creates it.

Commands preserve arguments without shell interpolation, initialize the
account's UID, primary GID and supplementary groups, and set `HOME`, `USER`,
and `LOGNAME`. Commands and relative filesystem paths default to the user's
home; explicit relative `cwd` values also resolve against that home. Caller
`env` entries override the defaults. `sudo=True` runs one command as root,
with root's environment defaults, while retaining the handle's default cwd.
Use `as_user("root")` for a persistent root identity.

Commands, reads, listing, renaming, and removal run as the selected account
and honor Linux permissions. Another user cannot read a private home.
Uploads (`write_bytes`, `write_text`, batches, and writable `fs.open` handles)
and `mkdir` are trusted SDK orchestration: they use the native HTTP filesystem
API as the sandbox default account, then run privileged ownership commands.
Upload contents never appear in command arguments. Successful uploads belong
to the selected user and its actual primary group. Directories created by
`mkdir`, and ancestors below the selected user's home, belong to that user
and the sandbox default group with mode `0770` so later HTTP uploads can reach
them. File access modes come from the upload request.

These SDK write operations can access paths that the selected user's commands
cannot, including another user's home when the HTTP account has access. Do not
expose them as a filesystem permission boundary to untrusted callers. The HTTP
account still needs access to the destination; existing accounts selected with
`as_user()` retain their home ownership and permissions, so uploads may require
explicit preparation. Failed uploads or ownership changes can leave partial
files, and ownership is assigned only after the HTTP upload succeeds.

User handles obtained from a sandbox follow its lazy resume; handles obtained
from a runtime session stay pinned to that session. No lifecycle, configuration,
or process lookup/listing methods are exposed by user handles. Custom images
need Bash with coprocess support, getent, useradd, setpriv with `--pdeathsig`
support (util-linux), GNU find, and coreutils (including env's
`--default-signal`), with setpriv, env, and sleep available under `/usr/bin`.
User file reads use base64 command output to preserve binary
contents; uploads stream through the native file endpoint. Command time limits
and `KILL` clean up the command's process group inside the selected account so
child processes release their output streams promptly. Catchable signals such
as `INT`, `TERM`, and `USR1` allow command handlers to finish and report their
actual exit status. As an intentional exception to the mirrored process API,
user processes (including `sudo=True`) reject `STOP`, `TSTP`, `TTIN`, and `TTOU`
with `NotImplementedError` before sending an API request. The launcher cannot
safely pause the actual command's group; rejection leaves the command running
and its process metadata intact. `CONT` remains accepted.

The public `SandboxExecution` and `SandboxFilesystemOperations` Protocols
support generic consumers of sandboxes, runtime sessions, and user handles:

```python
from vercel.sandbox import SandboxExecution

async def run_agent(executor: SandboxExecution) -> str:
    await executor.fs.write_text("input.txt", "hello")
    result = await executor.run_command("cat", ["input.txt"], capture_output=True, check=True)
    return (result.stdout or b"").decode()

await run_agent(instance)
await run_agent(await instance.session())
await run_agent(alice)
```

`SyncSandboxExecution` and `SyncSandboxFilesystemOperations` provide the same
contracts for synchronous code and are exported from both `vercel.sandbox`
and `vercel.sandbox.sync`. These structural Protocols cover command execution
and filesystem operations only. See the executable
[`sandbox_10_users.py`](examples/sandbox_10_users.py) example for generic
consumers, command execution, and isolation using both APIs. The design follows
Vercel's [multi-agent sandbox guide](https://vercel.com/docs/sandbox/concepts/multi-agent).

## Groups and shared directories

Create a Linux group to let selected users collaborate through a shared
directory, while their homes stay private:

```python
devs = await instance.create_group("devs")
await devs.add_user(alice)
await bob.add_to_group(devs)  # Either direction accepts a handle or a name

spec = f"{devs.shared_dir}/spec.txt"  # /shared/devs/spec.txt
await alice.run_command("tee", [spec], input=b"v2", check=True)
assert await bob.fs.read_text(spec) == "v2"

await devs.remove_user("bob")
```

`create_group()` provisions `/shared/<groupname>` with mode `2770`, owned by
the sandbox default account and the new group. Files that members' commands
create there belong to the group, so members can read them and non-members
cannot. Write shared files with commands: uploads and `mkdir` through a user
handle keep the ownership described above, so other members cannot read them.
`create_group()` raises `SandboxGroupAlreadyExistsError` if the group exists;
pass its `groupname` to `as_group()`, which performs no I/O, to select that
group. Group names follow the username rules. Membership changes apply to
commands and reads started afterwards, and fail with `SandboxError` for a
missing account or group, or when removing a non-member. Custom images
additionally need groupadd, usermod, and gpasswd. See the executable
[`sandbox_11_groups.py`](examples/sandbox_11_groups.py) example.
