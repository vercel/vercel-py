# vercel-sandbox

Client for Vercel Sandbox: create, fork, and restore sandboxes; run processes; move files; mount drives; and attach interactive PTYs.

Lives in [[src/vercel-sandbox]] and is exposed as [[src/vercel-sandbox/vercel/sandbox/__init__.py|vercel.sandbox]] (async) and [[src/vercel-sandbox/vercel/sandbox/sync/__init__.py|vercel.sandbox.sync]]. It is the most complete user of [[runtime#SDK sessions]] and [[runtime#Sync and async parity]].

## Layering

All behavior lives in one async-only service that returns plain state, and thin sync and async handle layers wrap that state for users.

- [[src/vercel-sandbox/vercel/sandbox/_internal/api_client.py#SandboxApiClient]] speaks the Sandbox HTTP API over the session's transport.
- [[src/vercel-sandbox/vercel/sandbox/_internal/service.py#SandboxService]] orchestrates operations and returns neutral state records from [[src/vercel-sandbox/vercel/sandbox/_internal/state.py]].
- [[src/vercel-sandbox/vercel/sandbox/_internal/async_runtime.py#Sandbox]] and [[src/vercel-sandbox/vercel/sandbox/_internal/sync_runtime.py#SyncSandbox]] wrap that state in user-facing handles. The sync handles drive the same service coroutines with `iter_coroutine` over a sync transport.
- Logic that does not depend on the I/O mode, such as validation and handle bookkeeping, lives in [[src/vercel-sandbox/vercel/sandbox/_internal/runtime_common.py]].

New features should follow this split: put the logic in the service, then expose it from both runtimes with matching names and arguments.

## Data models

Sandbox data objects use Pydantic v2 throughout. Public value fields remain frozen; internal records preserve the mutability required by their runtime roles.

[[src/vercel-sandbox/vercel/sandbox/_internal/value_model.py#SandboxValueModel]] supplies the shared frozen configuration for public values and internal records. These include network policies, process results, filesystem entries, mounts, snapshot expiration, credentials, and service options. [[src/vercel-sandbox/vercel/sandbox/_internal/state.py#SandboxRouteState|Routes]] and [[src/vercel-sandbox/vercel/sandbox/_internal/state.py#SnapshotRetentionState|snapshot-retention state]] also reach callers through sandbox properties and use the same model configuration.

[[src/vercel-sandbox/vercel/sandbox/_internal/models.py#NetworkPolicy]] validates nested model dictionaries while preserving immutable, defensively copied mappings. Model dumps represent Python fields; the API client retains responsibility for wire names, policy shapes, and duration units. Convenience constructors for matchers, snapshot expiration, mounts, and credentials preserve positional calls. Other model construction uses keyword arguments, and invalid input or frozen-field assignment raises Pydantic validation errors.

[[src/vercel-sandbox/vercel/sandbox/user.py#SandboxUser]] and [[src/vercel-sandbox/vercel/sandbox/sync/user.py#SyncSandboxUser]] are ordinary runtime handles with private context and filesystem bindings and read-only public properties. Like other live handles, they do not expose model validation or serialization. Service options retain callable credential factories and the shared session registry key. [[src/vercel-sandbox/tests/test_public_models.py|Public model tests]] cover nested policy validation and serialization, and snapshot-retention roundtrips with API duration conversion. [[src/vercel-sandbox/tests/test_sandbox_users.py#test_selection_is_lazy_and_handle_properties_are_read_only|User handle tests]] cover lazy identity resolution, read-only properties, and structural capabilities.

### Internal data models

The internal dataclass migration covers 26 frozen records and three mutable coordination helpers. Behavioral handles, clients, transports, and services remain plain classes.

[[src/vercel-sandbox/vercel/sandbox/_internal/value_model.py#SandboxModel]] allows arbitrary runtime types and rejects extra fields; its frozen subclass supplies the value-record configuration. Structural stream fields bypass instance validation because their protocols are not runtime-checkable. Serialization of runtime references does not reconstruct live resources.

- [[src/vercel-sandbox/vercel/sandbox/_internal/state.py#ProcessState|ProcessState]], [[src/vercel-sandbox/vercel/sandbox/_internal/state.py#CompletedProcessState|CompletedProcessState]], [[src/vercel-sandbox/vercel/sandbox/_internal/state.py#InteractiveSessionState|InteractiveSessionState]], [[src/vercel-sandbox/vercel/sandbox/_internal/state.py#SandboxRuntimeSessionState|SandboxRuntimeSessionState]], [[src/vercel-sandbox/vercel/sandbox/_internal/state.py#SandboxState|SandboxState]], [[src/vercel-sandbox/vercel/sandbox/_internal/state.py#RuntimeSessionStopState|RuntimeSessionStopState]], [[src/vercel-sandbox/vercel/sandbox/_internal/state.py#SnapshotState|SnapshotState]], [[src/vercel-sandbox/vercel/sandbox/_internal/state.py#SandboxesPageState|SandboxesPageState]], [[src/vercel-sandbox/vercel/sandbox/_internal/state.py#RuntimeSessionsPageState|RuntimeSessionsPageState]], [[src/vercel-sandbox/vercel/sandbox/_internal/state.py#SnapshotsPageState|SnapshotsPageState]], [[src/vercel-sandbox/vercel/sandbox/_internal/state.py#SnapshotSessionState|SnapshotSessionState]]: Frozen nested service results. Sparse attachment flags are ordinary model fields, and trusted handle updates use shallow `model_copy(update=...)` to preserve session identity.
- [[src/vercel-sandbox/vercel/sandbox/_internal/pagination.py#QuerySandboxesPage|QuerySandboxesPage]], [[src/vercel-sandbox/vercel/sandbox/_internal/pagination.py#QuerySessionsPage|QuerySessionsPage]], [[src/vercel-sandbox/vercel/sandbox/_internal/pagination.py#QuerySnapshotsPage|QuerySnapshotsPage]]: Frozen generic pages retain live handles by reference; iterators still yield individual handles lazily.
- [[src/vercel-sandbox/vercel/sandbox/_internal/pagination.py#QuerySandboxesParams|QuerySandboxesParams]], [[src/vercel-sandbox/vercel/sandbox/_internal/pagination.py#QuerySessionsParams|QuerySessionsParams]], [[src/vercel-sandbox/vercel/sandbox/_internal/pagination.py#QuerySnapshotsParams|QuerySnapshotsParams]]: Frozen parameters validate page sizes on construction and `model_validate`; `with_cursor` preserves the size.
- [[src/vercel-sandbox/vercel/sandbox/_internal/async_runtime.py#_CreateSandboxParams|_CreateSandboxParams]], [[src/vercel-sandbox/vercel/sandbox/_internal/async_runtime.py#_ForkSandboxParams|_ForkSandboxParams]], [[src/vercel-sandbox/vercel/sandbox/_internal/async_runtime.py#_ResumeSandboxParams|_ResumeSandboxParams]]: Frozen deferred inputs validate on operation construction; private-parameter factories preserve the immutable empty default without copying it. Create and fork retain instance-only network-policy checks and live Drive references in mounts.
- [[src/vercel-sandbox/vercel/sandbox/_internal/async_runtime.py#_AsyncRecoveryAttempt|_AsyncRecoveryAttempt]]: Mutable shared outcome retains the same AnyIO event and exception.
- [[src/vercel-sandbox/vercel/sandbox/_internal/sync_runtime.py#_SyncRecoveryAttempt|_SyncRecoveryAttempt]]: Mutable shared outcome retains exception identity across condition-variable waiters.
- [[src/vercel-sandbox/vercel/sandbox/_internal/api_client.py#_SandboxUserAgent|_SandboxUserAgent]], [[src/vercel-sandbox/vercel/sandbox/_internal/api_client.py#_PreparedSandboxCreation|_PreparedSandboxCreation]]: Frozen header metadata and prepared requests retain header formatting, credentials, and encoded request bytes.
- [[src/vercel-sandbox/vercel/sandbox/_internal/service.py#_SandboxQueryCriteria|_SandboxQueryCriteria]]: Frozen normalized query criteria.
- [[src/vercel-sandbox/vercel/sandbox/_internal/models.py#_WriteFile|_WriteFile]]: Frozen staged upload metadata preserves binary contents.
- [[src/vercel-sandbox/vercel/sandbox/_internal/runtime_common.py#_UploadFileEntry|_UploadFileEntry]]: Frozen generic upload metadata preserves structural stream objects through `SkipValidation` and shallow copies.
- [[src/vercel-sandbox/vercel/sandbox/_internal/interactive_session.py#Frame|Frame]]: Frozen binary terminal events retain the shared closed-stream sentinel.
- [[src/vercel-sandbox/vercel/sandbox/_internal/process_output.py#_OutputTarget|_OutputTarget]]: Mutable output state preserves writable stream objects through `SkipValidation`; merged stdout/stderr share one target.

Four internal state types can reach callers through [[src/vercel-sandbox/vercel/sandbox/_internal/errors.py#SandboxResponseError]] data: process, snapshot, runtime-session, and sandbox state. They now support model validation and serialization. API diagnostic `raw` dictionaries use JSON-mode dumps so tuple-backed response fields become valid JSON lists.

Existing lifecycle, pagination, streaming, process-output, and user-context tests cover the internal refactor through runtime behavior. [[src/vercel-sandbox/tests/test_sandbox_public_flow.py#test_mutating_handles_reject_mismatched_response_identity|Mutation error tests]] also verify serialization of diagnostic state attached to a public response error.

[[src/vercel-sandbox/tests/test_sandbox_public_flow.py#test_deferred_sandbox_inputs_validate_on_construction|Deferred-input tests]] verify invalid create/fork names fail before awaiting or making a request. [[src/vercel-sandbox/tests/test_sandbox_public_flow.py#test_create_and_fork_reject_non_network_policy|Policy input tests]] preserve rejection of policy dictionaries, strings, and readback objects on both APIs.

## Configuration and clients

Sandbox configuration comes from the active SDK session, or from a standalone client that never touches the session.

[[src/vercel-sandbox/vercel/sandbox/_internal/service.py#get_sandbox_service]] builds one service per session from [[src/vercel-sandbox/vercel/sandbox/_internal/options.py#SandboxServiceOptions]]: base URL, credentials factory, ordinary-request and file-transfer timeouts, and optional default region. The sync and async options classes share one registry key. Supplying options replaces the whole Sandbox configuration for that session scope. Default credentials come from [[vercel-oidc#Credentials]].

Creation omits region unless a call or service option requests one, matching the TypeScript SDK. [[src/vercel-internal-core/vercel/_internal/core/region.py#CURRENT_REGION]] explicitly opts into the current function's region. This non-string sentinel and [[src/vercel-internal-core/vercel/_internal/core/region.py#RegionInput]] are exported by both public APIs. [[src/vercel-internal-core/vercel/_internal/core/region.py#resolve_region]] selects the call override or service option and reads `VERCEL_REGION` at the public API boundary, omitting region when it is unset. Environment values, including an empty string, pass through unchanged. A call overrides the service option before resolution, so an unavailable current region does not fall back to an explicit service region. The thin runtime entry points resolve inputs once, alongside duration and policy normalization. Deferred creation and fork operations capture that result in their Pydantic parameter models; the service, HTTP client, and mount validation accept only [[src/vercel-internal-core/vercel/_internal/core/region.py#ResolvedRegion]] or `None` and perform no fallback or environment resolution. The resolver is the only constructor of this internal `NewType`, so type checking rejects plain strings or sentinels that bypass the boundary without adding a runtime wrapper. Strict region fields keep Pydantic's generated parameter constructors typed.

[[src/vercel-sandbox/tests/test_sandbox_public_flow.py#test_region_placement_is_explicit|Placement tests]] cover sandbox creation, get-or-create, forking, and Drive creation through sync and async module APIs and standalone clients, including defaults, explicit strings, missing or empty environment values, and call overrides. [[src/vercel-sandbox/tests/test_sandbox_public_flow.py#test_region_is_captured_before_service_io|Boundary tests]] change the environment during credential resolution or before awaiting deferred operations to verify internal work uses the captured value. [[src/vercel-sandbox/tests/test_options.py#test_options_constructor_and_model_validate_share_defaults|Options validation tests]] verify constructor and Pydantic validation agree on defaults and preserve explicit sentinel and empty-string inputs.

[[src/vercel-sandbox/vercel/sandbox/client.py#SandboxClient]] and [[src/vercel-sandbox/vercel/sandbox/sync/client.py#SyncSandboxClient]] serve dependency-injected applications. Construction performs no I/O, and the owner must close the client.

## Retries and timeouts

Sandbox request resilience is a cross-SDK contract: transient failures get bounded retries, remote execution limits are separate from HTTP timeouts, and streaming operations retain their own replay rules.

[[src/vercel-sandbox/vercel/sandbox/_internal/retry.py#_with_request_retries]] retries transport failures, rate limits, and only 5xx responses. [[src/vercel-sandbox/vercel/sandbox/_internal/retry.py#_retry_delay]] matches TypeScript's randomized exponential backoff and short numeric Retry-After handling. Exhaustion preserves the final error, and cancellation propagates through requests and sleeps. [[src/vercel-sandbox/vercel/sandbox/_internal/api_client.py#SandboxApiClient#_request]] retries ordinary requests, including mutations; a lost response can therefore cause a mutation to repeat, as in TypeScript. JSON and schema failures are outside the retry boundary.

[[src/vercel-sandbox/vercel/sandbox/_internal/api_client.py#SandboxApiClient#run_process]] never retries a streaming command start. [[src/vercel-sandbox/vercel/sandbox/_internal/log_stream.py#_iter_command_logs]] owns log reconnection and output deduplication; [[src/vercel-sandbox/vercel/sandbox/_internal/log_stream.py#_with_transient_retries]] owns full command reads. HTTP failures share request timing and rate-limit policy without nested budgets; interrupted log bodies retain TypeScript’s shorter deterministic reconnection delay. Python retains its broader recovery of truncated output and sandbox-stream-closed errors. [[src/vercel-sandbox/vercel/sandbox/_internal/process_stdin.py#StdinCore]] retains offset-aware retries, and [[src/vercel-sandbox/vercel/sandbox/_internal/api_client.py#SandboxApiClient#write_files_request]] retains single-attempt, bounded-memory uploads.

Ordinary requests disable the inherited read timeout through [[src/vercel-internal-core/vercel/_internal/core/http/transport.py#NO_READ_TIMEOUT]], retaining the client's other I/O limits. [[src/vercel-sandbox/vercel/sandbox/_internal/options.py#SandboxServiceOptions]] and [[src/vercel-sandbox/vercel/sandbox/_internal/options.py#SyncSandboxServiceOptions]] allow an explicit request timeout and preserve the configurable file-transfer timeout. These are per-attempt I/O limits, not total operation deadlines. Waits and logs retain unlimited HTTP timeouts; async callers can bound the whole operation with AnyIO cancellation scopes. Remote execution and process-kill durations are independent.

[[src/vercel-sandbox/tests/test_sandbox_retries.py|Public retry tests]] cover both clients, the status policy, rate-limit boundaries and jitter, exhaustion, creation payload replay, timeout overrides, single-attempt streams, and cancellation under asyncio and Trio. [[src/vercel-sandbox/README.md]] points to [[src/vercel-sandbox/examples/sandbox_08_standalone_client.py#ScriptRunner#run|the standalone-client example]], which demonstrates a per-request timeout and an AnyIO deadline around command execution while leaving sandbox cleanup outside that deadline. Timeout defaults and scope are documented on the service options.

## Lifecycle and sessions

A named sandbox outlives the VM sessions that run it, and sandbox-level operations resume a stopped sandbox transparently.

Operations through a `Sandbox` handle that fail because the sandbox is stopped, stopping, or snapshotting are classified by [[src/vercel-sandbox/vercel/sandbox/_internal/recovery.py#classify_sandbox_lifecycle_error]]. [[src/vercel-sandbox/vercel/sandbox/_internal/recovery.py#execute_with_sandbox_recovery]] then waits for one shared resume and replays the operation exactly once against the new session. Concurrent callers share that resume, and a failed replay is never retried again. Only direct API errors take part; stream failures and arbitrary exception chains do not.

`box.session()` pins operations to one session identity, which never auto-resumes; its managed form stops exactly the session it yielded. Exiting a managed sandbox or session does not wait for concurrent operations.

Sandboxes can be created from a runtime, image, Git repository, tarball, or snapshot. Forking copies a named sandbox's configuration and current snapshot, but never its drive mounts.

### Lifecycle webhook settings

The service delivers `sandbox.session.started`, `stopped`, and `expiring` team webhooks itself; the SDK only carries the related sandbox and session fields.

Creation, forking, get-or-create, and updates accept `expiry_notification_lead_time` as seconds or a duration, sent in milliseconds as `expiryNotificationLeadTime`, and [[src/vercel-sandbox/vercel/sandbox/_internal/runtime_common.py#SandboxHandleBase#expiry_notification_lead_time]] reads it back. The service owns the allowed range and default. [[src/vercel-sandbox/vercel/sandbox/_internal/runtime_common.py#RuntimeSessionHandleBase#stop_reason]] reports why a session stopped as a [[src/vercel-sandbox/vercel/sandbox/_internal/models.py#SessionStopReason]]. It is an open enum: `_missing_` turns a reason the service adds later into a pseudo-member with that value instead of failing. [[src/vercel-sandbox/tests/test_sandbox_public_flow.py#test_expiry_notification_lead_time_is_sent_and_read_back|Public API tests]] cover the request encoding and readback.

## Managed credentials

Sandbox creation can request managed npm and repository-scoped GitHub credentials separately or together.

[[src/vercel-sandbox/vercel/sandbox/_internal/models.py#SandboxManagedCredentials]] accepts `npm=True` and a list of [[src/vercel-sandbox/vercel/sandbox/_internal/models.py#SandboxGitHubCredential|GitHub grants]]. Each grant specifies actions and can omit `repositories` to use the HTTPS GitHub source repository, optionally choosing a GitHub account with `act_as`. [[src/vercel-sandbox/vercel/sandbox/_internal/models.py#SANDBOX_GITHUB_CREDENTIAL_ACTIONS]] lists the supported actions and is exported from the async and sync modules; `git:write` does not include `git:write-workflows` or `git:force-push`. The wire keys are `npm`, `github`, and `actAs`. The async and sync `create_sandbox` and `get_or_create_sandbox` APIs, including standalone clients, send it as the creation request's `credentials` object. Existing sandboxes returned by get-or-create are unchanged.

Vercel injects team `NPM_RC` or `NPM_TOKEN` credentials into matching `GET` and `HEAD` requests, supporting private package installs while leaving publishing unauthenticated. [[src/vercel-sandbox/tests/test_sandbox_public_flow.py#test_public_create_sandbox_encodes_protocol_and_observed_state|Creation tests]] and [[src/vercel-sandbox/tests/test_public_models.py#test_managed_credentials_require_an_enabled_provider|model tests]] cover wire serialization and the enabled-only provider value.

Teams with AI Gateway enabled can pass `ai_gateway=True` on [[src/vercel-sandbox/vercel/sandbox/_internal/models.py#SandboxManagedCredentials]], alone or alongside npm. The create request sends `aiGateway: true` and omits the key when unset.

## Architecture

Sandbox creation can choose the CPU architecture the sandbox runs on.

[[src/vercel-sandbox/vercel/sandbox/_internal/models.py#SandboxArchitecture]] is a string enum of the supported architectures, `amd64` and `arm64`. The async and sync `create_sandbox` and `get_or_create_sandbox` APIs, including standalone clients, send it as the creation request's `architecture` field, and the API chooses when it is omitted. [[src/vercel-sandbox/vercel/sandbox/_internal/models.py#validate_architecture]] rejects it with a snapshot source, which already has an architecture. Existing sandboxes returned by get-or-create are unchanged, and a fork takes its source's architecture.

`Sandbox.architecture` reports the architecture the API returned for the sandbox. [[src/vercel-sandbox/tests/test_sandbox_public_flow.py#test_public_create_sandbox_encodes_protocol_and_observed_state|Creation tests]] cover the request field and the reported value.

## Sandbox updates

`Sandbox.update()` changes the live current session before saving sandbox configuration, and does not resume a stopped session.

Update requests send only caller-supplied configuration. The default region from service options applies to creation and forking; updates include a region only when the caller supplies one, resolving [[src/vercel-internal-core/vercel/_internal/core/region.py#CURRENT_REGION]] when explicitly passed. [[src/vercel-sandbox/tests/test_sandbox_public_flow.py#test_update_sends_only_explicit_configuration|Public API tests]] cover both sync and async updates, including explicit empty collections, false values, and nullable field clears.

[[src/vercel-sandbox/vercel/sandbox/_internal/service.py#SandboxService#update_sandbox]] owns the ordering. It is an async generator that takes the current session handle's latest state and yields an [[src/vercel-sandbox/vercel/sandbox/_internal/state.py#UpdateSandboxStep]] per step. A larger `execution_time_limit` extends a running current session by the difference. Failures that [[src/vercel-sandbox/vercel/sandbox/_internal/service.py#_is_session_gone_error]] recognizes are ignored: any HTTP 410 and HTTP 422 `sandbox_stopping`, matching the TypeScript SDK rather than lifecycle recovery. `network_policy` is applied to the current session unless its status is stopped, stopping, aborted, or failed; a live-policy failure raises before configuration is saved. The configuration and tags are saved last, and the operations are not atomic.

[[src/vercel-sandbox/vercel/sandbox/_internal/async_runtime.py#Sandbox#update]] and [[src/vercel-sandbox/vercel/sandbox/_internal/sync_runtime.py#SyncSandbox#update]] drain it through [[src/vercel-sandbox/vercel/sandbox/_internal/runtime_common.py#SandboxHandleBase#_apply_update_steps]], a coroutine the sync runtime runs with `iter_coroutine`. Each step is applied before the next one runs, so a later failure keeps the changes that already succeeded. Live session results go through [[src/vercel-sandbox/vercel/sandbox/_internal/runtime_common.py#SandboxHandleBase#_apply_current_session_payload_if_current]], which ignores a result for a session that a concurrent recovery has replaced. The final saved sandbox is applied whole. Both methods validate `__`-prefixed keyword arguments through [[src/vercel-sandbox/vercel/sandbox/_internal/models.py#normalize_private_parameters]] before any I/O and forward them only in the sandbox `PATCH` body ([[src/vercel-sandbox/tests/test_sandbox_public_flow.py#test_update_forwards_private_parameters_without_leaking_to_live_session_steps|private-parameter update tests]]).

The sandbox-level `update_network_policy()` still works but emits `DeprecationWarning` in favor of `update(network_policy=...)`, matching the TypeScript SDK. [[src/vercel-sandbox/vercel/sandbox/_internal/async_runtime.py#SandboxRuntimeSession#update_network_policy]] is not deprecated: like TypeScript `session.update()`, it changes only that session without saving the policy, and keeps the parent sandbox's cached session state in sync.

## Processes and filesystem

Processes and file transfers stream with bounded memory in both I/O modes.

[[src/vercel-sandbox/vercel/sandbox/protocols.py#SandboxExecution|Async execution]] and [[src/vercel-sandbox/vercel/sandbox/protocols.py#SyncSandboxExecution|sync execution]] expose `create_command` and `run_command` on sandbox, runtime session, and user handles, matching product and TypeScript SDK naming. They return [[src/vercel-sandbox/vercel/sandbox/_internal/async_runtime.py#Command|Command]] or [[src/vercel-sandbox/vercel/sandbox/_internal/sync_runtime.py#SyncCommand|SyncCommand]] handles and [[src/vercel-sandbox/vercel/sandbox/_internal/models.py#CompletedCommand|CompletedCommand]] results. [[src/vercel-sandbox/vercel/sandbox/_internal/models.py#CommandStatus|CommandStatus]] and [[src/vercel-sandbox/vercel/sandbox/_internal/models.py#CommandSignal|CommandSignal]] describe lifecycle and Linux signals. The former process class names remain identity aliases, preserving annotations and `isinstance` behavior.

Sandbox and runtime session handles expose [[src/vercel-sandbox/vercel/sandbox/_internal/async_runtime.py#Sandbox#get_command|get_command]] and [[src/vercel-sandbox/vercel/sandbox/_internal/async_runtime.py#Sandbox#query_commands|query_commands]] for lookup. The old `create_process`, `run_process`, `get_process`, and `query_processes` methods delegate to the command methods with `DeprecationWarning`, retaining their arguments, return values, and exceptions. Internal service methods and wire requests retain their existing names. [[src/vercel-sandbox/tests/test_sandbox_users.py#test_deprecated_process_methods_preserve_command_contract|Execution compatibility tests]] and [[src/vercel-sandbox/tests/test_sandbox_users.py#test_deprecated_process_lookups_delegate_to_commands|lookup compatibility tests]] check forwarding, exactly one matching deprecation warning attributed to the caller, and failure propagation across handles. [[src/vercel-sandbox/tests/test_public_models.py#test_command_types_preserve_process_import_compatibility|Type compatibility tests]] verify class names, shared aliases, enum behavior, and result serialization.

Command output is routed by [[src/vercel-sandbox/vercel/sandbox/_internal/process_output.py#ProcessOutputRouter]] and read through [[src/vercel-sandbox/vercel/sandbox/_internal/byte_reader.py#ByteReader|ByteReader]] and [[src/vercel-sandbox/vercel/sandbox/_internal/byte_reader.py#SyncByteReader|SyncByteReader]]. File reads and writes share state machines in [[src/vercel-sandbox/vercel/sandbox/_internal/filesystem_handle_core.py]], with sync and async facades on top. [[src/vercel-sandbox/vercel/sandbox/_internal/filesystem_handle_core.py#BinaryReaderCore]] opens the response at handle entry and uses its byte-stream runtime to construct a [[src/vercel-internal-core/vercel/_internal/core/buffered_byte_reader.py#BufferedByteReader]]; text decoding stays in Sandbox. Bulk transfers are encoded as tar+gzip on the fly by [[src/vercel-sandbox/vercel/sandbox/_internal/streaming_archive.py#ArchiveRequestWriter]] rather than being built in memory.

[[src/vercel-sandbox/vercel/sandbox/_internal/async_runtime.py#Sandbox#run_command|run_command]] accepts a synchronous `on_start` callback, adapted by [[src/vercel-sandbox/vercel/sandbox/_internal/runtime_common.py#_ProcessStartHook]]. [[src/vercel-sandbox/vercel/sandbox/_internal/api_client.py#SandboxApiClient#run_process]] calls it in the caller's task or thread right after the start record and before routing output, so output waits until it returns. With `input`, it runs before the input is fed, which still happens if it raises; if that feed fails the process is killed, but the callback's exception is the one raised, as in the TypeScript SDK. Its exceptions bypass the interrupted-stream resume path, and the hook's `can_replay` stops lifecycle recovery from rerunning a started command. [[src/vercel-sandbox/tests/test_sandbox_process.py#test_run_command_on_start_error_propagates_without_kill_or_replay|Command tests]] cover ordering, output equivalence, error propagation, and replay.

## Command output

Command readers, captured results, and communication return bytes in both I/O modes, exactly as the command wrote them.

[[src/vercel-sandbox/vercel/sandbox/_internal/byte_reader.py#ByteReader]] implements AnyIO's byte receive stream: bounded receives return available bytes without waiting for newlines, and async iteration yields chunks. Its read and readline helpers share a byte cursor. [[src/vercel-sandbox/vercel/sandbox/_internal/byte_reader.py#SyncByteReader]] reads and iterates byte lines synchronously. Sizes count bytes, including partial UTF-8 sequences; callers decode text explicitly.

[[src/vercel-sandbox/vercel/sandbox/_internal/process_output.py#ProcessOutputRouter]] captures byte output or writes bytes directly to binary destinations and inherited console buffers. [[src/vercel-sandbox/vercel/sandbox/_internal/models.py#CompletedCommand]] and command communicate methods return bytes or None for uncaptured or unavailable streams. Readers consume service event iterators without handling HTTP or the wire format, and [[src/vercel-sandbox/vercel/sandbox/_internal/log_stream.py#_OutputOffsets]] tracks bytes for replay deduplication. Destinations accept binary streams; inherited output requires a binary buffer on the local console stream. The command layer does not decode output.

The run and logs endpoints are requested with `Accept: `[[src/vercel-sandbox/vercel/sandbox/_internal/log_stream.py#COMMAND_STREAM_MEDIA_TYPE]], so they respond with a CBOR Sequence (RFC 8742) of `[type, payload]` items whose output payloads are byte strings, rather than NDJSON whose text output loses invalid UTF-8. [[src/vercel-sandbox/vercel/sandbox/_internal/log_stream.py#_command_stream_items]] decodes items with `cbor2`, carrying an incomplete item over to the next network read and rejecting any other response media type; an item cut off by the end of the response is a transient truncation. [[src/vercel-sandbox/vercel/sandbox/_internal/log_stream.py#_command_output]] turns output and stream error items into [[src/vercel-sandbox/vercel/sandbox/_internal/models.py#ProcessLog|byte events]] for both the API client's run response and [[src/vercel-sandbox/vercel/sandbox/_internal/api_client.py#SandboxApiClient#command_logs|log stream adapter]]; command metadata items appear only in the run response. [[src/vercel-sandbox/tests/test_sandbox_process.py#test_run_command_and_logs_deliver_non_utf8_output_exactly]] covers non-UTF-8 output on both endpoints.

Command-backed filesystem helpers collect raw output bytes through a [[src/vercel-sandbox/vercel/sandbox/_internal/service.py#ProcessOutputCollector]]. `listdir` decodes entry names with `surrogateescape`, like `os.listdir`, so a non-UTF-8 name stays distinct and does not hide its siblings; output quoted in errors uses [[src/vercel-sandbox/vercel/sandbox/_internal/errors.py#_output_text]], which replaces invalid bytes. [[src/vercel-sandbox/tests/test_sandbox_filesystem.py#test_filesystem_listdir_and_errors_survive_non_utf8_output]] covers both I/O modes.

[[src/vercel-sandbox/tests/test_sandbox_byte_reader.py#test_async_byte_reader_receives_available_bytes_without_newlines]] verifies bounded receives, byte-sized Unicode splits, EOF, and text stream interoperability on asyncio and Trio. [[src/vercel-sandbox/tests/test_sandbox_byte_reader.py#test_sync_readers_deliver_interrupted_output_exactly_once]] checks recovery under arbitrary record boundaries and Unicode output. [[src/vercel-sandbox/tests/test_sandbox_byte_reader.py#CommandOutputStateMachine]] generates arbitrary byte-event histories and checks capture, binary sinks, discarded and merged streams, and sync or async readers after every routing transition.

[[src/vercel-sandbox/vercel/sandbox/_internal/byte_reader.py#_ByteTransportCore#_pump]] handles failures during both log iterator creation and iteration: the initiating read raises the original exception, subsequent reads on either stream raise `BrokenResourceError`, and both readers remain closable. [[src/vercel-sandbox/tests/test_sandbox_public_flow.py#test_closed_session_rejects_handles_and_lazy_readers|Async regressions]] on asyncio and Trio and [[src/vercel-sandbox/tests/test_sandbox_process.py#test_sync_closed_session_breaks_lazy_readers|the sync regression]] verify this behavior when the SDK session closes before the first read.

## Command stdin

Command stdin accepts bytes, with offset-carrying requests that allow retries without duplicating input. Any handle can continue a stream.

[[src/vercel-sandbox/vercel/sandbox/_internal/process_stdin.py#StdinCore]] holds the shared write logic. The async [[src/vercel-sandbox/vercel/sandbox/_internal/process_stdin.py#CommandStdin]] is an AnyIO `ByteSendStream`; the sync [[src/vercel-sandbox/vercel/sandbox/_internal/process_stdin.py#SyncCommandStdin]] is a writable `io.RawIOBase`. `run_command(input=...)` and `communicate(input=...)` also require bytes-like input; callers encode text explicitly. [[src/vercel-sandbox/tests/test_sandbox_process_stdin.py#test_stdin_takes_bytes_not_text]] covers the shared input boundary. Writes are serialized in call order and split into [[src/vercel-sandbox/vercel/sandbox/_internal/process_stdin.py#STDIN_CHUNK_SIZE]] requests.

Before its first write a handle reads the service's confirmed byte count, and fails without writing if the service doesn't report it. Every write then carries that offset, which is what makes network errors, 429, 502, 503, and progressing 504 timeouts safe to resend; a timeout without a byte count counts as stalled. A failure that may have delivered part of a write breaks the stream for further writes but not for closing. [[src/vercel-sandbox/tests/test_sandbox_process_stdin.py#test_stdin_rate_limits_use_short_server_waits_or_backoff|Rate-limit tests]] verify positive Retry-After waits up to 20 seconds, immediate failure for longer waits, and normal backoff for missing or malformed values, including NaN, matching TypeScript.

Commands created with `stdin=subprocess.PIPE`, and every command from `get_command` or `query_commands`, have a writer. The service reports "never attached" and "stopped reading" with the same error, so a looked-up handle treats that error on its first request as stdin being unavailable rather than as a closed pipe. `communicate()` on a looked-up handle closes stdin only when given input or after writing. `run_command(input=...)` feeds input via [[src/vercel-sandbox/vercel/sandbox/_internal/process_stdin.py#feed_process_input]] once the start record arrives, killing the command if that fails.

User processes inherit stdin through the launcher, which saves the original descriptor and hands it to the command.

## Linux user contexts

User handles enforce Linux permissions for commands and reads while treating SDK uploads and directory creation as trusted orchestration.

[[src/vercel-sandbox/vercel/sandbox/_internal/user_core.py#UserContext#provision|Account provisioning]] creates a Bash account with a home owned by that account and the sandbox default group, with group access for HTTP uploads. Existing usernames raise [[src/vercel-sandbox/vercel/sandbox/_internal/errors.py#SandboxUserAlreadyExistsError]] with the username for recovery through account selection. Occupied homes, conflicting groups without accounts, and other provisioning failures remain generic Sandbox errors. Existing homes and symlinks are rejected before account creation. Selecting an existing account resolves its actual home and primary group without changing its home permissions.

[[src/vercel-sandbox/vercel/sandbox/_internal/user_core.py#UserService#open_archive_upload|Uploads]] stream through the parent HTTP archive endpoint; file contents never enter command arguments. After success, privileged metadata commands assign files to the selected account and its primary group. Ancestors below that account's home are assigned to the account and sandbox default group with group write and traversal access. [[src/vercel-sandbox/vercel/sandbox/_internal/user_core.py#UserService#mkdir|Directory creation]] uses the same HTTP account and directory metadata policy, including the requested directory itself.

These SDK writes can reach paths that the selected account cannot access through commands. They are not a permission boundary for untrusted callers, and still depend on the HTTP account's filesystem access. An existing account's home may need explicit preparation. Failed transfers or metadata commands can leave files; ownership is applied only after a successful HTTP upload.

[[src/vercel-sandbox/vercel/sandbox/_internal/user_core.py#UserService#open_read_response|File reads]] execute as the selected account and decode base64 command output to preserve binary bytes. Other filesystem commands also retain the account's permissions. User handles created from sandboxes follow lazy resume; session handles remain pinned.

### User filesystem tests

Public API regressions verify native HTTP payload transport, ownership, binary reads, and the distinction between trusted SDK writes and account permissions.

[[src/vercel-sandbox/tests/test_sandbox_users.py#test_create_user_distinguishes_existing_accounts_from_provisioning_errors|Provisioning error tests]] verify both public APIs expose a recoverable existing-username error while preserving other failures. [[src/vercel-sandbox/tests/test_sandbox_users.py#test_user_upload_keeps_payload_out_of_commands|Wire tests]] cover both APIs, ensure the payload appears in the archive rather than command arguments, and propagate HTTP or metadata failures. [[src/vercel-sandbox/tests/live/test_sandbox_users_live.py#test_user_identity_and_permission_enforcement|Live tests]] cover binary eager, batched, and streamed writes; explicit close; file and directory ownership; private reads and command denial; and existing accounts with different homes and groups.

## Linux groups

Group handles create Linux groups with a shared directory and change which accounts belong to them.

[[src/vercel-sandbox/vercel/sandbox/_internal/group_core.py#GroupContext#provision|Group provisioning]] creates the group and a setgid directory under `/shared`, owned by the sandbox default account and the new group. The setgid bit gives entries that members' commands create inside the group, so only members reach them. Uploads and directory creation through a user handle keep the [[vercel-sandbox#Linux user contexts|user ownership policy]] instead, so shared files are written with commands. Existing group names raise [[src/vercel-sandbox/vercel/sandbox/_internal/errors.py#SandboxGroupAlreadyExistsError]] with the name for recovery through group selection. Occupied shared paths, including symlinks, are rejected before the group is created; they and other failures remain generic Sandbox errors.

[[src/vercel-sandbox/vercel/sandbox/_internal/group_core.py#set_group_membership|Membership changes]] run as root and are reachable from both a group handle and a user handle, each accepting the other's handle or a plain name. User commands initialize supplementary groups at launch, so a change applies to commands and reads started afterwards. Selecting a group performs no I/O and never creates it; a missing group or account fails when membership changes. Group handles created from sandboxes follow lazy resume; session handles remain pinned.

### Group tests

Public API tests verify provisioning errors, membership failures, and that shared directories admit members only.

[[src/vercel-sandbox/tests/test_sandbox_groups.py#test_create_group_distinguishes_existing_groups_from_provisioning_errors|Provisioning error tests]] verify both public APIs expose a recoverable existing-group error while preserving other failures. [[src/vercel-sandbox/tests/test_sandbox_groups.py#test_membership_changes_run_privileged_and_report_failures|Membership tests]] cover both directions, handles and names, and failure reporting. [[src/vercel-sandbox/tests/live/test_sandbox_groups_live.py#test_group_members_share_a_directory|Live tests]] cover shared directory ownership, group inheritance for files written by commands, reads by members, denial for non-members, and access revoked by removal.

## Drives

Sandboxes mount Drives at creation. The Drives themselves, their handles, and [[src/vercel-drives/vercel/drives/_internal/models.py#DriveMount]] belong to [[vercel-drives]].

A mount is read-write by default, an ephemeral point-in-time read-only snapshot, or a named long-lived snapshot. Mount paths are canonicalized and validated in [[src/vercel-sandbox/vercel/sandbox/_internal/models.py#_serialize_drive_mounts]]: absolute, non-overlapping, no `..`, never `/`. Each drive or snapshot must be in the sandbox's region, and mounted sandboxes cannot use failover regions. A read-write drive attached to another running sandbox is rejected by the API, and a drive must be unmounted before it can be deleted. A mount takes anything with the name, project, and region of [[src/vercel-drives/vercel/drives/_internal/models.py#DriveHandle]], a [[src/vercel-drives/vercel/drives/_internal/models.py#DriveSnapshotHandle]], a [[src/vercel-drives/vercel/drives/_internal/models.py#DriveMount]], or a Drive name.

### Drive operations

The Drive functions on `vercel.sandbox` and its standalone clients predate [[vercel-drives]] and now delegate to it, keeping their Sandbox configuration and error types.

[[src/vercel-sandbox/vercel/sandbox/_internal/service.py#_sandbox_drive_service]] builds one [[src/vercel-drives/vercel/drives/_internal/service.py#DriveService]] per Sandbox service from [[src/vercel-sandbox/vercel/sandbox/_internal/options.py#SandboxServiceOptions]]: the same base URL, credentials, request timeout, and default region, on the session's transport. A `DriveServiceOptions` in the same session configures `vercel.drives` and does not affect these calls. The public modules pass [[src/vercel-sandbox/vercel/sandbox/_internal/service.py#SandboxService#drive_service]] to the [[vercel-drives]] runtimes, so the handles they return are `vercel.drives` handles. The Drive query types, such as [[src/vercel-sandbox/vercel/sandbox/_internal/models.py#DriveQueryByName]], instead subclass the `vercel.drives` ones to keep the 1.0 `to_api_dict()`, which the `vercel.drives` types leave to their API client, while `query_drives` is annotated to accept either package's queries; [[src/vercel-sandbox/tests/test_public_models.py#test_drive_queries_keep_their_sandbox_api_and_work_with_vercel_drives|a test]] holds both halves.

API failures raise [[src/vercel-sandbox/vercel/sandbox/_internal/errors.py#SandboxDriveApiError]], which is both the `SandboxApiError` existing callers catch and a `DriveApiError`; with the typed-error Drive SDK, known management codes select composed subclasses that also belong to the corresponding typed Drive error. [[src/vercel-sandbox/vercel/sandbox/_internal/errors.py#SandboxDriveResponseError]] does the same for malformed responses. Requests go to `/v1/drives` in place of the deprecated `/v2/sandboxes/drives`. Roles and project scopes grant both alike, but a Vercel app token scoped only to Sandbox needs the matching Drive scope.

Sandbox imports [[vercel-drives]] internals for this, so it constrains the dependency to compatible minor versions, as it does [[vercel-internal-core]].

[[src/vercel-sandbox/tests/test_sandbox_public_flow.py#test_drive_operations_run_on_vercel_drives_with_sandbox_options|The delegation test]] runs every operation on both APIs and both standalone clients, and checks the request scope, handle types, and both error hierarchies. [[src/vercel-sandbox/tests/live/test_sandbox_live.py#test_drive_fork_and_fork_by_name_copy_committed_data_independently|The live fork test]] verifies both fork APIs against committed data, inherited metadata, lineage, and independent writes, and cleans up all allocated resources.

[[src/vercel-sandbox/examples/sandbox_11_drive_pipeline.py#main]] streams data to a Drive without compute, mounts it for a Sandbox processing job, and reads the result after the Sandbox stops. Like the other Sandbox examples, it is run directly or by [[src/vercel-sandbox/tests/live/test_examples.py#test_example]] when credentials are available.

## Interactive PTY sessions

PTY sessions run over a WebSocket and expose terminal I/O as the native byte stream of each mode. [[src/vercel-sandbox/pyproject.toml]] requires HTTPX2 2.6 or later for the `ws` extra.

[[src/vercel-sandbox/vercel/sandbox/_internal/interactive_session.py]] implements the framing and transport. The async session's stream is an AnyIO `ByteStream` ([[src/vercel-sandbox/vercel/sandbox/_internal/async_runtime.py#InteractiveStream]]); the sync one is an `io.RawIOBase` ([[src/vercel-sandbox/vercel/sandbox/_internal/sync_runtime.py#SyncInteractiveStream]]).

A connection that ends before the process reports an exit code raises rather than looking like a clean end of stream. Output that arrives while waiting is buffered up to a bound, after which `wait()` blocks until the stream is read.

## Console scripts

The package installs `vercel-sandbox` and `sandbox` commands that delegate to the JavaScript CLI.

Both run `npx sandbox` with the original arguments ([[src/vercel-sandbox/vercel/sandbox/__main__.py]]), so they need Node.js; the Python API itself does not.
