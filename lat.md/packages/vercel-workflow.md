# vercel-workflow

Durable workflows for Python: workflow bodies are replayed deterministically from an event log, while steps, sleeps, and hooks are recorded events.

Lives in [[src/vercel-workflow]] and is exposed as [[src/vercel-workflow/vercel/workflow/__init__.py|vercel.workflow]]. It speaks the same wire protocol as the TypeScript `@workflow/core`, so runs are visible in the same dashboard and CLI and can be read from either SDK.

## Registry and entry points

A `Workflows` registry owns the workflows and steps it serves and exposes the HTTP handler Vercel invokes for its queue topic.

[[src/vercel-workflow/vercel/workflow/_internal/core.py#Workflows]] registers async workflow bodies and steps, and can isolate its messages under a queue `namespace`. Steps can only be called from inside a workflow. [[src/vercel-workflow/vercel/workflow/_internal/run.py#start]] creates a run and returns a [[src/vercel-workflow/vercel/workflow/_internal/run.py#Run]] handle for status, return value, attributes, and streams. `python -m vercel.workflow` emits a manifest of registered workflows for external tooling ([[src/vercel-workflow/vercel/workflow/_internal/cli.py]]).

## Execution model

Each queue delivery either executes one step or replays the workflow body against the run's recorded events until it next suspends.

[[src/vercel-workflow/vercel/workflow/_internal/runtime.py#workflow_handler]] distinguishes the two. A replay pass runs the body from the start, resolving each step call, sleep, or hook wait from the event log when its result is already recorded. When the body reaches an operation with no result yet, it suspends. The runtime then records the pending operations, enqueues step executions, and schedules wake-ups. Sleeps longer than about 23 hours are chained as delayed re-enqueues, deduplicated on the wait's correlation ID.

Correlation IDs are assigned by position, so the body must issue the same operations in the same order on every replay. Divergence raises [[src/vercel-workflow/vercel/workflow/_internal/runtime.py#NondeterminismError]] and fails the run with `REPLAY_DIVERGENCE`, rather than attaching recorded results to the wrong calls.

Step failures retry up to `max_retries`. [[src/vercel-workflow/vercel/workflow/_internal/errors.py#FatalError]] fails the step immediately, and [[src/vercel-workflow/vercel/workflow/_internal/errors.py#RetryableError]] retries after a chosen delay.

### Wait replay deadlines

A pending sleep retains its original recorded deadline across replay, including when its wake-up is delivered early.

[[src/vercel-workflow/vercel/workflow/_internal/runtime.py#WorkflowOrchestratorContext#_replay_next_event]] restores the deadline from the wait creation event so [[src/vercel-workflow/vercel/workflow/_internal/runtime.py#_wait_continuation_dispatch]] selects a delay and deduplication key from the remaining time. [[src/vercel-workflow/tests/unit/test_workflow_wait_replay.py#test_wait_replay_preserves_recorded_deadline]] verifies early delivery and completion for ordinary and chained waits.

### Step dispatch recovery

Replay dispatches steps with no recorded start even when their creation event already exists, recovering a lost creation response or failed queue send.

[[src/vercel-workflow/vercel/workflow/_internal/runtime.py#Suspension#create_event]] schedules dispatch until a step has started; [[src/vercel-workflow/vercel/workflow/_internal/runtime.py#Suspension#_create_event]] skips an already-recorded creation but still enqueues the step. [[src/vercel-workflow/vercel/workflow/_internal/runtime.py#WorkflowOrchestratorContext#_replay_next_event]] records step starts so replay leaves running steps and delayed retries to their existing messages.

[[src/vercel-workflow/tests/unit/test_workflow_step_retry_dispatch.py#test_replay_recovers_step_dispatch]] covers persisted creation recovery and creation conflicts at spec 5/6. [[src/vercel-workflow/tests/unit/test_workflow_step_retry_dispatch.py#test_replay_does_not_redispatch_started_or_terminal_steps]] checks running, retrying, and terminal states. [[src/vercel-workflow/tests/unit/test_workflow_step_retry_dispatch.py#test_replay_dispatches_step_after_lost_creation_response]] covers recovery through the Vercel HTTP adapter.

## Deterministic sandbox

Workflow bodies run in an isolated event loop inside a module sandbox that blocks sources of nondeterminism.

[[src/vercel-workflow/vercel/workflow/_internal/loop.py#WorkflowLoop]] is a custom asyncio loop with no real I/O; its clock and timers come from the replay. The body runs in a fresh loop with the host loop hidden. [[src/vercel-workflow/vercel/workflow/_internal/py_sandbox.py#Sandbox]] gives each run its own `sys.modules` table, so user modules are re-imported per run and runs cannot share module state. It also proxies modules such as `datetime` and `random` to enforce restrictions. Code outside a workflow context still sees the real modules.

[[src/vercel-workflow/vercel/workflow/_internal/py_sandbox.py#SandboxPolicy]], exposed through [[src/vercel-workflow/vercel/workflow/sandbox.py|vercel.workflow.sandbox]], allows passthrough modules served from the host and sandbox reuse across runs. It also accepts cleanup handlers that purge host caches which would otherwise pin a run's module graph. Passthrough modules are not checked for nondeterminism.

[[src/vercel-workflow/vercel/workflow/_internal/py_sandbox.py#clear_pydantic_generics_cache]] releases sandbox classes held by Pydantic’s generic model cache, whether stored directly or in a context variable.

## Worlds

A World is the storage and queueing backend for runs, chosen once per process.

[[src/vercel-workflow/vercel/workflow/_internal/world.py#World]] defines the contract: run and step entities, events, hooks, streams, and queue sends. [[src/vercel-workflow/vercel/workflow/_internal/world.py#create_world]] selects it from `WORKFLOW_TARGET_WORLD`, defaulting to the Vercel world when `VERCEL_DEPLOYMENT_ID` is set and the local world otherwise.

- [[src/vercel-workflow/vercel/workflow/_internal/worlds/vercel.py#VercelWorld]] talks to the hosted Workflow service and sends through [[vercel-queue]].
- [[src/vercel-workflow/vercel/workflow/_internal/worlds/local.py#LocalWorld]] writes JSON files that the `workflow` CLI can inspect, and delivers through the embedded queue from [[vercel-queue#Local emulation]]. Event and step files live one directory per run (`events/<runId>/`, `steps/<runId>/`), matching `@workflow/world-local`. On startup [[src/vercel-workflow/vercel/workflow/_internal/worlds/local.py#_wipe_flat_layout]] deletes a data directory holding only the old flat layout and raises [[src/vercel-workflow/vercel/workflow/_internal/worlds/local.py#DataDirLayoutError]] for mixed or unknown contents.

### Local HTTP queue authentication

Local HTTP queue deliveries require a shared key before the adapter reads their body or dispatches a callback.

[[src/vercel-workflow/vercel/workflow/_internal/worlds/local.py#LocalWorld#create_queue_handler]] captures the authentication setting when the handler is created, so key initialization and subsequent deliveries use the same policy.

[[src/vercel-workflow/vercel/workflow/_internal/worlds/local.py#LocalWorld#_queue_auth_key]] creates a data-directory `.gitignore` when none exists, excluding the key and run data from Git. This also protects existing keys during upgrades and preserves user-supplied ignore rules.

[[src/vercel-workflow/tests/unit/test_workflow_http_endpoint.py#test_queue_auth_key_is_ignored_by_git]] checks Git exclusion through the public registry for new and existing keys; [[src/vercel-workflow/tests/unit/test_workflow_http_endpoint.py#test_queue_auth_key_preserves_existing_gitignore]] verifies custom ignore rules remain intact.

[[src/vercel-workflow/vercel/workflow/_internal/worlds/local.py#LocalWorld#_queue_auth_key]] atomically publishes a key file per data directory using the TypeScript local tools' format. The file is owner-only on POSIX; Windows uses filesystem ACLs rather than POSIX permission bits. [[src/vercel-workflow/vercel/workflow/_internal/worlds/local.py#LocalWorld#create_queue_handler]] compares the authentication header in constant time and refuses unauthenticated requests. Trusted embedded deliveries dispatch directly. Legacy unsigned tools require the explicit `WORKFLOW_QUEUE_AUTH=off` setting on a trusted transport.

[[src/vercel-workflow/tests/unit/test_workflow_http_endpoint.py#test_unsigned_or_forged_local_deliveries_are_refused]] verifies refusal before body reads or run creation. [[src/vercel-workflow/tests/unit/test_workflow_http_endpoint.py#test_concurrent_worlds_publish_one_private_complete_queue_key]] covers concurrent publication and temporary-file cleanup on every platform, and owner-only permission bits on POSIX; [[src/vercel-workflow/tests/unit/test_workflow_http_endpoint.py#test_invalid_queue_auth_key_does_not_disable_authentication]] verifies invalid stored keys fail closed.

[[src/vercel-workflow/tests/integration/test_workflow_cli_interop.py#test_cli_health_check_is_answered_by_python]] runs the published TypeScript CLI against a Python HTTP adapter with default authentication enabled, verifying that both sides share the key and complete a health check.

### HTTP request retries

The Vercel world retries safe Workflow API requests after transport failures so a brief network interruption can recover within the current call.

[[src/vercel-workflow/vercel/workflow/_internal/worlds/vercel.py#_send_with_transport_retries]] makes at most three attempts, waiting between retries with exponential backoff and jitter. [[src/vercel-workflow/vercel/workflow/_internal/worlds/vercel.py#_is_retryable_transport_error]] allows GET, HEAD, and OPTIONS requests to retry after any transport error. Other methods retry only connection errors, connection timeouts, or pool timeouts, which occur before the request is sent. An uncertain write is left to the caller because repeating a step start can increment its attempt counter twice. HTTP error responses are not retried.

[[src/vercel-workflow/vercel/workflow/_internal/worlds/vercel.py#VercelWorld#_cbor_request]] owns the HTTP client lifetime and passes one client to the retry helper, so all attempts within a call share its connection pool.

[[src/vercel-workflow/tests/unit/test_workflow_queue_transport.py#test_step_start_retries_before_the_request_is_sent|HTTP transport tests]] cover client reuse, safe write retries, uncertain writes, read retries, the attempt limit, and HTTP error responses.

### Queue handler failures

Failed Vercel workflow deliveries request a retry after a short delay instead of waiting for the default five-minute processing lease to expire.

[[src/vercel-workflow/vercel/workflow/_internal/worlds/vercel.py#VercelWorld#create_queue_handler]] turns handler exceptions into the queue SDK's `RetryAfter` directive. Explicit queue directives pass through unchanged. [[src/vercel-workflow/vercel/workflow/_internal/worlds/vercel.py#_handler_error_retry_after_seconds]] starts at one second and increases the delay with the delivery count, with jitter and a 900-second cap. Large delivery counts select the capped delay before exponentiation, so the calculation cannot allocate an unbounded integer. A positive server retry delay sets a lower bound, also capped at 900 seconds. The queue SDK retries the visibility update; if those attempts fail, the existing lease remains the fallback.

[[src/vercel-workflow/tests/unit/test_workflow_queue_transport.py#test_failed_delivery_requests_a_short_retry|Queue delivery tests]] cover short failure retries, explicit directive passthrough, bounded jitter, and server retry delays. [[src/vercel-workflow/tests/unit/test_workflow_queue_transport.py#test_redelivery_backoff_caps_large_counts_before_exponentiation]] checks the cap boundary and extremely large counts.

## Payloads and encryption

Inputs, results, hook payloads, and stream chunks use `@workflow/core`'s encoding, so data round-trips between the Python and TypeScript SDKs.

Values are encoded with a port of devalue ([[src/vercel-workflow/vercel/workflow/_internal/devalue]]), which carries `datetime`, `bytes`, `set`, and repeated references. [[src/vercel-workflow/vercel/workflow/_internal/serde.py#serializable]] registers custom classes. Pydantic models and dataclasses are validated against the signatures of steps and workflows by [[src/vercel-workflow/vercel/workflow/_internal/signature_codec.py#SignatureCodec]]; a mismatch raises a fatal `TypeValidationError`.

Payloads may be compressed ([[src/vercel-workflow/vercel/workflow/_internal/compression.py]]) and encrypted with a per-run key derived from the deployment key ([[src/vercel-workflow/vercel/workflow/_internal/encryption.py#derive_run_key]]). Run attributes are deliberately plaintext and size-limited ([[src/vercel-workflow/vercel/workflow/_internal/attributes.py]]).

[[src/vercel-workflow/vercel/workflow/_internal/signature_codec.py#_build_adapters]] returns serialization and validation adapters, reusing one object when a newly configured validator was created or the adapter reuses a model's cached validator whose root schema confirms input hiding. Reusing a prebuilt custom-type validator alone does not establish that configuration applied, and changing model configuration without rebuilding cannot enable reuse. [[src/vercel-workflow/tests/unit/test_workflow_typed_arguments.py#test_validation_reuses_only_adapters_that_already_hide_inputs]] checks reuse, configured containers, wrapped annotations, and stale configuration.

When separate validation is needed, the builder uses Pydantic's schema handler to register recursive and shared model references with a new adapter. [[src/vercel-workflow/vercel/workflow/_internal/signature_codec.py#TypeCodec#__init__]] stores the returned pair. Wrapped validation retains plugin event callbacks, but plugins see the carrier annotation as the outer adapter type and model-specific plugin settings are not forwarded. Reusing a direct model adapter preserves its original plugin identity and settings. Schema-defined field and model validators remain active and user model configuration is unchanged. Raw validation messages and exception causes are retained; this does not sanitize dynamic keys or custom validator messages.

[[src/vercel-workflow/tests/unit/test_workflow_typed_arguments.py#test_validation_resolves_recursive_and_shared_model_references]] checks recursive models, lists of recursive models, repeated model fields, and tuples sharing a model type. Valid values preserve Pydantic's conversion and serialization behavior, while invalid nested values raise input-hidden validation errors.

CI checks these encodings against the real JavaScript implementations: the devalue interop tests run the published package, and local-world tests run the `workflow` CLI against files written by Python.

## Hooks and streams

Hooks pause a run until an external caller resumes it, and streams let steps publish incremental output that clients read while the run is in progress.

A `BaseHook` subclass waits under a generated or caller-chosen token, and resuming it records the payload as an event. Hook metadata is written once at registration and is not part of the payload.

A run's stream ([[src/vercel-workflow/vercel/workflow/_internal/streams.py]]) is an append-only, indexed log of chunks. Only steps can write to it, and nothing closes it automatically. A step is not recorded as complete until its chunks are flushed, and a retried step writes its chunks again. Readers resume exactly from a chunk index and reconnect when the server ends a long read.

## Configured workflows

Workflow references carry immutable, reusable startup configuration while startup remains an ordinary coroutine.

[[src/vercel-workflow/vercel/workflow/_internal/core.py#Configuration]] stores immutable startup options independently of any workflow. Its fields are keyword-only so adding options does not introduce positional ordering contracts. [[src/vercel-workflow/vercel/workflow/_internal/core.py#Workflow]] returns default options through [[src/vercel-workflow/vercel/workflow/_internal/core.py#Workflow#get_config]], while [[src/vercel-workflow/vercel/workflow/_internal/core.py#ConfiguredWorkflow#get_config]] returns the stored configuration. Their shared [[src/vercel-workflow/vercel/workflow/_internal/core.py#_Configurable#configure]] contract replaces the entire configuration, allowing options to be copied between workflows without changing either reference. On a configuration object, it returns the supplied replacement.

[[src/vercel-workflow/vercel/workflow/_internal/core.py#_Configurable#without_argument_compression]] is inherited by configuration objects and both workflow reference types. It returns a modified copy with the same result type as their configuration contract. Workflow parameter and result types are preserved through configuration and [[src/vercel-workflow/vercel/workflow/_internal/run.py#start]], which reads options through the shared contract, accepts either reference type, and remains a native async function. Binding and execution retain their existing deferred behavior.

[[src/vercel-workflow/vercel/workflow/_internal/run.py#start]] extracts the workflow and configuration and binds arguments before preparing a run. [[src/vercel-workflow/vercel/workflow/_internal/run.py#_RunStart#prepare]] retains the workflow definition and immutable startup options as separate fields alongside the encoded input, execution context, run identity, and resolved queue name; [[src/vercel-workflow/vercel/workflow/_internal/run.py#_RunStart#submit]] assembles the event and queue payload separately from those fields, creating the run before enqueueing it and returning a typed run handle with the workflow result validator. Preparation writes no durable state, and creation failure prevents queue delivery.

The compression option only controls the argument encoder during startup. The opt-out skips compression; unconfigured workflows retain [[src/vercel-workflow/vercel/workflow/_internal/compression.py#maybe_compress|the existing size, savings, codec, and environment policy]]. The encoded bytes are shared by run creation and queue delivery. Other payload encoders are unchanged.

[[src/vercel-workflow/tests/unit/test_workflow_run.py]] verifies immutable configuration branches, reuse across independent starts, native coroutine scheduling, argument and result typing, and the separation of startup options from identically named workflow arguments. [[src/vercel-workflow/tests/unit/test_workflow_run.py#test_configuration_can_be_copied_and_replaced_between_workflows]] checks that a copied configuration applies to the receiving workflow and can be replaced without modifying the source. The tests check actual payload envelopes for default workflow behavior, default configuration, and compression opt-out, including environment opt-out and the small-payload threshold.

## ULID utilities

Workflow identifiers share a Crockford Base32 codec and monotonic generator.

[[src/vercel-workflow/vercel/workflow/_internal/ulid.py#TIME_FIELD_BITS|The timestamp width]] and [[src/vercel-workflow/vercel/workflow/_internal/ulid.py#RANDOM_FIELD_BITS|the randomness-field width]] determine [[src/vercel-workflow/vercel/workflow/_internal/ulid.py#VALUE_LIMIT_EXCLUSIVE|the exclusive integer upper bound]], the timestamp limit, and encoded field lengths. The Vercel world reuses this layout when tagging IDs and advancing their timestamps.

[[src/vercel-workflow/vercel/workflow/_internal/ulid.py#monotonic_factory]] generates ordinary ULIDs, and [[src/vercel-workflow/vercel/workflow/_internal/ulid.py#decode_time]] reads their timestamps. [[src/vercel-workflow/vercel/workflow/_internal/ulid.py#to_int]] and [[src/vercel-workflow/vercel/workflow/_internal/ulid.py#from_int]] convert between 26-character ULIDs and unsigned 128-bit integers. Decoding accepts ASCII in either case and rejects invalid lengths, characters, and overflow; encoding rejects out-of-range integers and emits uppercase text. Vercel run-ID creation and region decoding share this codec, while region tagging stays in the Vercel world.

[[src/vercel-workflow/tests/unit/test_ulid.py#TestIntegerConversion]] verifies known numeric values, case handling, malformed strings, and integer bounds.

## Regional routing

Reusable workflow configuration pins run data and queue dispatch to a region.

[[src/vercel-workflow/vercel/workflow/_internal/core.py#_Configurable#with_region]] returns an immutable configuration and preserves argument compression settings. [[src/vercel-workflow/vercel/workflow/_internal/run.py#start]] passes the region hint to run-ID creation and queue delivery.

[[src/vercel-workflow/vercel/workflow/_internal/worlds/vercel.py#_create_run_id]] embeds TypeScript-compatible region metadata in Vercel run IDs and preserves monotonic ordering across region changes. Region selection prefers a recognized explicit hint, then the environment, then iad1. [[src/vercel-workflow/vercel/workflow/_internal/worlds/vercel.py#_region_from_tagged_run_id]] keeps later queue deliveries in the run’s region when no valid override is present. Queue clients are isolated by region. Local worlds ignore region hints and keep ordinary ULIDs.

[[src/vercel-workflow/vercel/workflow/_internal/worlds/vercel.py#_RunIdState]] keeps the generator and last emitted ID in thread-local state, preserving monotonicity across region changes within each thread without a shared mutex. Cross-thread ordering is not guaranteed.

[[src/vercel-workflow/vercel/workflow/_internal/worlds/vercel.py#_encode_run_id]] sets [[src/vercel-workflow/vercel/workflow/_internal/worlds/vercel.py#_ULID_TAG_BIT|the tag bit]] in the original timestamp field and replaces the high bits of the original randomness field with region/version metadata, leaving all other bits intact. Encoding ANDs the ID with [[src/vercel-workflow/vercel/workflow/_internal/worlds/vercel.py#_RUN_ID_METADATA_CLEAR_MASK|a module-level mask that clears metadata]], while decoding drops the random bits before extracting the region. Both derive their layout from [[src/vercel-workflow/vercel/workflow/_internal/worlds/vercel.py#_RUN_ID_REGION_BITS|the region width]] and [[src/vercel-workflow/vercel/workflow/_internal/worlds/vercel.py#_RUN_ID_VERSION_BITS|the version width]]. When correcting ordering, [[src/vercel-workflow/vercel/workflow/_internal/worlds/vercel.py#_bump_above_metadata]] advances the last emitted ID's timestamp before re-encoding it, matching TypeScript; timestamp exhaustion raises an error. [[src/vercel-workflow/vercel/workflow/_internal/worlds/vercel.py#_region_from_tagged_run_id]] accepts ASCII Base32 in either case and rejects non-ASCII characters before case normalization.

[[src/vercel-workflow/vercel/workflow/_internal/worlds/vercel.py#VercelWorld#_queue_client]] sends the selected region in the `x-vercel-queue-region` header when using the fixed queue proxy URL. Direct clients use regional hosts instead. Each client receives its own headers so regional routing does not mutate shared World headers.

The region option controls data and queue placement. Functions follow the application’s configured compute regions; if the requested region has no application functions, steps execute in the nearest configured compute region.

[[src/vercel-workflow/tests/unit/test_workflow_queue_transport.py]] checks TypeScript-generated region vectors, fallback, monotonicity, and queue region preservation. [[src/vercel-workflow/tests/unit/test_workflow_run.py]] checks immutable option composition, reuse, namespace preservation, and region hint propagation.
