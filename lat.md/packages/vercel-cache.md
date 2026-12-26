# vercel-cache

Runtime Cache clients with namespaced keys and tag invalidation, falling back to an in-memory cache wherever Runtime Cache is unavailable.

Lives in [[src/vercel-cache]] and is exposed as [[src/vercel-cache/vercel/cache/__init__.py|vercel.cache]], with an async entry point in [[src/vercel-cache/vercel/cache/aio.py|vercel.cache.aio]]. [[vercel-celery]], [[vercel-dramatiq]], [[vercel-django-tasks]], and [[vercel-apscheduler]] build on it.

## Backend resolution

Every operation resolves its backend lazily, so one cache object behaves correctly inside a request, in background work, and locally.

[[src/vercel-cache/vercel/cache/runtime_cache.py#resolve_cache]] picks, in order:

1. A cache injected into the current request context by the runtime.
2. A build cache client for `RUNTIME_CACHE_ENDPOINT`. It sends the headers in `RUNTIME_CACHE_HEADERS`, or else authenticates through [[vercel-cache#Workload identity]] when the workload has a Vercel OIDC token.
3. The last live client seen in this process, so worker threads outside a request still reach Runtime Cache.
4. A process-wide in-memory cache, with a one-time warning.

`RUNTIME_CACHE_DISABLE_BUILD_CACHE=true` forces the in-memory cache. Strict mode raises `RuntimeCacheError` instead of falling back. The framework integrations construct their caches with `strict=True`, because silently storing results in process memory would lose them between invocations. [[src/vercel-cache/vercel/cache/runtime_cache.py#prime_runtime_cache]] records the request's client early so later background work can reuse it.

## Workload identity

Where the environment configures an endpoint but no request headers, the build cache clients authenticate with the Vercel OIDC token of the workload.

[[src/vercel-cache/vercel/cache/workload_identity.py#WorkloadAuth]] exchanges that token for one whose audience is [[src/vercel-cache/vercel/cache/workload_identity.py#AUDIENCE]], through the [[vercel-oidc#Token exchange]], and sends the result as a bearer token. Configured headers always take precedence, even an empty object, because they say how requests are authenticated. [[src/vercel-cache/vercel/cache/workload_identity.py#has_workload_token]] checks for a token on every operation, without sending a request, and resolution moves on to the next backend when there is none.

One instance serves every sync and async client of the process, because a strict cache creates a client for each operation. The token is reused until [[src/vercel-cache/vercel/cache/workload_identity.py#EXPIRY_MARGIN]] before it expires, or for half of its lifetime when that is shorter, and a token of unknown expiry is not reused. Nothing renews it in the background: the first operation after that point starts an exchange, with the token the workload has then.

Operations that need a new token at the same time share one exchange. It runs on a thread of its own, with the headers of the request that started it, so it finishes even when the async operation that started it is cancelled, and [[src/vercel-cache/vercel/cache/workload_identity.py#EXCHANGE_TIMEOUT]] bounds each of its network waits. A failure reaches the operations that waited as a `RuntimeCacheError`, before any request is sent to Runtime Cache, and is not remembered, so the next operation tries again.

## Keys and namespaces

Keys are hashed and optionally namespaced before they reach any backend, using the same scheme as the TypeScript SDK.

[[src/vercel-cache/vercel/cache/runtime_cache.py#get_cache]] accepts a custom `key_hash_function`, a `namespace`, and a `namespace_separator`. The default hash in [[src/vercel-cache/vercel/cache/utils.py#default_key_hash_function]] is SHA-256 over the UTF-8 key (hex), matching the TypeScript `@vercel/functions` default, and namespaced keys take the form `namespace$hash`.

## Tag invalidation

Entries carry tags, and purges operate on tags through the purge API the runtime provides for the current request.

[[src/vercel-cache/vercel/cache/purge.py#invalidate_by_tag]] marks tagged entries stale. [[src/vercel-cache/vercel/cache/purge.py#dangerously_delete_by_tag]] deletes them, optionally with a revalidation deadline. Both are no-ops when no purge API is registered, so the same code runs locally.

## Request context

The runtime hands per-request services to the SDK through context variables rather than globals.

[[src/vercel-cache/vercel/cache/context.py#set_context]] stores the request's cache clients, purge API, `waitUntil` callback, and headers. The headers go to the shared [[vercel-headers]] store. [[vercel-context#Function helpers]] reads `wait_until` from the same context.
