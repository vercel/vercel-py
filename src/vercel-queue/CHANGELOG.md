# Changelog

## 0.11.6 - 2026-12-22

### Bug Fixes

- Report a multipart response with no boundary as an invalid multipart stream with `python-multipart` 0.0.37, which detects it only when the stream ends. (#616)

## 0.11.5 - 2026-12-16

### Bug Fixes

- Require `python-multipart>=0.0.27` so receiving messages works with the minimum supported version of the multipart parser. (#606)

## 0.11.4 - 2026-12-11

### Bug Fixes

- Deduplicate embedded queue sends by idempotency key alone, as the service does, for the lifetime of the original message. (#574)

## 0.11.3 - 2026-12-07

- Update dependencies.

## 0.11.2 - 2026-11-20

- Update dependencies.

## 0.11.1 - 2026-11-18

- Update dependencies.

## 0.11.0 - 2026-11-12

### Breaking Changes

- Require Python 3.11 or newer and add Python 3.15 support; Python 3.10 is no longer supported. (#518)

## 0.10.1 - 2026-10-30

- Update dependencies.

## 0.10.0 - 2026-10-23

### Features

- Add `ensure_running()` to the embedded dev server, allowing callers to check that the server is running and get the underlying error if it stopped unexpectedly. (#471)

### Bug Fixes

- Stop a late lease renewal from overwriting the visibility delay set by `RetryAfter`. (#469)

## 0.9.2 - 2026-10-15

- Update dependencies.

## 0.9.1 - 2026-10-06

### Bug Fixes

- Use a shared AnyIO dependency (>=4.11,<5) so application callbacks and SDK code share cancellation scopes and exception types. (#436)

## 0.9.0 - 2026-09-14

### Breaking Changes

- Remove the `asgi_app`, `QueueClientAsgiApp`, `QueueClient.asgi_app()`,
  `QueueClientAsgiDevServer`, and `queue_client_asgi_dev_server` APIs. Deploy
  queue handlers with `[[tool.vercel.subscribers]]` declarations instead. (#309)

### Features

- Replace the unmaintained `httpx` dependency with its maintained `httpx2` successor while retaining runtime-only support for explicitly installed legacy clients returned by the client factory. (#356)

### Internal

- Require `vercel-internal-core>=0.2.0,<0.3.0` for the coordinated `httpx2` release.

## 0.8.1 - 2026-09-01

### Bug Fixes

- Force embedded development servers to exit when graceful shutdown stalls. (#351)

### Documentation

- Remove documentation and examples for `asgi_app` in preparation for its removal. (#309)

## 0.8.0 - 2026-08-12

### Features

- Add `TopicPattern` for subscribing to several topics at once, and use a transport attached to a `Topic` or `TopicPattern` to decode that subscription's deliveries. (#266)
- Allow custom queue transports to validate decoded subscriber payloads without requiring annotation-based Pydantic validation. (#281)

## 0.7.3 - 2026-08-07

### Internal

- Take `typeutils` from `vercel._internal.core` rather than carrying a private copy. Adds a dependency on `vercel-internal-core`. (#261)

## 0.7.2 - 2026-07-31

### Bug Fixes

- Don't require `VERCEL_DEPLOYMENT_ID` to be set when running against a `vercel dev` queue broker. (#211)
- This will allow us to revert `vc dev` setting `VERCEL_DEPLOYMENT_ID`. (#211)

## 0.7.1 - 2026-07-16

- No changes.

## 0.7.0 - 2026-07-13

### Features

- Initial release (#158) (#172)

### Bug Fixes

- Stop nesting retry wrappers in delivery lifecycle settlement: the RetryAfter (#175)
- and ACK paths wrapped the already-retrying `extend_lease()`/`acknowledge()` (#175)
- client methods in a second retry layer, multiplying retry attempts and (#175)
- logging duplicate `visibility.retry_attempt` events per request. (#175)
