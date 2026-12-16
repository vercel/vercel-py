# Changelog

## 0.3.4 - 2026-12-16

### Bug Fixes

- Preserve streaming read errors and cancellation across HTTPX2 versions, and report cleanup failures at EOF without closing twice. (#606)

## 0.3.3 - 2026-12-11

### Internal

- Add a shared forward-only buffered reader for owned byte-chunk streams. (#594)

## 0.3.2 - 2026-11-20

### Internal

- Move the `CURRENT_REGION` sentinel and region resolution here from
  `vercel-sandbox`, so that `vercel-drives` shares them. (#557)

## 0.3.1 - 2026-11-18

### Internal

- Add a shared `UNSET` sentinel for arguments where `None` is itself a valid value. (#395)

## 0.3.0 - 2026-11-12

### Breaking Changes

- Require Python 3.11 or newer and add Python 3.15 support; Python 3.10 is no longer supported. (#518)

### Bug Fixes

- Track async SDK session clients per AnyIO event loop, so successive or concurrent Trio runs no longer share one HTTP client, and close a rejected async client from a sync session without relying on asyncio. (#512)
- Allow services to disable a request read timeout while preserving the HTTP client’s connection, write, and pool limits. (#492)

## 0.2.2 - 2026-10-15

### Bug Fixes

- Recover early server error responses in `request_stream` when a prior `write` failed because the server terminated reading early, while raising `BrokenResourceError` if a server responds with 2xx before request stream EOF. (#464)

### Internal

- `AsyncByteStreamRuntime.reader` no longer runs blocking readers on worker threads. It accepts buffers and async readers and raises `TypeError` for sync readers. `AsyncByteSource` now means `BytesLike | AsyncByteReader`, and `RawByteSource` is removed. (#464)

## 0.2.1 - 2026-10-06

### Bug Fixes

- Use a shared AnyIO dependency (>=4.11,<5) so application callbacks and SDK code share cancellation scopes and exception types. (#436)

### Internal

- Add shared environment-based coding-agent detection for SDK request attribution. (#424)

## 0.2.0 - 2026-09-14

### Features

- Replace the unmaintained `httpx` dependency with its maintained `httpx2` successor while retaining runtime-only support for explicitly installed legacy clients returned by the session factory. (#356)

## 0.1.3 - 2026-09-01

### Bug Fixes

- Buffer requires `typing-extensions` >=4.6 on Python <3.12. (#363)

### Internal

- Support disabling HTTP timeouts for selected SDK operations while preserving the client default elsewhere. (#307)

## 0.1.2 - 2026-08-07

### Internal

- Key session service options by logical service so synchronous and asynchronous variants share configuration safely. (#242)
- Absorb `typeutils` from `vercel-queue`: the annotation predicates and runtime forward-reference resolution now live in `vercel._internal.core.typeutils`, where more than one package can reach them. (#261)

## 0.1.1 - 2026-07-31

### Bug Fixes

- Bind asynchronous session clients to their running event loop to prevent failures when a shared session is used across multiple event loops or threads. (#220)

## 0.1.0 - 2026-07-22

### Features

- Add the shared session, transport, stream, and runtime foundation for Vercel Python services.
