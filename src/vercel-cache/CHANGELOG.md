# Changelog

## 0.9.1 - 2026-12-22

- Update dependencies.

## 0.9.0 - 2026-12-11

### Breaking Changes

- Hash Runtime Cache keys with SHA-256 by default instead of a 32-bit djb2 hash, which caused distinct keys to collide and overwrite each other's values at scale. (#569)

  Every key hashed with the default function changes, so entries written by earlier versions miss once after upgrading and are repopulated. Keys passed through a custom `key_hash_function` are unaffected. The new default matches `@vercel/functions`, so Python and JavaScript continue to share cache keys once both are upgraded.

## 0.8.1 - 2026-12-07

- Update dependencies.

## 0.8.0 - 2026-11-12

### Breaking Changes

- Require Python 3.11 or newer and add Python 3.15 support; Python 3.10 is no longer supported. (#518)

## 0.7.7 - 2026-10-30

- Update dependencies.

## 0.7.6 - 2026-10-06

- Update dependencies.

## 0.7.5 - 2026-09-14

> **Release note:** Supersedes repository-declared versions `0.7.4` and `0.7.3`,
> which were not published to PyPI. The complete changes since published `0.7.2`
> are included below.

### Features

- Replace the unmaintained `httpx` dependency with its maintained `httpx2` successor. (#356)

### Internal

- Update dependencies.

## 0.7.4 - 2026-09-09

> **Release note:** Version 0.7.3 was declared in repository history but was
> never published to PyPI. This forward release includes its intended contents.

### Features

- Replace the unmaintained `httpx` dependency with its maintained `httpx2` successor. (#356)

## 0.7.3 - 2026-09-01

- Update dependencies.

## 0.7.2 - 2026-08-07

- Update dependencies.

## 0.7.1 - 2026-07-16

### Bug Fixes

- Remember the last live Runtime Cache client process-wide and fall back to it on threads that have no request context, and make `strict=True` raise `RuntimeCacheError` when no cache is available instead of silently degrading to the in-memory fallback. On Vercel the cache configuration arrives with the request context, so background worker threads (such as embedded task-queue workers storing results) previously wrote to per-instance memory that readers could never see. `prime_runtime_cache()` lets integrations capture the request's cache while its context is still visible. (#178)

## 0.7.0 - 2026-07-13

### Features

- Split runtime cache helpers into the standalone `vercel-cache` package. (#160) (#172)
- Add strict mode support for runtime cache operations. (#161) (#172)
