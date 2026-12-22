# Changelog

## 0.8.6 - 2026-12-22

### Internal

- Import `Celery` from `celery.app.base` instead of through the lazy `celery`
  package proxy, which hides the underlying error when the import fails. (#616)

## 0.8.5 - 2026-12-16

### Bug Fixes

- Require `celery>=5.3.1` to prevent queue registration from keeping closed Celery apps alive. (#606)

## 0.8.4 - 2026-12-11

- Update dependencies.

## 0.8.3 - 2026-12-07

- Update dependencies.

## 0.8.2 - 2026-11-20

- Update dependencies.

## 0.8.1 - 2026-11-18

- Update dependencies.

## 0.8.0 - 2026-11-12

### Breaking Changes

- Require Python 3.11 or newer and add Python 3.15 support; Python 3.10 is no longer supported. (#518)

## 0.7.11 - 2026-10-30

- Update dependencies.

## 0.7.10 - 2026-10-23

- Update dependencies.

## 0.7.9 - 2026-10-15

- Update dependencies.

## 0.7.8 - 2026-10-06

- Update dependencies.

## 0.7.7 - 2026-09-14

> **Release note:** Supersedes repository-declared versions `0.7.6` and `0.7.5`,
> which were not published to PyPI. The complete changes since published `0.7.4`
> are included below.

### Features

- Replace the unmaintained `httpx` dependency with its maintained `httpx2` successor. (#356)

### Internal

- Update dependencies.

## 0.7.6 - 2026-09-09

> **Release note:** Version 0.7.5 was declared in repository history but was
> never published to PyPI. This forward release includes its intended contents.

### Features

- Replace the unmaintained `httpx` dependency with its maintained `httpx2` successor. (#356)

## 0.7.5 - 2026-09-01

- Update dependencies.

## 0.7.4 - 2026-08-12

- Update dependencies.

## 0.7.3 - 2026-08-07

- Update dependencies.

## 0.7.2 - 2026-07-31

- Update dependencies.

## 0.7.1 - 2026-07-16

- No changes.

## 0.7.0 - 2026-07-13

### Features

- Initial release. `vercel-celery` integration with Kombu transports for Vercel Queue auto, poll, and (#172)
- push delivery modes; Celery result backend backed by Vercel Runtime Cache. (#159) (#172)

### Bug Fixes

- Settle push deliveries within the delivering request: drain the embedded (#175)
- worker's deferred ACKs/rejects before responding, and wait in-request for the (#175)
- handoff lock, consumer readiness, and prefetch capacity (new (#175)
- `push_handoff_wait_seconds` transport option) instead of bouncing deliveries (#175)
- with `RetryAfter`. On Vercel the worker loop thread is suspended between (#175)
- requests, so deferred ACKs never ran, leases silently expired, and every (#175)
- message was redelivered and re-executed on a five-minute cycle. (#175)
