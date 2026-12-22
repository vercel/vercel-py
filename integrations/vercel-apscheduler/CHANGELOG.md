# Changelog

## 0.4.6 - 2026-12-22

- Update dependencies.

## 0.4.5 - 2026-12-16

- Update dependencies.

## 0.4.4 - 2026-12-11

- Update dependencies.

## 0.4.3 - 2026-12-07

- Update dependencies.

## 0.4.2 - 2026-11-20

- Update dependencies.

## 0.4.1 - 2026-11-18

- Update dependencies.

## 0.4.0 - 2026-11-12

### Breaking Changes

- Require Python 3.11 or newer and add Python 3.15 support; Python 3.10 is no longer supported. (#518)

## 0.3.6 - 2026-10-30

- Update dependencies.

## 0.3.5 - 2026-10-23

- Update dependencies.

## 0.3.4 - 2026-10-15

- Update dependencies.

## 0.3.3 - 2026-10-06

- Update dependencies.

## 0.3.2 - 2026-09-14

> **Release note:** Supersedes repository-declared versions `0.3.1` and `0.3.0`,
> which were not published to PyPI. The complete changes since published `0.2.0`
> are included below.

### Breaking Changes

- The managed Redis backend was removed. The integration now always runs on its
  managed job store (Vercel Runtime Cache); a configured default `RedisJobStore`
  is rejected at import, `VERCEL_APSCHEDULER_BACKEND` accepts only `cache`, and
  the `redis` dependency is gone. The scheduler's durable identity now always
  derives from the builder-assigned subscriber id (previously the Redis
  `jobs_key`); the `scheduler_id` option still pins an identity explicitly. (#286)

### Internal

- Update dependencies.

## 0.3.1 - 2026-09-09

> **Release note:** Version 0.3.0 was declared in repository history but was
> never published to PyPI. This forward release includes its intended contents.

- Update dependencies.

## 0.3.0 - 2026-09-01

### Breaking Changes

- The managed Redis backend was removed. The integration now always runs on its
  managed job store (Vercel Runtime Cache); a configured default `RedisJobStore`
  is rejected at import, `VERCEL_APSCHEDULER_BACKEND` accepts only `cache`, and
  the `redis` dependency is gone. The scheduler's durable identity now always
  derives from the builder-assigned subscriber id (previously the Redis
  `jobs_key`); the `scheduler_id` option still pins an identity explicitly. (#286)

## 0.2.0 - 2026-08-12

### Features

- Job stores added under non-default aliases are now supported as source stores: read-only schedules owned by an external system. (#271)

## 0.1.0 - 2026-08-07

### Features

- Add the durable Redis driver for running APScheduler schedules through delayed Vercel Queue messages. (#242)
- Add Redis-backed APScheduler subscribers for Vercel Queues. The integration patches `scheduler.start()`, `scheduler.pause()`, and `scheduler.resume()` with durable, deployment-scoped lifecycle transitions and atomic single-chain fencing. Paused occurrences are skipped on resume, and interrupted successor publication is repaired on retry. Production schedules activate on the first request, and opted-in previews stop after a durable idle timeout. Jobs that do not choose a `misfire_grace_time` run their occurrences whenever the wake arrives: the stock one-second grace assumes in-process wakeup precision that queue delivery cannot meet. (#238)
- Add a Vercel Runtime Cache backend and use it by default when Redis is not configured, so schedulers run with zero infrastructure. Jobs stay defined in code; the cache document only coordinates the chain (generation, start and wake bookkeeping, lifecycle flags). Because cache entries are evictable and per-region, the queue messages remain the authority: an evicted document is rebuilt from the arriving wake, idempotency keys still fence duplicate starts, and pause/resume flags additionally ride the start topic. Scheduler identity comes from the builder-assigned subscriber id, with a declared-subscriber lookup for web processes. Under `vercel dev` the backend falls back to a per-process in-memory cache and activates on the first request like production, using a stable deployment id derived from the project directory. (#245)

### Bug Fixes

- Fix the Runtime Cache backend to work under `vc dev`. (#253)
