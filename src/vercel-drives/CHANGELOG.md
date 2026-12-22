# Changelog

## 0.3.0 - 2026-12-22

### Features

- Add synchronous and asynchronous Drive filesystem operations for direct file transfers, including managed scopes, conditional batches, and typed API errors. (#589)

## 0.2.3 - 2026-12-16

- Update dependencies.

## 0.2.2 - 2026-12-11

- Update dependencies.

## 0.2.1 - 2026-12-07

- Update dependencies.

## 0.2.0 - 2026-12-03

### Features

- Add support for named, long-lived Drive snapshots (`DriveSnapshot` / `SyncDriveSnapshot`), including `Drive.create_snapshot()`, `Drive.get_snapshot()`, `Drive.query_snapshots()`, `DriveSnapshot.fork()`, `DriveSnapshot.delete()`, top-level snapshot functions, `fork_drive(..., snapshot=...)`, and named snapshot support on `DriveMount`. (#573)

## 0.1.0 - 2026-11-20

### Features

- Add `vercel-drives`, a Python SDK for Vercel Drives. `vercel.drives` and its
  `vercel.drives.sync` mirror provide `get_drive`, `get_or_create_drive`,
  `fork_drive`, `delete_drive`, and `query_drives`, the `Drive` and `SyncDrive`
  handles, and the `DriveMount` values that `vercel-sandbox` mounts. (#557)

