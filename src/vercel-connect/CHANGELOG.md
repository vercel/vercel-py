# Changelog

## 0.3.6 - 2026-12-22

- Update dependencies.

## 0.3.5 - 2026-12-16

- Update dependencies.

## 0.3.4 - 2026-12-11

- Update dependencies.

## 0.3.3 - 2026-12-07

- Update dependencies.

## 0.3.2 - 2026-11-20

- Update dependencies.

## 0.3.1 - 2026-11-18

- Update dependencies.

## 0.3.0 - 2026-11-12

### Breaking Changes

- Require Python 3.11 or newer and add Python 3.15 support; Python 3.10 is no longer supported. (#518)

## 0.2.3 - 2026-10-30

- Update dependencies.

## 0.2.2 - 2026-10-15

- Update dependencies.

## 0.2.1 - 2026-10-06

- Update dependencies.

## 0.2.0 - 2026-09-14

### Features

- Replace the unmaintained `httpx` dependency with its maintained `httpx2` successor. (#356)

### Internal

- Require `vercel-internal-core>=0.2.0,<0.3.0` for the coordinated `httpx2` release.

## 0.1.1 - 2026-09-01

- Update dependencies.

## 0.1.0 - 2026-08-07

### Features

- Add `vercel.connect`, a Python SDK for Vercel Connect: short-lived third-party credentials brokered through the deployment's Vercel OIDC identity, with token caching, authorization flows, connector metadata, and inbound trigger verification. (#205)
