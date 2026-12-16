# Changelog

## 0.2.1 - 2026-12-16

### Bug Fixes

- Match hostnames case-insensitively and return lowercase host string captures across supported Starlette versions. (#606)

## 0.2.0 - 2026-11-12

### Breaking Changes

- Require Python 3.11 or newer and add Python 3.15 support; Python 3.10 is no longer supported. (#518)

## 0.1.1 - 2026-10-15

### Documentation

- Replace the README's session-cookie example, which forwarded an unverified cookie as the user identity, with a safe `ContinueResponse` example. (#454)

## 0.1.0 - 2026-10-07

### Features

- Add `vercel.proxy`, a routing API for Vercel Python middleware. (#414)

