# Changelog

## 0.13.1 - 2026-12-22

### Bug Fixes

- Refresh local OIDC tokens through `vercel project token` so DPoP and keyring logins work without an `auth.json` bearer token. (#611)

## 0.13.0 - 2026-12-07

### Features

- Accept `VERCEL_ORG_ID` before `VERCEL_TEAM_ID` when resolving environment-token credentials. (#578)

## 0.12.0 - 2026-11-12

### Breaking Changes

- Require Python 3.11 or newer and add Python 3.15 support; Python 3.10 is no longer supported. (#518)

## 0.11.0 - 2026-10-30

### Features

- Add an `issuer` option to `verify_vercel_oidc_token` that accepts Vercel Passport tokens with `issuer="passport"`. (#484)

  The issuer is chosen from a closed set rather than given as a URL, so verification still cannot be widened beyond Vercel's own issuers. The default, `"oidc"`, keeps the existing behavior.

## 0.10.0 - 2026-10-06

### Features

- Support the file named by `VERCEL_OIDC_TOKEN_FILE` as an OIDC fallback with expiration-aware caching and automatic rereads for rotated tokens. (#437)

### Bug Fixes

- Use a shared AnyIO dependency (>=4.11,<5) so application callbacks and SDK code share cancellation scopes and exception types. (#436)

## 0.9.0 - 2026-09-14

### Features

- Replace the unmaintained `httpx` dependency with its maintained `httpx2` successor. (#356)

## 0.8.1 - 2026-09-01

- Update dependencies.

## 0.8.0 - 2026-08-07

### Features

- Add OIDC token signature verification. `vercel.oidc.verify_vercel_oidc_token` and its async twin `vercel.oidc.aio.verify_vercel_oidc_token` verify a Vercel OIDC token against the JWKS at `oidc.vercel.com`, pinning the issuer, requiring RS256, and checking the project, environment, owner, and audience claims. `vercel.oidc.extract_bearer_token` reads the credential out of request headers. Verification fails closed: when the expected project or environment cannot be resolved from the arguments or the environment, every token is rejected. (#205)
- Claims are compared for equality only. There is no project wildcard: `"*"` is an ordinary string, so a token cannot widen its own scope to every project in a team. (#205)
- The issuer is pinned to Vercel's OIDC service and is not configurable. Both the root issuer `https://oidc.vercel.com` and the team-scoped `https://oidc.vercel.com/<team>` are accepted, since Vercel mints both and one global key signs them; the JWKS URL is a constant, so a token can never influence where signing keys come from. (#205)
- `vercel.oidc.resolve_vercel_oidc_token_identity`, and its async twin, return an opaque, stable identity for a token. A token is a signature over an identity plus an expiry, so one identity is issued many tokens over time; this is what to key identity-scoped client state on. The signature, issuer and expiry are verified before anything is read, but no claim is checked and none is returned, so it is not an authorization check. (#205)
- This requires the new `verify` extra, which pulls in `pyjwt[crypto]`: (#205)
- pip install "vercel-oidc[verify]" (#205)
- The extra keeps `cryptography` off installs that do not verify tokens. (#205)

### Bug Fixes

- Record JWKS refetch outcomes before allowing another caller to fetch, avoiding duplicate requests under concurrency. (#242)

## 0.7.1 - 2026-07-16

- No changes.

## 0.7.0 - 2026-07-13

### Features

- Prepare `vercel-oidc` for independent workspace releases with dynamic dependency metadata and the shared release build hook. (#172)

### Bug Fixes

- Remember the freshest live request OIDC token process-wide so background SDK work can authenticate outside the originating request context. (#172)
