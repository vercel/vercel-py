# vercel-oidc

Resolves the Vercel OIDC token for outbound calls, combines it into credentials, exchanges it for other audiences, and verifies inbound OIDC tokens.

Lives in [[src/vercel-oidc]] and is exposed as [[src/vercel-oidc/vercel/oidc/__init__.py|vercel.oidc]], with async twins in [[src/vercel-oidc/vercel/oidc/aio.py|vercel.oidc.aio]]. The resolution order shared by every service is summarized in [[runtime#OIDC credentials]].

## Token resolution

Lookup prefers ambient sources and refreshes from the Vercel CLI only in a linked local project.

[[src/vercel-oidc/vercel/oidc/token.py#get_vercel_oidc_token_from_context]] checks the request header, then `VERCEL_OIDC_TOKEN`, then the file named by `VERCEL_OIDC_TOKEN_FILE`. A header token is cached and reused while it is unexpired, so a later call in a different context still finds a token.

[[src/vercel-oidc/vercel/oidc/token.py#get_vercel_oidc_token]] goes further when the ambient token is missing or expired. If a `.vercel` project link exists and the per-project disk cache is stale or empty, it asks `vercel project token` for a fresh token and validates its JWT payload before caching it or exporting it as `VERCEL_OIDC_TOKEN`. Without a project link it fails with an actionable error.

Like the JS SDK, it falls back to the legacy `auth.json` exchange only for file-backed logins with a bearer token, and only when the CLI is missing or exits with a positive nonzero status. DPoP and keyring logins, signal termination, timeouts, other execution errors, and malformed output from a zero exit never trigger fallback.

The file source is re-read shortly before the cached token expires and backs off after a failed read, so a rotating file does not cause a read on every call.

## Credentials

Services that need project scope get a token plus project and team IDs from one function.

[[src/vercel-oidc/vercel/oidc/credentials.py#get_credentials]] takes explicit values first. With an OIDC token, it reads `VERCEL_PROJECT_ID` and `VERCEL_TEAM_ID`, falling back to the token's `project_id` and `owner_id` claims. Without one, missing arguments come from `VERCEL_TOKEN`, `VERCEL_PROJECT_ID`, and `VERCEL_ORG_ID` (preferred over `VERCEL_TEAM_ID`).

## Token exchange

A token is exchanged for one with another audience when a service only accepts tokens issued for itself.

[[src/vercel-oidc/vercel/oidc/exchange.py#exchange_vercel_oidc_token]] posts the token and the audience to [[src/vercel-oidc/vercel/oidc/exchange.py#EXCHANGE_URL]] and returns an [[src/vercel-oidc/vercel/oidc/types.py#ExchangedToken]]. Its expiry is the one the endpoint reports, or else the `exp` claim of the new token, or else unknown. A refusal raises [[src/vercel-oidc/vercel/oidc/token.py#VercelOidcTokenError]] with the HTTP status and the reason the endpoint gave.

Unlike the TypeScript `exchangeVercelOidcToken`, it keeps no cache: every call sends a request, and the caller keeps the result until it expires, as [[vercel-cache#Workload identity]] does. Redirects are not followed, because a redirect would send the token in the request body to another URL.

## Verification

Inbound token verification is deliberately narrow, because the known JWT failures in this space are algorithm or key confusion bugs.

[[src/vercel-oidc/vercel/oidc/verify.py#verify_vercel_oidc_token]] accepts only RS256, pins the issuer to Vercel's OIDC service (including team-scoped issuers), and resolves keys by `kid` from a constant JWKS URL. Claims are checked only after the signature verifies. The JWKS is cached with a rate-limited refetch, so an attacker cycling unknown `kid` values cannot force a fetch per request.

Passing `issuer="passport"` pins the issuer to Vercel Passport instead, for [[vercel-passport]]. The issuer is chosen from a closed set rather than given as a URL, so a caller can never widen verification beyond Vercel's issuers.

It fails closed: if the expected project or environment cannot be resolved from arguments, `VERCEL_PROJECT_ID`, or `VERCEL_TARGET_ENV`/`VERCEL_ENV`, every token is rejected. Verification needs the `verify` extra, and `cryptography` is never imported without it.

[[src/vercel-oidc/vercel/oidc/verify.py#resolve_vercel_oidc_token_identity]] verifies a token and reduces its identity claims to an opaque digest, so callers can key state on an identity that stays stable across token refreshes. It does not authorize; [[vercel-connect]] uses it for cache keys.
