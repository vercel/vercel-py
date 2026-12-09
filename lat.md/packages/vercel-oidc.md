# vercel-oidc

Resolves the Vercel OIDC token for outbound calls, combines it into credentials, and verifies inbound OIDC tokens.

Lives in [[src/vercel-oidc]] and is exposed as [[src/vercel-oidc/vercel/oidc/__init__.py|vercel.oidc]], with async twins in [[src/vercel-oidc/vercel/oidc/aio.py|vercel.oidc.aio]]. The default resolution order is summarized in [[runtime#OIDC credentials]].

## Token resolution

Lookup honors request headers first and re-reads the configured token file without caching it. CLI refresh is available only in a linked local project.

[[src/vercel-oidc/vercel/oidc/token.py#get_vercel_oidc_token_from_context]] checks the request header, then the file named by `VERCEL_OIDC_TOKEN_FILE`, then `VERCEL_OIDC_TOKEN`. This getter returns the selected token without checking its expiry or retaining request headers after the request. An unreadable or empty configured file does not fall back to the environment token.

[[src/vercel-oidc/vercel/oidc/token.py#get_vercel_oidc_token]] goes further when the selected token is missing or expired. A mounted token is usable until its actual expiry; headers and environment tokens have a 15-minute refresh buffer. If a `.vercel` project link exists, it exchanges the CLI's login token for a fresh OIDC token, caches it on disk per project, and exports it as `VERCEL_OIDC_TOKEN`. Without a project link it fails with an actionable error instead of guessing.

## Credentials

Services that need project scope get a token plus project and team IDs from one function.

[[src/vercel-oidc/vercel/oidc/credentials.py#get_credentials]] takes explicit values first. With an OIDC token, it reads `VERCEL_PROJECT_ID` and `VERCEL_TEAM_ID`, falling back to the token's `project_id` and `owner_id` claims. Without one, missing arguments come from `VERCEL_TOKEN`, `VERCEL_PROJECT_ID`, and `VERCEL_ORG_ID` (preferred over `VERCEL_TEAM_ID`).

## Verification

Inbound token verification is deliberately narrow, because the known JWT failures in this space are algorithm or key confusion bugs.

[[src/vercel-oidc/vercel/oidc/verify.py#verify_vercel_oidc_token]] accepts only RS256, pins the issuer to Vercel's OIDC service (including team-scoped issuers), and resolves keys by `kid` from a constant JWKS URL. Claims are checked only after the signature verifies. The JWKS is cached with a rate-limited refetch, so an attacker cycling unknown `kid` values cannot force a fetch per request.

Passing `issuer="passport"` pins the issuer to Vercel Passport instead, for [[vercel-passport]]. The issuer is chosen from a closed set rather than given as a URL, so a caller can never widen verification beyond Vercel's issuers.

It fails closed: if the expected project or environment cannot be resolved from arguments, `VERCEL_PROJECT_ID`, or `VERCEL_TARGET_ENV`/`VERCEL_ENV`, every token is rejected. Verification needs the `verify` extra, and `cryptography` is never imported without it.

[[src/vercel-oidc/vercel/oidc/verify.py#resolve_vercel_oidc_token_identity]] verifies a token and reduces its identity claims to an opaque digest, so callers can key state on an identity that stays stable across token refreshes. It does not authorize; [[vercel-connect]] uses it for cache keys.
