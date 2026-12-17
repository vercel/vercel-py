# vercel-oidc

Resolves the Vercel OIDC token for outbound calls, combines it into credentials, and verifies inbound OIDC tokens.

Lives in [[src/vercel-oidc]] and is exposed as [[src/vercel-oidc/vercel/oidc/__init__.py|vercel.oidc]], with async twins in [[src/vercel-oidc/vercel/oidc/aio.py|vercel.oidc.aio]]. The resolution order shared by every service is summarized in [[runtime#OIDC credentials]].

## Token resolution

Lookup prefers ambient sources and refreshes from the Vercel CLI only in a linked local project.

[[src/vercel-oidc/vercel/oidc/token.py#get_vercel_oidc_token_from_context]] checks the request header, then `VERCEL_OIDC_TOKEN`, then the file named by `VERCEL_OIDC_TOKEN_FILE`. A header token is cached and reused while it is unexpired, so a later call in a different context still finds a token.

When ambient sources are missing or expired, [[src/vercel-oidc/vercel/oidc/token.py#get_vercel_oidc_token]] and [[src/vercel-oidc/vercel/oidc/token.py#get_vercel_oidc_token_async]] require a linked project. [[src/vercel-oidc/vercel/oidc/token.py#_refresh_local]] reuses a valid per-project disk cache or asks an installed [[src/vercel-oidc/vercel/oidc/_cli.py#get_project_token|Vercel CLI]] for a scoped project token. The SDK caches the result and exports it as `VERCEL_OIDC_TOKEN`.

[[src/vercel-oidc/vercel/oidc/_cli.py#_cli_command|CLI lookup]] excludes checkout and package-local binaries from the child’s `PATH`. On Windows the CLI runs from its installation directory so a command shim cannot pick up Node from the checkout.

The CLI owns proof-of-possession and keyring logins. Only a missing CLI or a nonzero exit permits [[src/vercel-oidc/vercel/oidc/utils.py#get_vercel_cli_token|legacy file-backed login]] fallback. Invalid arguments or malformed CLI responses never trigger that exchange.

The file source is re-read shortly before the cached token expires and backs off after a failed read, so a rotating file does not cause a read on every call.

## Credentials

Services that need project scope get a token plus project and team IDs from one function.

[[src/vercel-oidc/vercel/oidc/credentials.py#get_credentials]] takes explicit values first. With an OIDC token, it reads `VERCEL_PROJECT_ID` and `VERCEL_TEAM_ID`, falling back to the token's `project_id` and `owner_id` claims. Without one, missing arguments come from `VERCEL_TOKEN`, `VERCEL_PROJECT_ID`, and `VERCEL_ORG_ID` (preferred over `VERCEL_TEAM_ID`).

## Verification

Inbound token verification is deliberately narrow, because the known JWT failures in this space are algorithm or key confusion bugs.

[[src/vercel-oidc/vercel/oidc/verify.py#verify_vercel_oidc_token]] accepts only RS256, pins the issuer to Vercel's OIDC service (including team-scoped issuers), and resolves keys by `kid` from a constant JWKS URL. Claims are checked only after the signature verifies. The JWKS is cached with a rate-limited refetch, so an attacker cycling unknown `kid` values cannot force a fetch per request.

Passing `issuer="passport"` pins the issuer to Vercel Passport instead, for [[vercel-passport]]. The issuer is chosen from a closed set rather than given as a URL, so a caller can never widen verification beyond Vercel's issuers.

It fails closed: if the expected project or environment cannot be resolved from arguments, `VERCEL_PROJECT_ID`, or `VERCEL_TARGET_ENV`/`VERCEL_ENV`, every token is rejected. Verification needs the `verify` extra, and `cryptography` is never imported without it.

[[src/vercel-oidc/vercel/oidc/verify.py#resolve_vercel_oidc_token_identity]] verifies a token and reduces its identity claims to an opaque digest, so callers can key state on an identity that stays stable across token refreshes. It does not authorize; [[vercel-connect]] uses it for cache keys.
