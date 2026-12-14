# OIDC

`vercel.oidc` retrieves and decodes Vercel OIDC tokens.

## Async Token Lookup

```python
from vercel.oidc import decode_oidc_payload
from vercel.headers import set_headers
from vercel.oidc.aio import get_vercel_oidc_token


async def main() -> None:
    token = await get_vercel_oidc_token()
    payload = decode_oidc_payload(token)
    project_id = payload.get("project_id")
```

Token lookup prefers the `x-vercel-oidc-token` request header registered with
`vercel.headers.set_headers()`, then `VERCEL_OIDC_TOKEN`. The compatibility
alias `vercel.oidc.set_headers()` updates the same header context. In local development,
you can load a short-lived token dynamically:

```bash
VERCEL_OIDC_TOKEN=$(vc project token some-project) some-command
```

Use `vercel.oidc.get_vercel_oidc_token()` for synchronous code.

## Token Exchange

The audience of the token, its `aud` claim, is `https://vercel.com/<team>`. When
a service expects a different audience, exchange the token for one that has it:

```python
from vercel.oidc import exchange_vercel_oidc_token, get_vercel_oidc_token

exchanged = exchange_vercel_oidc_token(
    get_vercel_oidc_token(),
    audience="https://api.example.com",
)
headers = {"Authorization": f"Bearer {exchanged.token}"}
```

The new token identifies the same workload. Its issuer is always
`https://oidc.vercel.com/<team>`, even when the project uses the global issuer.

`exchange_vercel_oidc_token()` sends a request to Vercel on every call. Keep the
result and use it until `exchanged.expires_at`, then exchange the current token
again. `vercel.oidc.aio.exchange_vercel_oidc_token()` is the async twin. Both are
the Python counterpart of `exchangeVercelOidcToken` in `@vercel/oidc`.

## Verification

Requires the `verify` extra, which adds `pyjwt[crypto]`:

```bash
pip install "vercel-oidc[verify]"
```

```python
from vercel.oidc import extract_bearer_token, verify_vercel_oidc_token

claims = verify_vercel_oidc_token(extract_bearer_token(request.headers))
```

Verification allows only RS256, resolves the signing key by `kid` from Vercel's
JWKS, and pins the issuer to Vercel's OIDC service, which mints both
`https://oidc.vercel.com` and the team-scoped `https://oidc.vercel.com/<team>`.
It **fails closed**: when the expected project or environment cannot be resolved
from the arguments, `VERCEL_PROJECT_ID`, or `VERCEL_TARGET_ENV`/`VERCEL_ENV`,
every token is rejected. `vercel.oidc.aio.verify_vercel_oidc_token()` is the
async twin.

## Token Identity

A token is a signature over an identity plus an expiry, so one identity is issued
many tokens over time. To key client-side state on the identity rather than on
the token, use:

```python
from vercel.oidc import resolve_vercel_oidc_token_identity

identity = resolve_vercel_oidc_token_identity(token)  # stable across a refresh
```

The token is verified first — signature, issuer and expiry — and only then are its
identity claims reduced to an opaque digest that carries no credential and is safe
to log.

What it does **not** do is authorize: it returns no claims and does not check the
project, environment, owner or audience. Use `verify_vercel_oidc_token()` for that.
