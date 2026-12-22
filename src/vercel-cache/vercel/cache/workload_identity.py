"""Authentication of Runtime Cache requests as the running workload.

Runtime Cache accepts the Vercel OIDC token of a workload as the credential of
a request. The token has to be the one the workload was issued: Runtime Cache
rejects a token that was exchanged for another audience. So the token is sent
as it is, as ``Authorization: Bearer <token>``.

The clients authenticate this way where the environment configures an
endpoint but no request headers, which would say how to authenticate instead.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, Generator
from urllib.parse import urlsplit

import httpx2 as httpx

from vercel.oidc import VercelOidcTokenError, get_vercel_oidc_token, get_vercel_oidc_token_sync
from vercel.oidc.aio import get_vercel_oidc_token as get_vercel_oidc_token_async

from .cache_build import RuntimeCacheError


def has_workload_token() -> bool:
    """Report whether the workload has a Vercel OIDC token to authenticate with.

    This looks at the request header, ``VERCEL_OIDC_TOKEN`` and the token file,
    and sends no request.
    """
    try:
        get_vercel_oidc_token_sync()
    except VercelOidcTokenError:
        return False
    return True


def accepts_workload_token(endpoint: str) -> bool:
    """Report whether the token of the workload may be sent to ``endpoint``.

    The token is valid for other Vercel services too, and the endpoint comes
    from the environment, so a mistake there must not send the token
    unencrypted. Only an ``https`` endpoint receives it.
    """
    return urlsplit(endpoint).scheme.lower() == "https"


class WorkloadAuth(httpx.Auth):
    """Authenticates requests as the running workload.

    It looks the Vercel OIDC token of the workload up for every request,
    because the platform replaces the token as it nears its expiry. It keeps
    nothing, so one instance serves every client, thread and event loop.
    """

    def sync_auth_flow(
        self, request: httpx.Request
    ) -> Generator[httpx.Request, httpx.Response, None]:
        try:
            token = get_vercel_oidc_token()
        except VercelOidcTokenError as exc:
            raise _authentication_failed(exc) from exc
        request.headers["Authorization"] = f"Bearer {token}"
        yield request

    async def async_auth_flow(
        self, request: httpx.Request
    ) -> AsyncGenerator[httpx.Request, httpx.Response]:
        try:
            token = await get_vercel_oidc_token_async()
        except VercelOidcTokenError as exc:
            raise _authentication_failed(exc) from exc
        request.headers["Authorization"] = f"Bearer {token}"
        yield request


def _authentication_failed(reason: VercelOidcTokenError) -> RuntimeCacheError:
    return RuntimeCacheError(f"Runtime Cache authentication failed: {reason}")


__all__ = ["WorkloadAuth", "accepts_workload_token", "has_workload_token"]
