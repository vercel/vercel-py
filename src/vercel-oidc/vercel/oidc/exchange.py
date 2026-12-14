"""Exchange of a Vercel OIDC token for one with another audience.

The token `get_vercel_oidc_token` returns has the audience
``https://vercel.com/<team>``. A service that only accepts tokens issued for
itself expects its own audience instead. The exchange endpoint takes the token
and the audience, and issues a new token for the same workload with that
audience.
"""

from __future__ import annotations

import json
import math
from datetime import UTC, datetime, timedelta

import httpx2 as httpx

from .token import VercelOidcTokenError
from .types import ExchangedToken
from .utils import get_token_payload

EXCHANGE_URL = "https://oidc.vercel.com/~token"
DEFAULT_EXCHANGE_TIMEOUT = timedelta(seconds=10)

_HEADERS = {"accept": "application/json"}
# How much of a response is read. A token takes far less than this.
_MAX_RESPONSE_SIZE = 64 * 1024
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
# The last second of the year 9999, which is the latest time a datetime holds.
_MAX_TIMESTAMP = 253402300799


def exchange_vercel_oidc_token(
    token: str,
    *,
    audience: str,
    timeout: timedelta = DEFAULT_EXCHANGE_TIMEOUT,
) -> ExchangedToken:
    """Exchange a Vercel OIDC token for one with another audience.

    This is the Python counterpart of ``exchangeVercelOidcToken`` in the
    JavaScript ``@vercel/oidc`` package. The new token identifies the same
    workload, and its issuer is ``https://oidc.vercel.com/<team>`` whatever the
    issuer of the original token.

    Every call sends a request, so keep the result and use it until
    ``expires_at``. After that, exchange the token `get_vercel_oidc_token`
    returns at that time.

    Args:
        token: The Vercel OIDC token to exchange.
        audience: The audience to issue the new token for.
        timeout: How long to wait for the connection, and for each part of
            the response.

    Returns:
        The new token and the time it expires.

    Raises:
        ValueError: If the token or the audience is empty.
        VercelOidcTokenError: If the request fails, the endpoint refuses the
            exchange, or its response has no token.
    """
    body = _request_body(token, audience)
    data = bytearray()
    try:
        # Redirects are not followed. Following one would send the token, which
        # is in the request body, to a URL other than the exchange endpoint.
        with (
            httpx.Client(timeout=_httpx_timeout(timeout), follow_redirects=False) as client,
            client.stream("POST", EXCHANGE_URL, json=body, headers=_HEADERS) as response,
        ):
            status_code = response.status_code
            for chunk in response.iter_bytes():
                data += chunk
                if len(data) >= _MAX_RESPONSE_SIZE:
                    break
    except httpx.HTTPError as exc:
        raise _request_error(exc) from exc
    return _exchanged_token(status_code, bytes(data[:_MAX_RESPONSE_SIZE]))


async def exchange_vercel_oidc_token_async(
    token: str,
    *,
    audience: str,
    timeout: timedelta = DEFAULT_EXCHANGE_TIMEOUT,
) -> ExchangedToken:
    """Exchange a Vercel OIDC token for one with another audience.

    See `exchange_vercel_oidc_token`.

    Args:
        token: The Vercel OIDC token to exchange.
        audience: The audience to issue the new token for.
        timeout: How long to wait for the connection, and for each part of
            the response.

    Returns:
        The new token and the time it expires.

    Raises:
        ValueError: If the token or the audience is empty.
        VercelOidcTokenError: If the request fails, the endpoint refuses the
            exchange, or its response has no token.
    """
    body = _request_body(token, audience)
    data = bytearray()
    try:
        # Redirects are not followed; see the sync twin.
        async with (
            httpx.AsyncClient(timeout=_httpx_timeout(timeout), follow_redirects=False) as client,
            client.stream("POST", EXCHANGE_URL, json=body, headers=_HEADERS) as response,
        ):
            status_code = response.status_code
            async for chunk in response.aiter_bytes():
                data += chunk
                if len(data) >= _MAX_RESPONSE_SIZE:
                    break
    except httpx.HTTPError as exc:
        raise _request_error(exc) from exc
    return _exchanged_token(status_code, bytes(data[:_MAX_RESPONSE_SIZE]))


def _request_body(token: str, audience: str) -> dict[str, str]:
    if not token:
        raise ValueError("token must not be empty")
    if not audience:
        raise ValueError("audience must not be empty")
    return {"token": token, "aud": audience}


def _httpx_timeout(timeout: timedelta) -> httpx.Timeout:
    return httpx.Timeout(timeout.total_seconds())


def _request_error(exc: httpx.HTTPError) -> VercelOidcTokenError:
    if isinstance(exc, httpx.TimeoutException):
        # The message of a timeout is often empty, so this one says what happened.
        error = VercelOidcTokenError("Failed to exchange OIDC token: the request timed out")
        error.cause = exc
        return error
    return VercelOidcTokenError("Failed to exchange OIDC token", exc)


def _exchanged_token(status_code: int, body: bytes) -> ExchangedToken:
    if not 200 <= status_code < 300:
        raise VercelOidcTokenError(
            f"Failed to exchange OIDC token: HTTP {status_code}{_refusal_reason(body)}"
        )
    try:
        data = json.loads(body)
    except (ValueError, RecursionError) as exc:
        raise VercelOidcTokenError(
            "Failed to exchange OIDC token: the response is not valid JSON"
        ) from exc
    token = data.get("token") if isinstance(data, dict) else None
    if not isinstance(token, str) or not token:
        raise VercelOidcTokenError("Failed to exchange OIDC token: the response has no token")
    return ExchangedToken(token=token, expires_at=_expires_at(data.get("expiry"), token))


def _refusal_reason(body: bytes) -> str:
    """Return the reason the endpoint gave for a refusal, ready to append to a message.

    The body of a refusal is a JSON object whose ``error`` field holds the
    reason. Any other body, such as the HTML page of a gateway, is left out.
    """
    try:
        data = json.loads(body)
    except (ValueError, RecursionError):
        return ""
    reason = data.get("error") if isinstance(data, dict) else None
    return f": {reason}" if isinstance(reason, str) and reason else ""


def _expires_at(reported: object, token: str) -> datetime | None:
    """Return the expiry the endpoint reported, or else the one in the token itself."""
    expires_at = _from_timestamp(reported)
    if expires_at is not None:
        return expires_at
    try:
        payload = get_token_payload(token)
    except (ValueError, RecursionError):
        return None
    return _from_timestamp(payload.get("exp")) if isinstance(payload, dict) else None


def _from_timestamp(seconds: object) -> datetime | None:
    """Convert a number of seconds since 1970 to a time in the years 1970 to 9999.

    Only a finite number is a time. ``True`` and ``False`` are ruled out by
    name, because Python counts them as the numbers 1 and 0.
    """
    if isinstance(seconds, bool) or not isinstance(seconds, (int, float)):
        return None
    if isinstance(seconds, float) and not math.isfinite(seconds):
        return None
    # The fraction of a second is dropped.
    return _EPOCH + timedelta(seconds=int(min(max(seconds, 0), _MAX_TIMESTAMP)))


__all__ = [
    "DEFAULT_EXCHANGE_TIMEOUT",
    "EXCHANGE_URL",
    "exchange_vercel_oidc_token",
    "exchange_vercel_oidc_token_async",
]
