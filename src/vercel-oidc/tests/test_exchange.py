"""Exchange of a Vercel OIDC token for one with another audience."""

from __future__ import annotations

import base64
import json
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import anyio
import httpx2 as httpx
import pytest

from vendor.respx import MockRouter
from vercel.oidc import ExchangedToken, VercelOidcTokenError, exchange_vercel_oidc_token
from vercel.oidc.aio import exchange_vercel_oidc_token as exchange_vercel_oidc_token_async

EXCHANGE_URL = "https://oidc.vercel.com/~token"
AUDIENCE = "https://api.example.com"
# The expiry the endpoint reports, and a different one in the token itself.
REPORTED = datetime(2030, 1, 1, tzinfo=UTC)
CLAIMED = datetime(2031, 1, 1, tzinfo=UTC)
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
END_OF_9999 = datetime(9999, 12, 31, 23, 59, 59, tzinfo=UTC)

Exchange = Callable[..., Awaitable[ExchangedToken]]


def _jwt(payload: object) -> str:
    encoded = base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip("=")
    return f"header.{encoded}.signature"


def _seconds(time: datetime) -> int:
    return int(time.timestamp())


@pytest.fixture(params=["sync", "async"])
def exchange(request: pytest.FixtureRequest) -> Exchange:
    """The sync and the async function behind one coroutine, so every test covers both."""

    async def call(token: str, **options: Any) -> ExchangedToken:
        if request.param == "sync":
            return exchange_vercel_oidc_token(token, **options)
        return await exchange_vercel_oidc_token_async(token, **options)

    return call


async def test_sends_the_token_and_the_audience(exchange: Exchange, respx_mock: MockRouter) -> None:
    original = _jwt({"exp": _seconds(CLAIMED)})
    route = respx_mock.post(EXCHANGE_URL).mock(
        return_value=httpx.Response(200, json={"token": "exchanged", "expiry": _seconds(REPORTED)})
    )

    result = await exchange(original, audience=AUDIENCE)

    assert result == ExchangedToken(token="exchanged", expires_at=REPORTED)
    assert route.call_count == 1
    request = route.calls.last.request
    assert request.headers["content-type"] == "application/json"
    assert request.headers["accept"] == "application/json"
    assert json.loads(request.content) == {"token": original, "aud": AUDIENCE}


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        pytest.param(
            {"token": _jwt({"exp": _seconds(CLAIMED)}), "expiry": _seconds(REPORTED)},
            REPORTED,
            id="reported",
        ),
        pytest.param({"token": "opaque", "expiry": _seconds(REPORTED)}, REPORTED, id="opaque"),
        pytest.param(
            {"token": "opaque", "expiry": _seconds(REPORTED) + 0.9}, REPORTED, id="fraction"
        ),
        pytest.param({"token": "opaque", "expiry": -1}, EPOCH, id="past"),
        pytest.param({"token": "opaque", "expiry": 10**30}, END_OF_9999, id="far-future"),
        pytest.param({"token": _jwt({"exp": _seconds(CLAIMED)})}, CLAIMED, id="claimed"),
        pytest.param(
            {"token": _jwt({"exp": _seconds(CLAIMED)}), "expiry": None}, CLAIMED, id="null"
        ),
        pytest.param(
            {"token": _jwt({"exp": _seconds(CLAIMED)}), "expiry": "soon"}, CLAIMED, id="text"
        ),
        pytest.param(
            {"token": _jwt({"exp": _seconds(CLAIMED)}), "expiry": True}, CLAIMED, id="boolean"
        ),
        pytest.param(
            {"token": _jwt({"exp": _seconds(CLAIMED)}), "expiry": float("inf")},
            CLAIMED,
            id="infinite",
        ),
        pytest.param({"token": "opaque"}, None, id="unknown-opaque"),
        pytest.param({"token": _jwt({})}, None, id="unknown-no-exp"),
        pytest.param({"token": _jwt({"exp": "later"})}, None, id="unknown-text-exp"),
        pytest.param({"token": _jwt(["exp"])}, None, id="unknown-payload-list"),
        pytest.param({"token": "header.!.signature"}, None, id="unknown-payload-garbage"),
    ],
)
async def test_finds_the_expiry(
    exchange: Exchange, respx_mock: MockRouter, body: dict[str, Any], expected: datetime | None
) -> None:
    # The body is encoded here because `httpx` refuses to encode an infinite
    # number. `json.dumps` writes it as `Infinity`, which `json.loads` accepts.
    content = json.dumps(body).encode()
    respx_mock.post(EXCHANGE_URL).mock(return_value=httpx.Response(200, content=content))

    result = await exchange("original", audience=AUDIENCE)

    assert result.expires_at == expected


@pytest.mark.parametrize(
    ("status_code", "content", "message"),
    [
        pytest.param(
            400,
            b'{"error":"the audience is reserved"}',
            "Failed to exchange OIDC token: HTTP 400: the audience is reserved",
            id="reason",
        ),
        pytest.param(
            401, b'{"error":""}', "Failed to exchange OIDC token: HTTP 401", id="empty-reason"
        ),
        pytest.param(
            403,
            b'{"error":{"code":"forbidden"}}',
            "Failed to exchange OIDC token: HTTP 403",
            id="reason-object",
        ),
        pytest.param(
            502, b"<html>Bad Gateway</html>", "Failed to exchange OIDC token: HTTP 502", id="html"
        ),
        pytest.param(503, b"", "Failed to exchange OIDC token: HTTP 503", id="no-body"),
    ],
)
async def test_reports_a_refusal(
    exchange: Exchange, respx_mock: MockRouter, status_code: int, content: bytes, message: str
) -> None:
    respx_mock.post(EXCHANGE_URL).mock(return_value=httpx.Response(status_code, content=content))

    with pytest.raises(VercelOidcTokenError) as raised:
        await exchange("original", audience=AUDIENCE)

    assert str(raised.value) == message


@pytest.mark.parametrize(
    ("content", "message"),
    [
        pytest.param(b"exchanged", "the response is not valid JSON", id="not-json"),
        pytest.param(b"", "the response is not valid JSON", id="no-body"),
        pytest.param(b'"exchanged"', "the response has no token", id="not-an-object"),
        pytest.param(b'{"expiry":1}', "the response has no token", id="token-missing"),
        pytest.param(b'{"token":""}', "the response has no token", id="token-empty"),
        pytest.param(b'{"token":null}', "the response has no token", id="token-null"),
        pytest.param(b'{"token":1}', "the response has no token", id="token-not-text"),
    ],
)
async def test_rejects_a_response_without_a_token(
    exchange: Exchange, respx_mock: MockRouter, content: bytes, message: str
) -> None:
    respx_mock.post(EXCHANGE_URL).mock(return_value=httpx.Response(200, content=content))

    with pytest.raises(VercelOidcTokenError) as raised:
        await exchange("original", audience=AUDIENCE)

    assert str(raised.value) == f"Failed to exchange OIDC token: {message}"


async def test_requires_a_token_and_an_audience(exchange: Exchange, respx_mock: MockRouter) -> None:
    with pytest.raises(ValueError, match="token must not be empty"):
        await exchange("", audience=AUDIENCE)
    with pytest.raises(ValueError, match="audience must not be empty"):
        await exchange("original", audience="")

    assert respx_mock.calls.call_count == 0


async def test_does_not_follow_redirects(exchange: Exchange, respx_mock: MockRouter) -> None:
    """A redirect would send the token in the request body to another URL."""
    route = respx_mock.post(EXCHANGE_URL).mock(
        return_value=httpx.Response(307, headers={"location": "https://elsewhere.example/~token"})
    )

    # A request to the other URL is not mocked, so sending one would fail the test.
    with pytest.raises(VercelOidcTokenError) as raised:
        await exchange("original", audience=AUDIENCE)

    assert str(raised.value) == "Failed to exchange OIDC token: HTTP 307"
    assert route.call_count == 1


async def test_reads_a_limited_response(exchange: Exchange, respx_mock: MockRouter) -> None:
    respx_mock.post(EXCHANGE_URL).mock(
        return_value=httpx.Response(200, json={"token": "a" * 64 * 1024})
    )

    with pytest.raises(VercelOidcTokenError, match="the response is not valid JSON"):
        await exchange("original", audience=AUDIENCE)


async def test_reports_a_failed_request(exchange: Exchange, respx_mock: MockRouter) -> None:
    original = _jwt({"exp": _seconds(CLAIMED)})
    failure = httpx.ConnectError("connection refused")
    respx_mock.post(EXCHANGE_URL).mock(side_effect=failure)

    with pytest.raises(VercelOidcTokenError) as raised:
        await exchange(original, audience=AUDIENCE)

    assert str(raised.value) == "Failed to exchange OIDC token: connection refused"
    assert raised.value.cause is failure
    assert raised.value.__cause__ is failure
    assert original not in str(raised.value)


async def test_reports_a_timeout(exchange: Exchange, respx_mock: MockRouter) -> None:
    failure = httpx.ReadTimeout("")
    route = respx_mock.post(EXCHANGE_URL).mock(side_effect=failure)

    with pytest.raises(VercelOidcTokenError) as raised:
        await exchange("original", audience=AUDIENCE, timeout=timedelta(seconds=3))

    assert str(raised.value) == "Failed to exchange OIDC token: the request timed out"
    assert raised.value.cause is failure
    assert route.calls.last.request.extensions["timeout"] == {
        "connect": 3.0,
        "read": 3.0,
        "write": 3.0,
        "pool": 3.0,
    }


async def test_waits_ten_seconds_by_default(exchange: Exchange, respx_mock: MockRouter) -> None:
    route = respx_mock.post(EXCHANGE_URL).mock(
        return_value=httpx.Response(200, json={"token": "exchanged"})
    )

    await exchange("original", audience=AUDIENCE)

    assert set(route.calls.last.request.extensions["timeout"].values()) == {10.0}


async def test_async_exchange_stops_when_cancelled(respx_mock: MockRouter) -> None:
    async def never_answers(request: httpx.Request) -> httpx.Response:
        await anyio.sleep_forever()
        raise AssertionError("unreachable")

    respx_mock.post(EXCHANGE_URL).mock(side_effect=never_answers)

    # The cancellation reaches the caller as it is, not as a failed exchange.
    with pytest.raises(TimeoutError):
        with anyio.fail_after(0.05):
            await exchange_vercel_oidc_token_async("original", audience=AUDIENCE)


def test_result_hides_the_token_from_repr() -> None:
    result = ExchangedToken(token="exchanged", expires_at=REPORTED)

    assert "exchanged" not in repr(result)
    assert "expires_at" in repr(result)
