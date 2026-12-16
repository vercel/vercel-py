"""Runtime Cache authentication with the Vercel OIDC token of the workload."""

from __future__ import annotations

import asyncio
import base64
import json
import os
import threading
import time
from collections.abc import Awaitable, Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import anyio
import httpx2 as httpx
import pytest
import time_machine

import vercel.cache.runtime_cache as runtime_cache
import vercel.oidc.token as oidc_token
from vendor.respx import MockRouter, Route
from vercel.cache import AsyncRuntimeCache, RuntimeCache, RuntimeCacheError
from vercel.cache.workload_identity import (
    AUDIENCE,
    EXCHANGE_TIMEOUT,
    EXPIRY_MARGIN,
    WorkloadAuth,
    _Exchange,
    _reuse_until,
)
from vercel.headers import set_headers
from vercel.oidc import VercelOidcTokenError

ENDPOINT = "https://cache.test/v1/suspense-cache"
EXCHANGE_URL = "https://oidc.vercel.com/~token"
NOW = datetime(2030, 1, 1, tzinfo=UTC)
ENTRY = {"value": 1}

Read = Callable[[], Awaitable[object]]


def workload_token(expires_at: datetime | None = None) -> str:
    """Return a token shaped like the one of a workload. Nothing here verifies it."""
    if expires_at is None:
        expires_at = datetime.now(UTC) + timedelta(hours=1)
    payload = {"sub": "workload", "exp": int(expires_at.timestamp())}
    encoded = base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip("=")
    return f"header.{encoded}.signature"


def exchanged(token: str = "exchanged", expires_at: datetime | None = None) -> httpx.Response:
    """Return the answer of the exchange endpoint that grants ``token``."""
    if expires_at is None:
        expires_at = datetime.now(UTC) + timedelta(hours=1)
    return httpx.Response(200, json={"token": token, "expiry": int(expires_at.timestamp())})


def mock_exchange(respx_mock: MockRouter, *answers: object) -> Route:
    """Answer the token exchanges in turn. An exchange beyond the last answer fails."""
    return respx_mock.post(EXCHANGE_URL).mock(side_effect=list(answers))


def mock_cache(respx_mock: MockRouter) -> Route:
    """Accept every request to Runtime Cache, and answer a read with `ENTRY`."""
    return respx_mock.route(host="cache.test").mock(return_value=httpx.Response(200, json=ENTRY))


def exchanged_tokens(exchange: Route) -> list[str]:
    """Return the token that each exchange request handed in."""
    return [json.loads(call.request.content)["token"] for call in exchange.calls]


def authorizations(entries: Route) -> list[str | None]:
    """Return the credential of each request that Runtime Cache received."""
    return [call.request.headers.get("authorization") for call in entries.calls]


def _same_key(key: str) -> str:
    return key


def _no_project() -> None:
    raise RuntimeError("not linked to a project")


@pytest.fixture(autouse=True)
def workload(monkeypatch: pytest.MonkeyPatch, mock_env_clear: None) -> None:
    """The environment of a workload: an endpoint, a token, and no request headers."""
    monkeypatch.setenv("RUNTIME_CACHE_ENDPOINT", ENDPOINT)
    monkeypatch.delenv("RUNTIME_CACHE_HEADERS", raising=False)
    monkeypatch.delenv("RUNTIME_CACHE_DISABLE_BUILD_CACHE", raising=False)
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", workload_token())
    # The clients and their credential live as long as the process, so every
    # test starts without them.
    monkeypatch.setattr(runtime_cache, "_build_cache_instance", None)
    monkeypatch.setattr(runtime_cache, "_async_build_cache_instance", None)
    monkeypatch.setattr(runtime_cache, "_workload_auth", WorkloadAuth())
    # Without a usable token, the lookup would turn to the Vercel CLI login of
    # the machine that runs the tests.
    monkeypatch.setattr(oidc_token, "find_project_info", _no_project)
    oidc_token._clear_cached_oidc_token()


@pytest.fixture(params=["lenient", "strict", "async"])
def read(request: pytest.FixtureRequest) -> Read:
    """One read through each kind of client, behind one coroutine, so a test covers them all."""

    async def call() -> object:
        if request.param == "async":
            return await AsyncRuntimeCache(key_hash_function=_same_key).get("key")
        strict = request.param == "strict"
        return RuntimeCache(key_hash_function=_same_key, strict=strict).get("key")

    return call


def test_authenticates_every_operation(respx_mock: MockRouter) -> None:
    exchange = mock_exchange(respx_mock, exchanged())
    entries = mock_cache(respx_mock)
    cache = RuntimeCache(key_hash_function=_same_key, strict=True)

    cache.set("key", ENTRY, {"ttl": 60, "tags": ["tag"]})
    assert cache.get("key") == ENTRY
    assert "key" in cache
    cache.delete("key")
    cache.expire_tag("tag")

    assert exchanged_tokens(exchange) == [os.environ["VERCEL_OIDC_TOKEN"]]
    assert json.loads(exchange.calls.last.request.content)["aud"] == AUDIENCE
    assert authorizations(entries) == ["Bearer exchanged"] * 5


async def test_authenticates_every_async_operation(respx_mock: MockRouter) -> None:
    exchange = mock_exchange(respx_mock, exchanged())
    entries = mock_cache(respx_mock)
    cache = AsyncRuntimeCache(key_hash_function=_same_key)

    await cache.set("key", ENTRY, {"ttl": 60, "tags": ["tag"]})
    assert await cache.get("key") == ENTRY
    assert await cache.contains("key")
    await cache.delete("key")
    await cache.expire_tag("tag")

    assert exchanged_tokens(exchange) == [os.environ["VERCEL_OIDC_TOKEN"]]
    assert authorizations(entries) == ["Bearer exchanged"] * 5


async def test_clients_share_one_token(respx_mock: MockRouter) -> None:
    exchange = mock_exchange(respx_mock, exchanged())
    entries = mock_cache(respx_mock)

    # A strict cache creates a client for every operation.
    RuntimeCache(strict=True).get("key")
    RuntimeCache(strict=True).get("key")
    RuntimeCache().get("key")
    await AsyncRuntimeCache().get("key")

    assert exchange.call_count == 1
    assert authorizations(entries) == ["Bearer exchanged"] * 4


async def test_renews_the_token_before_it_expires(
    read: Read, respx_mock: MockRouter, monkeypatch: pytest.MonkeyPatch
) -> None:
    hour = timedelta(hours=1)
    exchange = mock_exchange(
        respx_mock, exchanged("first", NOW + hour), exchanged("second", NOW + 2 * hour)
    )
    entries = mock_cache(respx_mock)

    with time_machine.travel(NOW, tick=False) as traveller:
        first = workload_token(NOW + hour)
        monkeypatch.setenv("VERCEL_OIDC_TOKEN", first)
        await read()
        traveller.shift(hour - EXPIRY_MARGIN - timedelta(seconds=1))
        await read()
        assert exchange.call_count == 1

        # By now the platform has replaced the token of the workload.
        second = workload_token(NOW + 2 * hour)
        monkeypatch.setenv("VERCEL_OIDC_TOKEN", second)
        traveller.shift(timedelta(seconds=1))
        await read()

    assert exchanged_tokens(exchange) == [first, second]
    assert authorizations(entries) == ["Bearer first", "Bearer first", "Bearer second"]


def test_does_not_reuse_a_token_of_unknown_expiry(respx_mock: MockRouter) -> None:
    answer = httpx.Response(200, json={"token": "opaque"})
    exchange = mock_exchange(respx_mock, answer, answer)
    entries = mock_cache(respx_mock)
    cache = RuntimeCache(key_hash_function=_same_key, strict=True)

    cache.get("key")
    cache.get("key")

    assert exchange.call_count == 2
    assert authorizations(entries) == ["Bearer opaque"] * 2


def _slowly(answer: httpx.Response) -> Callable[[httpx.Request], httpx.Response]:
    """Answer late enough for the other operations to find the exchange in progress."""

    def effect(request: httpx.Request) -> httpx.Response:
        time.sleep(0.1)
        return answer

    return effect


def test_concurrent_operations_share_one_exchange(respx_mock: MockRouter) -> None:
    exchange = mock_exchange(respx_mock, _slowly(exchanged()))
    entries = mock_cache(respx_mock)
    cache = RuntimeCache(key_hash_function=_same_key, strict=True)

    with ThreadPoolExecutor(8) as pool:
        values = list(pool.map(cache.get, ["key"] * 8))

    assert values == [ENTRY] * 8
    assert exchange.call_count == 1
    assert authorizations(entries) == ["Bearer exchanged"] * 8


async def test_concurrent_async_operations_share_one_exchange(respx_mock: MockRouter) -> None:
    exchange = mock_exchange(respx_mock, _slowly(exchanged()))
    entries = mock_cache(respx_mock)
    cache = AsyncRuntimeCache(key_hash_function=_same_key)

    values = await asyncio.gather(*(cache.get("key") for _ in range(8)))

    assert values == [ENTRY] * 8
    assert exchange.call_count == 1
    assert authorizations(entries) == ["Bearer exchanged"] * 8


async def test_exchange_outlives_a_cancelled_operation(respx_mock: MockRouter) -> None:
    started = threading.Event()
    answered = threading.Event()

    def held_back(request: httpx.Request) -> httpx.Response:
        started.set()
        answered.wait(timeout=5)
        return exchanged()

    exchange = mock_exchange(respx_mock, held_back)
    entries = mock_cache(respx_mock)
    cache = AsyncRuntimeCache(key_hash_function=_same_key)

    with anyio.move_on_after(0.05) as scope:
        await cache.get("key")
    assert scope.cancelled_caught
    assert started.wait(timeout=5)
    assert not entries.called

    # The exchange carried on, so the next operation gets its token.
    answered.set()
    assert await cache.get("key") == ENTRY
    assert exchange.call_count == 1
    assert authorizations(entries) == ["Bearer exchanged"]


def test_reports_a_failed_exchange(respx_mock: MockRouter) -> None:
    refusal = httpx.Response(403, json={"error": "the audience is not allowed"})
    exchange = mock_exchange(respx_mock, refusal, exchanged())
    entries = mock_cache(respx_mock)
    cache = RuntimeCache(key_hash_function=_same_key, strict=True)

    with pytest.raises(RuntimeCacheError) as raised:
        cache.get("key")
    assert str(raised.value) == (
        "Runtime Cache authentication failed: "
        "Failed to exchange OIDC token: HTTP 403: the audience is not allowed"
    )
    assert isinstance(raised.value.__cause__, VercelOidcTokenError)
    # No request goes out without a credential.
    assert not entries.called

    # The failure is not remembered: the next operation starts another exchange.
    assert cache.get("key") == ENTRY
    assert exchange.call_count == 2
    assert authorizations(entries) == ["Bearer exchanged"]


@pytest.mark.parametrize("kind", ["lenient", "async"])
async def test_lenient_clients_print_a_failed_exchange(
    kind: str, respx_mock: MockRouter, capsys: pytest.CaptureFixture[str]
) -> None:
    refusal = httpx.Response(403, json={"error": "the audience is not allowed"})
    exchange = mock_exchange(respx_mock, refusal, exchanged())
    entries = mock_cache(respx_mock)

    async def read() -> object:
        if kind == "async":
            return await AsyncRuntimeCache(key_hash_function=_same_key).get("key")
        return RuntimeCache(key_hash_function=_same_key).get("key")

    # Like any failed request, the failure is printed and the read is a miss.
    assert await read() is None
    assert "Runtime Cache authentication failed: Failed to exchange OIDC token" in (
        capsys.readouterr().out
    )
    assert not entries.called

    assert await read() == ENTRY
    assert exchange.call_count == 2


def test_gives_up_on_an_exchange_without_an_answer(respx_mock: MockRouter) -> None:
    exchange = mock_exchange(respx_mock, httpx.ReadTimeout("no answer"), exchanged())
    entries = mock_cache(respx_mock)
    cache = RuntimeCache(key_hash_function=_same_key, strict=True)

    with pytest.raises(RuntimeCacheError, match="the request timed out"):
        cache.get("key")
    seconds = EXCHANGE_TIMEOUT.total_seconds()
    assert exchange.calls.last.request.extensions["timeout"] == {
        "connect": seconds,
        "read": seconds,
        "write": seconds,
        "pool": seconds,
    }
    assert not entries.called

    assert cache.get("key") == ENTRY
    assert exchange.call_count == 2


@pytest.mark.respx(assert_all_called=False)
@pytest.mark.parametrize(
    "token",
    [
        pytest.param(workload_token(datetime(2020, 1, 1, tzinfo=UTC)), id="expired"),
        pytest.param("token", id="malformed"),
    ],
)
def test_reports_a_token_it_cannot_use(
    token: str, respx_mock: MockRouter, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", token)
    exchange = mock_exchange(respx_mock, exchanged())
    entries = mock_cache(respx_mock)
    cache = RuntimeCache(key_hash_function=_same_key, strict=True)

    with pytest.raises(RuntimeCacheError, match="Runtime Cache authentication failed: ") as raised:
        cache.delete("key")

    assert isinstance(raised.value.__cause__, VercelOidcTokenError)
    assert not exchange.called
    assert not entries.called


@pytest.mark.respx(assert_all_called=False)
def test_falls_back_without_a_token(
    respx_mock: MockRouter, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("VERCEL_OIDC_TOKEN")
    exchange = mock_exchange(respx_mock, exchanged())
    entries = mock_cache(respx_mock)

    with pytest.raises(RuntimeCacheError, match="Runtime Cache unavailable"):
        RuntimeCache(strict=True).get("key")

    # A cache that is not strict keeps its entries in memory, as it does
    # wherever Runtime Cache is unavailable.
    cache = RuntimeCache()
    cache.set("workload identity", "in memory")
    assert cache.get("workload identity") == "in memory"
    cache.delete("workload identity")

    assert not exchange.called
    assert not entries.called


def test_authenticates_once_the_workload_has_a_token(
    respx_mock: MockRouter, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("VERCEL_OIDC_TOKEN")
    exchange = mock_exchange(respx_mock, exchanged())
    entries = mock_cache(respx_mock)
    cache = RuntimeCache(key_hash_function=_same_key, strict=True)

    with pytest.raises(RuntimeCacheError, match="Runtime Cache unavailable"):
        cache.get("key")

    token = workload_token()
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", token)
    assert cache.get("key") == ENTRY
    assert exchanged_tokens(exchange) == [token]
    assert authorizations(entries) == ["Bearer exchanged"]


def test_exchanges_the_token_of_the_current_request(
    respx_mock: MockRouter, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("VERCEL_OIDC_TOKEN")
    token = workload_token()
    set_headers({"x-vercel-oidc-token": token})
    exchange = mock_exchange(respx_mock, exchanged())
    entries = mock_cache(respx_mock)

    # Nothing has looked the token up before this request, so the exchange has
    # to find it in the headers of the request that started it.
    with httpx.Client(auth=WorkloadAuth()) as client:
        client.get(f"{ENDPOINT}/key")

    assert exchanged_tokens(exchange) == [token]
    assert authorizations(entries) == ["Bearer exchanged"]


# Configured headers say how requests are authenticated, even when they hold no
# credential, so no token is exchanged then.
@pytest.mark.respx(assert_all_called=False)
@pytest.mark.parametrize(
    ("headers", "authorization"),
    [
        pytest.param("{}", None, id="without a credential"),
        pytest.param('{"Authorization": "Bearer configured"}', "Bearer configured", id="with one"),
    ],
)
async def test_configured_headers_precede_workload_identity(
    headers: str,
    authorization: str | None,
    read: Read,
    respx_mock: MockRouter,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("RUNTIME_CACHE_HEADERS", headers)
    exchange = mock_exchange(respx_mock, exchanged())
    entries = mock_cache(respx_mock)

    assert await read() == ENTRY

    assert not exchange.called
    assert authorizations(entries) == [authorization]


def test_replaces_an_exchange_whose_thread_is_gone(respx_mock: MockRouter) -> None:
    exchange = mock_exchange(respx_mock, exchanged())
    auth = WorkloadAuth()
    # A forked process inherits an exchange in progress like this one: the
    # thread that runs it does not exist there, so it never gets an outcome.
    orphan = _Exchange(lambda pending: None)
    orphan.thread.start()
    orphan.thread.join()
    auth._pending = orphan

    pending = auth._token_or_exchange()

    assert isinstance(pending, _Exchange)
    assert pending is not orphan
    assert pending.done.wait(timeout=5)
    assert pending.token == "exchanged"
    assert exchange.call_count == 1


@pytest.mark.parametrize(
    ("lifetime", "reused_for"),
    [
        pytest.param(timedelta(hours=1), timedelta(minutes=59), id="an hour"),
        pytest.param(timedelta(minutes=2), timedelta(minutes=1), id="twice the margin"),
        pytest.param(timedelta(seconds=10), timedelta(seconds=5), id="less than the margin"),
        pytest.param(timedelta(0), None, id="expires now"),
        pytest.param(timedelta(seconds=-1), None, id="expired"),
        pytest.param(None, None, id="unknown expiry"),
    ],
)
def test_reuse_until(lifetime: timedelta | None, reused_for: timedelta | None) -> None:
    expires_at = None if lifetime is None else NOW + lifetime
    expected = None if reused_for is None else NOW + reused_for

    assert _reuse_until(NOW, expires_at) == expected
