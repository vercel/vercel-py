"""Runtime Cache authentication with the Vercel OIDC token of the workload."""

from __future__ import annotations

import base64
import json
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx2 as httpx
import pytest

import vercel.cache.runtime_cache as runtime_cache
import vercel.oidc.token as oidc_token
from vendor.respx import MockRouter, Route
from vercel.cache import AsyncRuntimeCache, RuntimeCache, RuntimeCacheError
from vercel.cache.workload_identity import WorkloadAuth, accepts_workload_token
from vercel.headers import set_headers
from vercel.oidc import VercelOidcTokenError

ENDPOINT = "https://cache.test/v1/suspense-cache"
ENTRY = {"value": 1}

Read = Callable[[], Awaitable[object]]


def workload_token(name: str = "workload", expires_at: datetime | None = None) -> str:
    """Return a token shaped like the one of a workload. Nothing here verifies it."""
    if expires_at is None:
        expires_at = datetime.now(UTC) + timedelta(hours=1)
    payload = {"sub": name, "exp": int(expires_at.timestamp())}
    encoded = base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip("=")
    return f"header.{encoded}.signature"


def mock_cache(respx_mock: MockRouter) -> Route:
    """Accept every request to Runtime Cache, and answer a read with `ENTRY`."""
    return respx_mock.route(host="cache.test").mock(return_value=httpx.Response(200, json=ENTRY))


def authorizations(entries: Route) -> list[str | None]:
    """Return the credential of each request that Runtime Cache received."""
    return [call.request.headers.get("authorization") for call in entries.calls]


def _same_key(key: str) -> str:
    return key


def _no_project() -> None:
    raise RuntimeError("not linked to a project")


@pytest.fixture(autouse=True)
def workload(monkeypatch: pytest.MonkeyPatch, mock_env_clear: None) -> str:
    """The environment of a workload: an endpoint, a token, and no request headers.

    Returns the token. Any request other than the ones a test mocks fails the
    test, so a test that mocks Runtime Cache alone shows that the token is
    exchanged nowhere.
    """
    token = workload_token()
    monkeypatch.setenv("RUNTIME_CACHE_ENDPOINT", ENDPOINT)
    monkeypatch.delenv("RUNTIME_CACHE_HEADERS", raising=False)
    monkeypatch.delenv("RUNTIME_CACHE_DISABLE_BUILD_CACHE", raising=False)
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", token)
    # The clients live as long as the process, so every test starts without them.
    monkeypatch.setattr(runtime_cache, "_build_cache_instance", None)
    monkeypatch.setattr(runtime_cache, "_async_build_cache_instance", None)
    monkeypatch.setattr(runtime_cache, "_warned_insecure_endpoint", False)
    # Without a usable token, the lookup would turn to the Vercel CLI login of
    # the machine that runs the tests.
    monkeypatch.setattr(oidc_token, "find_project_info", _no_project)
    oidc_token._clear_cached_oidc_token()
    return token


@pytest.fixture(params=["lenient", "strict", "async"])
def read(request: pytest.FixtureRequest) -> Read:
    """One read through each kind of client, behind one coroutine, so a test covers them all."""

    async def call() -> object:
        if request.param == "async":
            return await AsyncRuntimeCache(key_hash_function=_same_key).get("key")
        strict = request.param == "strict"
        return RuntimeCache(key_hash_function=_same_key, strict=strict).get("key")

    return call


def test_authenticates_every_operation(workload: str, respx_mock: MockRouter) -> None:
    entries = mock_cache(respx_mock)
    cache = RuntimeCache(key_hash_function=_same_key, strict=True)

    cache.set("key", ENTRY, {"ttl": 60, "tags": ["tag"]})
    assert cache.get("key") == ENTRY
    assert "key" in cache
    cache.delete("key")
    cache.expire_tag("tag")

    # The token goes out as the workload has it.
    assert authorizations(entries) == [f"Bearer {workload}"] * 5


async def test_authenticates_every_async_operation(workload: str, respx_mock: MockRouter) -> None:
    entries = mock_cache(respx_mock)
    cache = AsyncRuntimeCache(key_hash_function=_same_key)

    await cache.set("key", ENTRY, {"ttl": 60, "tags": ["tag"]})
    assert await cache.get("key") == ENTRY
    assert await cache.contains("key")
    await cache.delete("key")
    await cache.expire_tag("tag")

    assert authorizations(entries) == [f"Bearer {workload}"] * 5


# The platform replaces the token of the workload as it nears its expiry, so
# the clients keep none.
async def test_reads_the_token_for_every_operation(
    workload: str, read: Read, respx_mock: MockRouter, monkeypatch: pytest.MonkeyPatch
) -> None:
    entries = mock_cache(respx_mock)

    assert await read() == ENTRY
    replacement = workload_token("replacement")
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", replacement)
    assert await read() == ENTRY

    assert authorizations(entries) == [f"Bearer {workload}", f"Bearer {replacement}"]


async def test_reads_the_token_file(
    read: Read, respx_mock: MockRouter, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    token = workload_token("file")
    path = tmp_path / "token"
    path.write_text(token + "\n", encoding="utf-8")
    monkeypatch.delenv("VERCEL_OIDC_TOKEN")
    monkeypatch.setenv("VERCEL_OIDC_TOKEN_FILE", str(path))
    entries = mock_cache(respx_mock)

    assert await read() == ENTRY

    assert authorizations(entries) == [f"Bearer {token}"]


def test_sends_the_token_of_the_current_request(
    respx_mock: MockRouter, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("VERCEL_OIDC_TOKEN")
    token = workload_token("request")
    set_headers({"x-vercel-oidc-token": token})
    entries = mock_cache(respx_mock)

    assert RuntimeCache(key_hash_function=_same_key, strict=True).get("key") == ENTRY

    assert authorizations(entries) == [f"Bearer {token}"]


@pytest.mark.respx(assert_all_called=False)
@pytest.mark.parametrize(
    "token",
    [
        pytest.param(
            workload_token(expires_at=datetime.now(UTC) - timedelta(minutes=1)), id="expired"
        ),
        pytest.param("not-a-token", id="malformed"),
    ],
)
def test_reports_a_token_it_cannot_use(
    token: str, respx_mock: MockRouter, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", token)
    entries = mock_cache(respx_mock)
    cache = RuntimeCache(key_hash_function=_same_key, strict=True)

    with pytest.raises(RuntimeCacheError, match="Runtime Cache authentication failed: ") as raised:
        cache.delete("key")

    assert isinstance(raised.value.__cause__, VercelOidcTokenError)
    assert token not in str(raised.value)
    # No request goes out without a credential.
    assert not entries.called


@pytest.mark.respx(assert_all_called=False)
@pytest.mark.parametrize("kind", ["lenient", "async"])
async def test_lenient_clients_print_a_token_they_cannot_use(
    kind: str,
    respx_mock: MockRouter,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", "not-a-token")
    entries = mock_cache(respx_mock)

    async def read() -> object:
        if kind == "async":
            return await AsyncRuntimeCache(key_hash_function=_same_key).get("key")
        return RuntimeCache(key_hash_function=_same_key).get("key")

    # Like any failed request, the failure is printed and the read is a miss.
    assert await read() is None
    assert "Runtime Cache authentication failed: " in capsys.readouterr().out
    assert not entries.called

    # The failure is not remembered.
    token = workload_token()
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", token)
    assert await read() == ENTRY
    assert authorizations(entries) == [f"Bearer {token}"]


@pytest.mark.respx(assert_all_called=False)
def test_falls_back_without_a_token(
    respx_mock: MockRouter, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("VERCEL_OIDC_TOKEN")
    entries = mock_cache(respx_mock)

    with pytest.raises(RuntimeCacheError, match="Runtime Cache unavailable"):
        RuntimeCache(strict=True).get("key")

    # A cache that is not strict keeps its entries in memory, as it does
    # wherever Runtime Cache is unavailable.
    cache = RuntimeCache()
    cache.set("workload identity", "in memory")
    assert cache.get("workload identity") == "in memory"
    cache.delete("workload identity")

    assert not entries.called


def test_authenticates_once_the_workload_has_a_token(
    respx_mock: MockRouter, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("VERCEL_OIDC_TOKEN")
    entries = mock_cache(respx_mock)
    cache = RuntimeCache(key_hash_function=_same_key, strict=True)

    with pytest.raises(RuntimeCacheError, match="Runtime Cache unavailable"):
        cache.get("key")

    token = workload_token()
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", token)
    assert cache.get("key") == ENTRY
    assert authorizations(entries) == [f"Bearer {token}"]


# Configured headers say how requests are authenticated, even when they hold no
# credential, so the token of the workload is not sent then.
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
    entries = mock_cache(respx_mock)

    assert await read() == ENTRY

    assert authorizations(entries) == [authorization]


# The token of the workload is valid for other Vercel services, so an endpoint
# that would receive it unencrypted gets none.
@pytest.mark.respx(assert_all_called=False)
async def test_sends_no_token_to_an_http_endpoint(
    respx_mock: MockRouter, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("RUNTIME_CACHE_ENDPOINT", "http://cache.test/v1/suspense-cache")
    entries = mock_cache(respx_mock)

    with pytest.raises(RuntimeCacheError, match="RUNTIME_CACHE_ENDPOINT must be an https URL"):
        RuntimeCache(key_hash_function=_same_key, strict=True).get("key")

    # A cache that is not strict says so once and keeps its entries in memory.
    cache = RuntimeCache()
    cache.set("workload identity", "in memory")
    assert cache.get("workload identity") == "in memory"
    cache.delete("workload identity")
    assert await AsyncRuntimeCache().get("workload identity") is None
    assert capsys.readouterr().out.count("RUNTIME_CACHE_ENDPOINT is not an https URL") == 1

    assert not entries.called


# Configured headers are chosen by the environment that names the endpoint, so
# they still go to an http endpoint.
async def test_configured_headers_go_to_an_http_endpoint(
    read: Read, respx_mock: MockRouter, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("RUNTIME_CACHE_ENDPOINT", "http://cache.test/v1/suspense-cache")
    monkeypatch.setenv("RUNTIME_CACHE_HEADERS", "{}")
    entries = mock_cache(respx_mock)

    assert await read() == ENTRY

    assert authorizations(entries) == [None]
    assert entries.calls.last.request.url.scheme == "http"


@pytest.mark.parametrize(
    ("endpoint", "accepted"),
    [
        ("https://cache.test/v1/suspense-cache", True),
        ("HTTPS://cache.test/", True),
        ("http://cache.test/v1/suspense-cache", False),
        ("http://localhost:3000/", False),
        ("cache.test/v1/suspense-cache", False),
        ("", False),
    ],
)
def test_accepts_workload_token(endpoint: str, accepted: bool) -> None:
    assert accepts_workload_token(endpoint) is accepted


# The service refuses the token of a development environment, so local
# development reaches no cache. The clients report that as any other status.
def test_reports_a_refused_token(respx_mock: MockRouter) -> None:
    refusal = httpx.Response(403, json={"error": {"code": "development_environment_not_supported"}})
    entries = respx_mock.route(host="cache.test").mock(return_value=refusal)

    with pytest.raises(RuntimeCacheError, match="Failed to get cache: 403"):
        RuntimeCache(key_hash_function=_same_key, strict=True).get("key")

    assert entries.call_count == 1


def test_one_credential_serves_every_client() -> None:
    assert isinstance(runtime_cache._workload_auth, WorkloadAuth)
    assert vars(runtime_cache._workload_auth) == {}
