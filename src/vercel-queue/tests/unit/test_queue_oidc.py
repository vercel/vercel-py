from __future__ import annotations

import base64
import json
import time
from collections.abc import Awaitable, Callable
from pathlib import Path

import anyio
import pytest

from vercel.headers import HeadersContext
from vercel.oidc import VercelOidcTokenError, get_vercel_oidc_token_sync
from vercel.queue import TokenResolutionError
from vercel.queue._internal import config
from vercel.queue._internal.config import resolve_token, resolve_token_async

pytestmark = pytest.mark.anyio


def _token(subject: str, *, lifetime: float = 3600) -> str:
    payload = {"exp": time.time() + lifetime, "sub": subject}
    encoded = base64.urlsafe_b64encode(json.dumps(payload).encode()).decode()
    return f"header.{encoded}.signature"


@pytest.fixture(params=["sync", "async"])
def lookup(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> Callable[[str | None], Awaitable[str]]:
    for name in ("VERCEL_QUEUE_TOKEN", "VERCEL_OIDC_TOKEN", "VERCEL_OIDC_TOKEN_FILE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.chdir(tmp_path)

    async def resolve(token: str | None) -> str:
        if request.param == "sync":
            return resolve_token(token)
        return await resolve_token_async(token)

    return resolve


@pytest.mark.parametrize("provider_raises", [False, True])
async def test_queue_preserves_oidc_provider_errors_and_rejects_empty_tokens(
    lookup: Callable[[str | None], Awaitable[str]],
    monkeypatch: pytest.MonkeyPatch,
    *,
    provider_raises: bool,
) -> None:
    failure = RuntimeError("OIDC provider unavailable")

    def get_token() -> str:
        if provider_raises:
            raise failure
        return ""

    async def get_token_async() -> str:
        return get_token()

    monkeypatch.setattr(config, "get_vercel_oidc_token", get_token)
    monkeypatch.setattr(config, "get_vercel_oidc_token_async", get_token_async)
    with pytest.raises(TokenResolutionError) as error:
        await lookup(None)
    if provider_raises:
        assert error.value.__cause__ is failure
    else:
        assert error.value.__cause__ is None
        assert "OIDC returned an empty token" in str(error.value)


async def test_concurrent_headers_are_local_but_queue_caches_the_freshest(
    lookup: Callable[[str | None], Awaitable[str]],
) -> None:
    older = _token("older")
    fresher = _token("fresher", lifetime=7200)
    fresher_read = anyio.Event()
    older_ready = anyio.Event()

    async def read_older() -> None:
        with HeadersContext({"X-Vercel-OIDC-Token": older}).use():
            assert await lookup(None) == older
            older_ready.set()
            await fresher_read.wait()
            assert await lookup(None) == older

    async def read_fresher() -> None:
        await older_ready.wait()
        with HeadersContext({"x-vercel-oidc-token": fresher}).use():
            assert await lookup(None) == fresher
            fresher_read.set()

    async with anyio.create_task_group() as tasks:
        tasks.start_soon(read_older)
        tasks.start_soon(read_fresher)

    assert await lookup(None) == fresher
    with pytest.raises(VercelOidcTokenError, match="x-vercel-oidc-token"):
        get_vercel_oidc_token_sync()


async def test_non_queue_lookup_does_not_populate_queue_cache(
    lookup: Callable[[str | None], Awaitable[str]],
) -> None:
    header = _token("request")
    with HeadersContext({"x-vercel-oidc-token": header}).use():
        assert get_vercel_oidc_token_sync() == header
    with pytest.raises(TokenResolutionError):
        await lookup(None)


async def test_active_sources_precede_queue_cache(
    lookup: Callable[[str | None], Awaitable[str]], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    cached = _token("cached")
    with HeadersContext({"x-vercel-oidc-token": cached}).use():
        assert await lookup(None) == cached
    env = _token("env")
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", env)
    assert await lookup(None) == env

    path = tmp_path / "oidc"
    monkeypatch.setenv("VERCEL_OIDC_TOKEN_FILE", str(path))
    first = _token("file", lifetime=60)
    path.write_text(first, encoding="utf-8")
    assert await lookup(None) == first
    second = _token("rotated", lifetime=60)
    replacement = path.with_suffix(".replacement")
    replacement.write_text(second, encoding="utf-8")
    replacement.replace(path)
    assert await lookup(None) == second
    path.unlink()

    header = _token("header")
    with HeadersContext({"x-vercel-oidc-token": header}).use():
        assert await lookup(None) == header
        monkeypatch.setenv("VERCEL_QUEUE_TOKEN", "queue-env")
        assert await lookup(None) == "queue-env"
        assert await lookup("explicit") == "explicit"
    assert await lookup(None) == "queue-env"


@pytest.mark.parametrize("content", [None, " \n", "not-a-jwt", "expired"])
async def test_bad_configured_file_never_uses_cached_or_env_token(
    lookup: Callable[[str | None], Awaitable[str]],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    content: str | None,
) -> None:
    cached = _token("cached")
    with HeadersContext({"x-vercel-oidc-token": cached}).use():
        assert await lookup(None) == cached
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", _token("env"))
    path = tmp_path / "oidc"
    monkeypatch.setenv("VERCEL_OIDC_TOKEN_FILE", str(path))
    if content is not None:
        path.write_text(_token("expired", lifetime=-10) if content == "expired" else content)
    with pytest.raises(TokenResolutionError) as error:
        await lookup(None)
    cause = error.value.__cause__
    if content is None:
        assert isinstance(cause, FileNotFoundError)
        assert cause.filename == str(path)
    else:
        assert isinstance(cause, VercelOidcTokenError)
        expected = {
            " \n": "token file is empty",
            "not-a-jwt": "Invalid token",
            "expired": "no local project context",
        }[content]
        assert expected in str(cause)


@pytest.mark.parametrize("lifetime", [60, -10])
async def test_live_header_within_refresh_window_never_uses_cache(
    lookup: Callable[[str | None], Awaitable[str]], lifetime: int
) -> None:
    cached = _token("cached")
    with HeadersContext({"x-vercel-oidc-token": cached}).use():
        assert await lookup(None) == cached
    with (
        HeadersContext({"x-vercel-oidc-token": _token("request", lifetime=lifetime)}).use(),
        pytest.raises(TokenResolutionError),
    ):
        await lookup(None)
    assert await lookup(None) == cached


async def test_queue_does_not_use_cached_token_within_refresh_window(
    lookup: Callable[[str | None], Awaitable[str]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = time.time()
    monkeypatch.setattr(time, "time", lambda: now)
    cached = _token("cached", lifetime=960)
    with HeadersContext({"x-vercel-oidc-token": cached}).use():
        assert await lookup(None) == cached
    now += 120
    with pytest.raises(TokenResolutionError):
        await lookup(None)
    now += 1000
    with pytest.raises(TokenResolutionError):
        await lookup(None)
