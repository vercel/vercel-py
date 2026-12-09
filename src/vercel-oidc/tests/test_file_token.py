from __future__ import annotations

import base64
import json
import threading
import time
from collections.abc import Awaitable, Callable, Iterator
from pathlib import Path
from unittest.mock import Mock

import pytest

from vercel.headers import set_headers
from vercel.oidc import token as oidc
from vercel.oidc.types import VercelTokenResponse
from vercel.oidc.utils import save_token


def _token(*, lifetime: float = 3600, subject: str = "file") -> str:
    payload = {"exp": time.time() + lifetime, "sub": subject}
    encoded = base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip("=")
    return f"header.{encoded}.signature"


@pytest.fixture
def token_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    monkeypatch.delenv("VERCEL_OIDC_TOKEN", raising=False)
    set_headers(None)
    path = tmp_path / "token"
    monkeypatch.setenv("VERCEL_OIDC_TOKEN_FILE", str(path))
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".vercel").mkdir()
    yield path
    set_headers(None)


@pytest.fixture(params=["context", "sync", "async"])
def lookup(request: pytest.FixtureRequest) -> Callable[[], Awaitable[str]]:
    async def get() -> str:
        if request.param == "context":
            return oidc.get_vercel_oidc_token_sync()
        if request.param == "sync":
            return oidc.get_vercel_oidc_token()
        return await oidc.get_vercel_oidc_token_async()

    return get


async def test_rereads_replaced_file_on_each_call(
    token_file: Path, lookup: Callable[[], Awaitable[str]]
) -> None:
    first = _token()
    token_file.write_text(f" \n{first}\n ", encoding="utf-8")
    assert await lookup() == first
    second = _token(lifetime=60, subject="rotated")
    replacement = token_file.with_suffix(".replacement")
    replacement.write_text(second, encoding="utf-8")
    replacement.replace(token_file)
    assert await lookup() == second


async def test_file_precedes_environment_token(
    token_file: Path, lookup: Callable[[], Awaitable[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", _token(subject="environment"))
    current = _token()
    token_file.write_text(current, encoding="utf-8")
    assert await lookup() == current


async def test_request_header_precedes_missing_file(
    token_file: Path, lookup: Callable[[], Awaitable[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    header = _token(subject="request")
    set_headers({"x-vercel-oidc-token": header})
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", _token(subject="environment"))
    read = Mock(side_effect=AssertionError("must not read file"))
    monkeypatch.setattr(Path, "read_text", read)
    assert await lookup() == header
    read.assert_not_called()


async def test_live_header_is_never_replaced_by_another_requests_token(
    token_file: Path, lookup: Callable[[], Awaitable[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    fresher = _token(lifetime=7200, subject="first")
    current = _token(subject="current")
    env = _token(subject="env")
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", env)
    token_file.write_text(_token(subject="file"), encoding="utf-8")

    set_headers({"x-vercel-oidc-token": fresher})
    assert await lookup() == fresher
    set_headers({"X-Vercel-OIDC-Token": current})
    assert await lookup() == current
    set_headers(None)
    monkeypatch.delenv("VERCEL_OIDC_TOKEN_FILE")
    assert await lookup() == env
    monkeypatch.delenv("VERCEL_OIDC_TOKEN")
    with pytest.raises(oidc.VercelOidcTokenError):
        await lookup()


def test_context_returns_current_header_without_expiry_validation(
    token_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    expired = _token(lifetime=-10, subject="request")
    token_file.write_text(_token(), encoding="utf-8")
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", _token(subject="environment"))
    set_headers({"x-vercel-oidc-token": expired})
    assert oidc.get_vercel_oidc_token_sync() == expired


async def test_missing_file_never_falls_back_and_is_retried_next_call(
    token_file: Path, lookup: Callable[[], Awaitable[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", _token(subject="environment"))
    with pytest.raises(FileNotFoundError) as error:
        await lookup()
    assert error.value.filename == str(token_file)
    fresh = _token()
    token_file.write_text(fresh, encoding="utf-8")
    assert await lookup() == fresh
    token_file.unlink()
    with pytest.raises(FileNotFoundError):
        await lookup()


async def test_unreadable_file_never_falls_back(
    token_file: Path, lookup: Callable[[], Awaitable[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", _token(subject="environment"))
    monkeypatch.setattr(Path, "read_text", Mock(side_effect=PermissionError("denied")))
    with pytest.raises(PermissionError, match="denied"):
        await lookup()


@pytest.mark.parametrize("content", ["", " \n\t"])
async def test_empty_file_includes_path_and_never_falls_back(
    token_file: Path,
    lookup: Callable[[], Awaitable[str]],
    monkeypatch: pytest.MonkeyPatch,
    content: str,
) -> None:
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", _token(subject="environment"))
    token_file.write_text(content, encoding="utf-8")
    with pytest.raises(oidc.VercelOidcTokenError) as error:
        await lookup()
    assert str(error.value) == f"The Vercel OIDC token file is empty: {token_file}"


@pytest.mark.parametrize("configured", [None, ""])
async def test_unconfigured_file_uses_environment_without_reading(
    token_file: Path,
    lookup: Callable[[], Awaitable[str]],
    monkeypatch: pytest.MonkeyPatch,
    configured: str | None,
) -> None:
    if configured is None:
        monkeypatch.delenv("VERCEL_OIDC_TOKEN_FILE")
    else:
        monkeypatch.setenv("VERCEL_OIDC_TOKEN_FILE", configured)
    env = _token(subject="environment")
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", env)
    read = Mock()
    monkeypatch.setattr(Path, "read_text", read)
    assert await lookup() == env
    read.assert_not_called()


@pytest.mark.parametrize("async_lookup", [False, True])
async def test_expired_file_uses_cli_token(
    token_file: Path, monkeypatch: pytest.MonkeyPatch, async_lookup: bool
) -> None:
    project_dir = token_file.parent / ".vercel"
    (project_dir / "project.json").write_text('{"projectId": "prj_test"}', encoding="utf-8")
    for name in ("HOME", "USERPROFILE", "XDG_DATA_HOME", "LOCALAPPDATA"):
        monkeypatch.setenv(name, str(token_file.parent))
    cli_token = _token(subject="cli")
    save_token(VercelTokenResponse(token=cli_token), "prj_test")

    token_file.write_text(_token(lifetime=-1), encoding="utf-8")

    actual = (
        await oidc.get_vercel_oidc_token_async() if async_lookup else oidc.get_vercel_oidc_token()
    )
    assert actual == cli_token


async def test_async_reads_off_event_loop(
    token_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    token = _token()
    token_file.write_text(token, encoding="utf-8")
    loop_thread = threading.get_ident()
    read = oidc._read_file_oidc_token

    def read_in_worker() -> str | None:
        assert threading.get_ident() != loop_thread
        return read()

    monkeypatch.setattr(oidc, "_read_file_oidc_token", read_in_worker)
    assert await oidc.get_vercel_oidc_token_async() == token
