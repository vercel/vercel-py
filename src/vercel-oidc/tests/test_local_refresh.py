from __future__ import annotations

import base64
import json
import os
import subprocess
import threading
import time
from collections.abc import Awaitable, Callable, Iterator
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest

from vercel.headers import set_headers
from vercel.oidc import _cli, aio, get_vercel_oidc_token, token, utils
from vercel.oidc.types import VercelTokenResponse

Lookup = Callable[[], Awaitable[str]]


def _jwt(lifetime: int = 3600) -> str:
    payload = json.dumps({"exp": time.time() + lifetime}).encode()
    return f"header.{base64.urlsafe_b64encode(payload).decode()}.signature"


@pytest.fixture(params=["sync", "async"])
def lookup(request: pytest.FixtureRequest) -> Lookup:
    async def get() -> str:
        if request.param == "async":
            return await aio.get_vercel_oidc_token()
        return get_vercel_oidc_token()

    return get


@pytest.fixture(autouse=True)
def project(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mock_env_clear: None
) -> Iterator[Path]:
    set_headers(None)
    link = tmp_path / "checkout" / ".vercel"
    link.mkdir(parents=True)
    (link / "project.json").write_text('{"projectId":"prj_test", "orgId":"team_123"}')
    monkeypatch.chdir(link.parent)
    monkeypatch.setattr(utils, "_user_data_dir", lambda: str(tmp_path))
    config = tmp_path / "com.vercel.cli"
    config.mkdir()
    monkeypatch.setenv("XDG_DATA_HOME", str(tmp_path))
    monkeypatch.delenv("__VERCEL_FF_DPOP", raising=False)
    monkeypatch.delenv("VERCEL_TOKEN_STORAGE", raising=False)
    monkeypatch.setenv("PATH", str(tmp_path / "bin"))
    # Register the SDK's environment write for teardown even if initially absent.
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", "")
    monkeypatch.delenv("VERCEL_OIDC_TOKEN")
    yield config
    set_headers(None)


@pytest.fixture
def cli(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Mock:
    executable = tmp_path / "bin" / ("vercel.exe" if os.name == "nt" else "vercel")
    executable.parent.mkdir()
    executable.touch(mode=0o755)
    run = Mock(return_value=subprocess.CompletedProcess([], 0, b'{"token":"from-cli"}', b""))
    monkeypatch.setattr(subprocess, "run", run)
    return run


async def test_cli_without_auth_file_and_cached_reuse(lookup: Lookup, cli: Mock) -> None:
    fresh = _jwt()
    cli.return_value.stdout = json.dumps({"token": fresh}).encode()
    assert await lookup() == fresh
    assert os.environ.pop("VERCEL_OIDC_TOKEN") == fresh
    assert await lookup() == fresh
    cli.assert_called_once()
    assert cli.call_args.args[0][1:] == [
        "project",
        "token",
        "prj_test",
        "--format=json",
        "--scope",
        "team_123",
    ]


@pytest.mark.parametrize("flag", ["0", "1"])
async def test_expiring_cache_prefers_cli_even_with_auth_file(
    lookup: Lookup, cli: Mock, project: Path, monkeypatch: pytest.MonkeyPatch, flag: str
) -> None:
    monkeypatch.setenv("__VERCEL_FF_DPOP", flag)
    (project / "auth.json").write_text('{"token":"legacy"}')
    Path(".vercel/project.json").write_text('{"projectId":"my-app.v2"}')
    utils.save_token(VercelTokenResponse(_jwt(60)), "my-app.v2")
    read_login = Mock(side_effect=AssertionError("unexpected legacy login"))
    monkeypatch.setattr(token, "get_vercel_cli_token", read_login)
    assert await lookup() == "from-cli"
    assert cli.call_args.args[0][1:] == ["project", "token", "my-app.v2", "--format=json"]
    assert utils.load_token("my-app.v2") == VercelTokenResponse("from-cli")
    read_login.assert_not_called()


@pytest.mark.parametrize("missing", [True, False])
@pytest.mark.parametrize("mode", ["default", "auto", "opt-out", "file-override"])
async def test_legacy_exchange(
    project: Path,
    cli: Mock,
    monkeypatch: pytest.MonkeyPatch,
    lookup: Lookup,
    missing: bool,
    mode: str,
) -> None:
    if missing:
        monkeypatch.setenv("PATH", "")
    else:
        cli.return_value = subprocess.CompletedProcess([], 1, b"", b"unknown subcommand")
    if mode == "auto":
        monkeypatch.setenv("VERCEL_TOKEN_STORAGE", "auto")
    elif mode == "opt-out":
        (project / "config.json").write_text('{"dpopLogin":true}')
        monkeypatch.setenv("__VERCEL_FF_DPOP", "0")
    elif mode == "file-override":
        (project / "config.json").write_text('{"credStorage":"keyring"}')
        monkeypatch.setenv("VERCEL_TOKEN_STORAGE", "file")
    (project / "auth.json").write_text('{"token":"legacy"}')
    fresh = VercelTokenResponse(_jwt())
    sync, async_ = Mock(return_value=fresh), AsyncMock(return_value=fresh)
    monkeypatch.setattr(token, "fetch_vercel_oidc_token", sync)
    monkeypatch.setattr(token, "fetch_vercel_oidc_token_async", async_)
    assert await lookup() == fresh.token
    assert cli.call_count == int(not missing)
    assert sync.call_count + async_.await_count == 1
    (sync if sync.called else async_).assert_called_once_with("legacy", "prj_test", "team_123")
    assert utils.load_token("prj_test") == fresh


@pytest.mark.parametrize(
    ("config", "dpop", "storage"),
    [
        ('{"dpopLogin":true}', None, None),
        ('{"dpopLogin":true}', None, "file"),
        ("{}", "1", "file"),
        ("{}", "0", "keyring"),
        ('{"credStorage":"keyring"}', "0", None),
        ('{"credStorage":"unknown"}', None, None),
        ("{}", None, "unknown"),
        ("not JSON", None, None),
        ("[]", None, None),
    ],
)
async def test_cli_only_login_never_reads_stale_auth(
    project: Path,
    cli: Mock,
    monkeypatch: pytest.MonkeyPatch,
    lookup: Lookup,
    config: str,
    dpop: str | None,
    storage: str | None,
) -> None:
    if dpop:
        monkeypatch.setenv("__VERCEL_FF_DPOP", dpop)
    if storage:
        monkeypatch.setenv("VERCEL_TOKEN_STORAGE", storage)
    (project / "config.json").write_text(config)
    (project / "auth.json").write_text('{"token":"stale"}')
    read = Path.read_text

    def checked_read(path: Path, **kwargs: str) -> str:
        assert path.name != "auth.json"
        return read(path, **kwargs)

    monkeypatch.setattr(Path, "read_text", checked_read)
    cli.return_value = subprocess.CompletedProcess([], 1, b"", b"Project not found for this scope")
    with pytest.raises(token.VercelOidcTokenError, match="Project not found for this scope"):
        await lookup()
    assert "VERCEL_OIDC_TOKEN" not in os.environ
    assert utils.load_token("prj_test") is None


@pytest.mark.parametrize("payload", [b"private", b"[]", b"{}", b'{"token":42}', b'{"token":" "}'])
async def test_malformed_output_never_falls_back_or_leaks(
    lookup: Lookup, cli: Mock, monkeypatch: pytest.MonkeyPatch, payload: bytes
) -> None:
    cli.return_value.stdout = payload
    read = Mock()
    monkeypatch.setattr(token, "get_vercel_cli_token", read)
    with pytest.raises(token.VercelOidcTokenError, match="returned (an )?invalid") as error:
        await lookup()
    assert payload.decode() not in str(error.value)
    read.assert_not_called()
    assert utils.load_token("prj_test") is None


@pytest.mark.parametrize(
    "failure", [PermissionError(), subprocess.TimeoutExpired("vercel", 30), None]
)
async def test_other_process_failures_do_not_fall_back(
    lookup: Lookup, cli: Mock, monkeypatch: pytest.MonkeyPatch, failure: Exception | None
) -> None:
    cli.side_effect = failure
    cli.return_value.returncode = -9
    read = Mock()
    monkeypatch.setattr(token, "get_vercel_cli_token", read)
    with pytest.raises(token.VercelOidcTokenError, match="vercel project token"):
        await lookup()
    read.assert_not_called()


@pytest.mark.parametrize(
    ("key", "value"),
    [("projectId", "../outside"), ("projectId", "--help"), ("orgId", "-A"), ("orgId", 5)],
)
async def test_invalid_link_rejected_before_cache_or_cli(
    lookup: Lookup, cli: Mock, monkeypatch: pytest.MonkeyPatch, key: str, value: object
) -> None:
    Path(".vercel/project.json").write_text(json.dumps({"projectId": "prj_test", key: value}))
    load = Mock()
    monkeypatch.setattr(token, "load_token", load)
    with pytest.raises(token.VercelOidcTokenError):
        await lookup()
    load.assert_not_called()
    cli.assert_not_called()


async def test_async_cli_runs_off_event_loop(cli: Mock) -> None:
    loop = threading.get_ident()

    def run(*args: object, **kwargs: object) -> subprocess.CompletedProcess[bytes]:
        assert threading.get_ident() != loop
        return cli.return_value

    cli.side_effect = run
    assert await aio.get_vercel_oidc_token() == "from-cli"


def test_windows_cli_shim_runs_outside_checkout(
    cli: Mock, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Simulate Windows command selection without changing pathlib's host platform.
    monkeypatch.setattr(_cli, "_WINDOWS", True)
    safe = (tmp_path / "bin").resolve()
    shim = safe / "vercel.cmd"
    shim.touch(mode=0o755)
    assert get_vercel_oidc_token() == "from-cli"
    assert Path(cli.call_args.args[0][0]) == shim
    assert cli.call_args.kwargs["cwd"] == safe


def test_cli_and_child_path_exclude_checkout_and_package_bins(
    cli: Mock, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    checkout = Path.cwd()
    (checkout / ".git").mkdir()
    nested = checkout / "src"
    nested.mkdir()
    monkeypatch.chdir(nested)
    local_bin = checkout / "bin"
    package_bin = tmp_path / "node_modules" / ".bin"
    name = "vercel.exe" if os.name == "nt" else "vercel"
    for path in (local_bin, package_bin):
        path.mkdir(parents=True)
        (path / name).touch(mode=0o755)
    safe = tmp_path / "bin"
    monkeypatch.setenv("PATH", os.pathsep.join([".", str(local_bin), str(package_bin), str(safe)]))
    assert get_vercel_oidc_token() == "from-cli"
    assert Path(cli.call_args.args[0][0]) == safe.resolve() / name
    assert cli.call_args.kwargs["env"]["PATH"] == str(safe.resolve())


@pytest.mark.parametrize("auth", [None, "{}", '{"token":"stale", "dpop":{}}'])
async def test_auto_without_legacy_token_preserves_missing_cli_error(
    project: Path, lookup: Lookup, auth: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    (project / "config.json").write_text('{"credStorage":"auto"}')
    if auth:
        (project / "auth.json").write_text(auth)
    exchange = Mock(side_effect=AssertionError("unexpected login exchange"))
    monkeypatch.setattr(token, "fetch_vercel_oidc_token", exchange)
    monkeypatch.setattr(token, "fetch_vercel_oidc_token_async", exchange)
    with pytest.raises(token.VercelOidcTokenError, match="Vercel CLI not found"):
        await lookup()
    exchange.assert_not_called()
