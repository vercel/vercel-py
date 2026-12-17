from __future__ import annotations

import json
import os
import shlex
import subprocess
import sys
import threading
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import pytest
from conftest import b64url, claims

from vendor.respx import MockRouter, Route
from vercel.oidc import VercelOidcTokenError, get_vercel_oidc_token
from vercel.oidc.aio import get_vercel_oidc_token as get_vercel_oidc_token_async

CLI_ARGS = ["project", "token", "prj_123", "--format=json", "--scope", "team_123"]


@pytest.fixture(params=["sync", "async"])
def get_token(request: pytest.FixtureRequest) -> Callable[[], Awaitable[str]]:
    async def lookup() -> str:
        if request.param == "sync":
            return get_vercel_oidc_token()
        return await get_vercel_oidc_token_async()

    return lookup


@pytest.fixture
def oidc_token() -> str:
    payload = b64url(json.dumps(claims()).encode())
    return f"header.{payload}.signature"


@pytest.fixture(autouse=True)
def cli_config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mock_env_clear: None) -> Path:
    project = tmp_path / "project"
    (project / ".vercel").mkdir(parents=True)
    (project / ".vercel/project.json").write_text(
        '{"projectId": "prj_123", "orgId": "team_123"}', encoding="utf-8"
    )
    monkeypatch.chdir(project)

    home = tmp_path / "home"
    data = home / ("Library/Application Support" if sys.platform == "darwin" else "data")
    config = data / "com.vercel.cli"
    config.mkdir(parents=True)
    (config / "auth.json").write_text('{"token": "legacy-login"}', encoding="utf-8")
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("USERPROFILE", str(home))
    monkeypatch.setenv("XDG_DATA_HOME", str(data))
    monkeypatch.setenv("LOCALAPPDATA", str(data))
    monkeypatch.delenv("__VERCEL_FF_DPOP", raising=False)
    monkeypatch.delenv("VERCEL_TOKEN_STORAGE", raising=False)
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", "")

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    monkeypatch.setenv("PATH", str(bin_dir))
    return config


@pytest.fixture
def legacy_http(respx_mock: MockRouter, oidc_token: str) -> Route:
    return respx_mock.post(
        "https://api.vercel.com/v1/projects/prj_123/token?source=vercel-oidc-refresh&teamId=team_123",
        headers={"Authorization": "Bearer legacy-login"},
    ).respond(json={"token": oidc_token})


def _install_cli(
    tmp_path: Path,
    *,
    stdout: str = "",
    stderr: str = "",
    status: int = 0,
    executable: Path | None = None,
) -> Path:
    if sys.platform == "win32":
        pytest.skip("fake PATH executable uses a POSIX shebang")
    log = tmp_path / "cli-args"
    executable = executable or tmp_path / "bin/vercel"
    executable.parent.mkdir(parents=True, exist_ok=True)
    executable.write_text(
        "#!/bin/sh\n"
        f"printf '%s\\n' \"$@\" >> {shlex.quote(str(log))}\n"
        f"printf '%s' {shlex.quote(stdout)}\n"
        f"printf '%s' {shlex.quote(stderr)} >&2\n"
        f"exit {status}\n",
        encoding="utf-8",
    )
    executable.chmod(0o755)
    return log


async def test_refresh_prefers_cli_and_reuses_its_cached_token(
    get_token: Callable[[], Awaitable[str]],
    legacy_http: Route,
    oidc_token: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    args = _install_cli(tmp_path, stdout=json.dumps({"token": oidc_token}) + "\n")

    assert await get_token() == oidc_token
    assert os.environ["VERCEL_OIDC_TOKEN"] == oidc_token
    monkeypatch.delenv("VERCEL_OIDC_TOKEN")
    assert await get_token() == oidc_token
    assert args.read_text(encoding="utf-8").splitlines() == CLI_ARGS
    assert not legacy_http.called


@pytest.mark.parametrize(
    ("status", "diagnostic"),
    [
        pytest.param(0, None, id="missing-cli"),
        pytest.param(1, "Unknown subcommand\n", id="unsupported-command"),
        pytest.param(
            2, "Error: Please specify a valid subcommand: list | add | remove\n", id="old-cli"
        ),
    ],
)
async def test_refresh_falls_back_to_legacy_http(
    get_token: Callable[[], Awaitable[str]],
    legacy_http: Route,
    oidc_token: str,
    tmp_path: Path,
    status: int,
    diagnostic: str | None,
) -> None:
    args = _install_cli(tmp_path, stderr=diagnostic, status=status) if diagnostic else None

    assert await get_token() == oidc_token
    assert legacy_http.call_count == 1
    if args is not None:
        assert args.read_text(encoding="utf-8").splitlines() == CLI_ARGS


@pytest.mark.parametrize(
    ("config", "dpop_flag", "storage"),
    [
        pytest.param({"dpopLogin": True}, None, None, id="saved-dpop"),
        pytest.param({"dpopLogin": False}, "1", None, id="forced-dpop"),
        pytest.param({"credStorage": "keyring"}, "0", None, id="saved-keyring"),
        pytest.param({"credStorage": "file"}, "0", "keyring", id="forced-keyring"),
    ],
)
async def test_refresh_never_sends_legacy_bearer_for_cli_managed_credentials(
    get_token: Callable[[], Awaitable[str]],
    cli_config: Path,
    legacy_http: Route,
    monkeypatch: pytest.MonkeyPatch,
    config: dict[str, object],
    dpop_flag: str | None,
    storage: str | None,
) -> None:
    (cli_config / "config.json").write_text(json.dumps(config), encoding="utf-8")
    if dpop_flag is not None:
        monkeypatch.setenv("__VERCEL_FF_DPOP", dpop_flag)
    if storage is not None:
        monkeypatch.setenv("VERCEL_TOKEN_STORAGE", storage)

    with pytest.raises(VercelOidcTokenError):
        await get_token()
    assert not legacy_http.called


async def test_refresh_can_fall_back_when_saved_dpop_is_disabled(
    get_token: Callable[[], Awaitable[str]],
    cli_config: Path,
    legacy_http: Route,
    oidc_token: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    (cli_config / "config.json").write_text('{"dpopLogin": true}', encoding="utf-8")
    monkeypatch.setenv("__VERCEL_FF_DPOP", "0")

    assert await get_token() == oidc_token
    assert legacy_http.call_count == 1


@pytest.mark.parametrize("symlink", [False, True], ids=["checkout-entry", "symlink-to-checkout"])
async def test_refresh_does_not_run_cli_from_checkout(
    get_token: Callable[[], Awaitable[str]],
    legacy_http: Route,
    oidc_token: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    symlink: bool,
) -> None:
    checkout = Path.cwd()
    (checkout / ".git").mkdir()
    nested = checkout / "nested"
    nested.mkdir()
    monkeypatch.chdir(nested)
    untrusted = checkout / "bin/vercel"
    args = _install_cli(tmp_path, stdout=json.dumps({"token": oidc_token}), executable=untrusted)
    if symlink:
        (tmp_path / "bin/vercel").symlink_to(untrusted)
    else:
        monkeypatch.setenv("PATH", str(untrusted.parent))

    assert await get_token() == oidc_token
    assert legacy_http.call_count == 1
    assert not args.exists()


async def test_async_refresh_does_not_run_blocking_subprocess_on_event_loop(
    tmp_path: Path, oidc_token: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    _install_cli(tmp_path, stdout=json.dumps({"token": oidc_token}))
    loop_thread = threading.get_ident()
    run = subprocess.run

    def run_off_loop(*args: Any, **kwargs: Any) -> subprocess.CompletedProcess[str]:
        assert threading.get_ident() != loop_thread
        return run(*args, **kwargs)

    monkeypatch.setattr(subprocess, "run", run_off_loop)

    assert await get_vercel_oidc_token_async() == oidc_token


@pytest.mark.parametrize(
    ("status", "stdout", "stderr"),
    [
        pytest.param(
            1, "", "Error: No existing credentials found. Please run vercel login.", id="auth"
        ),
        pytest.param(1, "", "Error: Project not found.", id="project"),
        pytest.param(
            2,
            "",
            "Error: Please specify a valid subcommand: inspect | list | add | remove | token",
            id="usage-error-token-is-supported",
        ),
        pytest.param(1, "", "Error: request failed: ECONNRESET", id="network"),
        pytest.param(0, "not JSON", "", id="invalid-json"),
        pytest.param(0, '{"token": 7}', "", id="invalid-token-field"),
    ],
)
async def test_refresh_does_not_fall_back_on_cli_failure(
    get_token: Callable[[], Awaitable[str]],
    legacy_http: Route,
    tmp_path: Path,
    status: int,
    stdout: str,
    stderr: str,
) -> None:
    args = _install_cli(tmp_path, stdout=stdout, stderr=stderr, status=status)

    with pytest.raises(VercelOidcTokenError) as error:
        await get_token()
    if stderr:
        assert stderr in str(error.value)
    assert not os.environ["VERCEL_OIDC_TOKEN"]
    assert args.is_file()
    assert not legacy_http.called
