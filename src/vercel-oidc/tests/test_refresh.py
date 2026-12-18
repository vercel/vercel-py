from __future__ import annotations

import errno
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
from vercel.oidc.utils import load_token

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
        pytest.param(23, "", id="no-diagnostic"),
        pytest.param(1, "Error: Project not found.", id="project-error"),
        pytest.param(2, "Error: unknown or unexpected option: --format", id="old-cli"),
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
    args = (
        _install_cli(tmp_path, stderr=diagnostic, status=status) if diagnostic is not None else None
    )

    assert await get_token() == oidc_token
    assert legacy_http.call_count == 1
    if args is not None:
        assert args.read_text(encoding="utf-8").splitlines() == CLI_ARGS


async def test_refresh_falls_back_when_cli_cannot_be_spawned(
    get_token: Callable[[], Awaitable[str]],
    legacy_http: Route,
    oidc_token: str,
    tmp_path: Path,
) -> None:
    _install_cli(tmp_path)
    cli = tmp_path / "bin/vercel"
    cli.write_text("#!/nonexistent/vercel-test-interpreter\n", encoding="utf-8")

    assert await get_token() == oidc_token
    assert legacy_http.call_count == 1


@pytest.mark.parametrize("has_cli", [False, True], ids=["missing-cli", "nonzero-exit"])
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
    has_cli: bool,
    tmp_path: Path,
) -> None:
    (cli_config / "config.json").write_text(json.dumps(config), encoding="utf-8")
    if dpop_flag is not None:
        monkeypatch.setenv("__VERCEL_FF_DPOP", dpop_flag)
    if storage is not None:
        monkeypatch.setenv("VERCEL_TOKEN_STORAGE", storage)

    diagnostic = "CLI login failed" if has_cli else "Vercel CLI not found"
    if has_cli:
        _install_cli(tmp_path, stderr=diagnostic, status=7)

    with pytest.raises(VercelOidcTokenError, match=diagnostic):
        await get_token()
    assert not legacy_http.called


async def test_refresh_keeps_cli_error_when_legacy_token_is_missing(
    get_token: Callable[[], Awaitable[str]], cli_config: Path, legacy_http: Route, tmp_path: Path
) -> None:
    (cli_config / "auth.json").unlink()
    _install_cli(tmp_path, stderr="Project not found", status=7)

    with pytest.raises(VercelOidcTokenError, match=r"exit code 7.*Project not found"):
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


async def test_refresh_preserves_cli_shim_name(
    get_token: Callable[[], Awaitable[str]], legacy_http: Route, oidc_token: str, tmp_path: Path
) -> None:
    shim = tmp_path / "shim"
    _install_cli(tmp_path, executable=shim)
    shim.write_text(
        '#!/bin/sh\n[ "${0##*/}" = vercel ] || exit 1\n'
        f"printf '%s' {shlex.quote(json.dumps({'token': oidc_token}))}\n",
        encoding="utf-8",
    )
    (tmp_path / "bin/vercel").symlink_to(shim)

    assert await get_token() == oidc_token
    assert not legacy_http.called


async def test_async_refresh_does_not_run_blocking_subprocess_on_event_loop(
    tmp_path: Path, oidc_token: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    _install_cli(tmp_path, stdout=json.dumps({"token": oidc_token}))
    loop_thread = threading.get_ident()
    run = subprocess.run

    def run_off_loop(*args: Any, **kwargs: Any) -> subprocess.CompletedProcess[bytes]:
        assert threading.get_ident() != loop_thread
        return run(*args, **kwargs)

    monkeypatch.setattr(subprocess, "run", run_off_loop)

    assert await get_vercel_oidc_token_async() == oidc_token


@pytest.mark.parametrize(
    ("stdout", "diagnostic"),
    [
        pytest.param("not JSON", "invalid JSON", id="invalid-json"),
        pytest.param("", "invalid JSON", id="empty-stdout"),
        pytest.param('{"token": 7}', "valid token string", id="invalid-token-field"),
        pytest.param('{"token": ""}', "valid token string", id="empty-token"),
        pytest.param('{"token": "  "}', "valid token string", id="blank-token"),
        pytest.param(json.dumps({"token": "token\0"}), "valid token string", id="nul-token"),
    ],
)
async def test_refresh_rejects_invalid_cli_output_without_fallback(
    get_token: Callable[[], Awaitable[str]],
    legacy_http: Route,
    tmp_path: Path,
    stdout: str,
    diagnostic: str,
) -> None:
    _install_cli(tmp_path, stdout=stdout)

    with pytest.raises(VercelOidcTokenError, match=diagnostic):
        await get_token()
    assert os.environ["VERCEL_OIDC_TOKEN"] == ""
    assert load_token("prj_123") is None
    assert not legacy_http.called


@pytest.mark.parametrize(
    "invalid_token",
    [
        pytest.param("not-a-jwt", id="unparseable-jwt"),
        pytest.param(f"header.{b64url(b'{}')}.signature", id="missing-expiration"),
    ],
)
async def test_refresh_retries_after_invalid_cli_jwt(
    get_token: Callable[[], Awaitable[str]],
    legacy_http: Route,
    oidc_token: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    invalid_token: str,
) -> None:
    monkeypatch.delenv("VERCEL_OIDC_TOKEN")
    _install_cli(tmp_path, stdout=json.dumps({"token": invalid_token}))

    with pytest.raises(VercelOidcTokenError, match="invalid OIDC token"):
        await get_token()
    assert "VERCEL_OIDC_TOKEN" not in os.environ
    assert load_token("prj_123") is None

    _install_cli(tmp_path, stdout=json.dumps({"token": oidc_token}))
    assert await get_token() == oidc_token
    assert not legacy_http.called


async def test_refresh_does_not_fall_back_on_signal(
    get_token: Callable[[], Awaitable[str]], legacy_http: Route, tmp_path: Path
) -> None:
    _install_cli(tmp_path)
    (tmp_path / "bin/vercel").write_text('#!/bin/sh\nkill -TERM "$$"\n', encoding="utf-8")

    with pytest.raises(VercelOidcTokenError, match="terminated by signal"):
        await get_token()
    assert not legacy_http.called


@pytest.mark.parametrize(
    ("failure", "diagnostic"),
    [
        pytest.param(
            PermissionError(errno.EACCES, "Permission denied"), "Permission denied", id="permission"
        ),
        pytest.param(subprocess.TimeoutExpired("vercel", 30), "timed out", id="timeout"),
    ],
)
async def test_refresh_does_not_fall_back_on_spawn_failure(
    get_token: Callable[[], Awaitable[str]],
    legacy_http: Route,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: Exception,
    diagnostic: str,
) -> None:
    _install_cli(tmp_path)

    def fail(*args: Any, **kwargs: Any) -> subprocess.CompletedProcess[bytes]:
        raise failure

    monkeypatch.setattr(subprocess, "run", fail)
    with pytest.raises(VercelOidcTokenError, match=diagnostic):
        await get_token()
    assert not legacy_http.called
