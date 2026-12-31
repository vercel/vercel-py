"""A failing CLI must be reported even when the CLI's config is unusable."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

from vercel.oidc import VercelOidcTokenError, get_vercel_oidc_token
from vercel.oidc.aio import refresh_token as refresh_token_async
from vercel.oidc.token import _clear_cached_oidc_token, _CliUnavailableError


@pytest.fixture(autouse=True)
def cli_config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Linked project, no saved auth.json token, and a CLI that exits with 7."""
    if sys.platform == "win32":
        pytest.skip("fake PATH executable uses a POSIX shebang")
    for name in (
        "VERCEL_OIDC_TOKEN",
        "VERCEL_OIDC_TOKEN_FILE",
        "VERCEL_TOKEN_STORAGE",
        "__VERCEL_FF_DPOP",
        "XDG_DATA_DIRS",
    ):
        monkeypatch.delenv(name, raising=False)
    _clear_cached_oidc_token()

    project = tmp_path / "project"
    (project / ".vercel").mkdir(parents=True)
    (project / ".vercel/project.json").write_text(
        '{"projectId": "prj_123", "orgId": "team_123"}', encoding="utf-8"
    )
    monkeypatch.chdir(project)

    data = tmp_path / "data"
    config = data / "com.vercel.cli"
    config.mkdir(parents=True)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("XDG_DATA_HOME", str(data))

    cli = tmp_path / "bin/vercel"
    cli.parent.mkdir()
    cli.write_text("#!/bin/sh\nprintf 'CLI login failed' >&2\nexit 7\n", encoding="utf-8")
    cli.chmod(0o755)
    monkeypatch.setenv("PATH", str(cli.parent))
    return config


@pytest.mark.parametrize(
    ("config_text", "storage"),
    [
        pytest.param("", None, id="empty-config"),
        pytest.param('{"credStorage": "file"', None, id="truncated-config"),
        pytest.param("[]", None, id="non-object-config"),
        pytest.param("{}", "", id="blank-storage-variable"),
    ],
)
def test_cli_error_is_surfaced_when_cli_config_is_unusable(
    cli_config: Path, monkeypatch: pytest.MonkeyPatch, config_text: str, storage: str | None
) -> None:
    (cli_config / "config.json").write_text(config_text, encoding="utf-8")
    if storage is not None:
        monkeypatch.setenv("VERCEL_TOKEN_STORAGE", storage)

    message = ""
    cause: Exception | None = None
    try:
        get_vercel_oidc_token()
    except VercelOidcTokenError as error:
        message = str(error)
        cause = error.cause

    assert message == (
        "Failed to refresh OIDC token: "
        "`vercel project token` failed (exit code 7): CLI login failed"
    )
    assert isinstance(cause, _CliUnavailableError)


async def test_async_refresh_raises_cli_error_when_cli_config_is_unusable(
    cli_config: Path,
) -> None:
    (cli_config / "config.json").write_text("", encoding="utf-8")

    message = ""
    try:
        await refresh_token_async()
    except Exception as error:
        message = str(error)

    assert message == "`vercel project token` failed (exit code 7): CLI login failed"
