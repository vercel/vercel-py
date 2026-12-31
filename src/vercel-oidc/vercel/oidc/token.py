from __future__ import annotations

import errno
import json
import math
import os
import re
import subprocess
import sys
import threading
import time
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

import httpx2 as httpx
from anyio import to_thread

from vercel.headers import get_headers

from .types import ProjectInfo, VercelTokenResponse
from .utils import (
    _find_root_dir,
    find_project_info,
    get_token_payload,
    get_vercel_cli_token,
    get_vercel_data_dir,
    is_expired,
    load_token,
    requires_cli_login,
    save_token,
)

BASE_URL = "https://api.vercel.com/v1"
_cached_oidc_token_lock = threading.Lock()
_cached_oidc_token: str | None = None
_cached_oidc_payload: dict[str, Any] | None = None
_FILE_TOKEN_REFRESH_BUFFER = 60.0
_FILE_TOKEN_RETRY_INTERVAL = 30.0
_file_token_lock = threading.Lock()
_cached_file_token: tuple[str, float] | None = None
_file_token_retry_at: float | None = None


class VercelOidcTokenError(Exception):
    def __init__(self, message: str, cause: Exception | None = None):
        if cause is not None:
            message = f"{message}: {cause}"
        super().__init__(message)
        self.cause = cause


class _CliUnavailableError(VercelOidcTokenError):
    """The CLI is missing or exited with a positive status."""


def get_vercel_oidc_token_from_context() -> str:
    try:
        return _get_ambient_oidc_token()
    except VercelOidcTokenError:
        token = _get_file_oidc_token()
        if token is not None:
            return token
        raise


def _get_ambient_oidc_token() -> str:
    # Prefer request header registered in the OIDC context,
    # fall back to environment variable like the TypeScript SDK.
    token_from_header = _token_from_headers(get_headers())
    if token_from_header:
        token = _select_header_or_cached_token(token_from_header)
        if token is not None:
            return token
    else:
        token_from_cache = _get_cached_unexpired_token()
        if token_from_cache is not None:
            return token_from_cache

    token_from_env = os.getenv("VERCEL_OIDC_TOKEN")
    if not token_from_env:
        raise VercelOidcTokenError(
            "The 'x-vercel-oidc-token' header is missing from the request. "
            "Do you have the OIDC option enabled in the Vercel project settings?"
        )
    return token_from_env


def _read_file_oidc_token() -> tuple[str, float] | None:
    path = os.getenv("VERCEL_OIDC_TOKEN_FILE")
    if not path:
        return None
    try:
        token = Path(path).read_text(encoding="utf-8").strip()
        payload = get_token_payload(token)
        if not isinstance(payload, dict):
            return None
        exp = payload.get("exp")
        if isinstance(exp, bool) or not isinstance(exp, (int, float)):
            return None
        expires_at = float(exp)
        if not math.isfinite(expires_at):
            return None
        return token, expires_at
    except (OSError, ValueError, OverflowError):
        return None


def _get_file_oidc_token() -> str | None:
    with _file_token_lock:
        global _cached_file_token, _file_token_retry_at
        now = time.time()
        if _cached_file_token is not None and _cached_file_token[1] <= now:
            _cached_file_token = None
            _file_token_retry_at = None
        refresh_due = (
            _cached_file_token is None or now >= _cached_file_token[1] - _FILE_TOKEN_REFRESH_BUFFER
        )
        if refresh_due and (
            _file_token_retry_at is None or time.monotonic() >= _file_token_retry_at
        ):
            candidate = _read_file_oidc_token()
            now = time.time()
            if _cached_file_token is not None and _cached_file_token[1] <= now:
                _cached_file_token = None
            if candidate is not None and candidate[1] > now and candidate != _cached_file_token:
                _cached_file_token = candidate
                _file_token_retry_at = None
            else:
                _file_token_retry_at = time.monotonic() + _FILE_TOKEN_RETRY_INTERVAL
        return _cached_file_token[0] if _cached_file_token is not None else None


@runtime_checkable
class _KeyedHeaders(Protocol):
    def keys(self) -> Iterable[object]: ...
    def __getitem__(self, key: object, /) -> str: ...


def _token_from_headers(headers: object) -> str | None:
    if not headers:
        return None
    lower_headers: dict[str, str] = {}
    if isinstance(headers, Mapping):
        for k, v in headers.items():
            lower_headers[str(k).lower()] = v
    elif isinstance(headers, (list, tuple)):
        for item in headers:
            if isinstance(item, (list, tuple)) and len(item) == 2:
                k, v = item
                lower_headers[str(k).lower()] = v
    elif isinstance(headers, _KeyedHeaders):
        for k in headers.keys():
            lower_headers[str(k).lower()] = headers[k]
    return lower_headers.get("x-vercel-oidc-token")


def _select_header_or_cached_token(token: str) -> str | None:
    try:
        payload = get_token_payload(token)
    except Exception:
        return token
    if _is_past_expiration(payload):
        return _get_cached_unexpired_token()

    with _cached_oidc_token_lock:
        global _cached_oidc_payload, _cached_oidc_token
        if _cached_oidc_token is None or _cached_oidc_payload is None:
            _cached_oidc_token = token
            _cached_oidc_payload = payload
            return token
        if _is_past_expiration(_cached_oidc_payload):
            _cached_oidc_token = token
            _cached_oidc_payload = payload
            return token
        if _expires_after(payload, _cached_oidc_payload):
            _cached_oidc_token = token
            _cached_oidc_payload = payload
            return token
        return _cached_oidc_token


def _get_cached_unexpired_token() -> str | None:
    with _cached_oidc_token_lock:
        global _cached_oidc_payload, _cached_oidc_token
        if _cached_oidc_token is None or _cached_oidc_payload is None:
            return None
        if _is_past_expiration(_cached_oidc_payload):
            _cached_oidc_token = None
            _cached_oidc_payload = None
            return None
        return _cached_oidc_token


def _is_past_expiration(payload: dict[str, Any]) -> bool:
    exp = payload.get("exp")
    if not isinstance(exp, (int, float)):
        return True
    return exp <= time.time()


def _expires_after(left: dict[str, Any], right: dict[str, Any]) -> bool:
    left_exp = left.get("exp")
    right_exp = right.get("exp")
    if not isinstance(left_exp, (int, float)):
        return False
    if not isinstance(right_exp, (int, float)):
        return True
    return left_exp > right_exp


def _clear_cached_oidc_token() -> None:
    with _cached_oidc_token_lock:
        global _cached_oidc_payload, _cached_oidc_token
        _cached_oidc_token = None
        _cached_oidc_payload = None
    with _file_token_lock:
        global _cached_file_token, _file_token_retry_at
        _cached_file_token = None
        _file_token_retry_at = None


# for TS parity
get_vercel_oidc_token_sync = get_vercel_oidc_token_from_context


def _local_project_and_token() -> tuple[ProjectInfo, VercelTokenResponse | None]:
    project = find_project_info()
    for kind, identifier in (("project", project["projectId"]), ("team", project["teamId"])):
        if (kind == "project" or identifier) and not re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9._-]*", identifier or ""
        ):
            raise VercelOidcTokenError(
                f"Invalid {kind} ID or name. Try re-linking with `vercel link`"
            )
    cached = load_token(project["projectId"])
    if cached and not is_expired(get_token_payload(cached.token)):
        return project, cached
    return project, None


def _cli_path() -> tuple[Path | None, str]:
    # Neither the executable nor its child PATH should come from the checkout.
    cwd = Path.cwd()
    checkout = next(
        (parent for parent in (cwd, *cwd.parents) if (parent / ".git").exists()),
        Path(_find_root_dir() or cwd),
    ).resolve()
    entries = []
    for entry in os.environ.get("PATH", "").split(os.pathsep):
        directory = Path(entry)
        if not directory.is_absolute():
            continue
        resolved = directory.resolve()
        if any(
            path.is_relative_to(checkout) or path.parts[-2:] == ("node_modules", ".bin")
            for path in (directory, resolved)
        ):
            continue
        entries.append(directory)

    path_env = os.pathsep.join(map(str, entries))
    names = ("vercel.cmd", "vercel.exe", "vercel") if sys.platform == "win32" else ("vercel",)
    for name in names:
        for directory in entries:
            candidate = directory / name
            if candidate.is_file() and os.access(candidate, os.X_OK):
                resolved = candidate.resolve()
                if not resolved.is_relative_to(checkout):
                    return candidate, path_env
    return None, path_env


def _get_cli_oidc_token(project: ProjectInfo) -> VercelTokenResponse:
    binary, path_env = _cli_path()
    if binary is None:
        raise _CliUnavailableError("Vercel CLI not found on PATH")

    command = [str(binary), "project", "token", project["projectId"], "--format=json"]
    if team_id := project["teamId"]:
        command.extend(("--scope", team_id))
    try:
        result = subprocess.run(
            command,
            env={**os.environ, "PATH": path_env},
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=30,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        if isinstance(error, FileNotFoundError) or (
            isinstance(error, OSError) and error.errno == errno.ENOENT
        ):
            raise _CliUnavailableError("Vercel CLI could not be found", error) from error
        raise VercelOidcTokenError("Could not run `vercel project token`", error) from error

    if result.returncode < 0:
        raise VercelOidcTokenError(
            f"`vercel project token` was terminated by signal {-result.returncode}"
        )
    if result.returncode > 0:
        detail = result.stderr.decode(errors="replace").strip()
        message = f"`vercel project token` failed (exit code {result.returncode})"
        raise _CliUnavailableError(f"{message}: {detail}" if detail else message)

    try:
        data = json.loads(result.stdout)
    except ValueError:
        raise VercelOidcTokenError("`vercel project token` returned invalid JSON") from None
    token = data.get("token") if isinstance(data, dict) else None
    if not isinstance(token, str) or not token.strip() or "\0" in token:
        raise VercelOidcTokenError("`vercel project token` did not return a valid token string")
    try:
        payload = get_token_payload(token)
        exp = payload.get("exp") if isinstance(payload, dict) else None
        if (
            isinstance(exp, bool)
            or not isinstance(exp, (int, float))
            or not math.isfinite(exp * 1000)
        ):
            raise ValueError("Invalid expiration claim")
    except (ValueError, OverflowError):
        raise VercelOidcTokenError(
            "`vercel project token` returned an invalid OIDC token"
        ) from None
    return VercelTokenResponse(token=token)


def _get_cli_oidc_or_legacy_bearer(project: ProjectInfo) -> VercelTokenResponse | str:
    try:
        return _get_cli_oidc_token(project)
    except _CliUnavailableError:
        data_dir = get_vercel_data_dir()
        try:
            cli_login_required = requires_cli_login(data_dir)
        except (OSError, ValueError):
            # An unusable config cannot confirm a file-backed login, so keep the CLI error.
            cli_login_required = True
        if not cli_login_required and (auth_token := get_vercel_cli_token(data_dir)):
            return auth_token
        raise


def refresh_token() -> None:
    project, token = _local_project_and_token()
    if token is None:
        result = _get_cli_oidc_or_legacy_bearer(project)
        token = (
            fetch_vercel_oidc_token(result, project["projectId"], project["teamId"])
            if isinstance(result, str)
            else result
        )
        save_token(token, project["projectId"])
    os.environ["VERCEL_OIDC_TOKEN"] = token.token


async def refresh_token_async() -> None:
    project, token = await to_thread.run_sync(_local_project_and_token)
    if token is None:
        result = await to_thread.run_sync(_get_cli_oidc_or_legacy_bearer, project)
        token = (
            await fetch_vercel_oidc_token_async(result, project["projectId"], project["teamId"])
            if isinstance(result, str)
            else result
        )
        await to_thread.run_sync(save_token, token, project["projectId"])
    os.environ["VERCEL_OIDC_TOKEN"] = token.token


def get_vercel_oidc_token() -> str:
    token = ""
    err: Exception | None = None
    try:
        token = _get_ambient_oidc_token()
    except Exception as e:
        err = e
    try:
        if not token or is_expired(get_token_payload(token)):
            file_token = _get_file_oidc_token()
            if file_token is not None:
                return file_token
            # Only attempt refresh in environments that look like local dev with a .vercel folder
            try:
                _ = find_project_info()
            except Exception as e:
                # Preserve the original context error and surface an actionable message
                if err and isinstance(err, Exception) and getattr(err, "message", None):
                    e.args = (f"{err}\n{e}",)
                raise VercelOidcTokenError(
                    "Missing OIDC request header and no local project context (.vercel) available",
                    e,
                ) from e
            refresh_token()
            token = get_vercel_oidc_token_from_context()
    except Exception as e:
        if err and isinstance(e, Exception) and getattr(err, "message", None):
            e.args = (f"{err}\n{e}",)
        raise VercelOidcTokenError("Failed to refresh OIDC token", e) from e
    return token


async def get_vercel_oidc_token_async() -> str:
    token = ""
    err: Exception | None = None
    try:
        token = _get_ambient_oidc_token()
    except Exception as e:
        err = e
    try:
        if not token or is_expired(get_token_payload(token)):
            file_token = await to_thread.run_sync(_get_file_oidc_token)
            if file_token is not None:
                return file_token
            # Only attempt refresh in environments that look like local dev with a .vercel folder
            try:
                await to_thread.run_sync(find_project_info)
            except Exception as e:
                if err and isinstance(err, Exception) and getattr(err, "message", None):
                    e.args = (f"{err}\n{e}",)
                raise VercelOidcTokenError(
                    "Missing OIDC request header and no local project context (.vercel) available",
                    e,
                ) from e
            await refresh_token_async()
            token = get_vercel_oidc_token_from_context()
    except Exception as e:
        if err and isinstance(e, Exception) and getattr(err, "message", None):
            e.args = (f"{err}\n{e}",)
        raise VercelOidcTokenError("Failed to refresh OIDC token", e) from e
    return token


def fetch_vercel_oidc_token(
    auth_token: str, project_id: str, team_id: str | None
) -> VercelTokenResponse:
    url = f"{BASE_URL}/projects/{project_id}/token?source=vercel-oidc-refresh"
    if team_id:
        url += f"&teamId={team_id}"
    with httpx.Client(timeout=httpx.Timeout(30.0)) as client:
        r = client.post(url, headers={"authorization": f"Bearer {auth_token}"})
        if not (200 <= r.status_code < 300):
            raise RuntimeError(f"Failed to refresh OIDC token: {r.status_code} {r.reason_phrase}")
        data = r.json()
        if not isinstance(data, dict) or not isinstance(data.get("token"), str):
            raise TypeError("Expected a string-valued token property")
        return VercelTokenResponse(token=data["token"])


async def fetch_vercel_oidc_token_async(
    auth_token: str, project_id: str, team_id: str | None
) -> VercelTokenResponse:
    url = f"{BASE_URL}/projects/{project_id}/token?source=vercel-oidc-refresh"
    if team_id:
        url += f"&teamId={team_id}"
    async with httpx.AsyncClient(timeout=httpx.Timeout(30.0)) as client:
        r = await client.post(url, headers={"authorization": f"Bearer {auth_token}"})
        if not (200 <= r.status_code < 300):
            raise RuntimeError(f"Failed to refresh OIDC token: {r.status_code} {r.reason_phrase}")
        data = r.json()
        if not isinstance(data, dict) or not isinstance(data.get("token"), str):
            raise TypeError("Expected a string-valued token property")
        return VercelTokenResponse(token=data["token"])


def decode_oidc_payload(token: str) -> dict:
    return get_token_payload(token)
