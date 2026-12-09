from __future__ import annotations

import os
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import httpx2 as httpx
from anyio import to_thread

from vercel.headers import get_headers

from .types import VercelTokenResponse
from .utils import (
    find_project_info,
    get_token_payload,
    get_vercel_cli_token,
    is_expired,
    load_token,
    save_token,
)

BASE_URL = "https://api.vercel.com/v1"


class VercelOidcTokenError(Exception):
    def __init__(self, message: str, cause: Exception | None = None):
        if cause is not None:
            message = f"{message}: {cause}"
        super().__init__(message)
        self.cause = cause


def get_vercel_oidc_token_from_context() -> str:
    token = _get_header_oidc_token() or _read_file_oidc_token() or os.getenv("VERCEL_OIDC_TOKEN")
    if not token:
        raise VercelOidcTokenError(
            "The 'x-vercel-oidc-token' header is missing from the request. "
            "Do you have the OIDC option enabled in the Vercel project settings?"
        )
    return token


def _get_header_oidc_token() -> str | None:
    return _token_from_headers(get_headers()) or None


def _read_file_oidc_token() -> str | None:
    path = os.getenv("VERCEL_OIDC_TOKEN_FILE")
    if not path:
        return None
    token = Path(path).read_text(encoding="utf-8").strip()
    if not token:
        raise VercelOidcTokenError(f"The Vercel OIDC token file is empty: {path}")
    return token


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
    elif hasattr(headers, "keys") and hasattr(headers, "__getitem__"):
        for k in headers.keys():
            v = headers[k]
            lower_headers[str(k).lower()] = v
    return lower_headers.get("x-vercel-oidc-token")


def _is_past_expiration(payload: dict[str, Any]) -> bool:
    exp = payload.get("exp")
    if not isinstance(exp, (int, float)):
        return True
    return exp <= time.time()


# for TS parity
get_vercel_oidc_token_sync = get_vercel_oidc_token_from_context


def refresh_token() -> None:
    project = find_project_info()
    project_id: str = project["projectId"]
    team_id = project.get("teamId")

    maybe = load_token(project_id)
    if not maybe or is_expired(get_token_payload(maybe.token)):
        auth_token = get_vercel_cli_token()
        if not auth_token:
            raise VercelOidcTokenError("Failed to refresh OIDC token: login to vercel cli")
        if not project_id:
            raise VercelOidcTokenError("Failed to refresh OIDC token: project id not found")
        new_token = fetch_vercel_oidc_token(auth_token, project_id, team_id)
        if not new_token:
            raise VercelOidcTokenError("Failed to refresh OIDC token")
        save_token(new_token, project_id)
        os.environ["VERCEL_OIDC_TOKEN"] = new_token.token
    else:
        os.environ["VERCEL_OIDC_TOKEN"] = maybe.token


async def refresh_token_async() -> None:
    project = find_project_info()
    project_id: str = project["projectId"]
    team_id = project.get("teamId")

    maybe = load_token(project_id)
    if not maybe or is_expired(get_token_payload(maybe.token)):
        auth_token = get_vercel_cli_token()
        if not auth_token:
            raise VercelOidcTokenError("Failed to refresh OIDC token: login to vercel cli")
        if not project_id:
            raise VercelOidcTokenError("Failed to refresh OIDC token: project id not found")
        new_token = await fetch_vercel_oidc_token_async(auth_token, project_id, team_id)
        if not new_token:
            raise VercelOidcTokenError("Failed to refresh OIDC token")
        save_token(new_token, project_id)
        os.environ["VERCEL_OIDC_TOKEN"] = new_token.token
    else:
        os.environ["VERCEL_OIDC_TOKEN"] = maybe.token


def get_vercel_oidc_token() -> str:
    header = _get_header_oidc_token()
    token_from_file = _read_file_oidc_token() if header is None else None
    token = header or token_from_file or os.getenv("VERCEL_OIDC_TOKEN")
    is_token_expired = _is_past_expiration if token_from_file is not None else is_expired
    try:
        if not token or is_token_expired(get_token_payload(token)):
            _require_linked_project()
            refresh_token()
            token = os.environ["VERCEL_OIDC_TOKEN"]
    except Exception as e:
        raise VercelOidcTokenError("Failed to refresh OIDC token", e) from e
    return token


async def get_vercel_oidc_token_async() -> str:
    header = _get_header_oidc_token()
    token_from_file = await to_thread.run_sync(_read_file_oidc_token) if header is None else None
    token = header or token_from_file or os.getenv("VERCEL_OIDC_TOKEN")
    is_token_expired = _is_past_expiration if token_from_file is not None else is_expired
    try:
        if not token or is_token_expired(get_token_payload(token)):
            _require_linked_project()
            await refresh_token_async()
            token = os.environ["VERCEL_OIDC_TOKEN"]
    except Exception as e:
        raise VercelOidcTokenError("Failed to refresh OIDC token", e) from e
    return token


def _require_linked_project() -> None:
    try:
        find_project_info()
    except Exception as e:
        raise VercelOidcTokenError(
            "Missing OIDC request header and no local project context (.vercel) available",
            e,
        ) from e


def fetch_vercel_oidc_token(
    auth_token: str, project_id: str, team_id: str | None
) -> VercelTokenResponse | None:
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
) -> VercelTokenResponse | None:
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
