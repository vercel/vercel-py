from __future__ import annotations

from typing import NamedTuple

import threading
import time

from vercel.headers import get_headers
from vercel.oidc import get_token_payload
from vercel.oidc.utils import is_expired


class _RequestToken(NamedTuple):
    token: str
    expires_at: int | float


class _BackgroundTokenCache:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._cached: _RequestToken | None = None

    def remember(self, token: str, expires_at: float) -> None:
        with self._lock:
            if time.time() < expires_at < float("inf") and (
                self._cached is None or expires_at > self._cached.expires_at
            ):
                self._cached = _RequestToken(token, expires_at)

    def get(self) -> str | None:
        with self._lock:
            if self._cached is None:
                return None
            if self._cached.expires_at <= time.time():
                self._cached = None
                return None
            try:
                # Queue uses the full OIDC getter, including its refresh buffer.
                if not is_expired({"exp": self._cached.expires_at}):
                    return self._cached.token
            except OverflowError:
                self._cached = None
            return None

    def clear(self) -> None:
        with self._lock:
            self._cached = None


_cache = _BackgroundTokenCache()


def remember_request_token() -> bool:
    """Remember cacheable request tokens and report whether a live header is present."""
    token = None
    for name, value in (get_headers() or {}).items():
        if name.lower() == "x-vercel-oidc-token":
            token = value
    if not token:
        return False
    try:
        payload = get_token_payload(token)
    except (ValueError, RecursionError):
        return True
    expires_at = payload.get("exp") if isinstance(payload, dict) else None
    if isinstance(expires_at, (int, float)):
        _cache.remember(token, expires_at)
    return True


def get_cached_background_token() -> str | None:
    return _cache.get()


def reset_oidc_cache_for_tests() -> None:
    _cache.clear()
