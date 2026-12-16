"""Authentication of Runtime Cache requests as the running workload.

Runtime Cache accepts a Vercel OIDC token as the credential of a request, as
long as the token was issued for Runtime Cache. The token of a workload was
issued for another audience, so it is exchanged for one with the audience of
Runtime Cache, and that token is sent as ``Authorization: Bearer <token>``.

The clients authenticate this way where the environment configures an
endpoint but no request headers, which would say how to authenticate instead.
"""

from __future__ import annotations

import threading
from collections.abc import AsyncGenerator, Callable, Generator
from datetime import UTC, datetime, timedelta

import anyio
import httpx2 as httpx

from vercel.headers import HeadersContext, get_headers
from vercel.oidc import (
    VercelOidcTokenError,
    exchange_vercel_oidc_token,
    get_vercel_oidc_token,
    get_vercel_oidc_token_sync,
)

from .cache_build import RuntimeCacheError

# The audience Runtime Cache requires of a Vercel OIDC token. The workload's
# own token has another one, so the service rejects it.
AUDIENCE = "https://runtime-cache.vercel.com"
# How long one token exchange waits for the connection, and for each part of
# the response. An exchange isn't bound to the operation that started it, so
# it needs a limit of its own.
EXCHANGE_TIMEOUT = timedelta(seconds=10)
# How long before its expiry a token stops being reused, so that a request sent
# with it arrives while the service still accepts it.
EXPIRY_MARGIN = timedelta(minutes=1)
# How often an async operation checks whether the exchange it waits for is over.
_POLL_INTERVAL = 0.01


def has_workload_token() -> bool:
    """Report whether the workload has a Vercel OIDC token to authenticate with.

    This looks at the request header, ``VERCEL_OIDC_TOKEN`` and the token file,
    and sends no request.
    """
    try:
        get_vercel_oidc_token_sync()
    except VercelOidcTokenError:
        return False
    return True


class WorkloadAuth(httpx.Auth):
    """Authenticates requests as the running workload.

    It exchanges the Vercel OIDC token of the workload for one whose audience
    is Runtime Cache, and reuses that token until shortly before it expires.

    One instance serves every client of the process, so that they share the
    token. It can be used from several threads and event loops at once.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        # `_token` authenticates the operations that start before `_reuse_until`.
        self._token: str | None = None
        self._reuse_until: datetime | None = None
        # The exchange in progress, which every operation that needs a new
        # token waits for. It is None when none is in progress.
        self._pending: _Exchange | None = None

    def sync_auth_flow(
        self, request: httpx.Request
    ) -> Generator[httpx.Request, httpx.Response, None]:
        pending = self._token_or_exchange()
        if not isinstance(pending, str):
            pending.done.wait()
        request.headers["Authorization"] = f"Bearer {_bearer_token(pending)}"
        yield request

    async def async_auth_flow(
        self, request: httpx.Request
    ) -> AsyncGenerator[httpx.Request, httpx.Response]:
        pending = self._token_or_exchange()
        if not isinstance(pending, str):
            # The exchange reports its outcome from another thread, to
            # operations that may run in several event loops, so each of them
            # looks for the outcome at short intervals.
            while not pending.done.is_set():
                await anyio.sleep(_POLL_INTERVAL)
        request.headers["Authorization"] = f"Bearer {_bearer_token(pending)}"
        yield request

    def _token_or_exchange(self) -> str | _Exchange:
        """Return the token to reuse, or else the exchange to wait for.

        Operations that need a new token at the same time share one exchange.
        The operation that finds none in progress starts it.
        """
        with self._lock:
            if (
                self._token is not None
                and self._reuse_until is not None
                and datetime.now(UTC) < self._reuse_until
            ):
                return self._token
            pending = self._pending
            # A forked process inherits an exchange in progress, but not the
            # thread that runs it, so that exchange would never finish there.
            # An exchange whose thread is gone is replaced with a new one.
            if pending is None or not pending.thread.is_alive():
                pending = _Exchange(self._exchange)
                pending.thread.start()
                self._pending = pending
            return pending

    def _exchange(self, pending: _Exchange) -> None:
        """Obtain a new token, keep it for later operations, and report the outcome.

        A failure is reported to the operations that wait for this exchange and
        is not kept, so the next operation starts another exchange.
        """
        token: str | None = None
        reuse_until: datetime | None = None
        try:
            # The platform replaces the token of the workload as it nears its
            # expiry, so the token is read again for every exchange.
            exchanged = exchange_vercel_oidc_token(
                get_vercel_oidc_token(), audience=AUDIENCE, timeout=EXCHANGE_TIMEOUT
            )
            token = exchanged.token
            reuse_until = _reuse_until(datetime.now(UTC), exchanged.expires_at)
        except Exception as exc:
            pending.error = exc
        finally:
            with self._lock:
                if token is not None:
                    self._token = token
                    self._reuse_until = reuse_until
                if self._pending is pending:
                    self._pending = None
            pending.token = token
            pending.done.set()


class _Exchange:
    """One token exchange and, once ``done`` is set, its outcome."""

    def __init__(self, run: Callable[[_Exchange], None]) -> None:
        self.done = threading.Event()
        self.token: str | None = None
        self.error: Exception | None = None
        # The exchange runs on a thread of its own, so that it carries on when
        # the operation that started it is cancelled. If it stopped with that
        # operation, an exchange slower than the deadline of every operation
        # would never finish, and the clients would never get a token.
        #
        # The thread runs with the headers of the current request, because the
        # token of the workload may only be there. Request headers are kept
        # per context, so a new thread does not see them on its own.
        self.thread = threading.Thread(
            target=HeadersContext(get_headers()).run,
            args=(run, self),
            name="vercel-cache-token-exchange",
            daemon=True,
        )


def _bearer_token(outcome: str | _Exchange) -> str:
    """Return the token to send: the reused one, or the one an exchange obtained."""
    if isinstance(outcome, str):
        return outcome
    if outcome.token is not None:
        return outcome.token
    # Every operation raises an error of its own. Raising the error of the
    # exchange itself would add the traceback of each operation to that one
    # object.
    reason = outcome.error if outcome.error is not None else "the token exchange did not finish"
    raise RuntimeCacheError(f"Runtime Cache authentication failed: {reason}") from outcome.error


def _reuse_until(now: datetime, expires_at: datetime | None) -> datetime | None:
    """Return the time at which a token obtained at ``now`` stops being reused.

    That is `EXPIRY_MARGIN` before the token expires. The margin is at most
    half of the lifetime of the token, so that a short-lived token is still
    reused, and a new token that expires no later than the one it replaces
    does not lead to an exchange for every operation.

    A token that has expired, or whose expiry is unknown, is not reused, and
    the result is None. It only serves the operations that waited for it.
    """
    if expires_at is None or expires_at <= now:
        return None
    return expires_at - min(EXPIRY_MARGIN, (expires_at - now) / 2)


__all__ = ["AUDIENCE", "EXCHANGE_TIMEOUT", "EXPIRY_MARGIN", "WorkloadAuth", "has_workload_token"]
