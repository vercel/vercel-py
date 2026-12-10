"""Drive errors for the SDK surface."""

from collections.abc import Hashable
from functools import lru_cache
from typing import cast

import httpx2 as httpx

from vercel._internal.core.errors import VercelError


class DriveError(VercelError):
    """Base error for Drive operations."""


class DriveApiError(DriveError):
    """Raised when the Drives API returns an error response.

    Attributes:
        response: The raw httpx2 response.
        status_code: HTTP status code, such as 404 for a missing Drive.
        status: Alias of status_code.
        code: Machine-readable error code from the API, when present.
        data: The parsed error body, when it was JSON.
        retry_after: A non-negative integer Retry-After value in seconds, when supplied.
    """

    def __init__(
        self,
        response: httpx.Response,
        message: str,
        *,
        data: object | None = None,
    ) -> None:
        super().__init__(message)
        self.response = response
        self.status_code = response.status_code
        self.status = self.status_code
        retry_after = response.headers.get("retry-after", "").strip()
        self.retry_after: int | None = None
        if retry_after.isascii() and retry_after.isdigit():
            try:
                self.retry_after = int(retry_after)
            except ValueError:
                # An unreasonably large header must not mask the API error.
                pass
        self.data = data
        self.code = _extract_api_error_code(data)

    @classmethod
    def _for_code(cls, code: str | None) -> type["DriveApiError"]:
        typed = _MANAGEMENT_ERROR_TYPES.get(code) if code is not None else None
        if typed is None or issubclass(cls, typed):
            return cls
        if issubclass(typed, cls):
            return typed
        return _compose_error_types(cast(Hashable, cls), cast(Hashable, typed))


class DriveNotInitializedError(DriveApiError):
    """The Drive has not yet been initialized (``drive_not_initialized``)."""


class DriveAttachedError(DriveApiError):
    """The Drive is attached to a Sandbox (``drive_attached``)."""


class DriveBusyError(DriveApiError):
    """The Drive is busy (``drive_busy``), in management or filesystem operations."""


class DriveCreateFailedError(DriveApiError):
    """Drive creation failed (``drive_create_failed``)."""


class DriveForkFailedError(DriveApiError):
    """Drive forking failed (``drive_fork_failed``)."""


class DrivePaymentRequiredError(DriveApiError):
    """The operation requires payment (``payment_required``)."""


_MANAGEMENT_ERROR_TYPES: dict[str, type[DriveApiError]] = {
    "drive_not_initialized": DriveNotInitializedError,
    "drive_attached": DriveAttachedError,
    "drive_busy": DriveBusyError,
    "drive_create_failed": DriveCreateFailedError,
    "drive_fork_failed": DriveForkFailedError,
    "payment_required": DrivePaymentRequiredError,
}


@lru_cache(maxsize=128)
def _compose_error_types(
    configured: type[DriveApiError], typed: type[DriveApiError]
) -> type[DriveApiError]:
    # Embedding SDKs keep their exception hierarchy without a reverse dependency.
    return type(
        f"{configured.__name__}{typed.__name__}",
        (configured, typed),
        {"__module__": configured.__module__},
    )


class DriveResponseError(DriveError):
    """Raised when a successful Drives API response is malformed."""

    def __init__(self, message: str, *, data: object | None = None) -> None:
        super().__init__(message)
        self.data = data


class DriveCredentialsError(DriveError):
    """Raised when Drive credentials cannot be resolved."""


def _extract_api_error_code(data: object | None) -> str | None:
    if not isinstance(data, dict):
        return None
    error = data.get("error")
    if not isinstance(error, dict):
        return None
    code = error.get("code")
    return code if isinstance(code, str) else None


__all__ = [
    "DriveApiError",
    "DriveAttachedError",
    "DriveBusyError",
    "DriveCreateFailedError",
    "DriveCredentialsError",
    "DriveError",
    "DriveForkFailedError",
    "DriveNotInitializedError",
    "DrivePaymentRequiredError",
    "DriveResponseError",
]
