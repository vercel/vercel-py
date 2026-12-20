"""Filesystem error types and mapping from Drive API responses."""

from httpx2 import Response

from vercel._internal.core.http import extract_structured_error
from vercel.drives._internal.errors import DriveApiError, DriveBusyError


class DriveFsError(DriveApiError):
    """Filesystem error, including operation progress when supplied.

    Batch and import progress can accompany different error codes, so these
    fields are shared. ``data`` retains the complete response; progress fields
    are None if absent or invalid, and ``revision`` may also be null.
    """

    def __init__(self, response: Response) -> None:
        message, data = extract_structured_error(response)
        super().__init__(response, message, data=data)
        self.status = self.status_code
        self.code = self.code or "unknown"
        error = data.get("error") if isinstance(data, dict) else None
        fields = error if isinstance(error, dict) else {}
        self.op_index = _nonnegative_int(fields.get("opIndex"))
        self.applied_ops = _nonnegative_int(fields.get("appliedOps"))
        self.entries_applied = _nonnegative_int(fields.get("entriesApplied"))
        revision = fields.get("revision")
        self.revision_present = "revision" in fields and (
            revision is None or isinstance(revision, str)
        )
        self.revision = revision if isinstance(revision, str) else None


class DriveFileNotFoundError(DriveFsError):
    """The filesystem API returned ``ENOENT``."""


class DriveFileExistsError(DriveFsError):
    """The filesystem API returned ``EEXIST``."""


class DriveNotADirectoryError(DriveFsError):
    """The filesystem API returned ``ENOTDIR``."""


class DriveIsADirectoryError(DriveFsError):
    """The filesystem API returned ``EISDIR``."""


class DriveDirectoryNotEmptyError(DriveFsError):
    """The filesystem API returned ``ENOTEMPTY``."""


class DriveNoSpaceError(DriveFsError):
    """The filesystem API returned ``ENOSPC``."""


class DrivePermissionError(DriveFsError):
    """The filesystem API returned ``EACCES``."""


class DriveReadOnlyError(DriveFsError):
    """The filesystem API returned ``EROFS``."""


class DriveNotSupportedError(DriveFsError):
    """The filesystem API returned ``ENOTSUP``."""


class DriveFileTooLargeError(DriveFsError):
    """The filesystem API returned ``EFBIG``."""


class DriveRevisionConflictError(DriveFsError):
    """The requested revision does not match, or unflushed writes exist.

    ``pending`` is True for unflushed writes, False for a mismatched
    revision, and None when the server did not provide a valid value.
    """

    def __init__(self, response: Response) -> None:
        super().__init__(response)
        error = self.data.get("error") if isinstance(self.data, dict) else None
        pending = error.get("pending") if isinstance(error, dict) else None
        self.pending: bool | None = pending if isinstance(pending, bool) else None


class DriveSnapshotDeletedError(DriveFsError):
    """The filesystem API returned ``snapshot_deleted``."""


class _DriveFsBusyError(DriveFsError, DriveBusyError):
    """A busy error from the filesystem is also a filesystem error."""


class DriveNotReadyError(DriveFsError):
    """The filesystem API returned ``not_ready``."""


class DriveUnsupportedFormatError(DriveFsError):
    """The filesystem API returned ``unsupported_format``."""


class DriveRangeNotSatisfiableError(DriveFsError):
    """The filesystem API returned ``range_not_satisfiable``."""


class DriveRequestTimeoutError(DriveFsError):
    """The filesystem API returned ``request_timeout``."""


class DriveBadRequestError(DriveFsError):
    """The filesystem API returned ``bad_request``."""


class DriveForbiddenError(DriveFsError):
    """The filesystem API returned ``forbidden``."""


class DriveRateLimitError(DriveFsError):
    """The filesystem API returned ``rate_limit_exceeded``."""


class DriveThrottledError(DriveFsError):
    """The drive became too busy; a mutation may have partially succeeded."""


_FS_ERROR_TYPES: dict[str, type[DriveFsError]] = {
    "ENOENT": DriveFileNotFoundError,
    "EEXIST": DriveFileExistsError,
    "ENOTDIR": DriveNotADirectoryError,
    "EISDIR": DriveIsADirectoryError,
    "ENOTEMPTY": DriveDirectoryNotEmptyError,
    "ENOSPC": DriveNoSpaceError,
    "EACCES": DrivePermissionError,
    "EROFS": DriveReadOnlyError,
    "ENOTSUP": DriveNotSupportedError,
    "EFBIG": DriveFileTooLargeError,
    "revision_conflict": DriveRevisionConflictError,
    "snapshot_deleted": DriveSnapshotDeletedError,
    "drive_busy": _DriveFsBusyError,
    "not_ready": DriveNotReadyError,
    "unsupported_format": DriveUnsupportedFormatError,
    "range_not_satisfiable": DriveRangeNotSatisfiableError,
    "request_timeout": DriveRequestTimeoutError,
    "bad_request": DriveBadRequestError,
    "forbidden": DriveForbiddenError,
    "rate_limit_exceeded": DriveRateLimitError,
    "throttled": DriveThrottledError,
}


def drive_fs_error(response: Response) -> DriveFsError:
    """Map the response code, not its HTTP status, to a catchable error."""
    _, data = extract_structured_error(response)
    error = data.get("error") if isinstance(data, dict) else None
    code = error.get("code") if isinstance(error, dict) else None
    error_type = _FS_ERROR_TYPES.get(code, DriveFsError) if isinstance(code, str) else DriveFsError
    return error_type(response)


def _nonnegative_int(value: object) -> int | None:
    return value if type(value) is int and value >= 0 else None
