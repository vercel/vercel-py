"""Path handling for a Drive filesystem handle."""

import os
import posixpath
from collections.abc import Sequence
from typing import TYPE_CHECKING, Literal

from pydantic import BaseModel, ConfigDict

from vercel.drives._internal.errors import DriveResponseError

if TYPE_CHECKING:
    from vercel.drives._internal.filesystem import DriveFsStat

RemotePath = str | os.PathLike[str]


class DriveDirectoryEntry(BaseModel):
    """A path relative to the listed directory and its entry kind."""

    model_config = ConfigDict(frozen=True)
    path: str
    kind: Literal["file", "directory", "symlink", "other"]


def resolve_path(path: RemotePath, cwd: RemotePath | None = None) -> str:
    """Resolve paths inside the Drive without collapsing unsafe parent segments."""

    def check(value: RemotePath) -> str:
        text = os.fspath(value)
        if not isinstance(text, str):
            raise TypeError("Drive paths must be strings or string-valued path-like objects")
        if "\x00" in text or ".." in text.split("/"):
            raise ValueError("Drive paths must not contain NUL or '..' components")
        return text

    name = check(path)
    base = "/" if cwd is None else check(cwd)
    # Relative cwd and path both resolve within the Drive root.
    base = "/" + base.lstrip("/")
    result = posixpath.normpath(posixpath.join(base, name))
    return "/" + result.lstrip("/")


def directory_entries(
    directory: str, entries: Sequence["DriveFsStat"], error: type[DriveResponseError]
) -> list[DriveDirectoryEntry]:
    """Convert API stat records to Sandbox-style relative directory entries."""
    result = []
    for entry in entries:
        if not entry.path.startswith("/") or "\x00" in entry.path or ".." in entry.path.split("/"):
            raise error("Drive listing contained an invalid path")
        relative = posixpath.relpath(entry.path, directory)
        if relative in (".", "..") or relative.startswith("../"):
            raise error("Drive listing contained an entry outside the directory")
        result.append(
            DriveDirectoryEntry(
                path=relative, kind="directory" if entry.type == "dir" else entry.type
            )
        )
    return result
