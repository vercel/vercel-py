from collections.abc import Iterator
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest


@pytest.fixture
def git_tmp_path() -> Iterator[Path]:
    # On Windows, Git creates read-only objects. TemporaryDirectory clears
    # their read-only bit during cleanup, unlike ggt's tmp_path teardown.
    with TemporaryDirectory() as directory:
        yield Path(directory)
