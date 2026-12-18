"""Run one dependency bound serially, or both in isolated parallel worktrees."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from contextlib import contextmanager
from itertools import islice, product
from pathlib import Path
from typing import BinaryIO

CELLS = tuple(product(("3.11", "3.12", "3.13", "3.14", "3.15"), ("lowest", "latest")))


def worker_count() -> int:
    value = os.environ.get("TEST_MATRIX_WORKERS") or "2"
    if not value.isdecimal() or not 1 <= int(value) <= len(CELLS):
        raise SystemExit(f"TEST_MATRIX_WORKERS must be between 1 and {len(CELLS)}")
    return int(value)


@contextmanager
def cell_workspace(log: BinaryIO, *, isolated: bool) -> Iterator[tuple[Path, dict[str, str]]]:
    env = os.environ.copy()
    env.pop("VIRTUAL_ENV", None)
    if not isolated:
        # Single-bound jobs reuse the checkout and let ggt size its own pool.
        yield Path.cwd(), env
        return

    # Poe resolves the workspace with git rev-parse. A detached worktree gives
    # each cell a real checkout without copying caches or the parent's venv.
    with tempfile.TemporaryDirectory(dir=os.environ["RUNNER_TEMP"]) as directory:
        root = Path(directory)
        tmp = root / "tmp"
        tmp.mkdir()
        tree = root / f"repo-{root.name}"
        env.update(
            GITHUB_WORKSPACE=str(tree),
            UV_PROJECT_ENVIRONMENT=str(tree / ".venv"),
            # Poe still runs packages concurrently; avoid a CPU-sized pool per package.
            WORKSPACE_POE_GGT_PARALLEL="0",
            TMPDIR=str(tmp),
            TEMP=str(tmp),
            TMP=str(tmp),
        )
        # Keep RUNNER_TEMP (JS fixtures and results) and uv's cache shared.
        subprocess.run(
            ["git", "worktree", "add", "--quiet", "--detach", tree, "HEAD"],
            stdout=log,
            stderr=subprocess.STDOUT,
            check=True,
        )
        try:
            yield tree, env
        finally:
            subprocess.run(
                ["git", "worktree", "remove", "--force", tree],
                stdout=log,
                stderr=subprocess.STDOUT,
                check=True,
            )


def run_cell(bash: str, python: str, bound: str, result: Path, *, isolated: bool) -> int:
    started = time.monotonic()
    with result.with_suffix(".log").open("wb") as log:
        with cell_workspace(log, isolated=isolated) as (tree, env):
            status = subprocess.call(
                [bash, ".github/scripts/test_matrix.sh", "test", python, bound],
                cwd=tree,
                env=env,
                stdout=log,
                stderr=subprocess.STDOUT,
            )
        elapsed = time.monotonic() - started
        log.write(f"\nPython {python} / {bound} finished in {elapsed:.1f}s\n".encode())
        return status


def report_cell(future: Future[int], result: Path) -> bool:
    label = f"Python {result.parent.name} / {result.name}"
    print(f"::group::{label}", flush=True)
    log = result.with_suffix(".log")
    if log.exists():
        with log.open("rb") as stream:
            shutil.copyfileobj(stream, sys.stdout.buffer)
    print("\n::endgroup::", flush=True)
    try:
        status = future.result()
    except (OSError, subprocess.CalledProcessError) as exc:
        print(f"::error title={label}::{exc}", flush=True)
        status = 1
    # A setup/cleanup failure may precede or follow the shell's report.
    outcome = result.read_text().strip() if result.exists() else ""
    if not outcome or (status and outcome == "Passed"):
        result.write_text("Failed: runner error\n")
        print(f"::error title={label}::Matrix runner failed", flush=True)
    return status == 0 and outcome == "Passed"


def main(bash: str, selection: str = "both") -> int:
    if selection == "both":
        cells, workers = CELLS, worker_count()
    elif selection in ("lowest", "latest"):
        cells = tuple(cell for cell in CELLS if cell[1] == selection)
        workers = 1
    else:
        raise SystemExit(f"Unknown dependency bound: {selection}")
    results = Path(os.environ["RUNNER_TEMP"]) / "test-matrix"
    print(f"Running {len(cells)} combinations with {workers} worker(s)", flush=True)
    remaining = iter(cells)
    failed = False
    with ThreadPoolExecutor(max_workers=workers) as pool:
        active: dict[Future[int], Path] = {}
        while True:
            # Don't queue work in the executor: it could start the next cell
            # before we see a failure. Let active cells finish their cleanup.
            # Another cell can finish while a large log is being replayed.
            if not failed and not any(future.done() for future in active):
                for python, bound in islice(remaining, workers - len(active)):
                    result = results / python / bound
                    result.parent.mkdir(parents=True, exist_ok=True)
                    result.unlink(missing_ok=True)
                    future = pool.submit(
                        run_cell, bash, python, bound, result, isolated=selection == "both"
                    )
                    active[future] = result
            if not active:
                break
            done, _ = wait(active, return_when=FIRST_COMPLETED)
            for future in done:
                if not report_cell(future, active.pop(future)):
                    failed = True

    for python, bound in remaining:
        result = results / python / bound
        result.parent.mkdir(parents=True, exist_ok=True)
        result.write_text("Skipped\n", newline="\n")
    return int(failed)


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))
