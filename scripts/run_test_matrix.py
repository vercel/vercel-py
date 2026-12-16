"""Run the CI test cells in isolated worktrees on one OS runner."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from itertools import product
from pathlib import Path

CELLS = tuple(product(("3.11", "3.12", "3.13", "3.14", "3.15"), ("lowest", "latest")))


def worker_count() -> int:
    value = os.environ.get("TEST_MATRIX_WORKERS") or "2"
    if not value.isdecimal() or not 1 <= int(value) <= len(CELLS):
        raise SystemExit(f"TEST_MATRIX_WORKERS must be between 1 and {len(CELLS)}")
    return int(value)


def run_cell(bash: str, python: str, bound: str, workers: int, result: Path) -> int:
    started = time.monotonic()
    # Poe resolves the workspace with git rev-parse. A detached worktree gives
    # each cell a real checkout without copying caches or the parent's venv.
    with tempfile.TemporaryDirectory(dir=os.environ["RUNNER_TEMP"]) as directory:
        root = Path(directory)
        tmp = root / "tmp"
        tmp.mkdir()
        tree = root / f"repo-{root.name}"
        env = os.environ.copy()
        env.pop("VIRTUAL_ENV", None)
        env.update(
            GITHUB_WORKSPACE=str(tree),
            UV_PROJECT_ENVIRONMENT=str(tree / ".venv"),
            TMPDIR=str(tmp),
            TEMP=str(tmp),
            TMP=str(tmp),
        )
        # Keep RUNNER_TEMP (JS fixtures and results) and uv's cache shared.
        if workers > 1:
            # Share a budget of eight single-worker package tasks across cells.
            env["WORKSPACE_POE_TEST_BATCH_SIZE"] = str(max(1, 8 // workers))
        with result.with_suffix(".log").open("wb") as log:
            subprocess.run(
                ["git", "worktree", "add", "--quiet", "--detach", tree, "HEAD"],
                stdout=log,
                stderr=subprocess.STDOUT,
                check=True,
            )
            try:
                status = subprocess.call(
                    [bash, ".github/scripts/test_matrix.sh", "test", python, bound],
                    cwd=tree,
                    env=env,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                )
            finally:
                subprocess.run(
                    ["git", "worktree", "remove", "--force", tree],
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    check=True,
                )
            elapsed = time.monotonic() - started
            log.write(f"\nPython {python} / {bound} finished in {elapsed:.1f}s\n".encode())
            return status


def main(bash: str) -> int:
    workers = worker_count()
    results = Path(os.environ["RUNNER_TEMP"]) / "test-matrix"
    print(f"Running {len(CELLS)} combinations with {workers} workers", flush=True)
    failed = False
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {}
        for python, bound in CELLS:
            result = results / python / bound
            result.parent.mkdir(parents=True, exist_ok=True)
            result.unlink(missing_ok=True)
            future = pool.submit(run_cell, bash, python, bound, workers, result)
            futures[future] = result
        for future in as_completed(futures):
            result = futures[future]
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
            if status or outcome != "Passed":
                failed = True
    return int(failed)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
