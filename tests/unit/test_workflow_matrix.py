import tomllib
from itertools import product
from pathlib import Path
from threading import Barrier

import pytest
import yaml

from scripts import run_test_matrix as matrix

ROOT = Path(__file__).parents[2]
TOX = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["tool"]["tox"]
VERSIONS = [f"{env[2]}.{env[3:]}" for env in TOX["env_list"]]


@pytest.mark.parametrize(
    "workflow,job,mode,versions,bounds",
    [
        ("ci", "build", "wheels", ["3.12"], ["lowest", "latest"]),
        ("latest-deps", "lint-test-and-build", "upgrade", VERSIONS, ["upgrade"]),
    ],
)
def test_matrix_steps_cover_each_combination(
    workflow: str, job: str, mode: str, versions: list[str], bounds: list[str]
) -> None:
    path = ROOT / ".github" / "workflows" / f"{workflow}.yml"
    steps = yaml.safe_load(path.read_text(encoding="utf-8"))["jobs"][job]["steps"]
    setup = next(i for i, step in enumerate(steps) if step.get("id") == "setup")
    matrix_steps = steps[setup + 1 :]
    command = f"bash .github/scripts/test_matrix.sh {mode}"
    assert [step["run"] for step in matrix_steps] == [
        *(f"{command} {version} {bound}" for version, bound in product(versions, bounds)),
        f"{command} summary",
    ]
    for step in matrix_steps:
        assert "!cancelled()" in step["if"]
        assert "steps.setup.outcome == 'success'" in step["if"]
        assert not step.get("continue-on-error")


def test_ci_runs_pool_then_summarizes_even_on_failure() -> None:
    path = ROOT / ".github/workflows/ci.yml"
    job = yaml.safe_load(path.read_text(encoding="utf-8"))["jobs"]["test"]
    assert list(job["strategy"]["matrix"]) == ["os"]
    assert [os["name"] for os in job["strategy"]["matrix"]["os"]] == ["Linux", "macOS", "Windows"]
    pool, summary = job["steps"][-2:]
    assert (
        pool["run"] == 'uv run --no-project --python 3.12 python scripts/run_test_matrix.py "$BASH"'
    )
    assert pool["env"]["TEST_MATRIX_WORKERS"] == "${{ vars.TEST_MATRIX_WORKERS }}"
    assert not pool.get("continue-on-error")
    assert summary["run"] == "bash .github/scripts/test_matrix.sh test summary"
    assert "!cancelled()" in summary["if"]
    assert "steps.setup.outcome == 'success'" in summary["if"]
    assert matrix.CELLS == tuple(product(VERSIONS, ["lowest", "latest"]))


@pytest.mark.parametrize("value", ["-1", "0", "11", "many"])
def test_invalid_worker_count(monkeypatch, value: str) -> None:
    monkeypatch.setenv("TEST_MATRIX_WORKERS", value)
    with pytest.raises(SystemExit, match="TEST_MATRIX_WORKERS"):
        matrix.worker_count()


def test_pool_isolates_overlapping_cells_and_continues_after_failure(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    monkeypatch.setenv("RUNNER_TEMP", str(tmp_path))
    monkeypatch.setenv("TEST_MATRIX_WORKERS", "")
    monkeypatch.setenv("UV_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.setattr(matrix, "CELLS", matrix.CELLS[:3])
    assert matrix.worker_count() == 2
    barrier = Barrier(2, timeout=15)
    calls = {}

    def fake_shell(command, *, cwd, env, stdout, stderr):
        _, script, mode, python, bound = command
        assert (cwd / script).is_file() and mode == "test"
        assert (cwd / ".git").is_file()
        assert env["UV_PROJECT_ENVIRONMENT"] == str(cwd / ".venv")
        assert env["TMPDIR"] == env["TEMP"] == env["TMP"]
        assert Path(env["TMPDIR"]).is_dir()
        assert env["RUNNER_TEMP"] == str(tmp_path)
        assert env["UV_CACHE_DIR"] == str(tmp_path / "cache")
        assert env["WORKSPACE_POE_TEST_BATCH_SIZE"] == "4"
        calls[python, bound] = (cwd, env["TMPDIR"])
        if python == "3.11":
            barrier.wait()
        stdout.write(f"output {python} {bound}\n".encode())
        result = tmp_path / "test-matrix" / python / bound
        if bound == "latest":
            result.write_text("Failed: vercel-queue\n")
            return 1
        result.write_text("Passed\n")
        return 0

    monkeypatch.setattr(matrix.subprocess, "call", fake_shell)
    assert matrix.main("bash") == 1
    assert set(calls) == set(matrix.CELLS)
    assert len({cwd for cwd, _ in calls.values()}) == len(matrix.CELLS)
    assert len({tmp for _, tmp in calls.values()}) == len(matrix.CELLS)
    assert not any(cwd.exists() or Path(tmp).exists() for cwd, tmp in calls.values())
    assert (tmp_path / "test-matrix/3.11/latest").read_text() == "Failed: vercel-queue\n"
    output = capsys.readouterr().out
    for python, bound in matrix.CELLS:
        assert f"::group::Python {python} / {bound}\noutput {python} {bound}" in output


def test_runner_failure_is_summarized_and_does_not_stop_later_cells(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setenv("RUNNER_TEMP", str(tmp_path))
    monkeypatch.setenv("TEST_MATRIX_WORKERS", "1")
    monkeypatch.setattr(matrix, "CELLS", matrix.CELLS[:2])

    def fake_cell(bash, python, bound, workers, result):
        assert workers == 1
        if bound == "lowest":
            raise OSError("cannot create checkout")
        result.write_text("Passed\n")
        return 0

    monkeypatch.setattr(matrix, "run_cell", fake_cell)
    assert matrix.main("bash") == 1
    results = tmp_path / "test-matrix/3.11"
    assert (results / "lowest").read_text() == "Failed: runner error\n"
    assert (results / "latest").read_text() == "Passed\n"
