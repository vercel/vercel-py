import tomllib
from itertools import product
from pathlib import Path
from threading import Barrier, Event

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
    assert job["strategy"]["fail-fast"] is True
    assert list(job["strategy"]["matrix"]) == ["include"]
    jobs = job["strategy"]["matrix"]["include"]
    assert sorted((j["runner"], j["bound"]) for j in jobs) == [
        ("macos-latest", "both"),
        ("ubuntu-latest", "latest"),
        ("ubuntu-latest", "lowest"),
        ("windows-latest", "latest"),
        ("windows-latest", "lowest"),
    ]
    assert len({j["name"] for j in jobs}) == 5
    assert job["runs-on"] == "${{ matrix.runner }}"
    assert job["env"]["TEST_MATRIX_BOUND"] == "${{ matrix.bound }}"
    uv = next(
        step for step in job["steps"] if step.get("uses", "").startswith("astral-sh/setup-uv@")
    )
    assert uv["with"]["enable-cache"] is True
    assert uv["with"]["cache-dependency-glob"] == "uv.lock"
    assert uv["with"]["cache-suffix"] == "${{ matrix.bound }}"
    setup = next(i for i, step in enumerate(job["steps"]) if step.get("id") == "setup")
    pool, summary = job["steps"][setup + 1 : setup + 3]
    assert (
        pool["run"] == "uv run --no-project --python 3.12 python scripts/run_test_matrix.py "
        '"$BASH" "$TEST_MATRIX_BOUND"'
    )
    assert pool["env"]["TEST_MATRIX_WORKERS"] == "${{ vars.TEST_MATRIX_WORKERS }}"
    assert not pool.get("continue-on-error")
    assert summary["run"] == 'bash .github/scripts/test_matrix.sh test summary "$TEST_MATRIX_BOUND"'
    assert "!cancelled()" in summary["if"]
    assert "steps.setup.outcome == 'success'" in summary["if"]
    assert matrix.CELLS == tuple(product(VERSIONS, ["lowest", "latest"]))


def test_ci_only_exposes_credentials_to_one_live_step() -> None:
    path = ROOT / ".github/workflows/ci.yml"
    job = yaml.safe_load(path.read_text(encoding="utf-8"))["jobs"]["test"]
    jobs = job["strategy"]["matrix"]["include"]
    assert [(j["runner"], j["bound"]) for j in jobs if j.get("live")] == [
        ("ubuntu-latest", "latest")
    ]
    sync, live = job["steps"][-2:]
    assert sync["if"] == live["if"] == "matrix.live"
    assert sync["run"] == "uv sync --all-packages --locked --python 3.12"
    assert live["env"]["UV_NO_SYNC"] == "1"
    assert live["run"].splitlines() == [
        "uv run poe test vercel-platform -- -m live",
        "uv run poe test-examples",
    ]
    assert not live.get("continue-on-error")
    for key in ("VERCEL_TOKEN", "VERCEL_TEAM_ID", "VERCEL_PROJECT_ID", "BLOB_READ_WRITE_TOKEN"):
        assert key not in job["env"]
        assert all(key not in step.get("env", {}) for step in job["steps"][:-1])
        assert live["env"][key] == "${{ secrets." + key + " }}"


@pytest.mark.parametrize("value", ["-1", "0", "11", "many"])
def test_invalid_worker_count(monkeypatch, value: str) -> None:
    monkeypatch.setenv("TEST_MATRIX_WORKERS", value)
    with pytest.raises(SystemExit, match="TEST_MATRIX_WORKERS"):
        matrix.worker_count()


def test_pool_isolates_overlapping_cells_and_refills_workers(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    monkeypatch.setenv("RUNNER_TEMP", str(tmp_path))
    monkeypatch.setenv("TEST_MATRIX_WORKERS", "")
    monkeypatch.setenv("UV_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.delenv("WORKSPACE_POE_PARALLEL", raising=False)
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
        assert "WORKSPACE_POE_PARALLEL" not in env
        assert env["WORKSPACE_POE_GGT_PARALLEL"] == "0"
        calls[python, bound] = (cwd, env["TMPDIR"])
        if python == "3.11":
            barrier.wait()
        stdout.write(f"output {python} {bound}\n".encode())
        result = tmp_path / "test-matrix" / python / bound
        result.write_text("Passed\n")
        return 0

    monkeypatch.setattr(matrix.subprocess, "call", fake_shell)
    assert matrix.main("bash") == 0
    assert set(calls) == set(matrix.CELLS)
    assert len({cwd for cwd, _ in calls.values()}) == len(matrix.CELLS)
    assert len({tmp for _, tmp in calls.values()}) == len(matrix.CELLS)
    assert not any(cwd.exists() or Path(tmp).exists() for cwd, tmp in calls.values())
    output = capsys.readouterr().out
    for python, bound in matrix.CELLS:
        assert f"::group::Python {python} / {bound}\noutput {python} {bound}" in output


def test_failure_stops_dispatch_but_collects_the_running_sibling(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    monkeypatch.setenv("RUNNER_TEMP", str(tmp_path))
    monkeypatch.setenv("TEST_MATRIX_WORKERS", "2")
    failure_reported = Event()
    report_cell = matrix.report_cell

    def report(future, result):
        passed = report_cell(future, result)
        if not passed:
            failure_reported.set()
        return passed

    def fake_cell(bash, python, bound, result, *, isolated):
        assert python == "3.11", "a queued cell ran after the first failure"
        if bound == "lowest":
            result.write_text("Failed: vercel-queue\n")
            return 1
        assert failure_reported.wait(timeout=15)
        result.write_text("Passed\n")
        return 0

    monkeypatch.setattr(matrix, "run_cell", fake_cell)
    monkeypatch.setattr(matrix, "report_cell", report)
    assert matrix.main("bash") == 1
    results = tmp_path / "test-matrix"
    assert (results / "3.11/lowest").read_text() == "Failed: vercel-queue\n"
    assert (results / "3.11/latest").read_text() == "Passed\n"
    for python, bound in matrix.CELLS[2:]:
        assert (results / python / bound).read_bytes() == b"Skipped\n"
    output = capsys.readouterr().out
    assert "::group::Python 3.11 / lowest" in output
    assert "::group::Python 3.11 / latest" in output
    assert "::group::Python 3.12" not in output


@pytest.mark.parametrize("failure", ["exception", "missing", "cleanup", "report"])
def test_runner_failure_is_summarized_and_skips_later_cells(
    tmp_path: Path, monkeypatch, failure: str
) -> None:
    monkeypatch.setenv("RUNNER_TEMP", str(tmp_path))
    monkeypatch.setenv("TEST_MATRIX_WORKERS", "1")
    monkeypatch.setattr(matrix, "CELLS", matrix.CELLS[:2])

    def fake_cell(bash, python, bound, result, *, isolated):
        assert bound == "lowest"
        if failure == "exception":
            raise OSError("cannot create checkout")
        if failure == "cleanup":
            result.write_text("Passed\n")
            return 1
        if failure == "report":
            result.write_text("Failed: vercel-queue\n")
        return 0

    monkeypatch.setattr(matrix, "run_cell", fake_cell)
    assert matrix.main("bash") == 1
    results = tmp_path / "test-matrix/3.11"
    reason = "vercel-queue" if failure == "report" else "runner error"
    assert (results / "lowest").read_text() == f"Failed: {reason}\n"
    assert (results / "latest").read_text() == "Skipped\n"


@pytest.mark.parametrize("selection", ["lowest", "latest"])
@pytest.mark.parametrize("fail", [False, True])
def test_single_bound_reuses_checkout_and_stops_on_failure(
    tmp_path: Path, monkeypatch, selection: str, fail: bool
) -> None:
    monkeypatch.setenv("RUNNER_TEMP", str(tmp_path))
    monkeypatch.setenv("TEST_MATRIX_WORKERS", "10")
    monkeypatch.delenv("WORKSPACE_POE_GGT_PARALLEL", raising=False)
    calls = []
    results = tmp_path / "test-matrix"

    def fake_shell(command, *, cwd, env, stdout, stderr):
        _, _, mode, python, bound = command
        assert mode == "test" and bound == selection
        assert cwd == Path.cwd()
        assert "WORKSPACE_POE_GGT_PARALLEL" not in env
        calls.append(python)
        failed = fail and python == "3.12"
        (results / python / bound).write_text("Failed: root" if failed else "Passed")
        return int(failed)

    monkeypatch.setattr(matrix.subprocess, "call", fake_shell)
    assert matrix.main("bash", selection) == int(fail)
    assert calls == (VERSIONS[:2] if fail else VERSIONS)
    for version in VERSIONS:
        assert not (results / version / ("latest" if selection == "lowest" else "lowest")).exists()
        if version not in calls:
            assert (results / version / selection).read_text().strip() == "Skipped"


def test_unknown_bound_cannot_pass_an_empty_job() -> None:
    with pytest.raises(SystemExit, match="Unknown dependency bound"):
        matrix.main("bash", "invalid")
