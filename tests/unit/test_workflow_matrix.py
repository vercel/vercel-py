import tomllib
from collections import Counter
from itertools import product
from pathlib import Path

import pytest
import yaml

from scripts import run_test_matrix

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
    matrix = steps[setup + 1 :]
    command = f"bash .github/scripts/test_matrix.sh {mode}"
    assert [step["run"] for step in matrix] == [
        *(f"{command} {version} {bound}" for version, bound in product(versions, bounds)),
        f"{command} summary",
    ]
    for step in matrix:
        assert "!cancelled()" in step["if"]
        assert "steps.setup.outcome == 'success'" in step["if"]
        assert not step.get("continue-on-error")


def test_compatibility_cells_run_once_and_only_one_job_runs_live() -> None:
    workflow = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8"))
    jobs = workflow["jobs"]["test"]["strategy"]["matrix"]["include"]
    cells = Counter(
        (job["runner"], version, bound)
        for job in jobs
        for version, bound in run_test_matrix.CELLS
        if job["bound"] in ("both", bound)
    )
    runners = ["ubuntu-latest", "windows-latest", "macos-latest"]
    assert cells == Counter(product(runners, VERSIONS, ["lowest", "latest"]))
    assert sum(bool(job.get("live")) for job in jobs) == 1


def test_failure_skips_remaining_cells(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("RUNNER_TEMP", str(tmp_path))
    monkeypatch.setenv("TEST_MATRIX_WORKERS", "1")

    def fail(bash, python, bound, result, **kwargs):
        result.write_text("Failed: root\n")
        return 1

    monkeypatch.setattr(run_test_matrix, "run_cell", fail)
    assert run_test_matrix.main("bash") == 1
    results = tmp_path / "test-matrix"
    for version, bound in run_test_matrix.CELLS[1:]:
        assert (results / version / bound).read_text().strip() == "Skipped"
