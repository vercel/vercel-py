"""Temporary Windows workspace comparison for PR #597, one checkout per job."""

import os
import sys
from importlib.metadata import version
from pathlib import Path

WORKER = Path("integrations/vercel-celery/tests/integration/test_celery_vqs_worker.py")
PUBLIC = "from celery import Celery"
DIAGNOSTIC = "from celery.app import Celery"


def prepare(condition: str) -> None:
    source = WORKER.read_text(encoding="utf-8")
    if source.count(DIAGNOSTIC) != 1 or PUBLIC in source:
        raise SystemExit("unexpected worker import")
    if condition != "diagnostic-workspace":
        WORKER.write_text(source.replace(DIAGNOSTIC, PUBLIC), encoding="utf-8")
    statement = DIAGNOSTIC if condition == "diagnostic-workspace" else PUBLIC
    if statement not in WORKER.read_text(encoding="utf-8").splitlines():
        raise SystemExit("incorrect import variant")
    print(f"{condition}: {WORKER}: {statement}")
    print(f"image={os.getenv('ImageVersion')} cpus={os.cpu_count()} {sys.version}")
    print({name: version(name) for name in ("anyio", "ggt", "celery", "kombu", "billiard")})


def report(condition: str) -> None:
    outcome = os.environ["POE_OUTCOME"]
    log = (Path(os.environ["RUNNER_TEMP"]) / "poe.log").read_text(errors="replace")
    # Serial Poe emits unlabeled ggt JSON; parallel Poe prefixes the package name.
    if condition == "public-serial":
        chunks = log.split("ggt --output-format json -j 1")
        celery = next((part for part in chunks if "test_celery_vqs_worker" in part), "")
    else:
        celery = "\n".join(line for line in log.splitlines() if "test/vercel-celery" in line)

    if "collected 156 tests" in celery or "collected 156/156" in celery:
        collection = "passed"
    elif "collect failed" in celery:
        collection = "failed"
    else:
        collection = "not confirmed"
    if "SUCCESS: 156 tests" in celery:
        execution = "passed"
    elif "FAILURE:" in celery:
        execution = "failed after collection"
    else:
        execution = "not confirmed"

    lines = [
        f"### {condition}",
        f"- Celery collection: {collection}",
        f"- Celery tests: {execution}",
        f"- Poe task: {outcome}",
    ]
    if condition == "public-serial":
        lines.append("- Serial mode changes both workspace scheduling and ggt workers (`-j 1`).")
    if outcome == "failure" and execution == "passed":
        lines.append("- Poe failed outside the Celery suite. See the test log.")
    summary = "\n".join(lines)
    print(summary)
    with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a", encoding="utf-8") as stream:
        print(summary, file=stream)
    if outcome == "success" and (collection != "passed" or execution != "passed"):
        raise SystemExit("could not confirm a complete Celery run")


if __name__ == "__main__":
    {"prepare": prepare, "report": report}[sys.argv[1]](os.environ["CONDITION"])
