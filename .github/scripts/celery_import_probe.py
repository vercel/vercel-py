"""Temporary PR #597 probe. Each sample starts a new interpreter, even after failure."""

import os
import shutil
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from importlib.metadata import version
from pathlib import Path

PACKAGE = Path("integrations/vercel-celery")
WORKER = Path("tests/integration/test_celery_vqs_worker.py")
PUBLIC = "from celery import Celery"
DIAGNOSTIC = "from celery.app import Celery"
SAMPLES = 5


def sample(command: list[str], cwd: Path) -> tuple[bool, str]:
    start = time.monotonic()
    try:
        result = subprocess.run(
            command, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=30
        )
    except subprocess.TimeoutExpired as error:
        return False, f"timeout after 30s\n{(error.stdout or b'').decode(errors='replace')}"
    except OSError as error:
        return False, repr(error)

    output = result.stdout.decode(errors="replace")
    status = f"exit={result.returncode} elapsed={time.monotonic() - start:.2f}s"
    ok = result.returncode == 0
    if "--list" in command:
        count = output.count('"ggt.test": "tests.integration.test_celery_vqs_worker.')
        status += f" collected={count}"
        ok = ok and count == 6
    return ok, status if ok else f"{status}\n{output}"


def main() -> None:
    replica = int(os.environ["REPLICA"])
    print(f"runner={replica} image={os.getenv('ImageVersion')} cpus={os.cpu_count()} {sys.version}")
    print({name: version(name) for name in ("anyio", "ggt", "celery", "kombu", "billiard")})
    ggt = shutil.which("ggt")
    if not ggt:
        raise SystemExit("ggt is not installed")
    collect = [ggt, "--output-format", "json", "--list", str(WORKER)]
    source = (PACKAGE / WORKER).read_text(encoding="utf-8")
    if source.count(DIAGNOSTIC) != 1 or PUBLIC in source:
        raise SystemExit("unexpected worker import; cannot compare variants")

    # Vary the order so neither load nor import always sees a cold runner.
    imports = [("public", PUBLIC), ("diagnostic", DIAGNOSTIC)]
    if replica > 2:
        imports.reverse()
    batches = [("serial", 1, imports), ("concurrent", 10, imports)]
    if replica % 2:
        batches.reverse()
    # Attribute access propagates errors hidden by the public from-import.
    batches.append(
        ("minimal", 1, [("from", PUBLIC), ("attribute", "import celery; celery.Celery")])
    )

    summary = ["| Condition | Failures |", "|---|---:|"]
    total = 0
    with tempfile.TemporaryDirectory() as tmp:
        for mode, width, variants in batches:
            jobs = []
            failures = {}
            for index in range(1, SAMPLES + 1):
                for name, statement in variants:
                    label = f"{mode}-{name}"
                    failures[label] = 0
                    cwd = Path(tmp) / f"{label}-{index}"
                    cwd.mkdir()
                    if mode == "minimal":
                        command = [sys.executable, "-c", statement]
                    else:
                        shutil.copy(PACKAGE / "pyproject.toml", cwd)
                        shutil.copytree(
                            PACKAGE / "tests",
                            cwd / "tests",
                            ignore=shutil.ignore_patterns("__pycache__"),
                        )
                        (cwd / WORKER).write_text(
                            source.replace(DIAGNOSTIC, statement), encoding="utf-8"
                        )
                        command = collect
                    jobs.append((label, index, command, cwd))

            print(f"{mode}: processes={width}, variants={variants}")
            with ThreadPoolExecutor(max_workers=width) as pool:
                pending = [(label, i, pool.submit(sample, cmd, cwd)) for label, i, cmd, cwd in jobs]
                for label, index, future in pending:
                    ok, details = future.result()
                    failures[label] += not ok
                    print(f"{label} sample={index} {'PASS' if ok else 'FAIL'} {details}")
            for label, count in failures.items():
                total += count
                summary.append(f"| {label} | {count}/{SAMPLES} |")

    report = "\n".join(summary)
    print(report)
    if path := os.getenv("GITHUB_STEP_SUMMARY"):
        with Path(path).open("a", encoding="utf-8") as stream:
            print(report, file=stream)
    if total:
        raise SystemExit(f"{total} failed samples")


if __name__ == "__main__":
    main()
