"""Resolve shared published dependency bounds in a freshly synced workspace."""

from __future__ import annotations

import argparse
import subprocess
import sys
import tomllib
from importlib.metadata import distribution, version
from pathlib import Path

from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def runtime_requirements(members: set[str]) -> set[str]:
    # Read installed metadata so dynamic release dependencies and static
    # integrations use the same path. Include published extras as well.
    result = set()
    for member in members:
        dist = distribution(member)
        extras = dist.metadata.get_all("Provides-Extra") or []
        for raw in dist.requires or []:
            req = Requirement(raw)
            if canonicalize_name(req.name) in members:
                continue
            if req.marker and not any(
                req.marker.evaluate({"extra": extra}) for extra in ("", *extras)
            ):
                continue
            req.marker = None
            result.add(str(req))
    return result


def workspace_requirements() -> set[str]:
    members = subprocess.check_output(["uv", "workspace", "list"], text=True).splitlines()
    runtime = runtime_requirements(set(members))
    names = {canonicalize_name(Requirement(raw).name) for raw in runtime}
    # Keep test tools locked without forcing runtime packages back to uv.lock.
    data = tomllib.loads((PROJECT_ROOT / "pyproject.toml").read_text())
    for raw in data["dependency-groups"]["dev"]:
        req = Requirement(raw)
        if req.marker and not req.marker.evaluate():
            continue
        if canonicalize_name(req.name) in names:
            runtime.add(raw)
        else:
            runtime.add(f"{req.name}=={version(req.name)}")
    return runtime


def resolve_boundary(boundary: str, requirements: set[str]) -> str:
    result = subprocess.run(
        [
            "uv",
            "pip",
            "compile",
            "--only-binary=:all:",
            "--no-header",
            "--no-annotate",
            "--upgrade",
            "--python",
            sys.executable,
            "--resolution",
            "lowest-direct" if boundary == "lowest" else "highest",
            "-",
        ],
        cwd=PROJECT_ROOT,
        input="\n".join(sorted(requirements)) + "\n",
        text=True,
        stdout=subprocess.PIPE,
        check=True,
    )
    return result.stdout.strip()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("boundary", choices=("lowest", "latest"))
    args = parser.parse_args()
    print(resolve_boundary(args.boundary, workspace_requirements()))


if __name__ == "__main__":
    main()
