"""Local project tokens from a Vercel CLI installed outside the checkout."""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

from .types import VercelTokenResponse

_WINDOWS = os.name == "nt"


class CliUnavailableError(RuntimeError):
    """The CLI is missing or exited unsuccessfully, as older versions can do."""


def _cli_command() -> tuple[str, str]:
    # As with @vercel/cli-exec's localBin: false, filter the child's PATH too:
    # a globally installed CLI may itself use env to locate Node.
    cwd = Path.cwd()
    ancestors = (cwd, *cwd.parents)
    root = next((p for p in ancestors if (p / ".git").exists()), None)
    if root is None:
        root = next((p for p in ancestors if (p / ".vercel").is_dir()), cwd)

    directories = []
    for entry in os.get_exec_path():
        path = Path(entry)
        if not path.is_absolute():
            continue
        resolved = path.resolve()
        if any(p.is_relative_to(root) or p.match("node_modules/.bin") for p in (path, resolved)):
            continue
        directories.append(str(resolved))

    names = ("vercel.cmd", "vercel.exe") if _WINDOWS else ("vercel",)
    for directory in directories:
        for name in names:
            cli = Path(directory, name)
            if cli.is_file() and os.access(cli, os.X_OK) and not cli.resolve().is_relative_to(root):
                return str(cli), os.pathsep.join(directories)
    raise CliUnavailableError("Vercel CLI not found. Install or update the Vercel CLI and log in.")


def get_project_token(project_id: str, team_id: str | None) -> VercelTokenResponse:
    command, path = _cli_command()
    args = [command, "project", "token", project_id, "--format=json"]
    if team_id:
        args.extend(["--scope", team_id])
    try:
        result = subprocess.run(
            args,
            # Windows shims may resolve Node from the working directory before PATH.
            # The project and scope are already passed explicitly.
            cwd=Path(command).parent if _WINDOWS else None,
            env={**os.environ, "PATH": path},
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=30,
            check=False,
        )
    except FileNotFoundError as exc:
        raise CliUnavailableError("Vercel CLI not found") from exc
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise RuntimeError("Could not run `vercel project token`") from exc

    if result.returncode < 0:
        raise RuntimeError("`vercel project token` was interrupted")
    if result.returncode:
        message = result.stderr.decode(errors="replace").strip()
        raise CliUnavailableError(
            f"`vercel project token` exited with {result.returncode}: {message}"
        )

    # Never include stdout in an exception: it can contain a token.
    try:
        data = json.loads(result.stdout)
    except ValueError:
        raise RuntimeError("`vercel project token` returned invalid JSON") from None
    token = data.get("token") if isinstance(data, dict) else None
    if not isinstance(token, str) or not token.strip() or "\0" in token:
        raise RuntimeError("`vercel project token` returned an invalid token response")
    return VercelTokenResponse(token=token)
