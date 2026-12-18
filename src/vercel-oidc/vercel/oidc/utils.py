from __future__ import annotations

import base64
import json
import os
import sys
from pathlib import Path
from typing import Any

from .types import ProjectInfo, VercelTokenResponse


def _user_data_dir() -> str | None:
    try:
        home = os.path.expanduser("~")
        if sys.platform.startswith("win"):
            # Prefer LOCALAPPDATA for application data storage on Windows
            return os.environ.get("LOCALAPPDATA")
        if sys.platform == "darwin":
            return os.path.join(home, "Library", "Application Support")
        # linux and others
        xdg_data_home = os.environ.get("XDG_DATA_HOME")
        return xdg_data_home or os.path.join(home, ".local", "share")
    except Exception:
        return None


def get_vercel_data_dir() -> Path:
    home = Path.home()
    xdg_home = os.environ.get("XDG_DATA_HOME")
    app_data = Path(os.environ.get("APPDATA") or home / "AppData" / "Roaming")
    windows = sys.platform == "win32"
    if xdg_home:
        primary = Path(xdg_home) / "com.vercel.cli"
    elif windows:
        primary = app_data / "com.vercel.cli" / "Data"
    else:
        primary = Path(_user_data_dir() or home) / "com.vercel.cli"

    shared = [Path(path) for path in os.environ.get("XDG_DATA_DIRS", "").split(os.pathsep) if path]
    candidates = [primary, *(path / "com.vercel.cli" for path in shared)]
    if windows and not xdg_home:
        candidates.append(app_data / "xdg.data" / "com.vercel.cli")
    candidates.append(home / ".now")
    candidates.append(
        app_data / "now" / "Data" if windows and not xdg_home else primary.with_name("now")
    )
    candidates.extend(path / "now" for path in shared)
    if windows and (local_app_data := os.environ.get("LOCALAPPDATA")):
        candidates.append(Path(local_app_data) / "com.vercel.cli")
    return next((path for path in candidates if path.is_dir()), primary)


def _read_cli_config(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8-sig"))
    except FileNotFoundError:
        return {}
    if not isinstance(data, dict):
        raise ValueError(f"Expected a JSON object in {path}")
    return data


def requires_cli_login(data_dir: Path) -> bool:
    dpop_flag = os.environ.get("__VERCEL_FF_DPOP")
    override = os.environ.get("VERCEL_TOKEN_STORAGE")
    if dpop_flag == "1" or override == "keyring":
        return True

    config = (
        _read_cli_config(data_dir / "config.json") if override is None or dpop_flag != "0" else {}
    )
    configured_storage = config.get("credStorage", "file")
    if configured_storage not in ("file", "keyring", "auto"):
        raise ValueError(
            "Invalid credStorage in Vercel CLI config: expected file, keyring, or auto"
        )
    storage = override if override is not None else configured_storage
    if storage not in ("file", "keyring", "auto"):
        raise ValueError("Invalid VERCEL_TOKEN_STORAGE: expected file, keyring, or auto")
    saved_dpop = config.get("dpopLogin", False)
    if not isinstance(saved_dpop, bool):
        raise ValueError("Invalid dpopLogin in Vercel CLI config: expected a boolean")
    if storage == "keyring" or (dpop_flag != "0" and saved_dpop):
        return True
    if storage == "auto":
        try:
            auth = _read_cli_config(data_dir / "auth.json")
        except (OSError, ValueError):
            return True
        return not any(
            isinstance(auth.get(key), str) and auth[key] for key in ("token", "refreshToken")
        )
    return False


def get_vercel_cli_token(data_dir: Path) -> str | None:
    try:
        token = _read_cli_config(data_dir / "auth.json").get("token")
        return token if isinstance(token, str) and token else None
    except (OSError, ValueError):
        return None


def _find_root_dir(start: str | None = None) -> str | None:
    # Walk up from start (or cwd) looking for a .vercel folder (align with TS SDK)
    current = os.path.abspath(start or os.getcwd())
    while True:
        vercel_dir = os.path.join(current, ".vercel")
        if os.path.isdir(vercel_dir):
            return current
        parent = os.path.dirname(current)
        if parent == current:
            return None
        current = parent


def find_project_info() -> ProjectInfo:
    root = _find_root_dir()
    if not root:
        raise RuntimeError("Unable to find root directory")
    prj_path = os.path.join(root, ".vercel", "project.json")
    if not os.path.exists(prj_path):
        raise RuntimeError("project.json not found")
    try:
        with open(prj_path, encoding="utf-8") as f:
            prj = json.load(f)
        project_id = prj.get("projectId")
        team_id = prj.get("orgId") if isinstance(prj.get("orgId"), str) else None
        if not isinstance(project_id, str):
            raise TypeError("Expected a string-valued projectId property")
        return {"projectId": project_id, "teamId": team_id}
    except Exception as e:
        raise RuntimeError("Unable to find project ID") from e


def _token_store_dir() -> str | None:
    base = _user_data_dir()
    if not base:
        return None
    return os.path.join(base, "com.vercel.token")


def save_token(token: VercelTokenResponse, project_id: str) -> None:
    directory = _token_store_dir()
    if not directory:
        raise RuntimeError("Unable to find user data directory")
    try:
        os.makedirs(directory, mode=0o700, exist_ok=True)
        token_path = os.path.join(directory, f"{project_id}.json")
        with open(token_path, "w", encoding="utf-8") as f:
            json.dump({"token": token.token}, f)
        try:
            os.chmod(token_path, 0o600)
        except Exception:
            pass
    except Exception as e:
        raise RuntimeError("Failed to save token") from e


def load_token(project_id: str) -> VercelTokenResponse | None:
    directory = _token_store_dir()
    if not directory:
        return None
    token_path = os.path.join(directory, f"{project_id}.json")
    if not os.path.exists(token_path):
        return None
    try:
        with open(token_path, encoding="utf-8") as f:
            data = json.load(f)
        token = data.get("token")
        if isinstance(token, str):
            return VercelTokenResponse(token=token)
        return None
    except Exception as e:
        raise RuntimeError("Failed to load token") from e


def get_token_payload(token: str) -> dict[str, Any]:
    parts = token.split(".")
    if len(parts) != 3:
        raise ValueError("Invalid token")
    base64_part = parts[1].replace("-", "+").replace("_", "/")
    padded = base64_part + "=" * ((4 - (len(base64_part) % 4)) % 4)
    decoded = base64.b64decode(padded)
    return json.loads(decoded.decode("utf-8"))


def is_expired(payload: dict[str, Any]) -> bool:
    # Consider token expired if it will expire within the next 15 minutes
    exp = payload.get("exp")
    if not isinstance(exp, (int, float)):
        return True
    import time

    fifteen_minutes_ms = 15 * 60 * 1000
    now_ms = int(time.time() * 1000)
    return int(exp * 1000) < now_ms + fifteen_minutes_ms
