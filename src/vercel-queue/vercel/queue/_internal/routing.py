"""Queue routing: ``"pin"`` or ``"follow"``, and the 1.0 default warning.

In 0.x a client without ``routing`` uses ``"pin"``. 1.0 changes that default
to ``"follow"``, so the first send or receive that relies on it warns once per
process with a ``FutureWarning``: the category Python uses for behaviour
changes aimed at end users, which is shown by default.
"""

from __future__ import annotations

from typing import Literal, TypeAlias

import inspect
import warnings
from pathlib import Path

Routing: TypeAlias = Literal["pin", "follow"]

ROUTING_DEFAULT_WARNING_MESSAGE = (
    'The default for `routing` changes from "pin" to "follow" in vercel-queue 1.0. '
    'With "follow", messages go to the current deployment of the environment or '
    "branch instead of the deployment that sent them. To keep the current "
    'behaviour, pass routing="pin" (QueueClient(routing="pin")). To adopt '
    'the new behaviour now, pass routing="follow". See '
    "https://vercel.com/docs/queues/concepts#deployments-and-versioning"
)

# The `vercel/queue` package directory. The warning points at the first frame
# outside it, so it names the caller's own line (Python 3.11 has no
# `skip_file_prefixes`).
_PACKAGE_DIR = Path(__file__).resolve().parent.parent


class _WarningState:
    warned = False


_state = _WarningState()


def validate_routing(routing: object) -> Routing | None:
    if routing is None:
        return None
    if routing == "pin":
        return "pin"
    if routing == "follow":
        return "follow"
    raise ValueError(f'routing must be "pin" or "follow", got {routing!r}')


def _is_package_frame(filename: str) -> bool:
    try:
        return Path(filename).resolve().is_relative_to(_PACKAGE_DIR)
    except (OSError, ValueError):
        return False


def _caller_stacklevel() -> int:
    """Stack level of the first frame outside the package, for ``warnings.warn``.

    Level 1 is the frame that calls ``warnings.warn`` (warn_routing_default_once).
    """
    current = inspect.currentframe()
    frame = current.f_back if current is not None else None
    level = 1
    while (
        frame is not None
        and frame.f_back is not None
        and _is_package_frame(frame.f_code.co_filename)
    ):
        frame = frame.f_back
        level += 1
    return level


def warn_routing_default_once() -> None:
    if _state.warned:
        return
    _state.warned = True
    warnings.warn(ROUTING_DEFAULT_WARNING_MESSAGE, FutureWarning, stacklevel=_caller_stacklevel())


def _reset_routing_default_warning_for_tests() -> None:
    _state.warned = False
