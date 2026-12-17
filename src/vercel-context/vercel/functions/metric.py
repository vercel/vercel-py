from __future__ import annotations

from importlib import import_module
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping


def metric(
    name: str,
    value: int | float,
    tags: Mapping[str, str] | None = None,
) -> None:
    """Report a custom metric for the current Vercel Function invocation."""
    try:
        runtime = import_module("vercel_runtime")
        sender = getattr(runtime, "send_metric", None)
        if callable(sender):
            sender(name, value, tags)
    except Exception:
        return
