import contextvars
import functools
import os
import random
from collections.abc import Callable, Generator

from typing_extensions import TypeAliasType as _TypeAliasType

from ._scope import scope

RandomSource = _TypeAliasType(
    "RandomSource", random.Random | Callable[[], random.Random]
)
"""A ``Random``, or a zero-arg factory that produces one."""


@functools.cache
def _default_random() -> random.Random:
    # Built lazily, not at import time: Vercel's workflow library is
    # unhappy with a Random constructed while the module is imported.
    #
    # We use a fresh construction and not just random.getrandbits() because
    # we don't want to rely on a fixed seed having been set.
    return random.Random()


if hasattr(os, "register_at_fork"):
    # A forked child inherits the parent's generator state and would
    # repeat the parent's ids: give the child a generator of its own.
    os.register_at_fork(after_in_child=_default_random.cache_clear)


_id_random: contextvars.ContextVar[random.Random | None] = (
    contextvars.ContextVar("id_random", default=None)
)


def generate_id(prefix: str | None = None) -> str:
    """Generate a short ID for a span or trace.

    Every span and trace ID flows through here, drawn from a ``Random``: a
    lazily-created module-global one by default, or whatever was installed
    for the current context with :func:`use_random` -- e.g. a
    deterministic, replay-safe generator inside a durable workflow.
    """
    rng = _id_random.get() or _default_random()
    raw = f"{rng.getrandbits(48):012x}"
    return f"{prefix}_{raw}" if prefix else raw


def _resolve_random(source: RandomSource) -> random.Random:
    return source if isinstance(source, random.Random) else source()


@scope
def use_random(source: RandomSource) -> Generator[None, None, None]:
    """Draw span and trace IDs from ``source`` within this context.

    ``source`` is a ``Random`` or a zero-arg factory returning one. A
    factory is resolved on entry, so a generator only valid inside a
    workflow (e.g. ``workflow.random``) can be passed and built lazily
    there. The override is scoped to the calling task and tasks spawned
    from it, and restored on exit::

        with anyspan.use_random(rng):
            ...  # ids built here are drawn from rng

    This can also be used as a decorator, on ``def`` and ``async def``::

        @anyspan.use_random(workflow.random)
        async def run(...):
            ...
    """
    token = _id_random.set(_resolve_random(source))
    try:
        yield
    finally:
        _id_random.reset(token)
