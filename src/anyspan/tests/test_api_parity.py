"""The async and blocking APIs take the same parameters, name for name.

Annotations are not compared: they differ on purpose (``AsyncIterator``
versus ``Iterator``). Names, kinds, and defaults must match, so a change
to one API fails here until the other API has the same change.
"""

import inspect
from typing import Any

import pytest

import anyspan
import anyspan.otel
import anyspan.sync.otel
import anyspan.sync.utils.console
import anyspan.utils.console
from anyspan import sync

Shape = list[tuple[str, Any, Any]]

PAIRS: list[tuple[str, object, object]] = [
    *(
        (name, getattr(anyspan, name), getattr(sync, name))
        for name in anyspan.__all__
    ),
    (
        "otel.OtelAdapter",
        anyspan.otel.OtelAdapter,
        anyspan.sync.otel.OtelAdapter,
    ),
    (
        "utils.console.ConsoleAdapter",
        anyspan.utils.console.ConsoleAdapter,
        anyspan.sync.utils.console.ConsoleAdapter,
    ),
]


def shape(obj: object) -> Shape | str | None:
    """Return the parameters of a callable, unwrapping descriptors."""
    if isinstance(obj, property):
        return f"property:{shape(obj.fget)}:{obj.fset is not None}"
    if isinstance(obj, classmethod | staticmethod):
        return f"{type(obj).__name__}:{shape(obj.__func__)}"
    if not callable(obj):
        return None
    try:
        sig = inspect.signature(obj)
    except (TypeError, ValueError):
        return None
    return [(p.name, p.kind, p.default) for p in sig.parameters.values()]


def surface(cls: type) -> dict[str, Shape | str | None]:
    """Return each public member of a class, inherited ones included."""
    names = [
        n
        for n in dir(cls)
        if not n.startswith("_") or n in {"__init__", "__call__"}
    ]
    return {n: shape(inspect.getattr_static(cls, n)) for n in names}


@pytest.mark.parametrize(
    ("name", "aio", "blocking"), PAIRS, ids=[p[0] for p in PAIRS]
)
def test_same_parameters(name: str, aio: object, blocking: object) -> None:
    if isinstance(aio, type):
        assert isinstance(blocking, type), name
        assert surface(aio) == surface(blocking), name
    else:
        assert shape(aio) == shape(blocking), name
