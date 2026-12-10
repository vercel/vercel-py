from __future__ import annotations

from collections.abc import Iterator

import pytest

import anyspan as telemetry
from anyspan._core import _current
from anyspan._core import _default_sink as delivery


class Recorder:
    """Telemetry adapter that records every span start/end it sees."""

    def __init__(self) -> None:
        self.started: list[telemetry.Span] = []
        self.ended: list[telemetry.Span] = []

    def on_span_start(self, span: telemetry.Span) -> None:
        self.started.append(span)

    def on_span_event(
        self,
        span: telemetry.Span,
        event: telemetry.SpanEvent,
    ) -> None:
        pass

    def on_span_end(self, span: telemetry.Span) -> None:
        self.ended.append(span)


@pytest.fixture
def recorder() -> Iterator[Recorder]:
    r = Recorder()
    telemetry.register(r)
    yield r
    telemetry.unregister(r)


@pytest.fixture(autouse=True)
def span_data_registry() -> Iterator[None]:
    from anyspan import data

    models = data._span_data_models.copy()
    try:
        yield
    finally:
        data._span_data_models.clear()
        data._span_data_models.update(models)


@pytest.fixture(autouse=True)
def _restore_current_span() -> Iterator[None]:
    # No token: an async test runs in a context of its own, so a token
    # from here could not be reset there.
    _current.set(None)
    try:
        yield
    finally:
        _current.set(None)


@pytest.fixture(autouse=True)
def inline_delivery() -> Iterator[None]:
    """Run adapters in the pushing thread, so a test reads them at once.

    ``tests/test_delivery.py`` turns this off to cover the delivery thread.
    """
    delivery.flush(5)
    delivery.inline = True
    try:
        yield
    finally:
        delivery.inline = False
