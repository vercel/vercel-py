from __future__ import annotations

from collections.abc import Iterator

import pytest

from anyspan import sync as telemetry
from anyspan.data import _parent
from anyspan.sync import _current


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
    token = _current.set(_current.get())
    parent_token = _parent.set(_parent.get())
    try:
        yield
    finally:
        _current.reset(token)
        _parent.reset(parent_token)
