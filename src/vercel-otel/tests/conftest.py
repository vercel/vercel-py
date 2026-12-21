"""Shared fixtures for vercel-otel tests."""

from __future__ import annotations

import dataclasses
import inspect
import sys
from collections.abc import Awaitable, Generator, Mapping
from types import ModuleType
from typing import Any

import pytest
from opentelemetry import propagate, trace
from opentelemetry.util._once import Once

from vercel.cache.context import set_context
from vercel.otel._internal import register, runtime

TRACE_ID = "0af7651916cd43dd8448eb211c80319c"
SPAN_ID = "b7ad6b7169203331"


@dataclasses.dataclass(frozen=True, slots=True)
class RootSpanContext:
    """Mirrors ``vercel_runtime.telemetry.RootSpanContext``."""

    trace_id: str
    span_id: str


class FakeTelemetry:
    """Stands in for ``vercel_runtime.telemetry`` inside a Vercel Function."""

    def __init__(self) -> None:
        self.payloads: list[Mapping[str, Any]] = []
        self.root: object = RootSpanContext(TRACE_ID, SPAN_ID)

    def report_spans(self, payload: Mapping[str, Any]) -> None:
        self.payloads.append(payload)

    def get_root_span_context(self) -> object:
        return self.root

    def spans(self) -> list[dict[str, Any]]:
        return [
            span
            for payload in self.payloads
            for resource_spans in payload["resourceSpans"]
            for scope_spans in resource_spans["scopeSpans"]
            for span in scope_spans["spans"]
        ]


def install_runtime(monkeypatch: pytest.MonkeyPatch, module: object | None) -> None:
    """Make ``vercel_runtime.telemetry`` import as ``module`` (or fail)."""
    runtime._telemetry.cache_clear()
    if module is None:
        monkeypatch.setitem(sys.modules, "vercel_runtime", None)
        monkeypatch.setitem(sys.modules, "vercel_runtime.telemetry", None)
        return
    package = ModuleType("vercel_runtime")
    package.__path__ = []
    monkeypatch.setitem(sys.modules, "vercel_runtime", package)
    monkeypatch.setitem(sys.modules, "vercel_runtime.telemetry", module)


@pytest.fixture
def telemetry(monkeypatch: pytest.MonkeyPatch) -> FakeTelemetry:
    fake = FakeTelemetry()
    install_runtime(monkeypatch, fake)
    return fake


@pytest.fixture(autouse=True)
def reset_otel_globals(monkeypatch: pytest.MonkeyPatch) -> Generator[None]:
    textmap = propagate.get_global_textmap()
    monkeypatch.setattr(trace, "_TRACER_PROVIDER", None)
    monkeypatch.setattr(trace, "_TRACER_PROVIDER_SET_ONCE", Once())
    monkeypatch.setattr(register, "_registered", None)
    monkeypatch.setattr(register, "_flushing", [])
    for name in ("OTEL_SERVICE_NAME", "OTEL_RESOURCE_ATTRIBUTES", "OTEL_PROPAGATORS"):
        monkeypatch.delenv(name, raising=False)
    runtime._telemetry.cache_clear()
    yield
    propagate.set_global_textmap(textmap)
    runtime._telemetry.cache_clear()


@pytest.fixture
def wait_until() -> Generator[list[Awaitable[object]]]:
    """Stand in for the runtime's `wait_until` inside a Function."""
    registered: list[Awaitable[object]] = []
    set_context(wait_until=registered.append)
    yield registered
    set_context(wait_until=None)
    for awaitable in registered:
        if inspect.iscoroutine(awaitable):
            awaitable.close()
