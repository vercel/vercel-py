from __future__ import annotations

import builtins
import sys
from collections.abc import Mapping
from types import SimpleNamespace

import pytest

from vercel.functions import metric


def test_metric_forwards_to_runtime_send_metric(monkeypatch: pytest.MonkeyPatch) -> None:
    reported: list[tuple[str, int | float, Mapping[str, str] | None]] = []

    def send_metric(
        name: str,
        value: int | float,
        attributes: Mapping[str, str] | None = None,
    ) -> None:
        reported.append((name, value, attributes))

    monkeypatch.setitem(sys.modules, "vercel_runtime", SimpleNamespace(send_metric=send_metric))

    metric("tinybird.query_ms", 100, {"query": "getUser"})

    assert reported == [("tinybird.query_ms", 100, {"query": "getUser"})]


def test_metric_supports_calls_without_tags(monkeypatch: pytest.MonkeyPatch) -> None:
    reported: list[tuple[str, int | float, Mapping[str, str] | None]] = []

    def send_metric(
        name: str,
        value: int | float,
        attributes: Mapping[str, str] | None = None,
    ) -> None:
        reported.append((name, value, attributes))

    monkeypatch.setitem(sys.modules, "vercel_runtime", SimpleNamespace(send_metric=send_metric))

    metric("tinybird.query_ms", 42.5)

    assert reported == [("tinybird.query_ms", 42.5, None)]


def test_metric_is_a_noop_outside_vercel(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delitem(sys.modules, "vercel_runtime", raising=False)
    real_import = builtins.__import__

    def fake_import(name: str, *args: object, **kwargs: object) -> object:
        if name == "vercel_runtime":
            raise ModuleNotFoundError("No module named 'vercel_runtime'", name="vercel_runtime")
        return real_import(name, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(builtins, "__import__", fake_import)

    metric("tinybird.query_ms", 100)


def test_metric_is_a_noop_on_older_or_noncallable_runtime(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(sys.modules, "vercel_runtime", SimpleNamespace())
    metric("tinybird.query_ms", 100)

    monkeypatch.setitem(sys.modules, "vercel_runtime", SimpleNamespace(send_metric="not-callable"))
    metric("tinybird.query_ms", 100)


def test_metric_never_raises_on_runtime_error(monkeypatch: pytest.MonkeyPatch) -> None:
    def raise_error(
        name: str,
        value: int | float,
        attributes: Mapping[str, str] | None = None,
    ) -> None:
        del name, value, attributes
        raise RuntimeError("ipc failure")

    monkeypatch.setitem(sys.modules, "vercel_runtime", SimpleNamespace(send_metric=raise_error))

    metric("tinybird.query_ms", 100, {"query": "getUser"})


def test_metric_never_raises_on_broken_runtime_import(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delitem(sys.modules, "vercel_runtime", raising=False)

    def raise_import_error(name: str) -> object:
        del name
        raise ModuleNotFoundError("broken dep", name="missing_dep")

    monkeypatch.setattr(
        sys.modules["vercel.functions.metric"],
        "import_module",
        raise_import_error,
    )

    metric("tinybird.query_ms", 100)
