"""Registered payloads restore through the shared Span record."""

from __future__ import annotations

from typing import Any, Literal

import pydantic

from anyspan import sync as telemetry
from anyspan.sync import Span


def test_register_span_data_restores_typed_payload() -> None:
    class RegisteredData(pydantic.BaseModel):
        kind: Literal["test_registered"] = "test_registered"
        query: str

    telemetry.register_span_data(RegisteredData)
    original = telemetry.create_span(RegisteredData(query="hello"))

    restored = telemetry.Span.model_validate(original.model_dump(mode="json"))
    assert isinstance(restored.data, RegisteredData)
    assert restored.data.query == "hello"
    restored_json = telemetry.Span.model_validate_json(
        original.model_dump_json()
    )
    assert isinstance(restored_json.data, RegisteredData)
    assert restored_json.data == original.data


def test_register_span_data_preserves_any_fallback() -> None:
    class RegisteredData(pydantic.BaseModel):
        kind: Literal["test_registered_fallback"] = "test_registered_fallback"

    telemetry.register_span_data(RegisteredData)
    cases: tuple[Any, ...] = (
        {"kind": "test_unknown", "nested": {"items": [1, 2]}},
        {"without_kind": True},
        [1, "two"],
        "plain",
        None,
    )
    for data in cases:
        original = telemetry.Span(
            name="unknown",
            data=data,
            id="span-unknown",
            trace_id="trace-unknown",
        )
        restored = telemetry.Span.model_validate(
            original.model_dump(mode="json")
        )
        assert restored.data == data
        restored_json = telemetry.Span.model_validate_json(
            original.model_dump_json()
        )
        assert restored_json.data == data


def test_span_imported_before_registration_restores_typed_payload() -> None:
    class LaterData(pydantic.BaseModel):
        kind: Literal["test_imported_before_registration"] = (
            "test_imported_before_registration"
        )
        value: int

    original = Span(
        name="later",
        data=LaterData(value=42),
        id="span-later",
        trace_id="trace-later",
    )
    payload = original.model_dump(mode="json")
    assert isinstance(Span.model_validate(payload).data, dict)

    telemetry.register_span_data(LaterData)

    assert Span is telemetry.Span
    restored = Span.model_validate(payload)
    assert isinstance(restored.data, LaterData)
    assert restored.data.value == 42
    restored_json = Span.model_validate_json(original.model_dump_json())
    assert isinstance(restored_json.data, LaterData)
    assert restored_json.data == original.data
