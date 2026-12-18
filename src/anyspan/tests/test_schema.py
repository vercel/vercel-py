"""Registered payload JSON schemas retain the original discriminated union."""

from __future__ import annotations

from typing import Annotated, Any, Literal

import pydantic
import pytest

from anyspan import CustomSpanData, Span, register_span_data


class Detail(pydantic.BaseModel):
    """Nested payload details keep their original documentation."""

    value: int


class FirstData(pydantic.BaseModel):
    """The first registered payload."""

    kind: Literal["schema_first"] = "schema_first"
    detail: Detail


class LaterData(pydantic.BaseModel):
    """A payload registered after the first schema request."""

    kind: Literal["schema_later"] = "schema_later"
    result: str


@pytest.mark.parametrize("mode", ["validation", "serialization"])
@pytest.mark.parametrize("ref_template", ["#/$defs/{model}", "/models/{model}"])
def test_registered_schema_matches_static_pydantic_union(
    mode: Literal["validation", "serialization"], ref_template: str
) -> None:
    class Reference(pydantic.BaseModel):
        data: (
            Annotated[
                FirstData | LaterData | CustomSpanData,
                pydantic.Field(discriminator="kind"),
            ]
            | Any
        )

    register_span_data(FirstData, LaterData)
    actual = Span.model_json_schema(mode=mode, ref_template=ref_template)
    expected = Reference.model_json_schema(mode=mode, ref_template=ref_template)
    assert actual["properties"]["data"] == expected["properties"]["data"]
    for name, definition in expected["$defs"].items():
        assert actual["$defs"][name] == definition
    assert actual["$defs"]["FirstData"]["description"] == FirstData.__doc__
    assert actual["$defs"]["Detail"]["description"] == Detail.__doc__


def test_registration_after_first_schema_updates_union_and_definitions() -> (
    None
):
    first = Span.model_json_schema()
    assert "LaterData" not in first["$defs"]
    register_span_data(FirstData)
    second = Span.model_json_schema()
    assert "FirstData" in second["$defs"]
    assert "LaterData" not in second["$defs"]

    register_span_data(LaterData)
    third = Span.model_json_schema()
    union = third["properties"]["data"]["anyOf"][0]
    assert union["oneOf"] == [
        {"$ref": "#/$defs/FirstData"},
        {"$ref": "#/$defs/LaterData"},
        {"$ref": "#/$defs/CustomSpanData"},
    ]
    assert third["properties"]["data"]["anyOf"][1] == {}
    assert "LaterData" in third["$defs"]
    assert "LaterData" not in second["$defs"]
    # JSON-schema generation must not mutate the cached validation schema.
    original = repr(Span.__pydantic_core_schema__)
    Span.model_json_schema()
    assert repr(Span.__pydantic_core_schema__) == original


def test_replacement_updates_schema_without_stale_definitions() -> None:
    register_span_data(FirstData)
    assert "FirstData" in Span.model_json_schema()["$defs"]

    class Replacement(pydantic.BaseModel):
        kind: Literal["schema_first"] = "schema_first"
        replacement: bool

    register_span_data(Replacement)
    schema = Span.model_json_schema()
    mapping = schema["properties"]["data"]["anyOf"][0]["discriminator"][
        "mapping"
    ]
    assert mapping["schema_first"] == "#/$defs/Replacement"
    assert "Replacement" in schema["$defs"]
    assert "FirstData" not in schema["$defs"]


def test_explicit_generic_schema_is_unchanged_by_registration() -> None:
    typed = Span[FirstData]
    original = typed.model_json_schema()
    any_original = Span[Any].model_json_schema()
    register_span_data(FirstData, LaterData)
    assert typed.model_json_schema() == original
    assert Span[Any].model_json_schema() == any_original
    assert original["properties"]["data"] == {"$ref": "#/$defs/FirstData"}
    assert any_original["properties"]["data"] == {"title": "Data"}
    assert "LaterData" not in original["$defs"]
    assert "CustomSpanData" not in original["$defs"]


def test_nested_span_schema_observes_later_registration() -> None:
    class Envelope(pydantic.BaseModel):
        span: Span

    assert "LaterData" not in Envelope.model_json_schema()["$defs"]
    register_span_data(LaterData)
    schema = Envelope.model_json_schema()
    assert "LaterData" in schema["$defs"]
    mapping = schema["$defs"]["Span"]["properties"]["data"]["anyOf"][0][
        "discriminator"
    ]["mapping"]
    assert mapping["schema_later"] == "#/$defs/LaterData"


@pytest.mark.parametrize(
    "data",
    [
        {"kind": "schema_first", "detail": {"value": 3}},
        {"kind": "schema_first", "detail": {"value": "invalid"}},
        {"kind": "unknown", "value": 3},
        [1, "two"],
        None,
    ],
)
def test_schema_requests_preserve_runtime_restoration_and_any_fallback(
    data: Any,
) -> None:
    register_span_data(FirstData)
    Span.model_json_schema()
    original = Span(name="test", data=data, id="span", trace_id="trace")
    restored = Span.model_validate_json(original.model_dump_json())
    if isinstance(data, dict) and data.get("detail") == {"value": 3}:
        assert isinstance(restored.data, FirstData)
        assert restored.data.detail.value == 3
    else:
        assert restored.data == data
