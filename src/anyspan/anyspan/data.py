from __future__ import annotations

import contextvars
import time
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    ClassVar,
    Generic,
    Literal,
    Protocol,
    Self,
    cast,
)

import pydantic
from pydantic.json_schema import JsonSchemaValue  # noqa: TC002
from pydantic_core import core_schema  # noqa: TC002

# ``typing.TypeVar`` lacks the ``default=`` kwarg on Python <3.13.
# Use the typing_extensions backport so this works on 3.11 too.
from typing_extensions import TypeVar

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

# this api is for plugging a deterministic clock in, so that the sdk
# could be used inside a deterministic workflow body

_span_clock: contextvars.ContextVar[Callable[[], int] | None] = (
    contextvars.ContextVar("span_clock", default=None)
)


def now_ns() -> int:
    """Nanoseconds since the epoch, from the ambient span clock.

    The wall clock by default; whatever :func:`use_time` installed
    otherwise.
    """
    clock = _span_clock.get()
    return clock() if clock is not None else time.time_ns()


# span data types
# the data type tells you what kind of span it is.


class SpanData(Protocol):
    """Anything with a ``kind`` is span data.

    Implement it with a pydantic model to make your own typed spans.

        class RetrievalSpanData(pydantic.BaseModel):
            kind: Literal["retrieval"] = "retrieval"
            query: str
            count: int | None = None

        data = RetrievalSpanData(query=q)
        with anyspan.span(data) as sp:
            docs = search(q)
            sp.data.count = len(docs)  # typed

    ``kind`` is what travels with the serialized data. Restore with
    ``Span[RetrievalSpanData].model_validate(...)`` to get it typed, otherwise
    you'll get a plain dict.
    """

    @property
    def kind(self) -> str:
        """The span name, and the key of the model that restores ``data``.

        :func:`span` and :func:`create_span` use it as ``Span.name``.
        :func:`register_span_data` maps it to a model.
        """
        ...


class CustomSpanData(pydantic.BaseModel):
    """A user span made with ``span("name")``.

    Attributes are set with :meth:`Span.set_attrs`.
    """

    kind: Literal["custom"] = "custom"
    attrs: dict[str, Any]


# names for span events shared between producers,
# adapters, and tests
FIRST_TOKEN = "first_token"
RESPONSE_COMPLETE = "response_complete"
HOOK_DEFERRED = "hook_deferred"
HOOK_RESOLVED = "hook_resolved"
HOOK_CANCELLED = "hook_cancelled"


class SpanEvent(pydantic.BaseModel):
    """A named, timestamped milestone inside a span's lifetime.

    Lives in ``span.events``; the next push delivers it.
    :meth:`Span.add_event` is the shorthand for the common case::

        sp.add_event(FIRST_TOKEN)
        sp.push()

    Ordering: events on one span are delivered in list order; there is
    no ordering guarantee across spans.
    """

    name: str
    time_ns: int
    attrs: dict[str, Any]


class SpanError(pydantic.BaseModel):
    """A serializable record of the failure that ended a span.

    Spans cross process boundaries, so the error they carry is plain
    data, not a live exception.
    """

    type: str
    message: str

    @classmethod
    def from_exception(cls, exc: BaseException) -> SpanError:
        """Record the type name and the message of ``exc``."""
        return cls(type=type(exc).__name__, message=str(exc))


# adapters only read the data, they don't swap it out, so it's safe to make it
# covariant.
# The default remains permissive for unregistered payload kinds.
if TYPE_CHECKING:
    DataT_co = TypeVar(
        "DataT_co", bound=SpanData, default=SpanData, covariant=True
    )
else:
    DataT_co = TypeVar("DataT_co", default=Any)
# covariant type can't be used for a function's input parameter, and we need
# to type span()
DataT = TypeVar("DataT", bound=SpanData)

_span_data_models: dict[str, type[pydantic.BaseModel]] = {}


def register_span_data(*models: type[pydantic.BaseModel]) -> None:
    """Register payload models for restoration by the bare ``Span`` class."""
    for model in models:
        kind = model.model_fields["kind"].default
        if not isinstance(kind, str):
            raise TypeError("span data models must have a string kind default")
        _span_data_models[kind] = model


class SpanRecord(pydantic.BaseModel, Generic[DataT_co]):
    """A serializable record of a unit of work.

    Generic in its data type: ``span(RetrievalSpanData(...))`` gives a
    ``Span[RetrievalSpanData]``, so late assignments to ``sp.data``
    fields are type checked.  A bare ``Span`` is ``Span[SpanData]``.

    Lifecycle is encoded in timestamp fields:

    - if ``started_at=None``, this span hasn't started,
    - if ``ended_at`` is set, the span is complete.

    Mutate fields, then :meth:`push` to report the new state. Nothing is
    reported except by pushing.

    A span round-trips through ``model_dump``/``model_validate`` like
    any pydantic model. Use ``Span[MyData].model_validate(...)`` to restore
    custom data types.

    ``replay=True`` marks work that is being replayed (resume,
    serverless re-entry) rather than performed live.

    A span created while telemetry was off (see :func:`is_enabled`) has an
    empty ``id`` and is a noop: :meth:`push` delivers nothing.

    ``set_as_current=False`` keeps a span from becoming current.
    Use it for a span that stays open while other work runs beside it,
    for example a streaming response, so that work does not become its child.
    Adapters must not make those spans "current" either to avoid
    nesting discrepancies.

    ``trace_attrs`` is user data that propagates down from parent to child
    on creation.

    ``schema_version`` tracks the shape of spans and their data types.
    """

    name: str
    data: DataT_co
    id: str
    trace_id: str
    parent_id: str | None = None
    started_at: int | None = None  # ns since the epoch, see ``now_ns``
    ended_at: int | None = None
    error: SpanError | None = None
    replay: bool = False
    set_as_current: bool = True
    events: list[SpanEvent] = pydantic.Field(default_factory=list)
    trace_attrs: dict[str, Any] = pydantic.Field(default_factory=dict)

    schema_version: ClassVar[int] = 5

    def set_attrs(
        self, attrs: Mapping[str, Any] | None = None, /, **kwargs: Any
    ) -> None:
        """Attach attributes to a span created with ``span("name")``.

        Attribute names that aren't valid Python keywords (viewers use
        dotted names like ``"output.value"``) go in the positional
        mapping; it merges with the keyword arguments::

            sp.set_attrs({"output.value": title}, model="haiku")
        """
        if not isinstance(self.data, CustomSpanData):
            raise TypeError(
                "set_attrs() only works on user spans; framework "
                "spans carry typed data, assign its fields directly"
            )
        self.data.attrs.update({**(attrs or {}), **kwargs})

    def add_event(
        self,
        name: str,
        attrs: Mapping[str, Any] | None = None,
        /,
        **kwargs: Any,
    ) -> SpanEvent:
        """Append a named event stamped with the ambient clock.

        Appends only; the event is delivered by the next :meth:`push`, or when
        exiting the ``span()`` context manager::

            sp.add_event(FIRST_TOKEN)
            sp.push()

        Returns the appended event.
        """
        event = SpanEvent(
            name=name,
            # a noop span (telemetry off at creation) reads no clock
            time_ns=now_ns() if self.id else 0,
            attrs={**(attrs or {}), **kwargs},
        )
        self.events.append(event)
        return event

    def stamp_start(self) -> Self:
        """Set ``started_at`` from the ambient clock; return the span.

        Only writes the field; nothing is reported until :meth:`push`.
        A no-op span (empty ``id``) reads no clock and leaves
        ``started_at`` unset.
        Returns the span so minting reads as one expression::

            payload = create_span("turn").stamp_start().model_dump()
        """
        if not self.id:
            return self
        self.started_at = now_ns()
        return self

    def stamp_end(
        self, *, error: SpanError | BaseException | None = None
    ) -> Self:
        """Set ``ended_at`` from the ambient clock; return the span.

        Also records ``error`` when one is given by converting an exception
        to a serializable :class:`SpanError`.  ``error=None``
        keeps any error already on the span.  A no-op span (empty ``id``)
        reads no clock and leaves ``ended_at`` unset.  Only writes fields;
        push to report::

            sp.stamp_end(error=exc).push()
        """
        if not self.id:
            return self
        self.ended_at = now_ns()
        if isinstance(error, BaseException):
            self.error = SpanError.from_exception(error)
        elif error is not None:
            self.error = error
        return self

    @classmethod
    def __get_pydantic_json_schema__(  # noqa: PLW3201
        cls,
        schema: core_schema.CoreSchema,
        handler: pydantic.GetJsonSchemaHandler,
    ) -> JsonSchemaValue:
        if not cls.__pydantic_generic_metadata__["args"]:
            # Build through Pydantic so discriminators, references, definitions,
            # and payload docstrings follow the same rules as a static union.
            # The original framework union puts the generic custom kind last.
            models = [
                model
                for kind, model in _span_data_models.items()
                if kind != "custom"
            ]
            if "custom" in _span_data_models:
                models.append(_span_data_models["custom"])
            payload: Any = models[0]
            for model in models[1:]:
                payload = payload | model
            payload = Annotated[payload, pydantic.Field(discriminator="kind")]
            data_schema = pydantic.TypeAdapter(payload | Any).core_schema
            model_schema = cast("core_schema.ModelSchema", schema)
            fields_schema = cast(
                "core_schema.ModelFieldsSchema", model_schema["schema"]
            )
            fields = fields_schema["fields"]
            schema = {
                **model_schema,
                "schema": {
                    **fields_schema,
                    "fields": {
                        **fields,
                        "data": {**fields["data"], "schema": data_schema},
                    },
                },
            }
        return handler(schema)

    @pydantic.field_validator("data", mode="before")
    @classmethod
    def _restore_data(cls, value: Any) -> Any:
        # Explicit Span[MyData] specializations use their own field schema.
        if cls.__pydantic_generic_metadata__["args"] or not isinstance(
            value, dict
        ):
            return value
        kind = value.get("kind")
        model = _span_data_models.get(kind) if isinstance(kind, str) else None
        if model is not None:
            try:
                return model.model_validate(value)
            except pydantic.ValidationError:
                pass  # preserve the original union's Any fallback
        return value


register_span_data(CustomSpanData)
