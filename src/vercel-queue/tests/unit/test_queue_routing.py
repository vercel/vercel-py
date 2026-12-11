from __future__ import annotations

from typing import Any, cast

import warnings
from collections.abc import Iterator

import pytest

from vercel.queue import ALL_DEPLOYMENTS, Delivery, QueueClient
from vercel.queue._internal import routing as routing_module
from vercel.queue._internal.constants import VQS_HEADER_ROUTING, VQS_HEADER_ROUTING_SOURCE
from vercel.queue.devserver import EmbeddedQueueDevServer
from vercel.queue.sync import QueueClient as SyncQueueClient


@pytest.fixture(autouse=True)
def reset_routing_warning() -> Iterator[None]:
    routing_module._reset_routing_default_warning_for_tests()
    yield
    routing_module._reset_routing_default_warning_for_tests()


def _client(eqs: EmbeddedQueueDevServer, **kwargs: Any) -> SyncQueueClient:
    kwargs.setdefault("deployment", "dpl_1")
    return SyncQueueClient(token="token", base_url=eqs.base_url, **kwargs)


def _routing_warnings(record: list[warnings.WarningMessage]) -> list[warnings.WarningMessage]:
    return [
        w for w in record if issubclass(w.category, FutureWarning) and "`routing`" in str(w.message)
    ]


@pytest.mark.parametrize("routing", ["pin", "follow"])
def test_sends_routing_on_send_and_poll(eqs: EmbeddedQueueDevServer, routing: str) -> None:
    client = _client(eqs, routing=routing)
    client.send("emails", {"ok": True})
    deliveries: list[Delivery[Any]] = list(client.poll("emails", "test-group"))

    send_request, poll_request = eqs.state.requests[0], eqs.state.requests[1]
    for request in (send_request, poll_request):
        assert request.headers[VQS_HEADER_ROUTING] == routing
        assert request.headers[VQS_HEADER_ROUTING_SOURCE] == "explicit"
    assert len(deliveries) == 1


def test_sends_pin_with_default_source_when_unset(eqs: EmbeddedQueueDevServer) -> None:
    client = _client(eqs)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", FutureWarning)
        client.send("emails", {"ok": True})

    request = eqs.state.requests[-1]
    assert request.headers[VQS_HEADER_ROUTING] == "pin"
    assert request.headers[VQS_HEADER_ROUTING_SOURCE] == "default"


def test_does_not_send_routing_on_acknowledge_or_lease_changes(
    eqs: EmbeddedQueueDevServer,
) -> None:
    client = _client(eqs, routing="follow")
    client.send("emails", {"ok": True})
    [delivery] = list(client.poll("emails", "test-group"))
    before = len(eqs.state.requests)
    client.extend_lease(delivery.message, 30)
    client.acknowledge(delivery.message)

    assert len(eqs.state.requests) > before
    for request in eqs.state.requests[before:]:
        assert VQS_HEADER_ROUTING not in request.headers
        assert VQS_HEADER_ROUTING_SOURCE not in request.headers


def test_warns_once_per_process_when_relying_on_default(
    eqs: EmbeddedQueueDevServer,
) -> None:
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter("always")
        _client(eqs).send("emails", {"n": 1})
        _client(eqs).send("emails", {"n": 2})
        list(_client(eqs).poll("emails", "test-group"))

    [warning] = _routing_warnings(record)
    assert 'routing="pin"' in str(warning.message)
    # Points at the caller's line, not at the SDK's internals.
    assert warning.filename == __file__


@pytest.mark.anyio
async def test_async_client_warns_at_the_callers_line(eqs: EmbeddedQueueDevServer) -> None:
    client = QueueClient(token="token", base_url=eqs.base_url, deployment="dpl_1")
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter("always")
        await client.send("emails", {"ok": True})

    [warning] = _routing_warnings(record)
    assert warning.filename == __file__


@pytest.mark.parametrize("routing", ["pin", "follow"])
def test_does_not_warn_when_routing_is_set(eqs: EmbeddedQueueDevServer, routing: str) -> None:
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter("always")
        _client(eqs, routing=routing).send("emails", {"ok": True})

    assert not _routing_warnings(record)


def test_does_not_warn_without_a_deployment(eqs: EmbeddedQueueDevServer) -> None:
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter("always")
        _client(eqs, deployment=ALL_DEPLOYMENTS).send("emails", {"ok": True})

    assert not _routing_warnings(record)
    request = eqs.state.requests[-1]
    assert request.headers[VQS_HEADER_ROUTING] == "pin"


def test_does_not_warn_or_send_routing_with_vercel_dev(
    eqs: EmbeddedQueueDevServer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("VERCEL_QUEUE_TOKEN", "vc-dev-token")
    monkeypatch.delenv("VERCEL_DEPLOYMENT_ID", raising=False)
    client = SyncQueueClient(base_url=eqs.base_url)
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter("always")
        client.send("emails", {"ok": True})

    assert not _routing_warnings(record)
    request = eqs.state.requests[-1]
    assert VQS_HEADER_ROUTING not in request.headers
    assert VQS_HEADER_ROUTING_SOURCE not in request.headers


def test_does_not_warn_when_only_constructed(eqs: EmbeddedQueueDevServer) -> None:
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter("always")
        _client(eqs)

    assert not _routing_warnings(record)


def test_rejects_follow_with_all_deployments() -> None:
    with pytest.raises(ValueError, match="ALL_DEPLOYMENTS"):
        SyncQueueClient(routing="follow", deployment=ALL_DEPLOYMENTS)
    with pytest.raises(ValueError, match="ALL_DEPLOYMENTS"):
        QueueClient(routing="follow", deployment=ALL_DEPLOYMENTS)


def test_rejects_an_unknown_routing_value() -> None:
    with pytest.raises(ValueError, match='"pin" or "follow"'):
        SyncQueueClient(routing=cast("Any", "sticky"))
