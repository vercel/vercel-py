from __future__ import annotations

from typing import Any, cast

import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import timedelta

import pytest
from celery.app.base import Celery
from celery.contrib.testing.app import setup_default_app
from celery.contrib.testing.worker import start_worker
from kombu import Queue

import vercel.integrations.celery as public_vqs_celery
import vercel.integrations.celery._broker as vqs_celery
from vercel.queue import ALL_DEPLOYMENTS, sanitize_name
from vercel.queue._internal.embedded import ManualEmbeddedQueueClock, StoredMessage
from vercel.queue.devserver import EmbeddedQueueDevServer
from vercel.queue.testing import clear_subscriptions, reset_default_queue_clients

pytest_plugins = ["vercel.queue.testing.pytest"]


@pytest.fixture(autouse=True)
def clean_vqs_state() -> Iterator[None]:
    _clear_celery_broker_state()
    try:
        yield
    finally:
        _clear_celery_broker_state()


@pytest.mark.parametrize(("scheme", "vercel"), [("vercel-poll", "1"), ("vercel", "0")])
def test_poll_worker_processes_and_acknowledges_task(
    eqs: EmbeddedQueueDevServer,
    monkeypatch: pytest.MonkeyPatch,
    scheme: str,
    vercel: str,
) -> None:
    monkeypatch.setenv("VERCEL", vercel)
    with (
        _celery_app("poll-worker", scheme, eqs.base_url) as (app, add),
        start_worker(app, perform_ping_check=False),
    ):
        result = add.apply_async((2, 5), queue="emails")
        assert result.get(timeout=10, disable_sync_subtasks=False) == 7
        (message,) = eqs.state.messages
        assert message.topic == _vqs_topic(app)
        _wait_for_acknowledgement(message)


@pytest.mark.parametrize(("scheme", "vercel"), [("vercel-push", "0"), ("vercel", "1")])
def test_push_worker_processes_sdk_callback_and_acknowledges_task(
    eqs: EmbeddedQueueDevServer,
    monkeypatch: pytest.MonkeyPatch,
    scheme: str,
    vercel: str,
) -> None:
    monkeypatch.setenv("VERCEL", vercel)
    with _celery_app("push-worker", scheme, eqs.base_url) as (app, add):
        vqs_celery.register_celery_app_queues(app, start_worker=False)
        with start_worker(app, perform_ping_check=False):
            result = add.apply_async((3, 4), queue="emails")
            _deliver_push(eqs, app)
            assert result.get(timeout=10, disable_sync_subtasks=False) == 7
            (message,) = eqs.state.messages
            assert message.topic == _vqs_topic(app)
            _wait_for_acknowledgement(message)


def test_push_callback_retries_until_worker_channel_is_available(
    eqs: EmbeddedQueueDevServer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(vqs_celery, "_PUSH_CHANNEL_WAIT_SECONDS", 0.0)
    with _celery_app("retry-worker", "vercel-push", eqs.base_url) as (app, add):
        vqs_celery.register_celery_app_queues(app, start_worker=False)
        result = add.apply_async((8, 13), queue="emails")
        _deliver_push(eqs, app)

        (message,) = eqs.state.messages
        assert message.acknowledged is False
        assert message.lease_deadline_by_consumer["celery"] == eqs.state.now + timedelta(seconds=1)

        cast("ManualEmbeddedQueueClock", eqs.state.clock).shift(1)
        with start_worker(app, perform_ping_check=False):
            _deliver_push(eqs, app)
            assert result.get(timeout=10, disable_sync_subtasks=False) == 21
            _wait_for_acknowledgement(message)

        assert message.delivery_count_by_consumer["celery"] == 2


def test_embedded_worker_settles_push_delivery_inline(eqs: EmbeddedQueueDevServer) -> None:
    with _celery_app("embedded-worker", "vercel-push", eqs.base_url) as (app, add):
        vqs_celery.register_celery_app_queues(app)
        embedded = vqs_celery._embedded_workers[app]
        try:
            result = add.apply_async((2, 40), queue="emails")
            _deliver_push(eqs, app)

            # On Vercel the worker can be suspended as soon as the callback returns.
            (message,) = eqs.state.messages
            assert message.acknowledged is True
            assert result.get(timeout=10, disable_sync_subtasks=False) == 42
        finally:
            embedded.worker.stop()
            embedded.thread.join(timeout=10)


@contextmanager
def _celery_app(name: str, scheme: str, base_url: str) -> Iterator[tuple[Celery, Any]]:
    public_vqs_celery.install_vercel_celery_integration(
        register_queues=False, set_default_broker=False, set_default_result_backend=False
    )
    app = Celery(
        name, broker=f"{scheme}://localhost//", backend="cache+memory://", set_as_current=False
    )
    with setup_default_app(app):
        app.set_current()
        app.conf.update(
            task_default_queue="emails",
            task_queues=(Queue("emails"),),
            task_serializer="json",
            result_serializer="json",
            accept_content=("json",),
            broker_transport_options={
                "token": "token",
                "region": "iad1",
                "base_url": base_url,
                "deployment": ALL_DEPLOYMENTS,
                "consumer_group": "celery",
                "queue_name_prefix": f"celery-{name}-",
                "lease_duration": 30,
                "requeue_delay_seconds": 0,
                "timeout": 5,
            },
        )

        @app.task(name=f"{name}.add", shared=False)
        def add(left: int, right: int) -> int:
            return left + right

        app.finalize()
        yield app, add


def _clear_celery_broker_state() -> None:
    reset_default_queue_clients()
    clear_subscriptions()
    vqs_celery._set_default_broker_set_by_installer(value=False)
    vqs_celery._registered_app_queues.clear()
    vqs_celery._registered_queue_subscriptions.clear()
    vqs_celery._embedded_workers.clear()
    vqs_celery._registered_callbacks.clear()
    vqs_celery._push_channels.clear()
    vqs_celery._finalize_hook_state.installed = False
    vqs_celery._finalize_hook_state.register_queues = False


def _wait_for_acknowledgement(message: StoredMessage) -> None:
    # The task result can arrive before the worker's next consumer loop drains the ACK.
    deadline = time.monotonic() + 5
    while not message.acknowledged_for("celery"):
        if time.monotonic() >= deadline:
            pytest.fail(f"Celery did not acknowledge {message.message_id} on {message.topic}")
        time.sleep(0.01)


def _vqs_topic(app: Celery) -> str:
    return str(sanitize_name(f"celery-{app.main}-emails"))


def _deliver_push(eqs: EmbeddedQueueDevServer, app: Celery) -> None:
    delivery = next(eqs.iter_push_deliveries(_vqs_topic(app), "celery", lease_seconds=30), None)
    assert delivery is not None
    client = eqs.get_sync_client(token="token", timeout=5)
    client._accept_and_handle(
        delivery.body,
        delivery.headers,
        transport=vqs_celery._KombuMessageTransport(),
        lease_duration=30,
    )
