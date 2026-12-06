"""Needs a running Pulsar (teashop-infra):  uv run pytest -m integration"""

from __future__ import annotations

import os
import threading
import uuid

import pulsar
import pytest

from teashop_fulfillment.consumer import TOPIC_V1, run
from teashop_fulfillment.handler import Action, Decision

from .conftest import make_event

pytestmark = pytest.mark.integration

URL = os.environ.get("PULSAR_SERVICE_URL", "pulsar://localhost:6650")


def test_consumer_processes_published_event() -> None:
    event = make_event(event_id=f"evt-it-{uuid.uuid4()}")
    assert event.order is not None
    event.order.order_id = f"ord-it-{uuid.uuid4()}"
    seen: list[Decision] = []
    done = threading.Event()

    def on_decision(d: Decision) -> None:
        if d.order_id == event.order.order_id:  # type: ignore[union-attr]
            seen.append(d)
            done.set()

    stop = threading.Event()
    worker = threading.Thread(
        target=run,
        args=(URL, stop),
        kwargs={
            "subscription": f"it-{uuid.uuid4()}",
            "on_decision": on_decision,
            "unsubscribe": True,
        },
    )
    worker.start()
    try:
        client = pulsar.Client(URL)
        producer = client.create_producer(TOPIC_V1)
        producer.send(event.to_bytes(), partition_key=event.order.order_id)
        client.close()
        assert done.wait(30), "consumer did not process the event within 30 s"
    finally:
        stop.set()
        worker.join(10)
    assert seen[0].action is Action.RESERVE_STOCK
