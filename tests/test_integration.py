"""Needs a running Pulsar (teashop-infra):  uv run pytest -m integration"""

from __future__ import annotations

import os
import threading
import uuid

import pulsar
import pytest
from teashop_orders import v1, v2

from teashop_fulfillment.consumer import TOPIC_V1, TOPIC_V2, run
from teashop_fulfillment.handler import Action, Decision

from .conftest import make_event, make_event_v2

pytestmark = pytest.mark.integration

URL = os.environ.get("PULSAR_SERVICE_URL", "pulsar://localhost:6650")


def test_consumer_reads_both_topics_and_drops_dual_copies() -> None:
    """Like the producer during dual publish: PLACED and PAID go to both topics
    with the same event ids, PACKED only to v2. Expect one decision per change."""
    order_id = f"ord-it-{uuid.uuid4()}"
    ids = [f"evt-it-{uuid.uuid4()}" for _ in range(3)]
    placed_v1 = make_event(v1.OrderStatus.PLACED, ids[0])
    paid_v1 = make_event(v1.OrderStatus.PAID, ids[1])
    placed_v2 = make_event_v2(v2.OrderStatus.PLACED, ids[0])
    paid_v2 = make_event_v2(v2.OrderStatus.PAID, ids[1], v2.OrderStatus.PLACED)
    packed_v2 = make_event_v2(v2.OrderStatus.PACKED, ids[2], v2.OrderStatus.PAID)
    for e in (placed_v1, paid_v1, placed_v2, paid_v2, packed_v2):
        assert e.order is not None
        e.order.order_id = order_id

    seen: list[Decision] = []
    lock = threading.Lock()
    two = threading.Event()

    def on_decision(d: Decision) -> None:
        if d.order_id == order_id:
            with lock:
                seen.append(d)
                if len(seen) >= 2:
                    two.set()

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
        p1 = client.create_producer(TOPIC_V1)
        p2 = client.create_producer(TOPIC_V2)
        for e in (placed_v2, paid_v2, packed_v2):
            p2.send(e.to_bytes(), partition_key=order_id)
        for e in (placed_v1, paid_v1):
            p1.send(e.to_bytes(), partition_key=order_id)
        client.close()
        assert two.wait(30), "consumer did not process the events within 30 s"
        stop.wait(2)  # time for wrongly duplicated decisions to show up
    finally:
        stop.set()
        worker.join(10)
    assert [d.action for d in seen] == [Action.RESERVE_STOCK, Action.PICK_AND_PACK]
