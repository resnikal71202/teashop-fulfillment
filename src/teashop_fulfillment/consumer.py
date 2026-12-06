"""Reads order events from Pulsar and hands them to the Handler.

PULSAR_SERVICE_URL=pulsar://localhost:6650 uv run teashop-fulfillment
"""

from __future__ import annotations

import logging
import os
import signal
import threading
from collections.abc import Callable

import pulsar
from teashop_orders import v1

from teashop_fulfillment.handler import Decision, Handler

TOPIC_V1 = "persistent://teashop/orders/events-v1"
SUBSCRIPTION = "fulfillment"

log = logging.getLogger("teashop_fulfillment")


def decode_v1(data: bytes) -> v1.OrderEvent:
    event = v1.OrderEvent.from_bytes(data)
    if not isinstance(event, v1.OrderEvent):
        raise TypeError(f"expected OrderEvent, got {type(event).__name__}")
    return event


def run(
    service_url: str,
    stop: threading.Event,
    *,
    handler: Handler | None = None,
    subscription: str = SUBSCRIPTION,
    on_decision: Callable[[Decision], None] | None = None,
    unsubscribe: bool = False,
) -> None:
    """Consume until `stop` is set. `unsubscribe` drops the subscription at the
    end (for tests: a leftover subscription keeps messages and blocks the v1 sunset)."""
    handler = handler or Handler()
    client = pulsar.Client(service_url, logger=logging.getLogger("pulsar"))
    # Key_Shared: several instances can share the load, while all events of one
    # order (message key = order id) go to the same instance, in order.
    consumer = client.subscribe(
        TOPIC_V1,
        subscription,
        consumer_type=pulsar.ConsumerType.KeyShared,
        initial_position=pulsar.InitialPosition.Earliest,
        negative_ack_redelivery_delay_ms=1000,
        dead_letter_policy=pulsar.ConsumerDeadLetterPolicy(max_redeliver_count=3),
    )
    log.info("consuming %s as %s", TOPIC_V1, subscription)
    try:
        while not stop.is_set():
            try:
                msg = consumer.receive(timeout_millis=1000)
            except pulsar.Timeout:
                continue
            try:
                decision = handler.handle_v1(decode_v1(msg.data()))
            except Exception:
                # After max_redeliver_count the message goes to the dead letter topic.
                log.exception("cannot process message %s", msg.message_id())
                consumer.negative_acknowledge(msg)
                continue
            if decision is not None:
                log.info(
                    "%s: %s (%d items, %.2f EUR)",
                    decision.order_id,
                    decision.action.value,
                    decision.items,
                    decision.total_cents / 100,
                )
                if on_decision is not None:
                    on_decision(decision)
            consumer.acknowledge(msg)
    finally:
        if unsubscribe:
            consumer.unsubscribe()
        consumer.close()
        client.close()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )
    logging.getLogger("pulsar").setLevel(logging.WARNING)
    stop = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    run(os.environ.get("PULSAR_SERVICE_URL", "pulsar://localhost:6650"), stop)
