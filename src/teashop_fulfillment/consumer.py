"""Reads order events from Pulsar and hands them to worker threads.

receive ─put─▶ queue[i] ─get─▶ worker-i ─▶ Handler ─▶ action ─▶ ack

PULSAR_SERVICE_URL=pulsar://localhost:6650 uv run teashop-fulfillment
"""

from __future__ import annotations

import argparse
import logging
import os
import signal
import threading
from collections.abc import Callable, Sequence
from typing import Any

import pulsar
from teashop_orders import v1, v2

from teashop_fulfillment.handler import Decision, Handler
from teashop_fulfillment.pipeline import WorkerPool

TOPIC_V1 = "persistent://teashop/orders/events-v1"
TOPIC_V2 = "persistent://teashop/orders/events-v2"
TOPICS = (TOPIC_V1, TOPIC_V2)
SUBSCRIPTION = "fulfillment"

log = logging.getLogger("teashop_fulfillment")


def decode_v1(data: bytes) -> v1.OrderEvent:
    event = v1.OrderEvent.from_bytes(data)
    if not isinstance(event, v1.OrderEvent):
        raise TypeError(f"expected OrderEvent, got {type(event).__name__}")
    return event


def decode_v2(data: bytes) -> v2.OrderEvent:
    event = v2.OrderEvent.from_bytes(data)
    if not isinstance(event, v2.OrderEvent):
        raise TypeError(f"expected OrderEvent, got {type(event).__name__}")
    return event


def handle(handler: Handler, topic: str, data: bytes) -> Decision | None:
    """Decodes with the major version of `topic` (a full name, possibly with a
    -partition-N suffix) and hands the event to the handler."""
    name = topic.rsplit("/", 1)[-1]
    if name.startswith("events-v2"):
        return handler.handle_v2(decode_v2(data))
    if name.startswith("events-v1"):
        return handler.handle_v1(decode_v1(data))
    raise ValueError(f"unexpected topic {topic}")


def process(
    consumer: Any,
    handler: Handler,
    msg: Any,
    on_decision: Callable[[Decision], None] | None = None,
) -> None:
    """Handles one message on a worker thread. Acks only after the action is done."""
    decision: Decision | None = None
    try:
        decision = handle(handler, msg.topic_name(), msg.data())
        if decision is not None:
            log.info(
                "%s: %s (%d items, %.2f %s, from %s)",
                decision.order_id,
                decision.action.value,
                decision.items,
                decision.total_minor / 100,
                decision.currency,
                decision.source,
            )
            if on_decision is not None:
                on_decision(decision)
    except Exception:
        # After max_redeliver_count the message goes to the dead letter topic.
        log.exception("cannot process message %s", msg.message_id())
        if decision is not None:
            handler.forget(decision.event_id)
        consumer.negative_acknowledge(msg)
        return
    consumer.acknowledge(msg)


def run(
    service_url: str,
    stop: threading.Event,
    *,
    workers: int = 4,
    queue_capacity: int = 64,
    subscription: str = SUBSCRIPTION,
    topics: Sequence[str] = TOPICS,
    on_decision: Callable[[Decision], None] | None = None,
    unsubscribe: bool = False,
) -> None:
    """Consume until `stop` is set, then finish the queued messages.

    `on_decision` is called from the worker threads. `unsubscribe` drops the
    subscription at the end (for tests: a leftover subscription keeps messages and
    blocks the v1 sunset).
    """
    # Not logging.getLogger("pulsar"): with a multi-topic consumer, pulsar-client
    # 3.13 still prints DEBUG lines (with raw payloads) through that adapter.
    client = pulsar.Client(
        service_url, logger=pulsar.ConsoleLogger(pulsar.LoggerLevel.Warn)
    )
    # Key_Shared: several instances can share the load, while all events of one
    # order (message key = order id) go to the same instance, in order per topic.
    # Both topics, one subscription: v1 and v2 copies share the event_id, so the
    # handler drops the second copy (see Handler).
    consumer = client.subscribe(
        list(topics),
        subscription,
        consumer_type=pulsar.ConsumerType.KeyShared,
        initial_position=pulsar.InitialPosition.Earliest,
        negative_ack_redelivery_delay_ms=1000,
        dead_letter_policy=pulsar.ConsumerDeadLetterPolicy(max_redeliver_count=3),
    )
    log.info("consuming %s as %s", ", ".join(topics), subscription)

    def make_process() -> Callable[[Any], None]:
        handler = Handler()  # one per worker, see the routing comment below
        return lambda msg: process(consumer, handler, msg, on_decision)

    try:
        pool = WorkerPool[Any](make_process, workers=workers, capacity=queue_capacity)
        try:
            while not stop.is_set():
                try:
                    msg = consumer.receive(timeout_millis=1000)
                except pulsar.Timeout:
                    continue
                # Key = order id on both topics: one worker sees all events of an
                # order, including both copies of a dual-published change.
                pool.submit(msg.partition_key(), msg)
        finally:
            pool.close()  # before the consumer: the workers still ack
    finally:
        if unsubscribe:
            consumer.unsubscribe()
        consumer.close()
        client.close()


def main() -> None:
    parser = argparse.ArgumentParser(prog="teashop-fulfillment")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--queue-capacity", type=int, default=64, help="per worker")
    args = parser.parse_args()
    if args.workers < 1 or args.queue_capacity < 1:
        parser.error("--workers and --queue-capacity must be at least 1")
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(threadName)s %(name)s %(message)s",
    )
    stop = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    run(
        os.environ.get("PULSAR_SERVICE_URL", "pulsar://localhost:6650"),
        stop,
        workers=args.workers,
        queue_capacity=args.queue_capacity,
    )
