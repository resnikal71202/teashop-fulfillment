from __future__ import annotations

from unittest.mock import Mock

import pytest
from teashop_orders import v1

from teashop_fulfillment.consumer import TOPIC_V1, process
from teashop_fulfillment.handler import Decision, Handler


def message(data: bytes) -> Mock:
    return Mock(**{"topic_name.return_value": TOPIC_V1, "data.return_value": data})


def test_acks_after_the_action(event: v1.OrderEvent) -> None:
    consumer, msg = Mock(), message(event.to_bytes())
    process(consumer, Handler(), msg, lambda _: consumer.action())
    assert [c[0] for c in consumer.method_calls] == ["action", "acknowledge"]


def test_failed_action_runs_again_on_redelivery(event: v1.OrderEvent) -> None:
    consumer, handler, msg = Mock(), Handler(), message(event.to_bytes())
    done: list[Decision] = []

    def fail(_: Decision) -> None:
        raise RuntimeError("warehouse down")

    process(consumer, handler, msg, fail)
    consumer.negative_acknowledge.assert_called_once_with(msg)
    consumer.acknowledge.assert_not_called()

    process(consumer, handler, msg, done.append)
    assert len(done) == 1
    consumer.acknowledge.assert_called_once_with(msg)


@pytest.mark.parametrize("data", [b"", b"not fory"])
def test_undecodable_message_is_nacked(data: bytes) -> None:
    consumer, msg = Mock(), message(data)
    process(consumer, Handler(), msg)
    consumer.negative_acknowledge.assert_called_once_with(msg)
    consumer.acknowledge.assert_not_called()
