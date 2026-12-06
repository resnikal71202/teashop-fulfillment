from __future__ import annotations

import pytest
from teashop_orders import v1

from teashop_fulfillment.consumer import decode_v1
from teashop_fulfillment.handler import Action, Handler

from .conftest import make_event


@pytest.mark.parametrize(
    ("status", "action"),
    [
        (v1.OrderStatus.PLACED, Action.RESERVE_STOCK),
        (v1.OrderStatus.PAID, Action.PICK_AND_PACK),
        (v1.OrderStatus.SHIPPED, Action.CLOSE),
        (v1.OrderStatus.CANCELLED, Action.RELEASE_STOCK),
    ],
)
def test_status_maps_to_action(status: v1.OrderStatus, action: Action) -> None:
    decision = Handler().handle_v1(make_event(status))
    assert decision is not None
    assert decision.action is action
    assert decision.items == 3
    assert decision.total_cents == 3570


def test_redelivered_event_is_dropped(event: v1.OrderEvent) -> None:
    handler = Handler()
    assert handler.handle_v1(event) is not None
    assert handler.handle_v1(event) is None


def test_unspecified_status_is_ignored() -> None:
    assert Handler().handle_v1(make_event(v1.OrderStatus.UNSPECIFIED)) is None


def test_decode_roundtrip(event: v1.OrderEvent) -> None:
    assert decode_v1(event.to_bytes()) == event


def test_decode_rejects_other_types(event: v1.OrderEvent) -> None:
    assert event.order is not None
    with pytest.raises(TypeError):
        decode_v1(event.order.to_bytes())
