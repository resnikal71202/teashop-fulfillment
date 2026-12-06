from __future__ import annotations

import pytest
from teashop_orders import v1, v2

from teashop_fulfillment.consumer import (
    TOPIC_V1,
    TOPIC_V2,
    decode_v1,
    decode_v2,
    handle,
)
from teashop_fulfillment.handler import Action, Handler

from .conftest import make_event, make_event_v2


@pytest.mark.parametrize(
    ("status", "action"),
    [
        (v1.OrderStatus.PLACED, Action.RESERVE_STOCK),
        (v1.OrderStatus.PAID, Action.PICK_AND_PACK),
        (v1.OrderStatus.SHIPPED, Action.CLOSE),
        (v1.OrderStatus.CANCELLED, Action.RELEASE_STOCK),
    ],
)
def test_v1_status_maps_to_action(status: v1.OrderStatus, action: Action) -> None:
    decision = Handler().handle_v1(make_event(status))
    assert decision is not None
    assert decision.action is action
    assert decision.items == 3
    assert (decision.total_minor, decision.currency, decision.source) == (
        3570,
        "EUR",
        "v1",
    )


@pytest.mark.parametrize(
    ("status", "action"),
    [
        (v2.OrderStatus.PLACED, Action.RESERVE_STOCK),
        (v2.OrderStatus.PAID, Action.PICK_AND_PACK),
        (v2.OrderStatus.PACKED, None),
        (v2.OrderStatus.SHIPPED, Action.CLOSE),
        (v2.OrderStatus.DELIVERED, None),
        (v2.OrderStatus.CANCELLED, Action.RELEASE_STOCK),
        (v2.OrderStatus.UNSPECIFIED, None),
    ],
)
def test_v2_status_maps_to_action(
    status: v2.OrderStatus, action: Action | None
) -> None:
    decision = Handler().handle_v2(make_event_v2(status))
    if action is None:
        assert decision is None
        return
    assert decision is not None
    assert decision.action is action
    assert decision.items == 3
    assert (decision.total_minor, decision.currency, decision.source) == (
        3570,
        "EUR",
        "v2",
    )


def test_redelivered_event_is_dropped(event: v1.OrderEvent) -> None:
    handler = Handler()
    assert handler.handle_v1(event) is not None
    assert handler.handle_v1(event) is None


@pytest.mark.parametrize("v2_first", [True, False])
def test_dual_published_copy_is_dropped(v2_first: bool) -> None:
    """Producer writes the same change to both topics with the same event_id."""
    handler = Handler()
    copy_v1 = make_event(v1.OrderStatus.PAID, event_id="evt-paid")
    copy_v2 = make_event_v2(v2.OrderStatus.PAID, "evt-paid", v2.OrderStatus.PLACED)
    if v2_first:
        first, second = handler.handle_v2(copy_v2), handler.handle_v1(copy_v1)
    else:
        first, second = handler.handle_v1(copy_v1), handler.handle_v2(copy_v2)
    assert first is not None and first.action is Action.PICK_AND_PACK
    assert second is None


def test_unspecified_status_is_ignored() -> None:
    assert Handler().handle_v1(make_event(v1.OrderStatus.UNSPECIFIED)) is None


def test_decode_roundtrip(event: v1.OrderEvent, event_v2: v2.OrderEvent) -> None:
    assert decode_v1(event.to_bytes()) == event
    assert decode_v2(event_v2.to_bytes()) == event_v2


def test_decode_rejects_other_types(
    event: v1.OrderEvent, event_v2: v2.OrderEvent
) -> None:
    assert event.order is not None and event_v2.order is not None
    with pytest.raises(TypeError):
        decode_v1(event.order.to_bytes())
    with pytest.raises(TypeError):
        decode_v2(event_v2.order.to_bytes())


def test_handle_picks_decoder_by_topic(
    event: v1.OrderEvent, event_v2: v2.OrderEvent
) -> None:
    d1 = handle(Handler(), TOPIC_V1, event.to_bytes())
    d2 = handle(Handler(), TOPIC_V2 + "-partition-0", event_v2.to_bytes())
    assert d1 is not None and d1.source == "v1"
    assert d2 is not None and d2.source == "v2"
    with pytest.raises(ValueError):
        handle(Handler(), "persistent://teashop/orders/other", event.to_bytes())
