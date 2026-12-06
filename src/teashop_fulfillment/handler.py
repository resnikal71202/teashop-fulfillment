"""What fulfillment does with an order event. Pure logic, no Pulsar."""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
from enum import Enum

from teashop_orders import v1, v2


class Action(Enum):
    RESERVE_STOCK = "reserve stock"
    PICK_AND_PACK = "pick and pack"
    CLOSE = "close"
    RELEASE_STOCK = "release stock"


_ACTIONS_V1: dict[v1.OrderStatus, Action] = {
    v1.OrderStatus.PLACED: Action.RESERVE_STOCK,
    v1.OrderStatus.PAID: Action.PICK_AND_PACK,
    v1.OrderStatus.SHIPPED: Action.CLOSE,
    v1.OrderStatus.CANCELLED: Action.RELEASE_STOCK,
}

# PACKED and DELIVERED exist only in v2 and need no fulfillment action: packing
# is what PICK_AND_PACK started, delivery happens after the order is closed.
_ACTIONS_V2: dict[v2.OrderStatus, Action] = {
    v2.OrderStatus.PLACED: Action.RESERVE_STOCK,
    v2.OrderStatus.PAID: Action.PICK_AND_PACK,
    v2.OrderStatus.SHIPPED: Action.CLOSE,
    v2.OrderStatus.CANCELLED: Action.RELEASE_STOCK,
}


@dataclass(frozen=True)
class Decision:
    event_id: str
    order_id: str
    action: Action
    items: int
    total_minor: int
    currency: str
    source: str  # "v1" or "v2": the topic the event came from


class Handler:
    """Maps events to fulfillment actions and drops events it has already seen.

    Pulsar delivers at least once, so the same event_id can arrive twice. During
    dual publish the producer also writes most changes to both topics with the
    same event_id; whichever copy arrives first is handled, the other dropped.

    Not thread-safe: every worker has its own.
    """

    def __init__(self, remember: int = 10_000) -> None:
        self._seen: OrderedDict[str, None] = OrderedDict()
        self._remember = remember

    def handle_v1(self, event: v1.OrderEvent) -> Decision | None:
        if self._is_duplicate(event.event_id):
            return None
        order = event.order
        if order is None:
            return None
        action = _ACTIONS_V1.get(order.status)
        if action is None:
            return None
        return Decision(
            event_id=event.event_id,
            order_id=order.order_id,
            action=action,
            items=sum(line.quantity for line in order.lines),
            total_minor=order.total_cents,
            currency="EUR",  # v1 amounts are euro cents
            source="v1",
        )

    def handle_v2(self, event: v2.OrderEvent) -> Decision | None:
        if self._is_duplicate(event.event_id):
            return None
        order = event.order
        if order is None:
            return None
        action = _ACTIONS_V2.get(order.status)
        if action is None or order.total is None:
            return None
        return Decision(
            event_id=event.event_id,
            order_id=order.order_id,
            action=action,
            items=sum(line.quantity for line in order.lines),
            total_minor=order.total.amount_minor,
            currency=order.total.currency,
            source="v2",
        )

    def forget(self, event_id: str) -> None:
        """The action failed: handle the event again when it is redelivered."""
        self._seen.pop(event_id, None)

    def _is_duplicate(self, event_id: str) -> bool:
        if event_id in self._seen:
            return True
        self._seen[event_id] = None
        if len(self._seen) > self._remember:
            self._seen.popitem(last=False)
        return False
