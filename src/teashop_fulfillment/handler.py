"""What fulfillment does with an order event. Pure logic, no Pulsar."""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
from enum import Enum

from teashop_orders import v1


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


@dataclass(frozen=True)
class Decision:
    order_id: str
    action: Action
    items: int
    total_cents: int


class Handler:
    """Maps events to fulfillment actions and drops redelivered events.

    Pulsar delivers at least once, so the same event_id can arrive twice.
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
            order_id=order.order_id,
            action=action,
            items=sum(line.quantity for line in order.lines),
            total_cents=order.total_cents,
        )

    def _is_duplicate(self, event_id: str) -> bool:
        if event_id in self._seen:
            return True
        self._seen[event_id] = None
        if len(self._seen) > self._remember:
            self._seen.popitem(last=False)
        return False
