from __future__ import annotations

import datetime

import pytest
from teashop_orders import v1


def make_event(
    status: v1.OrderStatus = v1.OrderStatus.PLACED, event_id: str = "evt-1"
) -> v1.OrderEvent:
    lines = [
        v1.OrderLine(
            sku="SENCHA-100G", name="Sencha", quantity=2, unit_price_cents=1290
        ),
        v1.OrderLine(
            sku="GENMAI-100G", name="Genmaicha", quantity=1, unit_price_cents=990
        ),
    ]
    order = v1.Order(
        order_id="ord-1",
        customer_id="cust-1",
        lines=lines,
        total_cents=3570,
        status=status,
        placed_at=datetime.datetime(2026, 1, 15, 9, 30, tzinfo=datetime.UTC),
    )
    return v1.OrderEvent(
        event_id=event_id,
        occurred_at=datetime.datetime(2026, 1, 15, 9, 30, 1, tzinfo=datetime.UTC),
        order=order,
    )


@pytest.fixture
def event() -> v1.OrderEvent:
    return make_event()
