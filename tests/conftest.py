from __future__ import annotations

import datetime

import pytest
from teashop_orders import v1, v2

PLACED_AT = datetime.datetime(2026, 1, 15, 9, 30, tzinfo=datetime.UTC)
OCCURRED_AT = datetime.datetime(2026, 1, 15, 9, 30, 1, tzinfo=datetime.UTC)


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
        placed_at=PLACED_AT,
    )
    return v1.OrderEvent(event_id=event_id, occurred_at=OCCURRED_AT, order=order)


def eur(amount_minor: int) -> v2.Money:
    return v2.Money(amount_minor=amount_minor, currency="EUR")


def make_event_v2(
    status: v2.OrderStatus = v2.OrderStatus.PLACED,
    event_id: str = "evt-1",
    previous: v2.OrderStatus = v2.OrderStatus.UNSPECIFIED,
) -> v2.OrderEvent:
    lines = [
        v2.OrderLine(
            sku="SENCHA-100G", name="Sencha", quantity=2, unit_price=eur(1290)
        ),
        v2.OrderLine(
            sku="GENMAI-100G", name="Genmaicha", quantity=1, unit_price=eur(990)
        ),
    ]
    order = v2.Order(
        order_id="ord-1",
        customer_id="cust-1",
        lines=lines,
        total=eur(3570),
        status=status,
        placed_at=PLACED_AT,
    )
    return v2.OrderEvent(
        event_id=event_id,
        occurred_at=OCCURRED_AT,
        order=order,
        previous_status=previous,
    )


@pytest.fixture
def event() -> v1.OrderEvent:
    return make_event()


@pytest.fixture
def event_v2() -> v2.OrderEvent:
    return make_event_v2()
