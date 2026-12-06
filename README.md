# teashop-fulfillment

Fulfillment consumer (Python 3.12, uv). Reads `persistent://teashop/orders/events-v1`
and `events-v2` with one durable subscription `fulfillment` (Key_Shared: scales
out, keeps the events of one order in order per topic) and maps each order status
to an action.

| Status | v1 | v2 | Action |
|---|---|---|---|
| PLACED | ✓ | ✓ | reserve stock |
| PAID | ✓ | ✓ | pick and pack |
| PACKED | | ✓ | none |
| SHIPPED | ✓ | ✓ | close |
| DELIVERED | | ✓ | none |
| CANCELLED | ✓ | ✓ | release stock |

During dual publish (teashop-orders ≥ 1.1.0) the producer writes most changes to
both topics with the same `event_id`. Each worker remembers its last 10 000 event
ids, handles the copy that arrives first and drops the other. The same
check drops Pulsar redeliveries. Once events-v1 is retired, the subscription
simply sees only v2.

## Workers

```
receive ─put─▶ queue[i] ─get─▶ worker-i ─▶ Handler ─▶ action ─▶ ack
```

Same pattern as the producer in teashop-orders, without a state machine: one
bounded queue per worker thread (`pipeline.py`). The message key (order id, on both
topics) picks the worker, so one thread sees all events of an order, in order, and
the dedupe memory needs no lock. A full queue pauses receiving (backpressure).

A message is acked after its action. If the action fails it is redelivered, and
after 3 redeliveries it goes to the dead letter topic. On SIGINT/SIGTERM the workers
finish what is queued. Threads pay off once actions wait on I/O (warehouse API,
database); Python's GIL keeps pure CPU work on one core.

Types come from the generated `teashop-orders` wheel, a release asset of
teashop-orders (`[tool.uv.sources]` in `pyproject.toml`).

## Setup

```bash
uv sync
uv run lefthook install
```

## Run

```bash
uv run teashop-fulfillment          # PULSAR_SERVICE_URL, default pulsar://localhost:6650
```

Options: `--workers` (4), `--queue-capacity` (64, per worker).

## Checks

| | Local hook | CI |
|---|---|---|
| ruff format, ruff check | pre-commit | yes |
| bandit (`src/`) | pre-commit | yes |
| mypy (strict) | pre-push | yes |
| pytest | pre-push (`-m "not integration"`) | all, integration against Pulsar |

```bash
uv run pytest -m integration        # needs Pulsar (teashop-infra)
```
