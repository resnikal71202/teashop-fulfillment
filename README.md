# teashop-fulfillment

Fulfillment consumer (Python 3.12, uv). Reads `persistent://teashop/orders/events-v1`
with the durable subscription `fulfillment` (Key_Shared: scales out, keeps the
events of one order in order) and maps each order status to an action.

Types come from the generated `teashop-orders` package (dist/python branch of
teashop-orders).

## Setup

```bash
uv sync
uv run lefthook install
```

## Run

```bash
uv run teashop-fulfillment          # PULSAR_SERVICE_URL, default pulsar://localhost:6650
```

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
