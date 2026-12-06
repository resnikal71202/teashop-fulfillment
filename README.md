# teashop-fulfillment

Fulfillment consumer (Python 3.12, uv). Reads
`persistent://teashop/orders/events-v1` and `events-v2`.

## Setup

```bash
uv sync
uv run lefthook install
```

Pulsar for integration tests: see `teashop-infra`.
