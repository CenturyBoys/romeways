# Romeways NATS (JetStream)

This is an extra package for romeways — for more details access the
[romeways](https://github.com/CenturyBoys/romeways) Github page.

This package uses [nats-py](https://pypi.org/project/nats-py/) and **NATS JetStream** to provide
a durable, at-least-once queue consumer. It requires a NATS server with JetStream enabled
(`nats-server -js`).

## Configs

### Queue

```python
from dataclasses import dataclass

from romeways import GenericQueueConfig


@dataclass(slots=True, frozen=True)
class NatsQueueConfig(GenericQueueConfig):
    """
    subject: str JetStream subject to consume from / publish to.
    stream: str JetStream stream that captures `subject` (created if missing).
    durable: str Durable pull-consumer name (redelivery survives reconnects).
    fetch_timeout: float Seconds to wait for a batch before returning empty.
    """

    subject: str
    stream: str
    durable: str
    fetch_timeout: float = 1.0
    connector_name: str
    frequency: float
    max_chunk_size: int
    sequential: bool
    retries: int
```

### Connector

```python
from dataclasses import dataclass

from romeways import GenericConnectorConfig


@dataclass(slots=True, frozen=True)
class NatsConnectorConfig(GenericConnectorConfig):
    """
    servers: str | list[str] NATS server URL(s), e.g. "nats://localhost:4222".
    name: str | None Optional client name reported to the server.
    """

    servers: str | list[str] = "nats://localhost:4222"
    name: str | None = None
```

## Use case

```python
import asyncio

import romeways

# Create a queue config
config_q = romeways.NatsQueueConfig(
    subject="queue.payment.done",
    stream="payments",
    durable="payment-consumer",
    connector_name="nats-dev1",
    frequency=1,
    max_chunk_size=10,
    sequential=False,
    retries=3,
)


# Register a controller/consumer for the queue name
@romeways.queue_consumer(queue_name="queue.payment.done", config=config_q)
async def controller(message: romeways.Message):
    print(message)


config_p = romeways.NatsConnectorConfig(
    connector_name="nats-dev1",
    servers="nats://localhost:4222",
)

# Register a connector
romeways.connector_register(
    connector=romeways.NatsQueueConnector, config=config_p, spawn_process=False
)

asyncio.run(romeways.start())
```

## Backends (`mode`)

- **`jetstream`** (default): a **durable pull consumer** (at-least-once) — unacked messages are
  redelivered after a restart. Needs `stream` and `durable`. Each fetched message is acked once
  handed to romeways.
- **`core`**: plain NATS **pub/sub** via a queue subscription (`queue_group`). No durability —
  messages published before the consumer starts are not delivered; incoming messages are
  buffered in memory and drained by `get_messages`.

Both backends were tested against a real `nats-server -js`.

## Notes
- romeways' own resend-on-error (`ResendException`) republishes to the same subject, honouring
  the queue's `retries`.
- Use `spawn_process=False`: the NATS connection is created in `on_start` on the running loop.
