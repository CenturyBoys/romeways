# Romeways Redis / KeyDB

This is an extra package for romeways — for more details access the
[romeways](https://github.com/CenturyBoys/romeways) Github page.

This package uses [redis-py](https://pypi.org/project/redis/) and a **Redis list** as a FIFO
queue (`RPUSH` to send, `LPOP` to consume). [KeyDB](https://docs.keydb.dev/) is a drop-in Redis
replacement, so the same connector works against either. Requires a server with `LPOP key count`
support (Redis >= 6.2, KeyDB).

## Configs

### Queue

```python
from dataclasses import dataclass

from romeways import GenericQueueConfig


@dataclass(slots=True, frozen=True)
class RedisQueueConfig(GenericQueueConfig):
    """
    key: str Redis / KeyDB list key used as the queue.
    """

    key: str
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
class RedisConnectorConfig(GenericConnectorConfig):
    """
    url: str Redis / KeyDB connection URL, e.g. "redis://localhost:6379/0".
    """

    url: str = "redis://localhost:6379/0"
```

## Use case

```python
import asyncio

import romeways

# Create a queue config
config_q = romeways.RedisQueueConfig(
    key="queue.payment.done",
    connector_name="redis-dev1",
    frequency=1,
    max_chunk_size=10,
    sequential=False,
    retries=3,
)


# Register a controller/consumer for the queue name
@romeways.queue_consumer(queue_name="queue.payment.done", config=config_q)
async def controller(message: romeways.Message):
    print(message)


config_p = romeways.RedisConnectorConfig(
    connector_name="redis-dev1",
    url="redis://localhost:6379/0",
)

# Register a connector
romeways.connector_register(
    connector=romeways.RedisQueueConnector, config=config_p, spawn_process=False
)

asyncio.run(romeways.start())
```

## Semantics

- A Redis **list** is the queue: producers `RPUSH` to the right, the consumer `LPOP`s from the
  left — FIFO.
- `get_messages` pops up to `max_chunk_size` items in one `LPOP key count` call.
- There are no consumer groups / acks (that would be Redis Streams); romeways' own
  resend-on-error (`ResendException`) re-pushes the message to the same list, honouring the
  queue's `retries`.
- Use `spawn_process=False`: the Redis connection is created in `on_start` on the running loop.
