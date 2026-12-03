# Romeways

<img src="./docs/images/banner.png" width="200"/>

by: CenturyBoys

[![CI](https://github.com/CenturyBoys/romeways/actions/workflows/ci.yml/badge.svg)](https://github.com/CenturyBoys/romeways/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/CenturyBoys/romeways/branch/main/graph/badge.svg)](https://codecov.io/gh/CenturyBoys/romeways)
[![PyPI version](https://img.shields.io/pypi/v/rome-ways.svg)](https://pypi.org/project/rome-ways/)
[![Python versions](https://img.shields.io/pypi/pyversions/rome-ways.svg)](https://pypi.org/project/rome-ways/)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

Romeways helps developers avoid re-implementing default queue-consumer behaviour. You declare
an async handler for a queue and register a connector; romeways takes care of polling, chunking,
concurrency, resend-on-error and process/async isolation.

## 🧭 Why Romeways

- **Write only the handler.** Decorate an async function and romeways calls it for each message.
- **Queue-agnostic core.** Backends ship as separate extras (`memory`, `kafka`); swap them
  without touching your handlers.
- **Async, thread or process.** Run each connector as an asyncio task, on a real OS thread
  (true parallelism under free-threading), or in its own process — one `spawn` argument.
- **Built-in resend-on-error.** Raise `ResendException` and romeways requeues the message up to
  a configurable number of `retries`.
- **Polling you control.** Per-queue `frequency`, `max_chunk_size`, and sequential vs.
  concurrent dispatch.

> **Pre-1.0:** the public API may still change between minor versions. See
> [Versioning & support](#-versioning--support).

## 📦 Install

```shell
uv add rome-ways --extra memory
# or
pip install 'rome-ways[memory]'
```

Available extras:

| Queue Type                   | Install extra | Details                                            |
|------------------------------|---------------|----------------------------------------------------|
| `multiprocessing.Queue`      | `memory`      | [here](romeways_extras/memory_queue/README.md)     |
| `queue.SimpleQueue` (fast, in-process) | `memory` (≥0.3.0) | [here](romeways_extras/memory_queue/README.md#local-in-process-connector--fast-path) |
| Apache Kafka                 | `kafka`       | [here](romeways_extras/kafka_queue/README.md)      |
| NATS (JetStream or core)     | `nats`        | [here](romeways_extras/nats_queue/README.md)       |
| Redis / KeyDB (list or streams) | `redis`    | [here](romeways_extras/redis_queue/README.md)      |

The `nats` and `redis` extras each support two backends selectable by `mode` (see their READMEs).

## 🔑 Core concepts

Romeways works with two basic concepts: the **queue connector** and the **queue handler**.
The connector is the consumer that reads from a queue and can be spawned in a separate process
or as an async worker. The handler is the async callback invoked for each retrieved message.

## ⚙️ Configuration

### Queue connector config

Everything the connector needs to read from the queue. Inherit `romeways.GenericConnectorConfig`
to add connector-specific fields.

| Field            | Type  | Description                               |
|------------------|-------|-------------------------------------------|
| `connector_name` | `str` | Which connector this queue is bound to    |

```python
from dataclasses import dataclass


@dataclass(slots=True, frozen=True)
class GenericConnectorConfig:
    connector_name: str
```

### Queue handler config

Configs plus the callback registered for a queue. Inherit `romeways.GenericQueueConfig` to add
queue-specific fields.

| Field            | Type    | Description                                                        |
|------------------|---------|-------------------------------------------------------------------|
| `connector_name` | `str`   | Which connector this queue is bound to                            |
| `frequency`      | `float` | Seconds between polls of the queue                                |
| `max_chunk_size` | `int`   | Max number of messages retrieved per poll                         |
| `sequential`     | `bool`  | If `True`, handlers run one-by-one; if `False`, via `asyncio.gather` |
| `retries`        | `int`   | Max resend attempts for a message (see [Resend on error](#-resend-on-error)) |

```python
from dataclasses import dataclass


@dataclass(slots=True, frozen=True)
class GenericQueueConfig:
    connector_name: str
    frequency: float
    max_chunk_size: int
    sequential: bool
    retries: int
```

## 📨 Message format

Handlers receive a `romeways.Message`:

| Field             | Type  | Description                                              |
|-------------------|-------|----------------------------------------------------------|
| `payload`         | `str` | Message body (a JSON `payload` field, else the raw bytes)|
| `rw_resend_times` | `int` | How many times this message has been resent              |

On the wire romeways serializes messages as JSON — `{"payload": ..., "rw_resend_times": N}`.
Messages that are not valid romeways JSON are accepted too: their raw decoded body becomes
`payload` with `rw_resend_times = 0`.

## 🔄 Resend on error

To resend a message to the same queue, raise `romeways.ResendException` from your handler. The
message is requeued and its `rw_resend_times` is incremented, but **only while
`rw_resend_times < retries`**. Any other exception raised by the handler is logged and the
message is dropped.

## 🧵 Spawn: async, thread or process

Each connector runs in one of three execution modes, chosen with the `spawn` argument of
`connector_register`:

| `spawn`     | Runs in                                   | Use for |
|-------------|-------------------------------------------|---------|
| `"async"`   | an asyncio task in the current loop (default) | IO-bound handlers |
| `"thread"`  | a real OS thread with its own event loop  | blocking handlers; true parallelism under free-threading |
| `"process"` | a separate process (`fork`)               | CPU-bound work / isolation |

```python
romeways.connector_register(MyConnector, config, spawn="thread")
```

The legacy `spawn_process=True`/`False` flag still works (`True` → `"process"`, `False` →
`"async"`); `spawn` overrides it when given.

## 🔒 Concurrency & free-threading

Romeways is safe under asyncio **and** real threads, including the free-threaded (no-GIL)
CPython builds (tested in CI on **3.14t**):

- **Thread-safe registry** — `queue_consumer` / `connector_register` can be called from multiple
  threads; the registry guards its mutations with a lock, and the `GuideService` singleton is
  built atomically (`meeseeks-singleton` double-checked locking). This is exercised under a
  free-threaded build on every CI run.
- **True parallelism** — `spawn="thread"` runs each connector on its own OS thread, so under
  free-threading CPU-bound handlers run in parallel without the GIL.
- **Caveat (fork × threads):** `spawn="process"` uses a `fork` context. Forking a process that
  already has threads is discouraged since Python 3.12 — avoid mixing `spawn="process"` with
  `spawn="thread"` in the same program.

## 📖 API reference

| Symbol                                                      | Kind      | Description                                                        |
|-------------------------------------------------------------|-----------|-------------------------------------------------------------------|
| `App()` / `app.broker(connector, config)` / `app.run()`     | class     | High-level API: create brokers and run (see Quick start)          |
| `Broker.consumer(queue_name, config)`                       | decorator | Registers a handler on a broker (auto-links connector ↔ queue)    |
| `@queue_consumer(queue_name, config)`                       | decorator | Registers an async handler for a queue (low-level)                |
| `connector_register(connector, config, spawn_process)`      | function  | Registers a connector class for a `connector_name`                |
| `start()`                                                   | coroutine | Starts all connectors and runs until cancelled                    |
| `GenericConnectorConfig`                                    | dataclass | Base connector config (inherit to extend)                         |
| `GenericQueueConfig`                                        | dataclass | Base queue config (inherit to extend)                             |
| `Message`                                                   | dataclass | The message passed to handlers                                    |
| `ResendException`                                           | exception | Raise inside a handler to requeue the current message             |
| `AQueueConnector`                                           | ABC       | Base class a connector backend implements                         |

## 🚀 Quick start (Broker / App)

The high-level `Broker` / `App` API wires the connector to its queues for you — no
`connector_name` string to keep in sync, and config fields default to sensible values:

```python
from multiprocessing import Queue

import romeways

queue = Queue()

app = romeways.App()
broker = app.broker(romeways.MemoryQueueConnector, romeways.MemoryConnectorConfig())


@broker.consumer("queue.payment.done", romeways.MemoryQueueConfig(queue=queue))
async def controller(message: romeways.Message):
    print(message.json())  # payload parsed as JSON


# Then, inside an event loop:
# await app.run()
```

## 🧱 Low-level API

`Broker` is sugar over the registry; you can also register connectors and consumers
directly. Here you link a connector to its queues via a shared `connector_name`:

```python
import romeways

config_q = romeways.MemoryQueueConfig(connector_name="memory-dev1", queue=queue)


@romeways.queue_consumer(queue_name="queue.payment.done", config=config_q)
async def controller(message: romeways.Message):
    print(message)


romeways.connector_register(
    connector=romeways.MemoryQueueConnector,
    config=romeways.MemoryConnectorConfig(connector_name="memory-dev1"),
    spawn_process=True,
)

# await romeways.start()
```

`GenericQueueConfig` fields are keyword-only with defaults (`frequency=1.0`,
`max_chunk_size=100`, `sequential=False`, `retries=3`), so you only pass what you need.

## 🛠️ Development

The project uses **uv**, **ruff**, **mypy** and **pytest**.

```shell
uv sync --all-extras --dev   # install
uv run pytest                # tests (with coverage)
uv run ruff check .          # lint   (--fix to autofix)
uv run ruff format .         # format
uv run mypy romeways/        # type check
uv run pre-commit run --all-files
```

See [CLAUDE.md](CLAUDE.md) for the architecture overview.

## 📅 Versioning & support

- Follows [Semantic Versioning](https://semver.org/). While pre-1.0, minor versions may
  introduce breaking changes; see the [CHANGELOG](CHANGELOG.md).
- Supported Python: **3.11, 3.12, 3.13, 3.14** (all tested in CI).
- The `romeways-memory-queue` and `romeways-kafka-queue` extras are versioned and released
  independently from the core `rome-ways` package.
