# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Romeways is a small Python framework that spares developers from re-implementing default
**queue-consumer** behaviour. You declare a **queue handler** (an async callback for each
message) and register a **queue connector** (the consumer that polls a queue); romeways runs
each connector either in a separate process or as an asyncio task, polls on a fixed frequency,
dispatches messages to the handler, and handles resend-on-error. The core package is
queue-agnostic — concrete backends ship as independently-versioned extras
(`romeways-memory-queue`, `romeways-kafka-queue`).

The domain vocabulary follows the "all roads lead to Rome" theme: a **Guide** keeps the
registry, a **Chauffeur** drives one connector's polling loop, an **Itinerary** is a
registered (queue, config, handler) triple, a **RegionMap** is a registered connector, and a
**Spawner** launches the work in a process or a task.

## Commands

Project uses **uv** (not Poetry). Build backend is **hatchling**. `pyproject.toml` is PEP 621
(`[project]`). Package name is `rome-ways`; import name is `romeways`.

```bash
# Install/sync all deps (creates .venv, includes dev group via default-groups = "all")
uv sync --all-extras --dev

# Run tests (coverage is configured in pyproject addopts)
uv run pytest

# Run a single test
uv run pytest tests/test_romeways.py::test_name

# Lint / format / type check (what CI runs)
uv run ruff check .          # add --fix to autofix
uv run ruff format --check . # drop --check to format in place
uv run mypy romeways/

# Build wheel + sdist
uv build

# Run pre-commit hooks (ruff + ruff-format + mypy + pytest)
uv run pre-commit run --all-files
```

CI (`.github/workflows/ci.yml`): a lint job (ruff + ruff-format + mypy) plus a test matrix on
Python **3.11 / 3.12 / 3.13 / 3.14** with coverage uploaded to Codecov via OIDC (85% gate).
Publishing (`.github/workflows/publish.yml`) fires on `v*` tags and uses PyPI **Trusted
Publishing (OIDC)** — no API token. `pytest-asyncio` runs async tests in `strict` mode.

The `romeways_extras/*` directories (`romeways-memory-queue` / `romeways-kafka-queue` /
`romeways-nats-queue`) are **separate distributions**, versioned and published independently;
they are excluded from this package's ruff/mypy/build (`extend-exclude = ["romeways_extras"]`).
Each extra is PEP 621 + hatchling and does **not** declare a dependency on `rome-ways` (it is
always present via `rome-ways[<extra>]`), avoiding a circular dependency.

## Releasing

Each package releases independently by pushing a tag; a matching workflow builds with uv and
publishes to PyPI via **Trusted Publishing (OIDC)** — no API token. Bump the version in the
relevant `pyproject.toml` first, then push the tag.

| Package | Version in | Tag | Workflow |
|---------|------------|-----|----------|
| `rome-ways` (core) | `pyproject.toml` | `v<ver>` (e.g. `v0.2.3`) | `publish.yml` |
| `romeways-memory-queue` | `romeways_extras/memory_queue/pyproject.toml` | `memory-v<ver>` | `publish-memory.yml` |
| `romeways-kafka-queue` | `romeways_extras/kafka_queue/pyproject.toml` | `kafka-v<ver>` | `publish-kafka.yml` |
| `romeways-nats-queue` | `romeways_extras/nats_queue/pyproject.toml` | `nats-v<ver>` | `publish-nats.yml` |
| `romeways-redis-queue` | `romeways_extras/redis_queue/pyproject.toml` | `redis-v<ver>` | `publish-redis.yml` |

One-time per package on the hosting side: configure the PyPI **Trusted Publisher** (repo +
workflow filename + environment: `pypi` for core, `pypi-<extra>` for each extra) and create the
matching GitHub environment. After `romeways-nats-queue` is first published, add a `nats` extra
to the core (`nats = ["romeways-nats-queue>=0.1.0,<0.2"]`) and re-lock.

## Architecture

### Public API (`romeways/__init__.py` → `romeways/src/romeways.py`)

- **`queue_consumer(queue_name, config)`**: decorator. Validates `config` is a
  `GenericQueueConfig` and the target is a coroutine function, then registers the handler on
  the `GuideService`. Returns the original function unchanged.
- **`connector_register(connector, config, spawn_process)`**: registers a connector class
  (subclass of `AQueueConnector`) for a `connector_name`. `spawn_process=True` runs it in a
  separate process; `False` runs it as an asyncio task.
- **`start()`**: async. Starts the guide (spawns all registered connectors as background work)
  and idles until cancelled. On `CancelledError` it cleanly ends the guide and re-raises; any
  other crash is logged via `logger.exception(...)` and re-raised (so a supervisor sees it).

### Core services

- **GuideService** (`src/service/guide/service.py`): singleton via `meeseeks.OnlyOne`.
  Holds `_itineraries` (grouped by `connector_name`) and `_region_maps` (one per connector).
  `start()` builds one `Spawner` per connector and runs `ChauffeurService.run` for each via
  `asyncio.gather`; `end()` closes every spawner.
- **ChauffeurService** (`src/service/chauffeur/service.py`): `run()` instantiates the
  connector for each itinerary, calls `on_start()`, and drives `_watch()`. `_watch()` loops:
  `_clock_handler` (sleeps to honour `frequency`; warns when the handler takes longer than
  `frequency`) → `get_messages(max_chunk_size)` → dispatch each message either sequentially or
  concurrently via `asyncio.gather` (`config.sequential`). `_resolve_message` parses the
  `Message`, awaits the handler, and on `ResendException` resends while
  `message.rw_resend_times < config.retries`; any other exception is logged and swallowed.
- **Spawner** (`src/infrastructure/spawner/infrastructure.py`): three execution modes selected
  by `RegionMap.spawn_mode` (`"async"`/`"thread"`/`"process"`, derived from `connector_register`'s
  `spawn`/`spawn_process`). `_async_worker` wraps the work in an `asyncio.Task`; `_thread_worker`
  runs it on a real `threading.Thread` with its own event loop (true parallelism under
  free-threading); `_process_worker` runs it in a `multiprocessing` process. The process context
  is pinned to `fork` (`multiprocessing.get_context("fork")`) because Python 3.14 defaults Linux
  to `forkserver`, which pickles the target and breaks the local closures. `close()` kills
  processes, cancels tasks, and cancels each thread worker's task on its own loop.

### Domain objects (`src/domain/`)

- **Message** (`models/message/model.py`): `@dataclass(slots=True)` with `payload: str` and
  `rw_resend_times: int`. `from_message(bytes)` parses JSON (falling back to a raw decoded
  string on bad JSON); `to_json()` serializes; `raise_resend_counter()` returns a copy with the
  counter incremented.
- **GenericConnectorConfig** (`models/config/connector/model.py`): frozen dataclass,
  `connector_name: str`. Subclass it for connector-specific fields.
- **GenericQueueConfig** (`models/config/queue/model.py`): frozen dataclass with
  `connector_name`, `frequency`, `max_chunk_size`, `sequential`, **`retries`**. Subclass it for
  queue-specific fields.
- **Itinerary** / **RegionMap** (`models/config/{itinerary,map}/model.py`): internal frozen
  dataclasses — a registered (queue, config, callback) triple and a registered connector.
- **ResendException** (`domain/exceptions/exception.py`): raise it inside a handler to request
  a resend of the current message.

### Connector contract (`src/core/abstract/.../queue_connector/abstract.py`)

`AQueueConnector` is the abstract base every backend implements. Required async methods:
`on_start()`, `get_messages(max_chunk_size) -> list[bytes]`, `send_messages(message: bytes)`.

### Extras

- **`romeways-memory-queue`** (`romeways_extras/memory_queue/`): `MemoryQueueConnector`,
  `MemoryQueueConfig` (adds `queue: multiprocessing.Queue`), `MemoryConnectorConfig`.
- **`romeways-kafka-queue`** (`romeways_extras/kafka_queue/`): `KafkaQueueConnector`,
  `KafkaQueueConfig` (adds `topic`, `group_id`), `KafkaConnectorConfig`.

Extras are imported lazily in `romeways/__init__.py` inside `try/except ImportError`, so the
core installs without them and their symbols only appear in `romeways.*` when the extra is
installed.

### Key patterns

- Handlers and connectors are registered at import time (decorator / `connector_register`),
  then `await romeways.start()` wires and runs everything.
- One connector → one Chauffeur → N itineraries (queues) sharing that connector.
- `logging.getLogger("romeways")` is the single logger; consumers configure its level/handlers
  independently of the root logger.
- Logging uses `logger.exception`/`logger.error` with `%`-style args (never f-strings), matching
  the existing code.
