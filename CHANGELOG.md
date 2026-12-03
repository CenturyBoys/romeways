# Changelog

All notable changes to this project are documented here.
The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.3.0] - 2026-12-03

### Concurrency / free-threading
- **Real-thread spawn.** `connector_register(..., spawn="thread")` runs a connector on its own
  OS thread (with its own event loop), alongside the existing `"async"` and `"process"` modes —
  giving true parallelism for CPU-bound handlers under free-threading. The legacy
  `spawn_process` bool still works (`True`→`"process"`, `False`→`"async"`); `spawn` overrides it.
  `close()` stops a thread worker by cancelling its task on the thread's loop.
- **Registry is now thread-safe.** `GuideService.register_route` / `register_connector` guard
  their check-then-act mutations with a `threading.Lock`, so registering handlers/connectors
  from multiple threads no longer loses entries. Verified under a free-threaded (no-GIL) Python
  3.14t build, where the race was reproduced (lost registrations) and is now gone.
- **Bumped `meeseeks-singleton` to `>=0.5.0,<0.6`**, whose singleton construction uses
  double-checked locking — under no-GIL the `GuideService` singleton was being built multiple
  times (23/30 stress iterations); with 0.5.0 that is 0/30.
- **CI now also runs the free-threaded (no-GIL) build `3.14t`** (plus `3.15`), so concurrency
  safety is proven on every run (`tests/.../test_concurrency.py`). Added the Python 3.15 and
  "Free Threading" trove classifiers. (`3.13t` is excluded — PyO3, a dev-dep build dependency,
  does not support free-threaded CPython below 3.14.)

### Added
- **High-level `App` / `Broker` API** (`romeways.App`, `romeways.Broker`) — an ergonomic layer
  over the registry inspired by FastStream/taskiq. `app.broker(connector, config)` generates and
  injects a unique `connector_name`, and `@broker.consumer(queue_name, config)` registers a
  handler — no magic `connector_name` string to keep in sync. The low-level
  `queue_consumer`/`connector_register`/`start` API is unchanged.
- `Message.json()` convenience method (parses `payload` as JSON).

### Changed (DX)
- **`GenericQueueConfig` / `GenericConnectorConfig` are now keyword-only (`kw_only=True`) with
  sensible defaults** (`connector_name=""`, `frequency=1.0`, `max_chunk_size=100`,
  `sequential=False`, `retries=3`). The minimal queue config is now just the backend field(s),
  e.g. `MemoryQueueConfig(queue=q)` or `RedisQueueConfig(key="k")`. This also lets
  connector-specific subclasses add required fields without dataclass field-ordering errors.
  **Breaking:** these configs must now be built with keyword arguments (positional construction
  no longer works).

### Added
- **Configurable backends on the Redis and NATS extras** (`mode` on the queue config):
  - `romeways-redis-queue` **0.1.1**: `mode="list"` (default, RPUSH/LPOP) or `mode="streams"`
    (XADD / XREADGROUP+XACK consumer group). Both tested against a real Redis.
  - `romeways-nats-queue` **0.1.2**: `mode="jetstream"` (default, durable pull consumer) or
    `mode="core"` (plain pub/sub via a queue subscription, in-memory buffer). Both tested
    against a real `nats-server -js` — NATS is no longer "beta".

- `CLAUDE.md` documenting the architecture (Guide/Chauffeur/Itinerary/RegionMap/Spawner),
  the public API, the connector contract, the extras, and the uv/CI commands.
- Docstrings on the public surface: `queue_consumer`, `connector_register`, `start`,
  `AQueueConnector` (and its abstract methods), `Message` and `ResendException`.
- `romeways/py.typed` marker (PEP 561) so consumers type-check against romeways' annotations.
- `tests/conftest.py` with an autouse fixture that resets the `GuideService` singleton between
  tests, isolating shared state.
- Property-based tests (Hypothesis) for `Message` round-tripping and resend-counter behaviour;
  added `hypothesis` to the dev dependency group.
- `loadtest/` harness (`throughput`, `resend`, `soak`, `smoke` scenarios) driving a real
  in-process consumer over the `memory` extra, plus a non-blocking `loadtest-smoke` CI job.
  The harness can target either memory backend via `--backend {mp,local}`.
- **`romeways-memory-queue` 0.3.0**: new `LocalMemoryQueueConnector` / `LocalMemoryQueueConfig`
  backed by a thread-safe `queue.SimpleQueue` for the in-process (`spawn_process=False`) path.
  Avoids `multiprocessing.Queue`'s pickling/IPC overhead — measured ~4× the throughput of
  `MemoryQueueConnector` on a pre-filled drain (~2.6k → ~11k msg/s locally). Re-exported from
  `romeways` when the extra is installed; the `memory` extra now allows `>=0.2.0,<0.4`.
- **New `romeways-redis-queue` extra** (`romeways_extras/redis_queue/`): `RedisQueueConnector` /
  `RedisQueueConfig` / `RedisConnectorConfig` over a **Redis / KeyDB list** (FIFO: `RPUSH` to
  send, `LPOP key count` to consume). KeyDB works as a drop-in. Functionally tested against a
  real Redis server (throughput + FIFO order + resend). Optionally re-exported from `romeways`.
- **New `romeways-nats-queue` extra** (`romeways_extras/nats_queue/`): `NatsQueueConnector` /
  `NatsQueueConfig` / `NatsConnectorConfig` over **NATS JetStream** (durable pull consumer,
  at-least-once). Optionally re-exported from `romeways`. Not yet published to PyPI; install
  from source for now.
- Core now declares the `nats` optional-dependency (`rome-ways[nats]` →
  `romeways-nats-queue>=0.1.0,<0.2`), now that the extra is published to PyPI.
- Core now declares the `redis` optional-dependency (`rome-ways[redis]` →
  `romeways-redis-queue>=0.1.0,<0.2`), now that the extra is published to PyPI.
- Per-extra **publish workflows** (`publish-memory.yml`, `publish-kafka.yml`,
  `publish-nats.yml`) that build with uv and publish to PyPI via Trusted Publishing (OIDC),
  each triggered by its own prefixed tag (`memory-v*`, `kafka-v*`, `nats-v*`) so the extras
  release independently of the core's `v*`.

### Changed (extras)
- Modernized all three extras from Poetry to **PEP 621 + hatchling** (matching the core), with
  consistent metadata and `packages = [...]` so wheels no longer ship `tests/`. No runtime
  dependency on `rome-ways` is declared (it is always present via `rome-ways[<extra>]`), which
  avoids a circular dependency.

### Logging
- `ResendException` is now logged at **WARNING** instead of ERROR (resending is the designed
  recovery path, not a failure), with a clearer message. The generic handler-failure path
  (message dropped) stays at ERROR.
- `romeways-nats-queue` **0.1.1**: the connector now logs (WARNING) when it auto-creates a
  missing JetStream stream, instead of leaving an unused logger / failing silently.

### Performance
- Review (via the new `loadtest` harness) identified the per-message ceiling as
  `multiprocessing.Queue` pickling/IPC; see the new `LocalMemoryQueueConnector` above.
- `MemoryQueueConnector.get_messages` now drains with `get_nowait()`/`Empty` instead of
  `empty()` + `get_nowait()` — removes an unreliable `empty()` call and a check-then-get race
  (worth ~+30% on the mp backend).
- The "handler slower than frequency" warning is now throttled (at most once per 60s) instead
  of once per poll cycle, so a persistently slow handler no longer floods the logs.
- `ChauffeurService._resend_message` reuses the already-parsed `Message` instead of re-parsing
  the raw bytes on the resend path.

### Changed
- Reworked `README.md`: added CI/Codecov/PyPI/Python/License badges, a "Why Romeways" section,
  a message-format section, a public-API reference table, a Development section, and a
  "Versioning & support" section. Install instructions now use `uv`.
- mypy now runs with `check_untyped_defs = true`.
- The Kafka extra connector logs through the named `logging.getLogger("romeways")` logger
  (instead of the root logger); the Kafka and memory extra connectors use the `list[...]`
  builtin generic instead of `typing.List`.
- Added a ruff `per-file-ignores` entry for `loadtest/*`.

### Fixed
- `README.md` now documents the `retries` field of `GenericQueueConfig` (previously missing),
  and the resend section explains that messages are only requeued while
  `rw_resend_times < retries`. The extras READMEs (`memory_queue`, `kafka_queue`) and the
  `GenericQueueConfig` docstring were updated to include `retries` too.
- Wheel packaging no longer ships the `tests/` packages (switched the hatchling wheel target
  from `include` to `packages = ["romeways"]`).
- Two type issues surfaced by `check_untyped_defs`: annotated
  `ChauffeurService._last_execution_time` as `float | None`, and index `_region_maps` by key
  (instead of `.get()`) in `GuideService.start` so the spawner receives a non-optional
  `RegionMap`.
- `ChauffeurService._resolve_message` now catches `Exception` instead of `BaseException`, so
  `asyncio.CancelledError` propagates and cooperative cancellation of a running handler works
  (it was previously swallowed and logged as a handler error).
- `ChauffeurService._clock_handler` uses `time.monotonic()` instead of wall-clock `time.time()`
  for interval timing (immune to system clock adjustments).
- `Message.from_message` no longer raises on invalid UTF-8 input: it catches `UnicodeDecodeError`
  and decodes with `errors="replace"`, so the parser is total for any `bytes`.

### Maturity
- Tested on Python 3.11 / 3.12 / 3.13 / 3.14; ruff- and mypy-clean; ~98% line coverage.
- Pre-1.0: the public API may still change between minor versions.

### Known limitations
- Process isolation (`spawn_process=True`) pins a `fork` multiprocessing context, so it
  requires a platform where `fork` is available (Linux/macOS), not spawn-only platforms.
- No dead-letter queue: once a message reaches `retries`, it is dropped (logged, not requeued).
- Handler exceptions other than `ResendException` are logged and the message is dropped.
- No built-in metrics/observability endpoints.

### Notes
- Mutation testing (`mutatest`, as used by `witch-doctor`) was evaluated but **not adopted**:
  `mutatest` 3.1.0 is incompatible with the modern `coverage`/`pytest-cov` stack on Python
  3.11–3.14 (its baseline trial fails with `ModuleNotFoundError: coverage.exceptions`).

## [0.2.2] - 2026-07-30

### Changed
- Logging now goes through a dedicated `logging.getLogger("romeways")` logger instead of the
  root logger (module-level `logging.warning/error`). This lets consumers configure romeways'
  log level and handlers independently, and prevents romeways diagnostics (queue-handler
  warnings/errors, slow-handler notices, resend failures) from being silently dropped when
  another library pins the root logger's level.
- Migrated packaging from Poetry to **uv** (PEP 621 `[project]` metadata, `hatchling` build
  backend, `uv.lock`).
- CI reworked to use `uv`: a lint job (ruff + ruff-format + mypy) and a test matrix on Python
  3.11/3.12/3.13/3.14 with coverage uploaded to Codecov via OIDC.
- Publishing now triggers on `v*` tags and uses PyPI **Trusted Publishing (OIDC)** instead of
  an API token.
- Adopted the wider Ruff ruleset (`E,W,F,I,UP,B,SIM,C4,ASYNC,RUF`) and added a static
  type-checking gate (`mypy`); the codebase is now ruff- and mypy-clean.

### Fixed
- `romeways.start()` no longer swallows crashes: the queue watcher now logs the failure via
  `logger.exception(...)` and re-raises (letting a supervising task surface the crash), and
  `asyncio.CancelledError` is handled explicitly so cooperative cancellation still ends the
  guide cleanly.
- **Python 3.14 support:** 3.14 changed the default multiprocessing start method on Linux
  from `fork` to `forkserver`. `forkserver` pickles the process target, which broke the
  spawner's local closures. The process worker now pins a `fork` context
  (`multiprocessing.get_context("fork")`) so the child inherits parent memory — behavior is
  unchanged from <=3.13 and the process-spawn path works again on 3.14.
- Replaced the deprecated `asyncio.iscoroutinefunction` with `inspect.iscoroutinefunction`
  (the asyncio alias is slated for removal in Python 3.16).

### Notes
- `romeways_extras/*` (the `romeways-memory-queue` / `romeways-kafka-queue` distributions) are
  versioned and published independently; they are excluded from this package's lint/build.
- Manual one-time setup required on the hosting side: create the GitHub `pypi` environment and
  configure the PyPI Trusted Publisher for the `rome-ways` project.
