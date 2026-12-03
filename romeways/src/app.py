"""High-level ergonomic API over the low-level registry.

``Broker`` + ``App`` wrap ``connector_register`` / ``queue_consumer`` / ``start`` so the
``connector_name`` link between a connector and its queues is generated and injected
automatically — there is no magic string to keep in sync. The low-level API stays
available and unchanged.

    app = romeways.App()
    broker = app.broker(MemoryQueueConnector, MemoryConnectorConfig(), spawn_process=False)

    @broker.consumer("queue.payment.done", MemoryQueueConfig(queue=queue))
    async def controller(message: romeways.Message):
        ...

    await app.run()
"""

from collections.abc import Callable
from dataclasses import replace
from itertools import count

from .core.abstract.infrastructure.queue_connector import AQueueConnector
from .domain.models.config.connector import GenericConnectorConfig
from .domain.models.config.queue import GenericQueueConfig
from .romeways import connector_register, queue_consumer, start

_broker_ids = count(1)


class Broker:
    """A registered connector you attach consumers to.

    Generates a unique ``connector_name`` and injects it into the connector config and
    every consumer's queue config, so the two no longer have to share a hand-typed
    string. The connector is registered lazily on the first consumer.
    """

    def __init__(
        self,
        connector: type[AQueueConnector],
        config: GenericConnectorConfig,
        spawn_process: bool = False,
    ):
        if not isinstance(config, GenericConnectorConfig):
            raise TypeError(
                "The config attribute is not a subclass of GenericConnectorConfig"
            )
        self._name = f"{connector.__name__}-{next(_broker_ids)}"
        self._connector = connector
        self._config = replace(config, connector_name=self._name)
        self._spawn_process = spawn_process
        self._registered = False

    @property
    def name(self) -> str:
        return self._name

    def consumer(self, queue_name: str, config: GenericQueueConfig):
        """Decorator registering an async handler for ``queue_name`` on this broker."""
        if not isinstance(config, GenericQueueConfig):
            raise TypeError(
                "The config attribute is not a subclass of GenericQueueConfig"
            )
        bound = replace(config, connector_name=self._name)

        def decorator(func: Callable):
            self._ensure_registered()
            return queue_consumer(queue_name=queue_name, config=bound)(func)

        return decorator

    def _ensure_registered(self) -> None:
        if not self._registered:
            connector_register(
                connector=self._connector,
                config=self._config,
                spawn_process=self._spawn_process,
            )
            self._registered = True


class App:
    """A small orchestrator over the registry: create brokers and ``run()``."""

    def broker(
        self,
        connector: type[AQueueConnector],
        config: GenericConnectorConfig | None = None,
        *,
        spawn_process: bool = False,
    ) -> Broker:
        return Broker(
            connector=connector,
            config=config if config is not None else GenericConnectorConfig(),
            spawn_process=spawn_process,
        )

    async def run(self) -> None:
        """Start every registered connector and run until cancelled (see ``start``)."""
        await start()
