from dataclasses import dataclass

from romeways.src.core.abstract.infrastructure.queue_connector import AQueueConnector
from romeways.src.domain.models.config.connector import GenericConnectorConfig


@dataclass(slots=True, frozen=True)
class RegionMap:
    spawn_process: bool
    config: GenericConnectorConfig
    connector: type[AQueueConnector]
    # Execution mode: "async" (asyncio task), "thread" (real OS thread with its own
    # event loop), or "process". None means derive from spawn_process for back-compat.
    spawn: str | None = None

    @property
    def spawn_mode(self) -> str:
        if self.spawn is not None:
            return self.spawn
        return "process" if self.spawn_process else "async"
