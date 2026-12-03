from abc import ABC, abstractmethod
from collections.abc import Callable

from romeways.src.core.abstract.infrastructure.queue_connector import AQueueConnector
from romeways.src.domain.models.config.connector import GenericConnectorConfig
from romeways.src.domain.models.config.queue import GenericQueueConfig


class IGuide(ABC):
    @abstractmethod
    def register_route(
        self, queue_name: str, config: GenericQueueConfig, callback: Callable
    ):
        pass

    @abstractmethod
    def register_connector(
        self,
        connector: type[AQueueConnector],
        config: GenericConnectorConfig,
        spawn_process: bool,
        spawn: str | None = None,
    ):
        pass

    @abstractmethod
    async def start(self):
        pass

    @abstractmethod
    def end(self):
        pass
