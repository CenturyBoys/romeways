import asyncio
import threading
from collections.abc import Callable

import meeseeks

from romeways.src.core.abstract.infrastructure.queue_connector import AQueueConnector
from romeways.src.core.interfaces.service.guide import IGuide
from romeways.src.domain.models.config.connector.model import GenericConnectorConfig
from romeways.src.domain.models.config.itinerary import Itinerary
from romeways.src.domain.models.config.map import RegionMap
from romeways.src.domain.models.config.queue import GenericQueueConfig
from romeways.src.infrastructure.spawner import Spawner
from romeways.src.service.chauffeur import ChauffeurService

guide_service_singleton_ref = meeseeks.OnlyOne()


@guide_service_singleton_ref
class GuideService(IGuide):
    def __init__(self):
        self._itineraries = {}
        self._region_maps = {}
        self._spawners = []
        # Guards the check-then-act registry mutations below. The singleton
        # construction itself is made atomic by meeseeks (double-checked locking);
        # this lock keeps the registry consistent when handlers/connectors are
        # registered from multiple threads (true parallelism under free-threading).
        self._lock = threading.Lock()

    def register_route(
        self, queue_name: str, config: GenericQueueConfig, callback: Callable
    ):
        itinerary = Itinerary(
            queue_name=queue_name,
            config=config,
            callback=callback,
        )
        with self._lock:
            if config.connector_name not in self._itineraries:
                self._itineraries[config.connector_name] = []
            self._itineraries[config.connector_name].append(itinerary)

    def register_connector(
        self,
        connector: type[AQueueConnector],
        config: GenericConnectorConfig,
        spawn_process: bool,
        spawn: str | None = None,
    ):
        region_map = RegionMap(
            spawn_process=spawn_process,
            config=config,
            connector=connector,
            spawn=spawn,
        )
        with self._lock:
            if config.connector_name not in self._region_maps:
                self._region_maps[config.connector_name] = region_map

    async def start(self):
        self._spawners = [
            Spawner(
                region_map=self._region_maps[connector_name],
                itineraries=self._itineraries.get(connector_name, []),
            )
            for connector_name in self._region_maps
        ]
        await asyncio.gather(
            *[
                spawner.start(callback_to_spawn=ChauffeurService.run)
                for spawner in self._spawners
            ]
        )

    def end(self):
        for spawner in self._spawners:
            spawner.close()
