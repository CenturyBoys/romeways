import asyncio
import multiprocessing
from collections.abc import Callable
from multiprocessing.process import BaseProcess

from romeways.src.core.interfaces.infrastructure.spawner.interface import ISpawner
from romeways.src.domain.models.config.itinerary import Itinerary
from romeways.src.domain.models.config.map import RegionMap


class Spawner(ISpawner):
    def __init__(self, region_map: RegionMap, itineraries: list[Itinerary]):
        self._region_map = region_map
        self._itineraries = itineraries
        self._processes: list[BaseProcess] = []
        self._tasks: list[asyncio.Task] = []

    async def start(self, callback_to_spawn: Callable):
        if self._region_map.spawn_process:
            await self._process_worker(
                region_map=self._region_map,
                itineraries=self._itineraries,
                callback_to_spawn=callback_to_spawn,
            )
        else:
            await self._async_worker(
                region_map=self._region_map,
                itineraries=self._itineraries,
                callback_to_spawn=callback_to_spawn,
            )

    def close(self):
        for process in self._processes:
            process.kill()
        for task in self._tasks:
            task.cancel()

    async def _async_worker(
        self,
        region_map: RegionMap,
        itineraries: list[Itinerary],
        callback_to_spawn: Callable,
    ):
        task = asyncio.create_task(
            callback_to_spawn(region_map=region_map, itineraries=itineraries)
        )
        self._tasks.append(task)

    async def _process_worker(
        self,
        region_map: RegionMap,
        itineraries: list[Itinerary],
        callback_to_spawn: Callable,
    ):
        def process_wrapper(_region_map, _itineraries):
            asyncio.run(
                callback_to_spawn(region_map=_region_map, itineraries=_itineraries)
            )

        # Python 3.14 changed the default multiprocessing start method on Linux from
        # "fork" to "forkserver". forkserver pickles the target, which breaks the local
        # closures (process_wrapper / callback_to_spawn) used here. Pin a "fork" context so
        # the child inherits the parent's memory (behavior unchanged from <=3.13) and the
        # process worker keeps working on 3.14.
        context = multiprocessing.get_context("fork")
        process = context.Process(
            target=process_wrapper, args=(region_map, itineraries)
        )
        process.start()
        self._processes.append(process)
