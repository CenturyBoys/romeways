import asyncio
import multiprocessing
import threading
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
        self._threads: list[
            tuple[threading.Thread, asyncio.AbstractEventLoop, asyncio.Task]
        ] = []

    async def start(self, callback_to_spawn: Callable):
        workers = {
            "process": self._process_worker,
            "thread": self._thread_worker,
            "async": self._async_worker,
        }
        await workers[self._region_map.spawn_mode](
            region_map=self._region_map,
            itineraries=self._itineraries,
            callback_to_spawn=callback_to_spawn,
        )

    def close(self):
        for process in self._processes:
            process.kill()
        for task in self._tasks:
            task.cancel()
        for _thread, loop, task in self._threads:
            # Cancel the chauffeur task on the thread's own loop; run_until_complete
            # then returns and the thread exits.
            loop.call_soon_threadsafe(task.cancel)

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

    async def _thread_worker(
        self,
        region_map: RegionMap,
        itineraries: list[Itinerary],
        callback_to_spawn: Callable,
    ):
        ready = threading.Event()
        holder: dict = {}

        def thread_wrapper():
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            task = loop.create_task(
                callback_to_spawn(region_map=region_map, itineraries=itineraries)
            )
            holder["loop"] = loop
            holder["task"] = task
            ready.set()
            try:
                loop.run_until_complete(task)
            except asyncio.CancelledError:
                pass
            finally:
                loop.close()

        thread = threading.Thread(target=thread_wrapper, daemon=True)
        thread.start()
        ready.wait()
        self._threads.append((thread, holder["loop"], holder["task"]))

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
