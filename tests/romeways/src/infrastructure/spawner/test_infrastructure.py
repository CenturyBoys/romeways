import asyncio
import threading
from asyncio import CancelledError

import pytest

from romeways import GenericConnectorConfig
from romeways.src.domain.models.config.map import RegionMap
from romeways.src.infrastructure.spawner import Spawner
from tests.mocs.stubs.queue_connector import StubQueueConnector


@pytest.mark.asyncio
async def test_start_async_worker():
    spawner = Spawner(
        region_map=RegionMap(
            connector=StubQueueConnector,
            config=GenericConnectorConfig(connector_name="tests"),
            spawn_process=False,
        ),
        itineraries=[],
    )

    async def callback_to_spawn(region_map, itineraries):
        while True:
            await asyncio.sleep(1)

    task = asyncio.create_task(spawner.start(callback_to_spawn=callback_to_spawn))
    await asyncio.sleep(0)
    assert len(spawner._tasks) == 1
    spawner.close()
    await asyncio.sleep(0)
    with pytest.raises(CancelledError):
        assert spawner._tasks[0].result()
    task.cancel()


@pytest.mark.asyncio
async def test_start_thread_worker():
    spawner = Spawner(
        region_map=RegionMap(
            connector=StubQueueConnector,
            config=GenericConnectorConfig(connector_name="tests"),
            spawn_process=False,
            spawn="thread",
        ),
        itineraries=[],
    )

    started = threading.Event()

    async def callback_to_spawn(region_map, itineraries):
        started.set()
        while True:
            await asyncio.sleep(1)

    await spawner.start(callback_to_spawn=callback_to_spawn)
    assert len(spawner._threads) == 1
    thread, _loop, _task = spawner._threads[0]
    # The callback runs on a real OS thread, distinct from this one.
    assert started.wait(timeout=2)
    assert thread.is_alive()

    spawner.close()
    thread.join(timeout=2)
    assert not thread.is_alive()


@pytest.mark.asyncio
async def test_start_process_worker():
    spawner = Spawner(
        region_map=RegionMap(
            connector=StubQueueConnector,
            config=GenericConnectorConfig(connector_name="tests"),
            spawn_process=True,
        ),
        itineraries=[],
    )

    async def callback_to_spawn(region_map, itineraries):
        while True:
            await asyncio.sleep(1)

    task = asyncio.create_task(spawner.start(callback_to_spawn=callback_to_spawn))
    await asyncio.sleep(0)
    assert len(spawner._processes) == 1
    spawner.close()
    await asyncio.sleep(0.1)
    assert spawner._processes[0].is_alive() is False
    task.cancel()
