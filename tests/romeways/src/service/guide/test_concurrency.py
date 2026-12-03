"""Concurrency / free-threading safety of the registry.

These pass trivially under the GIL and give real signal under a free-threaded
(no-GIL) build, where the registry's check-then-act mutations would otherwise race.
"""

import threading

from romeways import GenericConnectorConfig, GenericQueueConfig
from romeways.src.service.guide import GuideService
from tests.mocs.stubs.queue_connector import StubQueueConnector


async def _cb(message):
    pass


def _queue_config():
    return GenericQueueConfig(
        connector_name="shared",
        frequency=1,
        max_chunk_size=1,
        sequential=False,
        retries=1,
    )


def test_concurrent_register_route_is_lossless():
    guide = GuideService()
    threads_count, per_thread = 8, 250
    barrier = threading.Barrier(threads_count)

    def worker(tid):
        barrier.wait()
        for _ in range(per_thread):
            guide.register_route(
                queue_name=f"q-{tid}", config=_queue_config(), callback=_cb
            )

    ts = [threading.Thread(target=worker, args=(i,)) for i in range(threads_count)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()

    assert len(guide._itineraries["shared"]) == threads_count * per_thread


def test_concurrent_register_connector_is_consistent():
    guide = GuideService()
    names = [f"c-{i}" for i in range(16)]
    barrier = threading.Barrier(len(names))

    def worker(name):
        barrier.wait()
        guide.register_connector(
            connector=StubQueueConnector,
            config=GenericConnectorConfig(connector_name=name),
            spawn_process=False,
        )

    ts = [threading.Thread(target=worker, args=(n,)) for n in names]
    for t in ts:
        t.start()
    for t in ts:
        t.join()

    assert set(guide._region_maps) == set(names)
