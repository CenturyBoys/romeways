from multiprocessing import Queue
from queue import Empty, SimpleQueue

from romeways import AQueueConnector


class MemoryQueueConnector(AQueueConnector):
    async def on_start(self):
        pass

    async def get_messages(self, max_chunk_size: int) -> list[bytes]:
        queue: Queue = self._config.queue
        buffer = []
        # Drain via get_nowait()/Empty instead of empty()+get_nowait(): empty() is
        # documented as unreliable and the check-then-get is a race under concurrent
        # producers (could raise Empty between the two calls).
        for _ in range(abs(max_chunk_size)):
            try:
                buffer.append(queue.get_nowait())
            except Empty:
                break
        return buffer

    async def send_messages(self, message: bytes):
        queue: Queue = self._config.queue
        queue.put_nowait(message)


class LocalMemoryQueueConnector(AQueueConnector):
    """In-process connector backed by a thread-safe ``queue.SimpleQueue``.

    Avoids the pickling / IPC overhead of ``multiprocessing.Queue``, so it sustains
    far higher throughput. Use with ``spawn_process=False`` only — a ``SimpleQueue``
    cannot be shared with a child process.
    """

    async def on_start(self):
        pass

    async def get_messages(self, max_chunk_size: int) -> list[bytes]:
        queue: SimpleQueue = self._config.queue
        buffer = []
        for _ in range(abs(max_chunk_size)):
            try:
                buffer.append(queue.get_nowait())
            except Empty:
                break
        return buffer

    async def send_messages(self, message: bytes):
        queue: SimpleQueue = self._config.queue
        queue.put(message)
