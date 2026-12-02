from dataclasses import dataclass
from multiprocessing import Queue
from queue import SimpleQueue

from romeways import GenericQueueConfig


@dataclass(slots=True, frozen=True)
class MemoryQueueConfig(GenericQueueConfig):
    queue: Queue


@dataclass(slots=True, frozen=True)
class LocalMemoryQueueConfig(GenericQueueConfig):
    """In-process variant backed by a thread-safe ``queue.SimpleQueue``.

    Much faster than ``MemoryQueueConfig`` (no pickling / IPC machinery) but only
    works with ``spawn_process=False`` — a ``SimpleQueue`` cannot cross process
    boundaries.
    """

    queue: SimpleQueue
