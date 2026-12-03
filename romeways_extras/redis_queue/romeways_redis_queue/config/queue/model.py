from dataclasses import dataclass

from romeways import GenericQueueConfig


@dataclass(slots=True, frozen=True)
class RedisQueueConfig(GenericQueueConfig):
    """
    key: str Redis / KeyDB list key used as the queue (RPUSH to send, LPOP to consume).
    """

    key: str
