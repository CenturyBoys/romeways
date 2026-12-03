from dataclasses import dataclass
from typing import Literal

from romeways import GenericQueueConfig


@dataclass(slots=True, frozen=True)
class RedisQueueConfig(GenericQueueConfig):
    """
    key: str Redis / KeyDB key — a list (mode="list") or a stream (mode="streams").
    mode: "list" | "streams" Backend data structure. Default "list".
     - "list": RPUSH to send, LPOP to consume (FIFO, no acks).
     - "streams": XADD to send, XREADGROUP + XACK to consume (consumer group, redelivery).
    group: str Consumer group name (streams mode only).
    consumer: str Consumer name within the group (streams mode only).
    """

    key: str
    mode: Literal["list", "streams"] = "list"
    group: str = "romeways"
    consumer: str = "romeways"
