from dataclasses import dataclass
from typing import Literal

from romeways import GenericQueueConfig


@dataclass(slots=True, frozen=True)
class NatsQueueConfig(GenericQueueConfig):
    """
    subject: str Subject to consume from / publish to.
    mode: "jetstream" | "core" Delivery backend. Default "jetstream".
     - "jetstream": durable pull consumer (at-least-once, redelivery). Needs stream/durable.
     - "core": plain NATS pub/sub with a queue subscription (no durability; messages
       published before the consumer starts are not delivered).
    stream: str JetStream stream that captures `subject` (created if missing). JetStream only.
    durable: str Durable pull-consumer name. JetStream only.
    fetch_timeout: float Seconds to wait for a batch before returning empty. JetStream only.
    queue_group: str Queue-subscription group for load balancing. Core mode only.
    """

    subject: str
    mode: Literal["jetstream", "core"] = "jetstream"
    stream: str = ""
    durable: str = ""
    fetch_timeout: float = 1.0
    queue_group: str = "romeways"
