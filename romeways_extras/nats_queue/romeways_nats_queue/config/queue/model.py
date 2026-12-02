from dataclasses import dataclass

from romeways import GenericQueueConfig


@dataclass(slots=True, frozen=True)
class NatsQueueConfig(GenericQueueConfig):
    """
    subject: str JetStream subject to consume from / publish to.
    stream: str JetStream stream that captures ``subject`` (created if missing).
    durable: str Durable pull-consumer name (so redelivery survives reconnects).
    fetch_timeout: float Seconds to wait for a batch before returning empty.
    """

    subject: str
    stream: str
    durable: str
    fetch_timeout: float = 1.0
