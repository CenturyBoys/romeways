from dataclasses import dataclass, field

from romeways import GenericConnectorConfig


@dataclass(slots=True, frozen=True)
class NatsConnectorConfig(GenericConnectorConfig):
    """
    servers: str | list[str] NATS server URL(s), e.g. "nats://localhost:4222".
     See nats.connect doc -> https://nats-io.github.io/nats.py/
    name: str | None Optional client name reported to the server.
    """

    servers: str | list[str] = "nats://localhost:4222"
    name: str | None = field(default=None)
