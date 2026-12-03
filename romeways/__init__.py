from .src.app import App, Broker
from .src.domain.exceptions.exception import ResendException
from .src.domain.models.message import Message
from .src.romeways import (
    AQueueConnector,
    GenericConnectorConfig,
    GenericQueueConfig,
    connector_register,
    queue_consumer,
    start,
)

__all__ = [
    "AQueueConnector",
    "App",
    "Broker",
    "GenericConnectorConfig",
    "GenericQueueConfig",
    "Message",
    "ResendException",
    "connector_register",
    "queue_consumer",
    "start",
]

# Memory queue extra
try:
    from romeways_memory_queue import (
        MemoryConnectorConfig,
        MemoryQueueConfig,
        MemoryQueueConnector,
    )

    __all__ += ("MemoryConnectorConfig", "MemoryQueueConfig", "MemoryQueueConnector")
except ImportError:  # pragma: no cover
    pass

# Local in-process memory connector — added in romeways-memory-queue 0.3.0.
# Imported separately so older (0.2.x) installs still export the symbols above.
try:
    from romeways_memory_queue import (
        LocalMemoryQueueConfig,
        LocalMemoryQueueConnector,
    )

    __all__ += ("LocalMemoryQueueConfig", "LocalMemoryQueueConnector")
except ImportError:  # pragma: no cover
    pass


# Kafka queue extra
try:
    from romeways_kafka_queue import (
        KafkaConnectorConfig,
        KafkaQueueConfig,
        KafkaQueueConnector,
    )

    __all__ += ("KafkaConnectorConfig", "KafkaQueueConfig", "KafkaQueueConnector")
except ImportError:  # pragma: no cover
    pass


# NATS JetStream queue extra
try:
    from romeways_nats_queue import (
        NatsConnectorConfig,
        NatsQueueConfig,
        NatsQueueConnector,
    )

    __all__ += ("NatsConnectorConfig", "NatsQueueConfig", "NatsQueueConnector")
except ImportError:  # pragma: no cover
    pass


# Redis / KeyDB queue extra
try:
    from romeways_redis_queue import (
        RedisConnectorConfig,
        RedisQueueConfig,
        RedisQueueConnector,
    )

    __all__ += ("RedisConnectorConfig", "RedisQueueConfig", "RedisQueueConnector")
except ImportError:  # pragma: no cover
    pass
