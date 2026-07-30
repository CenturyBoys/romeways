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
