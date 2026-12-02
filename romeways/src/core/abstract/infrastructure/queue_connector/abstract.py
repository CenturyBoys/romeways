from abc import abstractmethod

from romeways.src.core.interfaces.infrastructure.queue_connector import IQueueConnector
from romeways.src.domain.models.config.connector.model import GenericConnectorConfig
from romeways.src.domain.models.config.queue import GenericQueueConfig


class AQueueConnector(IQueueConnector):
    """Base class a queue backend implements to plug into romeways.

    A connector is instantiated per registered queue with the connector-level
    ``connector_config`` and the queue-level ``config``. Subclasses must implement the
    three async methods below; romeways drives them from the polling loop.
    """

    def __init__(
        self,
        connector_config: GenericConnectorConfig,
        config: GenericQueueConfig,
    ):
        self._connector_config = connector_config
        self._config = config

    @abstractmethod
    async def on_start(self):
        """Open connections / resources. Called once before the first poll."""

    @abstractmethod
    async def get_messages(self, max_chunk_size: int) -> list[bytes]:
        """Return up to ``max_chunk_size`` raw messages from the queue (may be empty)."""

    @abstractmethod
    async def send_messages(self, message: bytes):
        """Publish a raw message back to the queue (used by the resend path)."""
