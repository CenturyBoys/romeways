import logging

import nats
from nats.errors import TimeoutError as NatsTimeoutError
from nats.js.errors import NotFoundError

from romeways import AQueueConnector

from romeways_nats_queue.config import NatsConnectorConfig, NatsQueueConfig

logger = logging.getLogger("romeways")


class NatsQueueConnector(AQueueConnector):
    """romeways connector backed by NATS JetStream (durable, at-least-once).

    Uses a durable pull consumer so messages are redelivered across restarts.
    Each fetched message is acked after it is handed to romeways; romeways' own
    resend-on-error (``ResendException``) republishes to the same subject.
    """

    _connector_config: NatsConnectorConfig
    _config: NatsQueueConfig

    async def on_start(self):
        self._nc = await nats.connect(
            servers=self._connector_config.servers,
            name=self._connector_config.name,
        )
        self._js = self._nc.jetstream()
        # Ensure the stream exists for the subject (idempotent).
        try:
            await self._js.stream_info(self._config.stream)
        except NotFoundError:
            logger.warning(
                "JetStream stream %r not found; creating it for subject %r",
                self._config.stream,
                self._config.subject,
            )
            await self._js.add_stream(
                name=self._config.stream, subjects=[self._config.subject]
            )
        self._subscription = await self._js.pull_subscribe(
            subject=self._config.subject,
            durable=self._config.durable,
        )

    async def get_messages(self, max_chunk_size: int) -> list[bytes]:
        try:
            messages = await self._subscription.fetch(
                batch=abs(max_chunk_size),
                timeout=self._config.fetch_timeout,
            )
        except NatsTimeoutError:
            return []
        buffer = []
        for message in messages:
            await message.ack()
            buffer.append(message.data)
        return buffer

    async def send_messages(self, message: bytes):
        await self._js.publish(self._config.subject, message)
