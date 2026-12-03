import logging
from collections import deque

import nats
from nats.errors import TimeoutError as NatsTimeoutError
from nats.js.errors import NotFoundError

from romeways import AQueueConnector

from romeways_nats_queue.config import NatsConnectorConfig, NatsQueueConfig

logger = logging.getLogger("romeways")


class NatsQueueConnector(AQueueConnector):
    """romeways connector backed by NATS.

    Two backends, selected by ``config.mode``:

    - ``"jetstream"`` (default): durable pull consumer (at-least-once). Each fetched
      message is acked after it is handed to romeways; redelivery survives restarts.
    - ``"core"``: plain NATS pub/sub via a queue subscription. No durability — messages
      published before the consumer starts are not delivered; incoming messages are
      buffered in memory and drained by ``get_messages``.

    romeways' own resend-on-error (``ResendException``) republishes to the same subject.
    """

    _connector_config: NatsConnectorConfig
    _config: NatsQueueConfig

    async def on_start(self):
        self._nc = await nats.connect(
            servers=self._connector_config.servers,
            name=self._connector_config.name,
        )
        if self._config.mode == "core":
            self._buffer: deque[bytes] = deque()

            async def _on_message(msg):
                self._buffer.append(msg.data)

            self._subscription = await self._nc.subscribe(
                self._config.subject,
                queue=self._config.queue_group,
                cb=_on_message,
            )
            return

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
        if self._config.mode == "core":
            buffer: list[bytes] = []
            for _ in range(abs(max_chunk_size)):
                if not self._buffer:
                    break
                buffer.append(self._buffer.popleft())
            return buffer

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
        if self._config.mode == "core":
            await self._nc.publish(self._config.subject, message)
        else:
            await self._js.publish(self._config.subject, message)
