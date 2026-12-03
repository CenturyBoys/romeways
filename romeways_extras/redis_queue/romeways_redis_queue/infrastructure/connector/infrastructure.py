import logging

from redis.asyncio import Redis, from_url
from redis.exceptions import ResponseError

from romeways import AQueueConnector

from romeways_redis_queue.config import RedisConnectorConfig, RedisQueueConfig

logger = logging.getLogger("romeways")

# Field name under which the raw payload is stored in a stream entry.
_STREAM_FIELD = "data"


class RedisQueueConnector(AQueueConnector):
    """romeways connector backed by Redis / KeyDB.

    Two backends, selected by ``config.mode``:

    - ``"list"`` (default): a Redis list — ``RPUSH`` to send, ``LPOP key count`` to
      consume (FIFO, no acks). Requires Redis >= 6.2 / KeyDB.
    - ``"streams"``: a Redis stream with a consumer group — ``XADD`` to send,
      ``XREADGROUP`` + ``XACK`` to consume (redelivery via the group).

    KeyDB is a drop-in Redis replacement, so either backend works against it.
    romeways' own resend-on-error (``ResendException``) re-sends to the same key.
    """

    _connector_config: RedisConnectorConfig
    _config: RedisQueueConfig

    async def on_start(self):
        self._redis: Redis = from_url(self._connector_config.url)
        if self._config.mode == "streams":
            try:
                await self._redis.xgroup_create(
                    name=self._config.key,
                    groupname=self._config.group,
                    id="0",
                    mkstream=True,
                )
            except ResponseError as exc:
                # Group already exists — fine (idempotent on_start).
                if "BUSYGROUP" not in str(exc):
                    raise
                logger.warning(
                    "Redis consumer group %r already exists on stream %r",
                    self._config.group,
                    self._config.key,
                )

    async def get_messages(self, max_chunk_size: int) -> list[bytes]:
        if self._config.mode == "streams":
            return await self._get_stream(max_chunk_size)
        return await self._get_list(max_chunk_size)

    async def _get_list(self, max_chunk_size: int) -> list[bytes]:
        items = await self._redis.lpop(self._config.key, abs(max_chunk_size))
        if not items:
            return []
        return items if isinstance(items, list) else [items]

    async def _get_stream(self, max_chunk_size: int) -> list[bytes]:
        response = await self._redis.xreadgroup(
            groupname=self._config.group,
            consumername=self._config.consumer,
            streams={self._config.key: ">"},
            count=abs(max_chunk_size),
        )
        buffer: list[bytes] = []
        ack_ids: list[bytes] = []
        for _stream, entries in response or []:
            for entry_id, fields in entries:
                ack_ids.append(entry_id)
                payload = fields.get(_STREAM_FIELD.encode()) or fields.get(_STREAM_FIELD)
                if payload is not None:
                    buffer.append(payload)
        if ack_ids:
            await self._redis.xack(self._config.key, self._config.group, *ack_ids)
        return buffer

    async def send_messages(self, message: bytes):
        if self._config.mode == "streams":
            await self._redis.xadd(self._config.key, {_STREAM_FIELD: message})
        else:
            await self._redis.rpush(self._config.key, message)
