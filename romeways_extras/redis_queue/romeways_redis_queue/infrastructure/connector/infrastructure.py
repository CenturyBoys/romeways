import logging

from redis.asyncio import Redis, from_url

from romeways import AQueueConnector

from romeways_redis_queue.config import RedisConnectorConfig, RedisQueueConfig

logger = logging.getLogger("romeways")


class RedisQueueConnector(AQueueConnector):
    """romeways connector backed by a Redis / KeyDB list (FIFO).

    Messages are ``RPUSH``ed to the list and ``LPOP``ped in batches. KeyDB is a
    drop-in Redis replacement, so this works against either. romeways' own
    resend-on-error (``ResendException``) re-pushes the message to the same list.

    Requires a server with ``LPOP key count`` support (Redis >= 6.2, KeyDB).
    """

    _connector_config: RedisConnectorConfig
    _config: RedisQueueConfig

    async def on_start(self):
        self._redis: Redis = from_url(self._connector_config.url)

    async def get_messages(self, max_chunk_size: int) -> list[bytes]:
        items = await self._redis.lpop(self._config.key, abs(max_chunk_size))
        if not items:
            return []
        # With a count, LPOP returns a list; guard the single-value form just in case.
        if isinstance(items, (bytes, bytearray, str)):
            return [items if isinstance(items, bytes) else bytes(items)]
        return list(items)

    async def send_messages(self, message: bytes):
        await self._redis.rpush(self._config.key, message)
