from dataclasses import dataclass

from romeways import GenericConnectorConfig


@dataclass(slots=True, frozen=True)
class RedisConnectorConfig(GenericConnectorConfig):
    """
    url: str Redis / KeyDB connection URL, e.g. "redis://localhost:6379/0".
     See redis.asyncio.from_url -> https://redis.readthedocs.io/
    """

    url: str = "redis://localhost:6379/0"
