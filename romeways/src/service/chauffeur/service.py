import asyncio
import logging
from time import monotonic

from romeways.src.core.abstract.infrastructure.queue_connector import AQueueConnector
from romeways.src.core.interfaces.service.chauffeur import IChauffeur
from romeways.src.domain.exceptions import ResendException
from romeways.src.domain.models.config.itinerary import Itinerary
from romeways.src.domain.models.config.map import RegionMap
from romeways.src.domain.models.config.queue import GenericQueueConfig
from romeways.src.domain.models.message import Message

logger = logging.getLogger("romeways")


class ChauffeurService(IChauffeur):
    @classmethod
    async def run(cls, region_map: RegionMap, itineraries: list[Itinerary]):
        chauffeurs = []
        for itinerary in itineraries:
            queue_connector = region_map.connector(
                connector_config=region_map.config,
                config=itinerary.config,
            )
            await queue_connector.on_start()
            chauffeur = cls(queue_connector=queue_connector, itinerary=itinerary)
            chauffeurs.append(chauffeur._watch())
        await asyncio.gather(*chauffeurs)

    def __init__(self, queue_connector: AQueueConnector, itinerary: Itinerary):
        self._queue_connector = queue_connector
        self._itinerary = itinerary
        self._last_execution_time: float | None = None
        self._last_slow_log: float | None = None

    # Throttle the "handler slower than frequency" warning so a persistently slow
    # handler does not emit one log line per poll cycle.
    _SLOW_LOG_INTERVAL = 60.0

    def _log_slow_handler(self, delta: float) -> None:
        now = monotonic()
        if self._last_slow_log is not None and now - self._last_slow_log < (
            self._SLOW_LOG_INTERVAL
        ):
            return
        self._last_slow_log = now
        queue_config: GenericQueueConfig = self._itinerary.config
        logger.warning(
            "The queue handler for connector %s and queue %s "
            "are taken %s seconds and your frequency is %s",
            queue_config.connector_name,
            self._itinerary.queue_name,
            float(delta),
            queue_config.frequency,
        )

    async def _clock_handler(self):
        queue_config: GenericQueueConfig = self._itinerary.config
        await_time = queue_config.frequency
        if self._last_execution_time:
            delta = monotonic() - self._last_execution_time
            await_time = await_time - delta
            if await_time < 0.0:
                self._log_slow_handler(delta)
                await_time = 0.0
        else:
            await_time = 0.0
        await asyncio.sleep(await_time)
        self._last_execution_time = monotonic()

    async def _resolve_message(self, message: bytes):
        message_obj = Message.from_message(message=message)
        try:
            await self._itinerary.callback(message_obj)
        except ResendException as exception:
            queue_config: GenericQueueConfig = self._itinerary.config
            # WARNING, not ERROR: resending is the designed recovery path, not a failure.
            logger.warning(
                "Handler %s for connector %s and queue %s requested a resend."
                " The message will be resent %s. Reason %s",
                self._itinerary.callback.__name__,
                queue_config.connector_name,
                self._itinerary.queue_name,
                message_obj,
                exception,
            )
            if message_obj.rw_resend_times < queue_config.retries:
                await self._resend_message(message_obj)
        except Exception as exception:
            # Handler errors must not kill the watcher. Only Exception (not
            # BaseException) so asyncio.CancelledError propagates and cooperative
            # cancellation of the handler still works.
            queue_config = self._itinerary.config
            logger.error(
                "A error occurs on handler %s for the connector %s and queue %s. Error %s",
                self._itinerary.callback.__name__,
                queue_config.connector_name,
                self._itinerary.queue_name,
                exception,
            )

    async def _resend_message(self, message_obj: Message):
        _message = message_obj.raise_resend_counter().to_json()
        await self._queue_connector.send_messages(_message)

    async def _watch(self):
        while True:
            await self._clock_handler()
            messages: list[bytes] = await self._queue_connector.get_messages(
                max_chunk_size=self._itinerary.config.max_chunk_size
            )
            if self._itinerary.config.sequential is False:
                await asyncio.gather(
                    *[self._resolve_message(message) for message in messages]
                )
            else:
                for message in messages:
                    await self._resolve_message(message)
