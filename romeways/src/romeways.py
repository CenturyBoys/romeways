import asyncio
import inspect
import logging
from collections.abc import Callable

from .core.abstract.infrastructure.queue_connector import AQueueConnector
from .domain.models.config.connector import GenericConnectorConfig
from .domain.models.config.queue import GenericQueueConfig
from .service.guide import GuideService

logger = logging.getLogger("romeways")


def queue_consumer(queue_name: str, config: GenericQueueConfig):
    if not isinstance(config, GenericQueueConfig):
        raise TypeError("The config attribute is not a subclass of GenericQueueConfig")

    def request_guide(func: Callable):
        if not inspect.iscoroutinefunction(func):
            raise TypeError("The callback is not a coroutine function")
        GuideService().register_route(queue_name, config, func)
        return func

    return request_guide


def connector_register(
    connector: type[AQueueConnector],
    config: GenericConnectorConfig,
    spawn_process: bool,
):
    if not isinstance(config, GenericConnectorConfig):
        raise TypeError(
            "The config attribute is not a subclass of GenericConnectorConfig"
        )

    if not issubclass(connector, AQueueConnector):
        raise TypeError("The connector attribute is not a subclass of AQueueConnector")

    GuideService().register_connector(
        connector=connector, config=config, spawn_process=spawn_process
    )


async def start():
    try:
        await GuideService().start()
        # Idle keep-alive: the guide runs the consumers as background tasks; this task just
        # stays alive until cancelled. Not a condition poll, so ASYNC110 does not apply.
        while True:  # noqa: ASYNC110
            await asyncio.sleep(10)
    except asyncio.CancelledError:
        GuideService().end()
        raise
    except BaseException:  # pylint: disable=W0718
        logger.exception("romeways queue watcher crashed")
        GuideService().end()
        raise
