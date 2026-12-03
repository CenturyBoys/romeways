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
    """Register an async handler as the consumer for ``queue_name``.

    Use as a decorator on a coroutine function. The handler is invoked with a
    :class:`~romeways.Message` for each message read from the queue bound to
    ``config.connector_name``.

    :param queue_name: Logical name of the queue this handler consumes.
    :param config: A :class:`~romeways.GenericQueueConfig` (or subclass) describing
        polling frequency, chunk size, sequential/concurrent dispatch and retries.
    :raises TypeError: if ``config`` is not a ``GenericQueueConfig`` or the decorated
        target is not a coroutine function.
    :returns: The original function, unchanged.
    """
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
    spawn_process: bool = False,
    *,
    spawn: str | None = None,
):
    """Register a connector class for a ``connector_name``.

    All queues registered with the same ``config.connector_name`` are served by this
    connector. The connector is started when :func:`start` is called.

    :param connector: A concrete :class:`~romeways.AQueueConnector` subclass.
    :param config: A :class:`~romeways.GenericConnectorConfig` (or subclass) carrying the
        settings the connector needs to reach the queue.
    :param spawn_process: Back-compat flag: ``True`` runs the connector in a separate
        process, ``False`` as an asyncio task. Ignored when ``spawn`` is given.
    :param spawn: Execution mode — ``"async"`` (asyncio task), ``"thread"`` (a real OS
        thread with its own event loop, for true parallelism under free-threading) or
        ``"process"``. Overrides ``spawn_process``.
    :raises TypeError: if ``config`` is not a ``GenericConnectorConfig`` or ``connector``
        is not an ``AQueueConnector`` subclass.
    :raises ValueError: if ``spawn`` is not one of ``"async"``/``"thread"``/``"process"``.
    """
    if not isinstance(config, GenericConnectorConfig):
        raise TypeError(
            "The config attribute is not a subclass of GenericConnectorConfig"
        )

    if not issubclass(connector, AQueueConnector):
        raise TypeError("The connector attribute is not a subclass of AQueueConnector")

    if spawn is not None and spawn not in ("async", "thread", "process"):
        raise ValueError('spawn must be one of "async", "thread" or "process"')

    GuideService().register_connector(
        connector=connector, config=config, spawn_process=spawn_process, spawn=spawn
    )


async def start():
    """Start every registered connector and run until cancelled.

    Spawns all registered connectors (as processes or tasks) and then idles. On
    :class:`asyncio.CancelledError` it stops the connectors cleanly and re-raises;
    any other failure is logged via ``logger.exception`` and re-raised so a supervising
    task can surface the crash. Call ``connector_register`` / ``queue_consumer`` before
    awaiting this.
    """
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
