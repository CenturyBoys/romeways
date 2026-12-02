import asyncio
from datetime import datetime, timedelta
from unittest.mock import call, patch

import freezegun
import pytest

from romeways import GenericConnectorConfig, GenericQueueConfig
from romeways.src.domain.exceptions import ResendException
from romeways.src.domain.models.config.itinerary import Itinerary
from romeways.src.domain.models.config.map import RegionMap
from romeways.src.domain.models.message import Message
from romeways.src.service.chauffeur import ChauffeurService
from tests.mocs.stubs.queue_connector import StubQueueConnector


def get_chauffeur_service(callback, sequential=False) -> ChauffeurService:
    queue_config = GenericQueueConfig(
        connector_name="test_connector_name",
        frequency=1,
        max_chunk_size=1,
        sequential=sequential,
        retries=1,
    )

    chauffeur = ChauffeurService(
        queue_connector=StubQueueConnector(
            connector_config=GenericConnectorConfig(connector_name="tests"),
            config=queue_config,
        ),
        itinerary=Itinerary(
            queue_name="test_queue_name", config=queue_config, callback=callback
        ),
    )
    return chauffeur


@pytest.mark.asyncio
async def test_clock_handler():
    async def callback(message):
        pass

    with patch("asyncio.sleep", return_value=None) as patched_asyncio_sleep:
        with patch(
            "romeways.src.service.chauffeur.service.logger.warning",
            return_value=None,
        ) as patched_logging_warning:
            with freezegun.freeze_time("2012-01-14T00:00:00.000"):
                chauffeur_service = get_chauffeur_service(callback)
                await chauffeur_service._clock_handler()
            with freezegun.freeze_time("2012-01-14T00:00:01.000"):
                await chauffeur_service._clock_handler()
            with freezegun.freeze_time("2012-01-14T00:00:01.500"):
                await chauffeur_service._clock_handler()
            with freezegun.freeze_time("2012-01-14T00:00:03.000"):
                await chauffeur_service._clock_handler()
    patched_asyncio_sleep.assert_has_calls([call(0), call(0), call(0.5), call(0)])
    patched_logging_warning.assert_called_once()


@pytest.mark.asyncio
async def test_resolve_message_exception():
    async def callback(message):
        raise Exception("resend_error")

    chauffeur_service = get_chauffeur_service(callback)

    with patch(
        "romeways.src.service.chauffeur.service.logger.error",
        return_value=None,
    ) as patched_logging_error:
        await chauffeur_service._resolve_message(message=b"10")

    patched_logging_error.assert_called_once()


@pytest.mark.asyncio
async def test_resolve_message_propagates_cancelled_error():
    async def callback(message):
        raise asyncio.CancelledError

    chauffeur_service = get_chauffeur_service(callback)

    # CancelledError must NOT be swallowed by the broad handler, otherwise
    # cooperative cancellation of a running handler would break.
    with pytest.raises(asyncio.CancelledError):
        await chauffeur_service._resolve_message(message=b"10")


@pytest.mark.asyncio
async def test_resolve_message_resend_exception():
    async def callback(message):
        raise ResendException("resend_error")

    chauffeur_service = get_chauffeur_service(callback)

    with patch(
        "romeways.src.service.chauffeur.service.logger.warning",
        return_value=None,
    ) as patched_logging_warning:
        with patch.object(
            ChauffeurService, "_resend_message", return_value=None
        ) as patched_resend_message:
            await chauffeur_service._resolve_message(message=b"10")

    patched_logging_warning.assert_called_once()
    patched_resend_message.assert_called_with(Message(payload="10", rw_resend_times=0))


@pytest.mark.asyncio
async def test_resend_message():
    async def callback(message):
        raise ResendException("resend_error")

    chauffeur_service = get_chauffeur_service(callback)
    with patch.object(
        StubQueueConnector, "send_messages", return_value=None
    ) as patched_send_messages:
        await chauffeur_service._resend_message(
            Message(payload="10", rw_resend_times=0)
        )

    patched_send_messages.assert_called_with(b'{"payload": "10", "rw_resend_times": 1}')


@pytest.mark.asyncio
async def test_watch_sequential_false():
    message_call_sequence = []
    datetime_call_sequence = []

    async def callback(message):
        await asyncio.sleep(1)
        message_call_sequence.append(message)
        datetime_call_sequence.append(datetime.now())

    messages_bytes_a = b"10"
    messages_bytes_b = b"20"
    chauffeur_service = get_chauffeur_service(callback)
    with patch.object(
        StubQueueConnector,
        "get_messages",
        return_value=[messages_bytes_a, messages_bytes_b],
    ):
        task = asyncio.create_task(chauffeur_service._watch())
        await asyncio.sleep(1.1)
        task.cancel()

    message_a = message_call_sequence[0]
    message_b = message_call_sequence[1]
    assert message_a.payload == messages_bytes_a.decode()
    assert message_b.payload == messages_bytes_b.decode()

    datetime_a = datetime_call_sequence[0]
    datetime_a = datetime_a.replace(microsecond=0)
    datetime_b = datetime_call_sequence[1]
    datetime_b = datetime_b.replace(microsecond=0)

    assert datetime_b == datetime_a


@pytest.mark.asyncio
async def test_watch_sequential_true():
    message_call_sequence = []
    datetime_call_sequence = []

    async def callback(message):
        await asyncio.sleep(1)
        message_call_sequence.append(message)
        datetime_call_sequence.append(datetime.now())

    messages_bytes_a = b"10"
    messages_bytes_b = b"20"
    chauffeur_service = get_chauffeur_service(callback, True)
    with patch.object(
        StubQueueConnector,
        "get_messages",
        return_value=[messages_bytes_a, messages_bytes_b],
    ):
        task = asyncio.create_task(chauffeur_service._watch())
        await asyncio.sleep(2.1)
        task.cancel()

    message_a = message_call_sequence[0]
    message_b = message_call_sequence[1]
    assert message_a.payload == messages_bytes_a.decode()
    assert message_b.payload == messages_bytes_b.decode()

    datetime_a = datetime_call_sequence[0]
    datetime_a = datetime_a.replace(microsecond=0) + timedelta(seconds=1)
    datetime_b = datetime_call_sequence[1]
    datetime_b = datetime_b.replace(microsecond=0)

    assert datetime_b == datetime_a


@pytest.mark.asyncio
async def test_run():
    async def callback(message):
        pass

    itinerary = Itinerary(
        queue_name="test_queue_name",
        config=GenericQueueConfig(
            connector_name="test_connector_name",
            frequency=1,
            max_chunk_size=1,
            sequential=False,
            retries=1,
        ),
        callback=callback,
    )

    region_map = RegionMap(
        spawn_process=False,
        config=GenericConnectorConfig(
            connector_name="test_connector_name",
        ),
        connector=StubQueueConnector,
    )

    with patch.object(ChauffeurService, "_watch", return_value=None) as path_watch:
        task = asyncio.create_task(
            ChauffeurService.run(
                region_map=region_map, itineraries=[itinerary, itinerary]
            )
        )
        await asyncio.sleep(1)
        task.cancel()

    assert path_watch.await_count == 2
