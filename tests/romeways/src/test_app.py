import pytest

from romeways import App, GenericConnectorConfig, GenericQueueConfig, Message
from romeways.src.service.guide import GuideService
from romeways.src.service.guide.service import guide_service_singleton_ref
from tests.mocs.stubs.queue_connector import StubQueueConnector


def test_broker_injects_connector_name_into_both_configs():
    guide_service_singleton_ref.clean_references()
    app = App()
    broker = app.broker(
        StubQueueConnector, GenericConnectorConfig(), spawn_process=False
    )

    async def handler(message):
        pass

    broker.consumer("q.test", GenericQueueConfig())(handler)

    guide = GuideService()
    name = broker.name
    assert name in guide._region_maps
    assert guide._region_maps[name].config.connector_name == name
    assert name in guide._itineraries
    itinerary = guide._itineraries[name][0]
    assert itinerary.config.connector_name == name
    assert itinerary.queue_name == "q.test"


def test_broker_generates_unique_names():
    guide_service_singleton_ref.clean_references()
    app = App()
    a = app.broker(StubQueueConnector)
    b = app.broker(StubQueueConnector)
    assert a.name != b.name


def test_broker_consumer_rejects_bad_config_type():
    app = App()
    broker = app.broker(StubQueueConnector)
    with pytest.raises(TypeError):
        broker.consumer("q", object())


def test_broker_rejects_bad_connector_config_type():
    app = App()
    with pytest.raises(TypeError):
        app.broker(StubQueueConnector, object())


def test_message_json():
    assert Message(payload='{"a": 1}', rw_resend_times=0).json() == {"a": 1}
