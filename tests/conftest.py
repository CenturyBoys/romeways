import pytest

from romeways.src.service.guide.service import guide_service_singleton_ref


@pytest.fixture(autouse=True)
def _reset_guide_singleton():
    """Isolate tests: drop the GuideService singleton before and after each test."""
    guide_service_singleton_ref.clean_references()
    yield
    guide_service_singleton_ref.clean_references()
