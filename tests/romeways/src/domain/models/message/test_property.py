"""Property-based tests (Hypothesis) for the Message parser/serializer."""

from hypothesis import given
from hypothesis import strategies as st

from romeways import Message

# Valid-UTF-8 text excluding lone surrogates (not representable in JSON / UTF-8).
_safe_text = st.text(st.characters(exclude_categories=["Cs"]))


@given(payload=_safe_text, resend=st.integers(min_value=0, max_value=1000))
def test_message_json_roundtrip(payload, resend):
    """Any Message survives to_json() -> from_message() unchanged."""
    msg = Message(payload=payload, rw_resend_times=resend)
    assert Message.from_message(msg.to_json()) == msg


@given(payload=_safe_text, resend=st.integers(min_value=0, max_value=1000))
def test_raise_resend_counter_increments_only(payload, resend):
    """raise_resend_counter bumps the counter by one and keeps the payload."""
    bumped = Message(payload=payload, rw_resend_times=resend).raise_resend_counter()
    assert bumped.payload == payload
    assert bumped.rw_resend_times == resend + 1


@given(raw=_safe_text.map(str.encode))
def test_from_message_never_raises_on_valid_utf8(raw):
    """Parsing any valid-UTF-8 input yields a Message without raising."""
    msg = Message.from_message(raw)
    assert isinstance(msg, Message)
    assert isinstance(msg.rw_resend_times, int)
