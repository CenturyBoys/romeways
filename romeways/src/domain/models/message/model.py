import json
from dataclasses import dataclass
from json import JSONDecodeError
from typing import Self


@dataclass(slots=True)
class Message:
    """A message delivered to a queue handler.

    :ivar payload: Message body — the JSON ``payload`` field, or the raw decoded bytes
        when the message is not romeways JSON.
    :ivar rw_resend_times: How many times this message has been resent so far.
    """

    payload: str
    rw_resend_times: int

    @classmethod
    def from_message(cls, message: bytes) -> Self:
        resend_times = 0
        try:
            content = json.loads(message)
            resend_times = content["rw_resend_times"]
            payload = content["payload"]
            if isinstance(payload, dict):
                payload = json.dumps(payload)
        except (JSONDecodeError, KeyError, TypeError, UnicodeDecodeError):
            payload = message.decode(errors="replace")

        return cls(payload=payload, rw_resend_times=resend_times)

    def raise_resend_counter(self) -> Self:
        return type(self)(self.payload, self.rw_resend_times + 1)

    def to_json(self):
        return json.dumps(
            {
                "payload": self.payload,
                "rw_resend_times": self.rw_resend_times,
            }
        ).encode()

    def json(self):
        """Parse ``payload`` as JSON (convenience for handlers)."""
        return json.loads(self.payload)
