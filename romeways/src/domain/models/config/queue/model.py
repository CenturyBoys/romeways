from dataclasses import dataclass


@dataclass(slots=True, frozen=True, kw_only=True)
class GenericQueueConfig:
    """
    connector_name: str For what connector this queue must be delivered (the Broker
        injects a generated name; pass explicitly when using the low-level API)
    frequency: float Time in seconds for retrieve messages from queue
    max_chunk_size: int Max quantity for messages that one retrieve will get
    sequential: bool If the handler call must be sequential or in asyncio.gather
    retries: int Max resend attempts for a message (resent while rw_resend_times < retries)

    All fields are keyword-only (``kw_only=True``) with sensible defaults, so the
    minimal config is just the backend-specific field(s), and connector-specific
    subclasses can add required fields without dataclass field-ordering errors.
    """

    connector_name: str = ""
    frequency: float = 1.0
    max_chunk_size: int = 100
    sequential: bool = False
    retries: int = 3
