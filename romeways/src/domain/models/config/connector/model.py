from dataclasses import dataclass


@dataclass(slots=True, frozen=True, kw_only=True)
class GenericConnectorConfig:
    """
    connector_name: str Connector name. Defaults to "" so the high-level ``Broker``
    can inject a generated name; pass it explicitly when using the low-level API.
    """

    connector_name: str = ""
