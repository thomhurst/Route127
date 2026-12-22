"""Creates clients for the server under test."""

import os
from importlib.metadata import version

from azure.servicebus import ServiceBusClient, TransportType, parse_connection_string

SDK_VERSION = version("azure-servicebus")


def entity_name(scenario: int) -> str:
    """Return the name of the entity in Config.json that belongs to a scenario and this SDK version."""
    return f"python-{SDK_VERSION}-scenario-{scenario}"


def create_client(*, websockets: bool = False) -> ServiceBusClient:
    connection_string = os.environ["SERVICEBUS_CONNECTION_STRING"]
    if not websockets:
        return ServiceBusClient.from_connection_string(connection_string)

    # The WebSocket transport drops the port of the connection string and uses port 80. A custom endpoint keeps it.
    # https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/azure/servicebus/_common/_configuration.py#L64-L75
    # It also appends a path, so the address must not end with a slash.
    return ServiceBusClient.from_connection_string(
        connection_string,
        transport_type=TransportType.AmqpOverWebsocket,
        custom_endpoint_address=parse_connection_string(connection_string).endpoint.rstrip("/"),
    )
