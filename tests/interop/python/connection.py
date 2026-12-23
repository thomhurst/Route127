"""Creates clients for the server under test."""

import os
from importlib.metadata import version

from azure.servicebus import ServiceBusClient, TransportType, parse_connection_string
from azure.servicebus.management import ServiceBusAdministrationClient

SDK_VERSION = version("azure-servicebus")

# The version whose entities the tests use. It differs from SDK_VERSION only when the latest release is tested.
ENTITY_VERSION = os.environ.get("ENTITY_VERSION", SDK_VERSION)

# Up to 7.14.3, a message that was received by its sequence number has no lock token, so the client cannot settle it.
# https://github.com/Azure/azure-sdk-for-python/issues/42454
CAN_SETTLE_DEFERRED = SDK_VERSION != "7.14.3"


def entity_name(scenario: int, suffix: str = "") -> str:
    """Return the name of an entity in Config.json that belongs to a scenario and this SDK version."""
    return f"python-{ENTITY_VERSION}-scenario-{scenario}{suffix}"


def create_client(*, websockets: bool = False, retry_total: int = 0) -> ServiceBusClient:
    """Create a client. It does not retry unless a test asks for it, because a retry can hide an error of the server."""
    connection_string = os.environ["SERVICEBUS_CONNECTION_STRING"]
    if not websockets:
        return ServiceBusClient.from_connection_string(connection_string, retry_total=retry_total)

    # The WebSocket transport drops the port of the connection string and uses port 80. A custom endpoint keeps it.
    # https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/azure/servicebus/_common/_configuration.py#L64-L75
    # It also appends a path, so the address must not end with a slash.
    return ServiceBusClient.from_connection_string(
        connection_string,
        transport_type=TransportType.AmqpOverWebsocket,
        custom_endpoint_address=parse_connection_string(connection_string).endpoint.rstrip("/"),
        retry_total=retry_total,
    )


def create_administration_client() -> ServiceBusAdministrationClient:
    connection_string = os.environ["SERVICEBUS_CONNECTION_STRING"]
    client = ServiceBusAdministrationClient.from_connection_string(connection_string, retry_total=0)
    # The client always uses HTTPS. Microsoft's sample for its emulator replaces the address in the same way.
    # https://github.com/Azure/azure-service-bus-emulator-installer/blob/c2791685c540ac74a06416fa1280db2872f6ba17/Sample-Code-Snippets/Python/azure-service-bus-emulator-console-sample/sample-send-receive.py
    # The attributes are private. If a new release renames them, scenarios 14 and 19 fail here, not in the server.
    # Route127 serves the management API on the AMQP port too, so the connection string needs no other port.
    host = parse_connection_string(connection_string).fully_qualified_namespace
    client._impl._client._base_url = f"http://{host}"
    return client
