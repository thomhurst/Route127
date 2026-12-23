"""Creates, reads and deletes a queue over HTTPS."""

import os

from azure.core.exceptions import ResourceNotFoundError
from azure.servicebus.management import ServiceBusAdministrationClient

with ServiceBusAdministrationClient.from_connection_string(os.environ["SERVICEBUS_CONNECTION_STRING"]) as client:
    client.create_queue("tls-python", max_delivery_count=7)
    assert client.get_queue("tls-python").max_delivery_count == 7
    client.delete_queue("tls-python")
    try:
        client.get_queue("tls-python")
    except ResourceNotFoundError:
        print("passed: administration")
    else:
        raise AssertionError("the queue still exists")
