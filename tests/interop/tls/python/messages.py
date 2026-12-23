"""Sends, receives and completes a message over AMQP with TLS."""

import os

from azure.servicebus import ServiceBusClient, ServiceBusMessage

QUEUE = "queue.1"

# The client drops the port of the connection string and uses 5671.
with ServiceBusClient.from_connection_string(
    os.environ["SERVICEBUS_CONNECTION_STRING"], connection_verify="/tls/certificate.pem", retry_total=0
) as client:
    with client.get_queue_sender(QUEUE) as sender:
        sender.send_messages(ServiceBusMessage("python"))
    with client.get_queue_receiver(QUEUE) as receiver:
        [message] = receiver.receive_messages(max_message_count=1, max_wait_time=300)
        assert b"".join(message.body) == b"python"
        receiver.complete_message(message)
        assert not receiver.peek_messages(sequence_number=1)
print("passed: amqp")
