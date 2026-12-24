import os

from azure.servicebus import ServiceBusClient, ServiceBusMessage

with ServiceBusClient.from_connection_string(os.environ["SERVICEBUS_CONNECTION_STRING"]) as client:
    with client.get_queue_sender("queue.1") as sender:
        sender.send_messages(ServiceBusMessage("hello", message_id="1", application_properties={"number": 1}))
    with client.get_queue_receiver("queue.1") as receiver:
        [message] = receiver.receive_messages(max_message_count=1, max_wait_time=300)
        receiver.complete_message(message)
