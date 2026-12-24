from azure.servicebus import ServiceBusClient, ServiceBusMessage
# docs:start
from azure.servicebus import TransportType
# docs:end

CONNECTION_STRING = "Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"

# docs:start
with ServiceBusClient.from_connection_string(
    CONNECTION_STRING,
    transport_type=TransportType.AmqpOverWebsocket,
    custom_endpoint_address="sb://localhost:5672",
) as client:
    # docs:end
    with client.get_queue_sender("queue.1") as sender:
        sender.send_messages(ServiceBusMessage("Hello from Python"))

    with client.get_queue_receiver("queue.1") as receiver:
        for message in receiver.receive_messages(max_message_count=1, max_wait_time=300):
            print(f"Received: {message}")
            receiver.complete_message(message)
