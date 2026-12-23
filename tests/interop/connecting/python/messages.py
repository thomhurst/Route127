from azure.servicebus import ServiceBusClient, ServiceBusMessage

CONNECTION_STRING = "Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"

with ServiceBusClient.from_connection_string(CONNECTION_STRING) as client:
    with client.get_queue_sender("queue.1") as sender:
        sender.send_messages(ServiceBusMessage("Hello from Python"))

    with client.get_queue_receiver("queue.1") as receiver:
        for message in receiver.receive_messages(max_message_count=1, max_wait_time=300):
            print(f"Received: {message}")
            receiver.complete_message(message)
