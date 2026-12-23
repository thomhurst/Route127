from azure.servicebus.management import ServiceBusAdministrationClient

CONNECTION_STRING = "Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"

with ServiceBusAdministrationClient.from_connection_string(CONNECTION_STRING) as administration:
    # The client always uses HTTPS, and has no public setting for it.
    administration._impl._client._base_url = "http://localhost:5672"

    queue = administration.create_queue("orders")
    print(f"Created: {queue.name}")
