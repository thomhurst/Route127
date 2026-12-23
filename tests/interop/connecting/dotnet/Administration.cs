using Azure.Messaging.ServiceBus.Administration;

const string ConnectionString = "Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

var administration = new ServiceBusAdministrationClient(ConnectionString);
QueueProperties queue = await administration.CreateQueueAsync("orders");
Console.WriteLine($"Created: {queue.Name}");
