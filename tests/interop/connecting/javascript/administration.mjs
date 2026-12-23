import { ServiceBusAdministrationClient } from "@azure/service-bus";

const connectionString = "Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

const administration = new ServiceBusAdministrationClient(connectionString);
const queue = await administration.createQueue("orders");
console.log(`Created: ${queue.name}`);
