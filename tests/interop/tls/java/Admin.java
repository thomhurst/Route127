package route127;

import com.azure.messaging.servicebus.administration.ServiceBusAdministrationClient;
import com.azure.messaging.servicebus.administration.ServiceBusAdministrationClientBuilder;
import com.azure.messaging.servicebus.administration.models.CreateQueueOptions;

/** Creates, reads and deletes a queue over HTTPS. */
public final class Admin {
    private static final String NAME = "tls-java";

    private Admin() {
    }

    public static void main(String[] args) {
        ServiceBusAdministrationClient client = new ServiceBusAdministrationClientBuilder()
            .connectionString(System.getenv("SERVICEBUS_CONNECTION_STRING"))
            .buildClient();

        client.createQueue(NAME, new CreateQueueOptions().setMaxDeliveryCount(7));
        check(client.getQueue(NAME).getMaxDeliveryCount() == 7, "the queue is not as created");
        client.deleteQueue(NAME);
        check(!client.getQueueExists(NAME), "the queue still exists");

        System.out.println("passed: administration");
        // Threads of the HTTP client would keep the process alive for a while.
        System.exit(0);
    }

    private static void check(boolean condition, String problem) {
        if (!condition) {
            throw new AssertionError(problem);
        }
    }
}
