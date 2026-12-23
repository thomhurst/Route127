import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import com.azure.messaging.servicebus.ServiceBusMessage;
import java.time.Duration;

public final class Messages {
    private static final String CONNECTION_STRING =
        "Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    public static void main(String[] args) {
        var builder = new ServiceBusClientBuilder().connectionString(CONNECTION_STRING);

        try (var sender = builder.sender().queueName("queue.1").buildClient();
            var receiver = builder.receiver().queueName("queue.1").disableAutoComplete().buildClient()) {
            sender.sendMessage(new ServiceBusMessage("Hello from Java"));

            for (var message : receiver.receiveMessages(1, Duration.ofSeconds(30))) {
                System.out.println("Received: " + message.getBody());
                receiver.complete(message);
            }
        }
    }
}
