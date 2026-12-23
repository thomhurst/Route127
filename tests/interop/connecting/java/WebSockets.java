import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import com.azure.messaging.servicebus.ServiceBusMessage;
import java.time.Duration;
// docs:start
import com.azure.core.amqp.AmqpTransportType;
// docs:end

public final class WebSockets {
    // docs:start
    private static final String CONNECTION_STRING =
        "Endpoint=sb://localhost:5671;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
    // docs:end

    public static void main(String[] args) {
        // docs:start
        var builder = new ServiceBusClientBuilder()
            .connectionString(CONNECTION_STRING)
            .transportType(AmqpTransportType.AMQP_WEB_SOCKETS);
        // docs:end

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
