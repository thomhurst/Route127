import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import com.azure.messaging.servicebus.ServiceBusMessage;
import java.time.Duration;

public class Client {
    public static void main(String[] args) {
        // Clients of one builder share a connection.
        var builder = new ServiceBusClientBuilder().connectionString(System.getenv("SERVICEBUS_CONNECTION_STRING"));
        var sender = builder.sender().queueName("queue.1").buildClient();
        var receiver = builder.receiver().queueName("queue.1").disableAutoComplete().buildClient();
        var message = new ServiceBusMessage("hello").setMessageId("1");
        message.getApplicationProperties().put("number", 1);
        sender.sendMessage(message);
        for (var received : receiver.receiveMessages(1, Duration.ofSeconds(10))) {
            receiver.complete(received);
        }
        sender.close();
        receiver.close();
        System.exit(0);
    }
}
