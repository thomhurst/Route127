package route127;

import com.azure.core.amqp.AmqpRetryOptions;
import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import com.azure.messaging.servicebus.ServiceBusMessage;
import java.time.Duration;

/** Sends, receives and completes a message over AMQP with TLS. */
public final class Messages {
    private static final String QUEUE = "queue.1";
    // Only ends a run that hangs.
    private static final Duration WAIT = Duration.ofMinutes(5);

    private Messages() {
    }

    public static void main(String[] args) {
        ServiceBusClientBuilder builder = new ServiceBusClientBuilder()
            .connectionString(System.getenv("SERVICEBUS_CONNECTION_STRING"))
            .retryOptions(new AmqpRetryOptions().setTryTimeout(WAIT).setMaxRetries(0));

        try (var sender = builder.sender().queueName(QUEUE).buildClient();
            var receiver = builder.receiver().queueName(QUEUE).disableAutoComplete().buildClient()) {
            sender.sendMessage(new ServiceBusMessage("java"));
            var message = receiver.receiveMessages(1, WAIT).stream().findFirst()
                .orElseThrow(() -> new AssertionError("no message arrived"));
            check(message.getBody().toString().equals("java"), "the body is " + message.getBody());
            receiver.complete(message);
            check(receiver.peekMessage(1) == null, "the queue is not empty");
        }

        System.out.println("passed: amqp");
        // The SDK can keep threads that would delay the exit.
        System.exit(0);
    }

    private static void check(boolean condition, String problem) {
        if (!condition) {
            throw new AssertionError(problem);
        }
    }
}
