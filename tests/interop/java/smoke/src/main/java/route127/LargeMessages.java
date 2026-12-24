package route127;

import com.azure.core.amqp.AmqpRetryOptions;
import com.azure.core.util.BinaryData;
import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import com.azure.messaging.servicebus.ServiceBusMessage;
import com.azure.messaging.servicebus.ServiceBusReceivedMessage;
import com.azure.messaging.servicebus.ServiceBusReceiverClient;
import com.azure.messaging.servicebus.models.ServiceBusReceiveMode;
import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;

/**
 * Sends and receives messages of 100 MB with the published SDK, and throws when a result is wrong. The server needs
 * ROUTE127_TIER=Premium.
 * Arguments: SDK version, connection string. The queues of LargeMessages.json must be empty.
 */
public final class LargeMessages {
    /** Only ends a run that hangs. Shorter than the limit in run-version.sh, so that the test can say what did not happen. */
    private static final Duration WAIT = Duration.ofMinutes(5);
    private static final String LARGE_QUEUE = "large";
    private static final String SMALL_QUEUE = "small";

    /**
     * Below the limit of 102,400 KB, because the SDK reserves 1 KB of each 64 KB for itself. It reports success for a message in that
     * part of the limit, but never sends it:
     * https://github.com/Azure/azure-sdk-for-java/blob/azure-messaging-servicebus_7.17.8/sdk/servicebus/azure-messaging-servicebus/src/main/java/com/azure/messaging/servicebus/ServiceBusSenderAsyncClient.java
     */
    private static final int BODY_LENGTH = 100_000_000;
    private static final int SMALL_MESSAGES = 10;

    public static void main(String[] args) {
        String version = args[0];
        String connectionString = args[1];
        // Without this flag the client could reach a real namespace. This project never does that.
        if (!connectionString.contains(";UseDevelopmentEmulator=true")) {
            throw new IllegalArgumentException("The connection string must contain UseDevelopmentEmulator=true.");
        }

        byte[] body = createBody();
        peekLock(client(connectionString), body);
        receiveAndDelete(client(connectionString), body);
        smallMessagesOnTheSameConnection(client(connectionString), body);

        System.out.println("The Java test of large messages passed with SDK " + version + ".");
        // The SDK can keep threads that would delay the exit.
        System.exit(0);
    }

    private static ServiceBusClientBuilder client(String connectionString) {
        return new ServiceBusClientBuilder()
            .connectionString(connectionString)
            .retryOptions(new AmqpRetryOptions().setTryTimeout(WAIT).setMaxRetries(0));
    }

    private static void peekLock(ServiceBusClientBuilder builder, byte[] body) {
        try (var sender = builder.sender().queueName(LARGE_QUEUE).buildClient();
            var receiver = builder.receiver().queueName(LARGE_QUEUE).disableAutoComplete().buildClient()) {

            sender.sendMessage(new ServiceBusMessage(BinaryData.fromBytes(body)));
            ServiceBusReceivedMessage message = receive(receiver);
            checkBody("message of 100 MB with peek-lock", body, message);
            receiver.complete(message);
            check("queue is empty after the completion", receiver.peekMessage(1) == null);
        }
    }

    private static void receiveAndDelete(ServiceBusClientBuilder builder, byte[] body) {
        try (var sender = builder.sender().queueName(LARGE_QUEUE).buildClient();
            var receiver = builder.receiver().queueName(LARGE_QUEUE).receiveMode(ServiceBusReceiveMode.RECEIVE_AND_DELETE).buildClient()) {

            sender.sendMessage(new ServiceBusMessage(BinaryData.fromBytes(body)));
            checkBody("message of 100 MB with receive-and-delete", body, receive(receiver));
            check("queue is empty after the delivery", receiver.peekMessage(1) == null);
        }
    }

    /** One builder has one connection for all its clients. */
    private static void smallMessagesOnTheSameConnection(ServiceBusClientBuilder builder, byte[] body) {
        try (var sender = builder.sender().queueName(LARGE_QUEUE).buildClient();
            var smallSender = builder.sender().queueName(SMALL_QUEUE).buildClient();
            var receiver = builder.receiver().queueName(LARGE_QUEUE).disableAutoComplete().buildClient();
            var smallReceiver = builder.receiver().queueName(SMALL_QUEUE).disableAutoComplete().buildClient()) {

            sender.sendMessage(new ServiceBusMessage(BinaryData.fromBytes(body)));
            CompletableFuture<ServiceBusReceivedMessage> receiving = CompletableFuture.supplyAsync(() -> receive(receiver));
            int count = 0;
            for (; count < SMALL_MESSAGES || !receiving.isDone(); count++) {
                String expected = "small " + count;
                smallSender.sendMessage(new ServiceBusMessage(expected));
                ServiceBusReceivedMessage small = receive(smallReceiver);
                if (!expected.equals(small.getBody().toString())) {
                    throw new IllegalStateException("The small message is " + small.getBody() + " instead of " + expected + ".");
                }
                smallReceiver.complete(small);
            }

            ServiceBusReceivedMessage message = receiving.join();
            checkBody("message of 100 MB beside " + count + " small ones on the same connection", body, message);
            receiver.complete(message);
        }
    }

    private static ServiceBusReceivedMessage receive(ServiceBusReceiverClient receiver) {
        return receiver.receiveMessages(1, WAIT).stream().findFirst()
            .orElseThrow(() -> new IllegalStateException("No message arrived from " + receiver.getEntityPath() + "."));
    }

    /** The length of the pattern is a prime number, so a part that is lost, repeated or moved changes the bytes. */
    private static byte[] createBody() {
        byte[] body = new byte[BODY_LENGTH];
        for (int i = 0; i < body.length; i++) {
            body[i] = (byte) (i % 251);
        }
        return body;
    }

    private static void checkBody(String name, byte[] expected, ServiceBusReceivedMessage message) {
        check(name, Arrays.equals(expected, message.getBody().toBytes()));
    }

    private static void check(String name, boolean passed) {
        if (!passed) {
            throw new IllegalStateException("Wrong: " + name + ".");
        }
        System.out.println("passed: " + name);
    }
}
