package route127;

import com.azure.core.amqp.AmqpRetryOptions;
import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import com.azure.messaging.servicebus.ServiceBusMessage;
import com.azure.messaging.servicebus.ServiceBusReceivedMessage;
import com.azure.messaging.servicebus.ServiceBusReceiverClient;
import com.azure.messaging.servicebus.models.AbandonOptions;
import com.azure.messaging.servicebus.models.DeadLetterOptions;
import com.azure.messaging.servicebus.models.SubQueue;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Map;
import java.util.Objects;

/**
 * Sends one message at a time and in a batch, peeks, receives, completes, abandons and dead-letters messages, and renews a lock.
 * Throws when a result is wrong.
 * Arguments: connection string, queue name. The queue must be empty.
 */
public final class Smoke {
    private static final Duration WAIT = Duration.ofSeconds(20);
    private static final Duration SHORT_WAIT = Duration.ofSeconds(2);

    public static void main(String[] args) {
        String connectionString = args[0];
        String queue = args[1];
        // Without this flag the client uses TLS and could reach a real namespace. This project never does that.
        if (!connectionString.contains(";UseDevelopmentEmulator=true")) {
            throw new IllegalArgumentException("The connection string must contain UseDevelopmentEmulator=true.");
        }

        ServiceBusClientBuilder builder = new ServiceBusClientBuilder()
            .connectionString(connectionString)
            .retryOptions(new AmqpRetryOptions().setTryTimeout(WAIT).setMaxRetries(0));

        try (var sender = builder.sender().queueName(queue).buildClient();
            var receiver = builder.receiver().queueName(queue).disableAutoComplete().buildClient();
            var deadLetterReceiver = builder.receiver().queueName(queue).subQueue(SubQueue.DEAD_LETTER_QUEUE)
                .disableAutoComplete().buildClient()) {

            check("message in an empty queue", null, receiver.peekMessage());
            sender.sendMessage(new ServiceBusMessage("complete").setMessageId("1"));
            ServiceBusReceivedMessage peeked = receiver.peekMessage(1);
            check("peeked message id", "1", peeked.getMessageId());
            check("peeked body", "complete", peeked.getBody().toString());
            check("lock of a peeked message", null, peeked.getLockToken());

            ServiceBusReceivedMessage message = receive(receiver, "1", "complete", 0);
            check("sequence number", 1L, message.getSequenceNumber());
            check("peeked messages while one is locked", 1L, receiver.peekMessages(10, 1).stream().count());
            OffsetDateTime lockedUntil = message.getLockedUntil();
            check("renewed lock ends later", true, receiver.renewMessageLock(message).isAfter(lockedUntil));
            receiver.complete(message);
            check("message after its completion", null, receiver.peekMessage(1));

            sender.sendMessage(new ServiceBusMessage("abandon").setMessageId("2"));
            receiver.abandon(receive(receiver, "2", "abandon", 0), new AbandonOptions().setPropertiesToModify(Map.of("changed", 5)));
            message = receive(receiver, "2", "abandon", 1);
            check("changed property", 5, message.getApplicationProperties().get("changed"));
            receiver.complete(message);

            sender.sendMessage(new ServiceBusMessage("dead-letter").setMessageId("3"));
            receiver.deadLetter(receive(receiver, "3", "dead-letter", 0),
                new DeadLetterOptions().setDeadLetterReason("reason").setDeadLetterErrorDescription("description"));
            message = receive(deadLetterReceiver, "3", "dead-letter", 0);
            check("dead-letter reason", "reason", message.getDeadLetterReason());
            check("dead-letter description", "description", message.getDeadLetterErrorDescription());
            deadLetterReceiver.complete(message);

            var batch = sender.createMessageBatch();
            check("batch size limit", 262144, batch.getMaxSizeInBytes());
            for (int i = 4; i <= 6; i++) {
                check("added to the batch", true, batch.tryAddMessage(new ServiceBusMessage("batch " + i).setMessageId("" + i)));
            }
            sender.sendMessages(batch);
            for (int i = 4; i <= 6; i++) {
                receiver.complete(receive(receiver, "" + i, "batch " + i, 0));
            }

            check("messages left", 0L, receiver.receiveMessages(1, SHORT_WAIT).stream().count());
            check("dead-lettered messages left", 0L, deadLetterReceiver.receiveMessages(1, SHORT_WAIT).stream().count());
        }

        System.out.println("The Java smoke test passed.");
        // The SDK can keep threads that would delay the exit.
        System.exit(0);
    }

    private static ServiceBusReceivedMessage receive(ServiceBusReceiverClient receiver, String id, String body, long deliveryCount) {
        ServiceBusReceivedMessage message = receiver.receiveMessages(1, WAIT).stream().findFirst()
            .orElseThrow(() -> new IllegalStateException("Message " + id + " did not arrive."));
        check("message id", id, message.getMessageId());
        check("body", body, message.getBody().toString());
        // Unlike the .NET SDK, this one does not add 1 to the value on the wire.
        check("delivery count", deliveryCount, message.getDeliveryCount());
        return message;
    }

    private static void check(String name, Object expected, Object actual) {
        if (!Objects.equals(expected, actual)) {
            throw new IllegalStateException("The " + name + " is " + actual + " instead of " + expected + ".");
        }
        System.out.println("passed: " + name + " " + actual);
    }
}
