package route127;

import com.azure.core.amqp.AmqpRetryOptions;
import com.azure.core.amqp.AmqpTransportType;
import com.azure.core.amqp.exception.AmqpErrorCondition;
import com.azure.core.amqp.exception.AmqpException;
import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import com.azure.messaging.servicebus.ServiceBusMessage;
import com.azure.messaging.servicebus.ServiceBusReceivedMessage;
import com.azure.messaging.servicebus.ServiceBusReceiverClient;
import com.azure.messaging.servicebus.ServiceBusTransactionContext;
import com.azure.messaging.servicebus.models.AbandonOptions;
import com.azure.messaging.servicebus.models.CompleteOptions;
import com.azure.messaging.servicebus.models.DeadLetterOptions;
import com.azure.messaging.servicebus.models.SubQueue;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Map;
import java.util.Objects;

/**
 * Uses the main features of the published SDK, and throws when a result is wrong.
 * Arguments: SDK version, connection string, connection string with the TLS port. The queues of Config.json must be empty.
 */
public final class Smoke {
    private static final Duration WAIT = Duration.ofSeconds(20);
    private static final Duration SHORT_WAIT = Duration.ofSeconds(2);
    private static final String QUEUE = "smoke";
    private static final String OTHER_QUEUE = "smoke-other";
    private static final String ROLLBACK_QUEUE = "smoke-rollback";
    private static final String SESSION_QUEUE = "smoke-session";

    public static void main(String[] args) {
        String version = args[0];
        String connectionString = args[1];
        String tlsConnectionString = args[2];
        // Without this flag the client could reach a real namespace. This project never does that.
        if (!connectionString.contains(";UseDevelopmentEmulator=true") || !tlsConnectionString.contains(";UseDevelopmentEmulator=true")) {
            throw new IllegalArgumentException("The connection strings must contain UseDevelopmentEmulator=true.");
        }

        settle(client(connectionString));
        sessions(client(connectionString));
        scheduleAndDefer(client(connectionString));
        // The SDK does not settle a message again after a rollback, so it stays in a queue that nothing else uses.
        transaction(connectionString, ROLLBACK_QUEUE, false);
        transaction(connectionString, QUEUE, true);
        missingQueue(client(connectionString));
        // Over WebSockets the client always uses TLS. The flag only makes it accept any certificate.
        webSockets(client(tlsConnectionString).transportType(AmqpTransportType.AMQP_WEB_SOCKETS));

        System.out.println("The Java smoke test passed with SDK " + version + ".");
        // The SDK can keep threads that would delay the exit.
        System.exit(0);
    }

    private static ServiceBusClientBuilder client(String connectionString) {
        return new ServiceBusClientBuilder()
            .connectionString(connectionString)
            .retryOptions(new AmqpRetryOptions().setTryTimeout(WAIT).setMaxRetries(0));
    }

    private static void settle(ServiceBusClientBuilder builder) {
        try (var sender = builder.sender().queueName(QUEUE).buildClient();
            var receiver = builder.receiver().queueName(QUEUE).disableAutoComplete().buildClient();
            var deadLetterReceiver = builder.receiver().queueName(QUEUE).subQueue(SubQueue.DEAD_LETTER_QUEUE)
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
    }

    private static void sessions(ServiceBusClientBuilder builder) {
        try (var sender = builder.sender().queueName(SESSION_QUEUE).buildClient();
            var receiver = builder.sessionReceiver().queueName(SESSION_QUEUE).disableAutoComplete().buildClient()) {

            sender.sendMessage(new ServiceBusMessage("in a").setMessageId("a1").setSessionId("a"));
            sender.sendMessage(new ServiceBusMessage("in b").setMessageId("b1").setSessionId("b"));
            try (var named = receiver.acceptSession("b"); var next = receiver.acceptNextSession()) {
                check("accepted session", "b", named.getSessionId());
                named.complete(receive(named, "b1", "in b", 0));
                // The other session is locked, so this is the only one that is available.
                check("next available session", "a", next.getSessionId());
                next.complete(receive(next, "a1", "in a", 0));
            }
        }
    }

    private static void scheduleAndDefer(ServiceBusClientBuilder builder) {
        try (var sender = builder.sender().queueName(QUEUE).buildClient();
            var receiver = builder.receiver().queueName(QUEUE).disableAutoComplete().buildClient()) {

            long cancelled = sender.scheduleMessage(new ServiceBusMessage("cancelled").setMessageId("s1"), OffsetDateTime.now().plusHours(1));
            check("peeked scheduled message", "s1", receiver.peekMessage(cancelled).getMessageId());
            sender.cancelScheduledMessage(cancelled);
            check("message after its cancellation", null, receiver.peekMessage(cancelled));

            long scheduled = sender.scheduleMessage(new ServiceBusMessage("scheduled").setMessageId("s2"), OffsetDateTime.now().plusSeconds(1));
            check("scheduled sequence number is higher", true, scheduled > cancelled);
            ServiceBusReceivedMessage message = receive(receiver, "s2", "scheduled", 0);
            long deferred = message.getSequenceNumber();
            receiver.defer(message);
            check("messages after the deferral", 0L, receiver.receiveMessages(1, SHORT_WAIT).stream().count());
            message = receiver.receiveDeferredMessage(deferred);
            check("deferred message id", "s2", message.getMessageId());
            receiver.complete(message);
            check("deferred message after its completion", null, receiver.peekMessage(deferred));
        }
    }

    /** Completes a message of one queue and sends one to another, in one transaction. */
    private static void transaction(String connectionString, String queue, boolean commit) {
        ServiceBusClientBuilder builder = client(connectionString).enableCrossEntityTransactions();
        // The first client that is used decides which queue the transactions belong to, so the receiver comes first.
        try (var receiver = builder.receiver().queueName(queue).disableAutoComplete().buildClient();
            var sender = builder.sender().queueName(queue).buildClient();
            var otherSender = builder.sender().queueName(OTHER_QUEUE).buildClient();
            // A connection for transactions across entities can receive from only one of them, so this uses another connection.
            var otherReceiver = client(connectionString).receiver().queueName(OTHER_QUEUE).disableAutoComplete().buildClient()) {

            check("message before the transaction", null, receiver.peekMessage(1));
            sender.sendMessage(new ServiceBusMessage("input").setMessageId("t1"));
            ServiceBusReceivedMessage input = receive(receiver, "t1", "input", 0);

            ServiceBusTransactionContext transaction = receiver.createTransaction();
            otherSender.sendMessage(new ServiceBusMessage("output").setMessageId("t2"), transaction);
            receiver.complete(input, new CompleteOptions().setTransactionContext(transaction));
            check("output before the end of the transaction", null, otherReceiver.peekMessage(1));
            check("input before the end of the transaction", "t1", receiver.peekMessage(1).getMessageId());

            if (commit) {
                receiver.commitTransaction(transaction);
                check("input after the commit", null, receiver.peekMessage(1));
                otherReceiver.complete(receive(otherReceiver, "t2", "output", 0));
            } else {
                receiver.rollbackTransaction(transaction);
                check("input after the rollback", "t1", receiver.peekMessage(1).getMessageId());
                check("output after the rollback", null, otherReceiver.peekMessage(1));
            }
        }
    }

    private static void missingQueue(ServiceBusClientBuilder builder) {
        Instant start = Instant.now();
        try (var sender = builder.sender().queueName("missing").buildClient()) {
            sender.sendMessage(new ServiceBusMessage("lost"));
        } catch (RuntimeException exception) {
            AmqpException error = null;
            for (Throwable cause = exception; cause != null && error == null; cause = cause.getCause()) {
                error = cause instanceof AmqpException amqp ? amqp : null;
            }
            if (error == null) {
                throw exception;
            }
            check("error for a missing queue", AmqpErrorCondition.NOT_FOUND, error.getErrorCondition());
            // Below the time limit of a try, so the error must come from the server.
            check("error within 10 seconds", true, Duration.between(start, Instant.now()).compareTo(Duration.ofSeconds(10)) < 0);
            return;
        }
        throw new IllegalStateException("Sending to a missing queue did not fail.");
    }

    private static void webSockets(ServiceBusClientBuilder builder) {
        try (var sender = builder.sender().queueName(QUEUE).buildClient();
            var receiver = builder.receiver().queueName(QUEUE).disableAutoComplete().buildClient()) {

            sender.sendMessage(new ServiceBusMessage("over WebSockets").setMessageId("w1"));
            receiver.complete(receive(receiver, "w1", "over WebSockets", 0));
            check("message after its completion over WebSockets", null, receiver.peekMessage(1));
        }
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
