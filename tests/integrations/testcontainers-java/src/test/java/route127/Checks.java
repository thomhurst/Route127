package route127;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import com.azure.messaging.servicebus.ServiceBusMessage;
import com.azure.messaging.servicebus.ServiceBusReceivedMessage;
import java.time.Duration;
import java.util.Optional;
import org.testcontainers.containers.GenericContainer;

/** What every recipe must be able to do. */
final class Checks {
    static final String IMAGE = Optional.ofNullable(System.getenv("ROUTE127_TEST_IMAGE")).orElse("route127-azure:local");

    static void start(GenericContainer<?> container) {
        long started = System.nanoTime();
        container.start();
        System.out.println("ready in " + milliseconds(started) + " ms");
    }

    static void sendAndComplete(String connectionString) {
        var builder = new ServiceBusClientBuilder().connectionString(connectionString);
        try (var sender = builder.sender().queueName("orders").buildClient();
            var receiver = builder.receiver().queueName("orders").disableAutoComplete().buildClient()) {
            sender.sendMessage(new ServiceBusMessage("hello"));
            ServiceBusReceivedMessage message = receiver.receiveMessages(1, Duration.ofSeconds(20)).stream().findFirst().orElseThrow();
            assertEquals("hello", message.getBody().toString());
            receiver.complete(message);
            assertNull(receiver.peekMessage(1));
        }
    }

    /** Uses the .NET administration client. See ../check. */
    static void createAndDeleteQueue(String connectionString) throws Exception {
        Process process = new ProcessBuilder("dotnet", System.getenv("ROUTE127_CHECK"), "admin", connectionString).inheritIO().start();
        assertEquals(0, process.waitFor());
    }

    /** Stops the container the way Docker does. Testcontainers for Java kills it, which says nothing about the server. */
    static void stop(GenericContainer<?> container) throws Exception {
        String id = container.getContainerId();
        long started = System.nanoTime();
        container.getDockerClient().stopContainerCmd(id).exec();
        long elapsed = milliseconds(started);
        System.out.println("stopped in " + elapsed + " ms");
        assertTrue(elapsed < 2000);

        container.stop();
        Process process = new ProcessBuilder("docker", "ps", "-aq", "--filter", "id=" + id).start();
        assertEquals("", new String(process.getInputStream().readAllBytes()));
    }

    private static long milliseconds(long started) {
        return (System.nanoTime() - started) / 1_000_000;
    }
}
