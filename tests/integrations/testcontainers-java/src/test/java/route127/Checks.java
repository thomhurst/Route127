package route127;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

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
            // The time only ends a run that hangs.
            ServiceBusReceivedMessage message = receiver.receiveMessages(1, Duration.ofMinutes(5)).stream().findFirst().orElseThrow();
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

    /**
     * Stops the container the way Docker does. Testcontainers for Java kills it, which says nothing about the server.
     * Docker kills a server that ignores the signal, which gives exit code 137. The time only stops a server that hangs.
     */
    static void stop(GenericContainer<?> container) throws Exception {
        String id = container.getContainerId();
        long started = System.nanoTime();
        container.getDockerClient().stopContainerCmd(id).withTimeout(60).exec();
        System.out.println("stopped in " + milliseconds(started) + " ms");
        assertEquals(0L, container.getCurrentContainerInfo().getState().getExitCodeLong(), container::getLogs);

        container.stop();
        Process process = new ProcessBuilder("docker", "ps", "-aq", "--filter", "id=" + id).start();
        assertEquals("", new String(process.getInputStream().readAllBytes()));
    }

    private static long milliseconds(long started) {
        return (System.nanoTime() - started) / 1_000_000;
    }
}
