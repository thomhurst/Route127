package route127;

import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.MountableFile;

/** The recommended recipe: a generic container, which starts nothing but Route127.Azure. */
class WithoutSqlServerTest {
    @Test
    void genericContainer() throws Exception {
        // docs:start
        GenericContainer<?> container = new GenericContainer<>(Checks.IMAGE)
            .withExposedPorts(5672, 5300)
            .withCopyFileToContainer(MountableFile.forHostPath("../Config.json", 0644), "/ServiceBus_Emulator/ConfigFiles/Config.json")
            .waitingFor(Wait.forHttp("/health").forPort(5300));
        // docs:end

        try (container) {
            Checks.start(container);

            Checks.sendAndComplete(connectionString(container, 5672));
            Checks.createAndDeleteQueue(connectionString(container, 5300));
            Checks.stop(container);
        }
    }

    private static String connectionString(GenericContainer<?> container, int port) {
        return String.format(
            "Endpoint=sb://%s:%d;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            container.getHost(), container.getMappedPort(port));
    }
}
