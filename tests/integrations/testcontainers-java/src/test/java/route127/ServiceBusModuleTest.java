// Adapted from testcontainers/testcontainers-java at eed2ad757be0aff4192ac843c9acdc62fba16f81
//   modules/azure/src/test/java/org/testcontainers/azure/ServiceBusEmulatorContainerTest.java
// Copyright (c) 2015-2019 Richard North. Licensed under the MIT License.

package route127;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.azure.ServiceBusEmulatorContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.mssqlserver.MSSQLServerContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

/**
 * The Service Bus module with another image name. It needs a SQL Server container, whose licence this accepts. See also
 * https://github.com/testcontainers/testcontainers-java/blob/eed2ad757be0aff4192ac843c9acdc62fba16f81/modules/azure/src/test/java/org/testcontainers/azure/ServiceBusEmulatorContainerTest.java
 */
@Tag("sql-server")
class ServiceBusModuleTest {
    @Test
    void serviceBusModule() throws Exception {
        // docs:start
        DockerImageName image = DockerImageName.parse(Checks.IMAGE)
            .asCompatibleSubstituteFor("mcr.microsoft.com/azure-messaging/servicebus-emulator");
        // docs:end

        try (Network network = Network.newNetwork();
            MSSQLServerContainer sqlServer = new MSSQLServerContainer("mcr.microsoft.com/mssql/server:2022-CU14-ubuntu-22.04")
                .acceptLicense()
                .withNetwork(network);
            ServiceBusEmulatorContainer container = new ServiceBusEmulatorContainer(image)
                .acceptLicense()
                .withConfig(MountableFile.forHostPath("../Config.json", 0644))
                .withNetwork(network)
                .withMsSqlServerContainer(sqlServer)) {
            Checks.start(container);

            // The module does not expose the HTTP port, so there is no administration to check.
            Checks.sendAndComplete(container.getConnectionString());
            Checks.stop(container);
        }
    }
}
