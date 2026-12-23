import { readFile } from "node:fs/promises";
import { test } from "node:test";
import { AzureServiceBusContainer } from "@testcontainers/azureservicebus";
import { GenericContainer } from "testcontainers";
import { createAndDeleteQueue, image, sendAndComplete, start, stop } from "./checks.js";

// The Service Bus module with another image name. It accepts any container instead of SQL Server, so this one does nothing.
test("Service Bus module without SQL Server", async () => {
  const container = await start(
    new AzureServiceBusContainer(image)
      .acceptLicense()
      .withConfig(await readFile("../Config.json", "utf8"))
      .withMssqlContainer(new GenericContainer("busybox:1.37.0").withCommand(["sleep", "infinity"]))
  );
  const connectionString = container.getConnectionString();

  await sendAndComplete(connectionString);
  await createAndDeleteQueue(connectionString.replace(`:${container.getPort()}`, `:${container.getMappedPort(5300)}`));
  await stop(container);
});
