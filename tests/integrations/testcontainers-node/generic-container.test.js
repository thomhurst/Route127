import { test } from "node:test";
import { GenericContainer, Wait } from "testcontainers";
import { createAndDeleteQueue, image, sendAndComplete, start, stop } from "./checks.js";

// The recommended recipe: a generic container, which starts nothing but Route127.Azure.
test("generic container", async () => {
  const container = await start(
    new GenericContainer(image)
      .withExposedPorts(5672, 5300)
      .withCopyFilesToContainer([{ source: "../Config.json", target: "/ServiceBus_Emulator/ConfigFiles/Config.json" }])
      .withWaitStrategy(Wait.forHttp("/health", 5300))
  );
  const connectionString = (port) =>
    `Endpoint=sb://${container.getHost()}:${container.getMappedPort(port)};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;`;

  await sendAndComplete(connectionString(5672));
  await createAndDeleteQueue(connectionString(5300));
  await stop(container);
});
