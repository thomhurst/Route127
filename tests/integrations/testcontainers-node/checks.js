import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { ServiceBusClient } from "@azure/service-bus";

const run = promisify(execFile);

export const image = process.env.ROUTE127_TEST_IMAGE ?? "route127-azure:local";

export async function start(container) {
  const started = performance.now();
  const result = await container.start();
  console.log(`ready in ${Math.round(performance.now() - started)} ms`);
  return result;
}

export async function sendAndComplete(connectionString) {
  const client = new ServiceBusClient(connectionString);
  try {
    // The SDK cannot complete a message without an id. See https://github.com/thomhurst/Route127/issues/206.
    await client.createSender("orders").sendMessages({ body: "hello", messageId: "1" });
    const receiver = client.createReceiver("orders");
    const [message] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 20_000 });
    assert.equal(message?.body, "hello");
    await receiver.completeMessage(message);
    assert.deepEqual(await receiver.peekMessages(1), []);
  } finally {
    await client.close();
  }
}

// Uses the .NET administration client. See ../check.
export async function createAndDeleteQueue(connectionString) {
  await run("dotnet", [process.env.ROUTE127_CHECK, "admin", connectionString]);
}

// Stops the container and everything that the tool started with it, and expects that they are gone.
export async function stop(container) {
  const id = container.getId();
  const started = performance.now();
  await container.stop({ timeout: 10_000 });
  const elapsed = Math.round(performance.now() - started);
  console.log(`stopped in ${elapsed} ms`);
  assert.ok(elapsed < 2000, `the container took ${elapsed} ms to stop`);
  const { stdout } = await run("docker", ["ps", "-aq", "--filter", `id=${id}`]);
  assert.equal(stdout, "");
}
