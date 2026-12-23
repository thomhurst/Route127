import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { ServiceBusClient } from "@azure/service-bus";

const run = promisify(execFile);

export const image = process.env.ROUTE127_TEST_IMAGE ?? "route127-azure:local";

export async function start(container) {
  // Only ends a start that hangs. The default is 60 seconds.
  container.withStartupTimeout(300_000);
  const started = performance.now();
  const result = await container.start();
  console.log(`ready in ${Math.round(performance.now() - started)} ms`);
  return result;
}

export async function sendAndComplete(connectionString) {
  const client = new ServiceBusClient(connectionString);
  try {
    await client.createSender("orders").sendMessages({ body: "hello" });
    const receiver = client.createReceiver("orders");
    // The time only ends a run that hangs.
    const [message] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 300_000 });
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
  // Docker stops the server, because Testcontainers also removes it, and then the exit code is gone.
  // Docker kills a server that ignores the signal, which gives exit code 137. The time only stops a server that hangs.
  const started = performance.now();
  await run("docker", ["stop", "-t", "60", id]);
  console.log(`stopped in ${Math.round(performance.now() - started)} ms`);
  const { stdout: code } = await run("docker", ["inspect", "-f", "{{.State.ExitCode}}", id]);
  if (code.trim() !== "0") {
    const log = await run("docker", ["logs", id]);
    assert.fail(`the server stopped with exit code ${code.trim()}:\n${log.stdout}${log.stderr}`);
  }

  await container.stop();
  const { stdout } = await run("docker", ["ps", "-aq", "--filter", `id=${id}`]);
  assert.equal(stdout, "");
}
