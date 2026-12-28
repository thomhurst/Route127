// Adapted from Azure/azure-sdk-for-js at e280a953df3c08ff06a810cb9d1320421d6604ee
//   sdk/servicebus/service-bus/test/public/sessionsTests.spec.ts
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
import assert from "node:assert/strict";
import test from "node:test";
import { CAN_ACCEPT_EMPTY_SESSION_ID, createClient, entityName } from "./connection.js";
import { completeAll, receiveExactly, renewUntilLater } from "./messages.js";

const queue = entityName(11);
for (const [title, sessionId, accept] of [
  ["a named session", "named", (client) => client.acceptSession(queue, "named")],
  ["the next available session", "next", (client) => client.acceptNextSession(queue)],
  ...(CAN_ACCEPT_EMPTY_SESSION_ID
    ? [
        ["the session with an empty id", "", (client) => client.acceptSession(queue, "")],
        ["the next available session, which has an empty id", "", (client) => client.acceptNextSession(queue)],
      ]
    : []),
]) {
  test(`11: accept ${title}`, async (t) => {
    const client = createClient(t);
    await client.createSender(queue).sendMessages({ body: "test", sessionId });

    const receiver = await accept(client);
    assert.equal(receiver.sessionId, sessionId);
    const [message] = await receiveExactly(receiver, 1);
    assert.equal(message.sessionId, sessionId);
    assert.equal(message.body, "test");
    await completeAll(receiver, [message]);
  });
}

if (!CAN_ACCEPT_EMPTY_SESSION_ID) {
  test("11: accept the session with an empty id, which this version refuses", async (t) => {
    await assert.rejects(createClient(t).acceptSession(queue, ""), { code: "SessionCannotBeLocked" });
  });
}

test("12: accept a session that is not available", async (t) => {
  const client = createClient(t);
  const queue = entityName(12);
  await client.acceptSession(queue, "held");
  await assert.rejects(client.acceptSession(queue, "held"), { code: "SessionCannotBeLocked" });

  // The only session with a message is locked, so there is no next one.
  await client.createSender(queue).sendMessages({ body: "test", sessionId: "held" });
  // This client waits 3 seconds for it. The option also limits other calls, so only this step uses it. Without the option the
  // client waits 60 seconds, as long as a test may take. Two of those waits always reach that limit.
  const waiting = createClient(t, { timeoutInMs: 3000 });
  for (let call = 1; call <= 2; call++) {
    const started = performance.now();
    await assert.rejects(waiting.acceptNextSession(queue), { code: "ServiceTimeout" });
    const elapsed = performance.now() - started;
    assert.ok(elapsed > 2500, `call ${call} waited only ${elapsed} ms`);
  }
});

test("13: session state and lock", async (t) => {
  const client = createClient(t);
  const queue = entityName(13);
  const state = Buffer.from("\x00state\xff", "latin1");

  const first = await client.acceptSession(queue, "state");
  assert.equal(await first.getSessionState(), null);
  await first.setSessionState(state);
  assert.deepEqual(await first.getSessionState(), state);

  const renewed = await renewUntilLater(t, () => first.renewSessionLock(), first.sessionLockedUntilUtc);
  assert.deepEqual(first.sessionLockedUntilUtc, renewed);
  await first.close();

  // The state belongs to the session and not to the receiver.
  const second = await client.acceptSession(queue, "state");
  assert.deepEqual(await second.getSessionState(), state);
  await second.setSessionState(null);
  assert.equal(await second.getSessionState(), null);
});
