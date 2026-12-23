// Adapted from Azure/azure-sdk-for-js at e280a953df3c08ff06a810cb9d1320421d6604ee
//   sdk/servicebus/service-bus/test/internal/batchReceiver.spec.ts (can call receiveMessages after a timeout)
//   sdk/servicebus/service-bus/test/public/deferredMessage.spec.ts
//   sdk/servicebus/service-bus/test/public/ruleManager.spec.ts
//   sdk/servicebus/service-bus/test/public/sendAndSchedule.spec.ts
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
import assert from "node:assert/strict";
import test from "node:test";
import { createClient, entityName } from "./connection.js";
import { assertEmpty, bodies, checkRoundTrip, completeAll, numbered, peekAll, receiveExactly, renewUntilLater } from "./messages.js";

test("1: send, receive and complete", async (t) => {
  await checkRoundTrip(createClient(t), entityName(1));
});

test("1: every type of body", async (t) => {
  const client = createClient(t);
  const values = [
    { body: { text: "värde", list: [1, null] }, bodyType: "data" },
    { body: "text", bodyType: "value" },
    { body: ["a", 1, true], bodyType: "sequence" },
  ];
  await client.createSender(entityName(1)).sendMessages(values);

  const receiver = client.createReceiver(entityName(1));
  const received = await receiveExactly(receiver, values.length);
  assert.deepEqual(received.map(({ body, _rawAmqpMessage: { bodyType } }) => ({ body, bodyType })), values);
  await completeAll(receiver, received);
});

test("2: send a batch and receive in several calls", async (t) => {
  const client = createClient(t);
  const sender = client.createSender(entityName(2));
  const batch = await sender.createMessageBatch();
  for (const message of numbered(100)) {
    assert.ok(batch.tryAddMessage(message));
  }
  await sender.sendMessages(batch);

  const receiver = client.createReceiver(entityName(2));
  const received = await receiveExactly(receiver, 100, { perCall: 30 });
  assert.deepEqual(bodies(received), bodies(numbered(100)));
  await completeAll(receiver, received);
});

test("2: more messages than the client keeps deliveries", async (t) => {
  // The client keeps 2,048 deliveries for each AMQP session, and needs delivery ids without a gap. Route127 also grants a
  // sender 1,000 credits at a time.
  const count = 2500;
  const client = createClient(t);
  const sender = client.createSender(entityName(2, "-credit"));
  for (const message of numbered(count)) {
    await sender.sendMessages(message);
  }

  const receiver = client.createReceiver(entityName(2, "-credit"));
  const received = [];
  while (received.length < count) {
    const messages = await receiveExactly(receiver, 500, { perCall: 500 });
    await Promise.all(messages.map((message) => receiver.completeMessage(message)));
    received.push(...messages);
  }
  assert.deepEqual(bodies(received), bodies(numbered(count)));
  await assertEmpty(receiver);
});

test("3: abandon, defer and dead-letter", async (t) => {
  const client = createClient(t);
  const sender = client.createSender(entityName(3));
  const receiver = client.createReceiver(entityName(3));
  await sender.sendMessages({ body: "test" });

  const [first] = await receiveExactly(receiver, 1);
  assert.equal(first.deliveryCount, 0);
  await receiver.abandonMessage(first);

  const [second] = await receiveExactly(receiver, 1);
  assert.deepEqual(second.sequenceNumber, first.sequenceNumber);
  assert.equal(second.deliveryCount, 1);
  await receiver.deadLetterMessage(second, {
    deadLetterReason: "the reason",
    deadLetterErrorDescription: "the description",
  });
  await assertEmpty(receiver);

  const deadLetters = client.createReceiver(entityName(3), { subQueueType: "deadLetter" });
  const [dead] = await receiveExactly(deadLetters, 1);
  assert.equal(dead.body, "test");
  assert.equal(dead.deadLetterReason, "the reason");
  assert.equal(dead.deadLetterErrorDescription, "the description");
  assert.equal(dead.applicationProperties.DeadLetterReason, "the reason");
  assert.equal(dead.applicationProperties.DeadLetterErrorDescription, "the description");
  await completeAll(deadLetters, [dead]);

  await sender.sendMessages({ body: "deferred" });
  const [message] = await receiveExactly(receiver, 1);
  await receiver.deferMessage(message);
  const [peeked] = await peekAll(receiver);
  assert.equal(peeked.state, "deferred");
  assert.equal(peeked.deliveryCount, 1);
  assert.deepEqual(await receiver.receiveMessages(1, { maxWaitTimeInMs: 1000 }), []);
});

test("4: receive from an empty queue", async (t) => {
  const receiver = createClient(t).createReceiver(entityName(4));
  // Without the option the client waits 60 seconds, as long as a test may take. Two of those waits always reach that limit.
  for (let call = 1; call <= 2; call++) {
    const started = performance.now();
    assert.deepEqual(await receiver.receiveMessages(10, { maxWaitTimeInMs: 2000 }), []);
    const elapsed = performance.now() - started;
    assert.ok(elapsed > 1900, `call ${call} waited only ${elapsed} ms`);
  }
});

test("5: ask for more messages than exist", async (t) => {
  const client = createClient(t);
  const sender = client.createSender(entityName(5));
  const receiver = client.createReceiver(entityName(5));
  // The client drains the link after each call. When the server does not answer, it closes the link, and opens another one for
  // the next call. It only logs a warning about that.
  const log = t.mock.method(process.stderr, "write");
  await sender.sendMessages(numbered(3));
  const received = await receiver.receiveMessages(10, { maxWaitTimeInMs: 10_000 });
  // The first call can return before all three have arrived.
  received.push(...(await receiveExactly(receiver, 3 - received.length)));
  assert.deepEqual(await receiver.receiveMessages(10, { maxWaitTimeInMs: 1000 }), []);
  assert.deepEqual(await receiver.receiveMessages(10, { maxWaitTimeInMs: 1000 }), []);

  await sender.sendMessages(numbered(3, 3));
  received.push(...(await receiveExactly(receiver, 3)));

  assert.doesNotMatch(log.mock.calls.map((call) => call.arguments[0]).join(""), /when draining credits/);

  assert.deepEqual(bodies(received), [0, 1, 2, 3, 4, 5]);
  assert.ok(received.every((message) => message.deliveryCount === 0));
  await completeAll(receiver, received);
});

test("6: receive and delete", async (t) => {
  const client = createClient(t);
  await client.createSender(entityName(6)).sendMessages(numbered(3));

  const receiver = client.createReceiver(entityName(6), { receiveMode: "receiveAndDelete" });
  const received = await receiveExactly(receiver, 3);
  assert.deepEqual(bodies(received), [0, 1, 2]);
  for (const settle of ["completeMessage", "abandonMessage", "deferMessage", "deadLetterMessage"]) {
    await assert.rejects(async () => receiver[settle](received[0]), /not supported in 'receiveAndDelete' receive mode/);
  }
  await assertEmpty(receiver);
});

test("7: settle after the lock expired", async (t) => {
  // The lock of this queue lasts 5 seconds, and the client would renew it.
  const client = createClient(t);
  await client.createSender(entityName(7)).sendMessages({ body: "test" });

  const receiver = client.createReceiver(entityName(7), { maxAutoLockRenewalDurationInMs: 0 });
  const [expired] = await receiveExactly(receiver, 1);
  // The message only arrives again when the server has ended the first lock.
  const [message] = await receiveExactly(receiver, 1);
  assert.deepEqual(message.sequenceNumber, expired.sequenceNumber);
  assert.equal(message.deliveryCount, 1);
  assert.notEqual(message.lockToken, expired.lockToken);

  // The client does not check the time, so these errors come from the server.
  await assert.rejects(receiver.completeMessage(expired), { code: "MessageLockLost" });
  await assert.rejects(receiver.renewMessageLock(expired), { code: "MessageLockLost" });

  await completeAll(receiver, [message]);
});

test("8: renew a lock and peek", async (t) => {
  const client = createClient(t);
  await client.createSender(entityName(8)).sendMessages(numbered(4));

  const receiver = client.createReceiver(entityName(8), { maxAutoLockRenewalDurationInMs: 0 });
  const peeked = await receiver.peekMessages(10);
  assert.deepEqual(bodies(peeked), [0, 1, 2, 3]);
  const fromThird = await receiver.peekMessages(10, { fromSequenceNumber: peeked[2].sequenceNumber });
  assert.deepEqual(bodies(fromThird), [2, 3]);
  await assert.rejects(async () => receiver.completeMessage(peeked[0]), /not supported for peeked messages/);

  // Peeking locked nothing, so all messages still arrive, for the first time.
  const received = await receiveExactly(receiver, 4);
  assert.deepEqual(bodies(received), [0, 1, 2, 3]);
  assert.ok(received.every((message) => message.deliveryCount === 0));

  await renewUntilLater(t, () => receiver.renewMessageLock(received[0]), received[0].lockedUntilUtc);
  await completeAll(receiver, received);
});

test("9: schedule and cancel", async (t) => {
  const client = createClient(t);
  const sender = client.createSender(entityName(9));
  const receiver = client.createReceiver(entityName(9));

  const due = new Date(Date.now() + 5000);
  const [single] = await sender.scheduleMessages({ body: "single" }, due);
  const several = await sender.scheduleMessages([{ body: "a" }, { body: "cancelled" }, { body: "b" }], due);

  const peeked = await peekAll(receiver);
  assert.deepEqual(peeked.map((message) => message.sequenceNumber), [single, ...several]);
  assert.ok(peeked.every((message) => message.state === "scheduled"));

  await sender.cancelScheduledMessages(several[1]);
  assert.ok(new Date() < due, "the messages were due before the test cancelled one");

  const received = await receiveExactly(receiver, 3);
  assert.ok(new Date() >= due, "the messages arrived too early");
  assert.deepEqual(bodies(received).sort(), ["a", "b", "single"]);
  assert.ok(received.every((message) => message.scheduledEnqueueTimeUtc.getTime() === due.getTime()));
  // A cancelled message that still exists would also be found here.
  await completeAll(receiver, received);
});

test("10: receive a deferred message", async (t) => {
  const client = createClient(t);
  await client.createSender(entityName(10)).sendMessages({ body: "test" });

  const first = client.createReceiver(entityName(10));
  const [message] = await receiveExactly(first, 1);
  assert.equal(message.state, "active");
  await first.deferMessage(message);
  assert.deepEqual(await first.receiveMessages(1, { maxWaitTimeInMs: 1000 }), []);
  await first.close();

  // A sequence number is enough, so another receiver can ask for the message.
  const second = client.createReceiver(entityName(10));
  const [deferred] = await second.receiveDeferredMessages(message.sequenceNumber);
  assert.equal(deferred.body, "test");
  assert.equal(deferred.state, "deferred");
  await completeAll(second, [deferred]);
});

test("14: filter with a rule", async (t) => {
  const client = createClient(t);
  const [topic, subscription] = [entityName(14), "filtered"];
  const listRules = async () => (await Array.fromAsync(rules.listRules())).map(({ name, filter }) => ({ name, filter }));

  const rules = client.createRuleManager(topic, subscription);
  await rules.createRule("red", { sqlExpression: "color = 'red'" });
  assert.deepEqual((await listRules()).map((rule) => rule.name), ["$Default", "red"]);
  await rules.deleteRule("$Default");
  const [rule, ...others] = await listRules();
  assert.deepEqual(others, []);
  assert.equal(rule.name, "red");
  assert.equal(rule.filter.sqlExpression, "color = 'red'");

  await client.createSender(topic).sendMessages(
    ["red", "blue", "red", "green"].map((color, number) => ({ body: number, applicationProperties: { color } })),
  );
  const receiver = client.createReceiver(topic, subscription);
  const received = await receiveExactly(receiver, 2);
  assert.deepEqual(bodies(received), [0, 2]);
  await completeAll(receiver, received);
});

test("15: attach to an entity that does not exist", async (t) => {
  // The time limit of the test catches a client that retries without end.
  const client = createClient(t, { maxRetries: 3, retryDelayInMs: 100 });
  const notFound = { code: "MessagingEntityNotFound" };
  await assert.rejects(client.createSender("does-not-exist").sendMessages({ body: "test" }), notFound);
  await assert.rejects(client.createReceiver("does-not-exist").receiveMessages(1, { maxWaitTimeInMs: 10_000 }), notFound);
});

test("16: send a message that is too large", async (t) => {
  const client = createClient(t);
  const sender = client.createSender(entityName(16));
  await assert.rejects(sender.sendMessages({ body: Buffer.alloc(2 * 1024 * 1024) }), { code: "MessageSizeExceeded" });
  await sender.sendMessages({ body: "small" });

  const receiver = client.createReceiver(entityName(16));
  const received = await receiveExactly(receiver, 1);
  assert.deepEqual(bodies(received), ["small"]);
  await completeAll(receiver, received);
});

test("17: WebSockets", async (t) => {
  await checkRoundTrip(createClient(t, { webSocket: true }), entityName(17));
});

test("18: two receivers on two queues over one connection", async (t) => {
  const client = createClient(t);
  const messages = numbered(200);
  await Promise.all(
    ["-a", "-b"].map(async (suffix) => {
      const receiver = client.createReceiver(entityName(18, suffix));
      const receiving = receiveExactly(receiver, messages.length, { perCall: 50 });
      await client.createSender(entityName(18, suffix)).sendMessages(messages);
      const received = await receiving;
      assert.deepEqual(bodies(received), bodies(messages));
      await completeAll(receiver, received);
    }),
  );
});
