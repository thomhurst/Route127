// Steps that several scenarios share.
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import Long from "long";

export const bodies = (messages) => messages.map((message) => message.body);

/** Returns this many messages, with their numbers as bodies. */
export const numbered = (count, start = 0) => Array.from({ length: count }, (_, index) => ({ body: start + index }));

/** Receives in several calls until this many messages have arrived. One call can return fewer than it asks for. */
export async function receiveExactly(receiver, count, { perCall = 10 } = {}) {
  const received = [];
  while (received.length < count) {
    const batch = await receiver.receiveMessages(Math.min(perCall, count - received.length), { maxWaitTimeInMs: 10_000 });
    assert.notEqual(batch.length, 0, `only ${received.length} of ${count} messages arrived`);
    received.push(...batch);
  }
  return received;
}

/** Peeks from the start of the entity. Without a sequence number, each peek continues after the one before. */
export const peekAll = (receiver) => receiver.peekMessages(100, { fromSequenceNumber: Long.ONE });

/** Checks that the entity has no message, not even a locked one. The client waits until a message is settled. */
export async function assertEmpty(receiver) {
  assert.deepEqual(bodies(await peekAll(receiver)), []);
}

export async function completeAll(receiver, messages) {
  await Promise.all(messages.map((message) => receiver.completeMessage(message)));
  await assertEmpty(receiver);
}

/**
 * Renews a lock until it ends later than before, and returns the new time.
 * The loop has no time limit of its own. The limit of the test ends it.
 */
export async function renewUntilLater(t, renew, before) {
  // The error of a test that reaches its limit does not say what the test waited for.
  const report = () => console.error(`${t.name}: waiting for a renewal after which the lock ends later than ${before.toISOString()}`);
  t.signal.addEventListener("abort", report);
  try {
    for (;;) {
      const renewed = await renew();
      if (renewed > before) {
        return renewed;
      }
      // Times have a precision of a millisecond, so a renewal in the millisecond of the lock gives the same time.
      await delay(1, undefined, { signal: t.signal });
    }
  } finally {
    // The signal also aborts when a test ends in time.
    t.signal.removeEventListener("abort", report);
  }
}

/** Sends a message with a value for everything that a sender can set, receives it, and completes it. */
export async function checkRoundTrip(client, queue) {
  const sent = {
    body: Buffer.from("\x00body\xff", "latin1"),
    applicationProperties: {
      text: "värde",
      integer: -42,
      float: 1.5,
      boolean: true,
      date: new Date("2026-10-01T12:34:56.789Z"),
      nothing: null,
    },
    subject: "label",
    contentType: "application/octet-stream",
    correlationId: "cid",
    messageId: "mid",
    partitionKey: "pk",
    to: "to",
    replyTo: "reply_to",
    replyToSessionId: "reply_to_sid",
    timeToLive: 600_000,
  };
  await client.createSender(queue).sendMessages(sent);

  // Without this option the client returns dates as numbers.
  const receiver = client.createReceiver(queue, { skipConvertingDate: true });
  const [received] = await receiveExactly(receiver, 1);
  for (const [name, value] of Object.entries(sent)) {
    assert.deepEqual(received[name], value, name);
  }
  assert.equal(received.deliveryCount, 0);
  await completeAll(receiver, [received]);
}
