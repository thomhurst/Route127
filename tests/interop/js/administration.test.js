// Adapted from Azure/azure-sdk-for-js at e280a953df3c08ff06a810cb9d1320421d6604ee
//   sdk/servicebus/service-bus/test/public/atomManagement.spec.ts
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
import assert from "node:assert/strict";
import test from "node:test";
import { createAdministrationClient, entityName } from "./connection.js";

test("19: create, read and delete a queue", async () => {
  const administration = createAdministrationClient();
  const name = entityName(19);

  const created = await administration.createQueue(name, { maxDeliveryCount: 7 });
  assert.equal(created.name, name);
  assert.equal((await administration.getQueue(name)).maxDeliveryCount, 7);

  await administration.deleteQueue(name);
  // The service answers with an empty feed, and the client turns that into this error.
  await assert.rejects(administration.getQueue(name), { code: "MessageEntityNotFoundError" });
});
