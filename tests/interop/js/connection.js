// Creates clients for the server under test.
import { readFileSync } from "node:fs";
import { ServiceBusAdministrationClient, ServiceBusClient } from "@azure/service-bus";

const connectionString = process.env.SERVICEBUS_CONNECTION_STRING;

export const SDK_VERSION = JSON.parse(
  readFileSync(new URL("node_modules/@azure/service-bus/package.json", import.meta.url), "utf8"),
).version;

// The version whose entities the tests use. It differs from SDK_VERSION only when the latest release is tested.
const ENTITY_VERSION = process.env.ENTITY_VERSION ?? SDK_VERSION;

// 7.9.5 takes an empty session id for a missing one, and reports that no session is available.
export const CAN_ACCEPT_EMPTY_SESSION_ID = SDK_VERSION !== "7.9.5";

/** Returns the name of an entity in Config.json that belongs to a scenario and this SDK version. */
export function entityName(scenario, suffix = "") {
  return `js-${ENTITY_VERSION}-scenario-${scenario}${suffix}`;
}

/**
 * The client always asks for a "wss://" URL, even when the connection string has UseDevelopmentEmulator=true:
 * https://github.com/Azure/azure-sdk-for-js/blob/e280a953df3c08ff06a810cb9d1320421d6604ee/sdk/core/core-amqp/src/ConnectionContextBase.ts#L199-L214
 * This class connects without TLS instead. It extends the WebSocket that Node.js has had since version 22.
 */
class PlainWebSocket extends WebSocket {
  constructor(url, protocols) {
    super(url.replace(/^wss:/, "ws:"), protocols);
  }
}

/**
 * Creates a client, and closes it after the test.
 * It does not retry unless a test asks for it, because a retry can hide an error of the server.
 */
export function createClient(t, { webSocket = false, ...retryOptions } = {}) {
  const client = new ServiceBusClient(connectionString, {
    retryOptions: { maxRetries: 0, ...retryOptions },
    ...(webSocket && { webSocketOptions: { webSocket: PlainWebSocket } }),
  });
  t.after(() => client.close());
  return client;
}

/**
 * Creates an administration client. Route127 serves the management API on the AMQP port too, so the connection string needs no
 * other port.
 *
 * 7.9.5 always uses HTTPS, so it needs the TLS port, and NODE_EXTRA_CA_CERTS with the certificate. From 7.10.0 the client uses
 * HTTP when the connection string has UseDevelopmentEmulator=true:
 * https://github.com/Azure/azure-sdk-for-js/blob/e280a953df3c08ff06a810cb9d1320421d6604ee/sdk/servicebus/service-bus/src/serviceBusAtomManagementClient.ts#L2089-L2091
 */
export function createAdministrationClient() {
  const address = SDK_VERSION === "7.9.5" ? connectionString.replace(/(Endpoint=sb:\/\/[^:;/]+)(:\d+)?/, "$1:5671") : connectionString;
  return new ServiceBusAdministrationClient(address, { retryOptions: { maxRetries: 0 } });
}
