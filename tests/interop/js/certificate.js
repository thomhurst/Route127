// Saves the certificate that Route127 created for its TLS port. Only the administration client of 7.9.5 needs it.
import { writeFile } from "node:fs/promises";
import { parseServiceBusConnectionString } from "@azure/service-bus";

// From 7.10.0 the property fullyQualifiedNamespace has no port, so this uses the endpoint.
const { endpoint } = parseServiceBusConnectionString(process.env.SERVICEBUS_CONNECTION_STRING);
const url = new URL("/.route127/certificate.pem", endpoint.replace(/^sb:/, "http:"));

try {
  const response = await fetch(url, { signal: AbortSignal.timeout(10_000) });
  if (!response.ok) {
    throw new Error(`status ${response.status}`);
  }
  await writeFile(process.env.CERTIFICATE_PATH, await response.text());
} catch (error) {
  console.log(`no certificate from ${url}: ${error.cause?.message ?? error.message}`);
}
