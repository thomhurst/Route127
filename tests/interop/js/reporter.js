// Reports the SDK version and the scenario results in the form that run.sh reads.
import { inspect } from "node:util";
import { SDK_VERSION } from "./connection.js";

export default async function* report(events) {
  yield `sdk: ${SDK_VERSION}\n`;
  for await (const { type, data } of events) {
    if (type !== "test:pass" && type !== "test:fail") {
      continue;
    }
    // The tests are named "<number>: <title>".
    const [, number, title] = /^(\d+): (.*)$/s.exec(data.name) ?? [];
    const skipped = data.skip !== undefined || data.todo !== undefined;
    const result = type === "test:fail" ? "failed" : skipped ? "skipped" : "passed";
    yield `${title ?? data.name} (${Math.round(data.details.duration_ms)} ms)\n`;
    if (type === "test:fail") {
      // Indented, so that no line of an error looks like a result.
      yield `${inspect(data.details.error.cause ?? data.details.error).replace(/^/gm, "    ")}\n`;
    }
    if (number) {
      yield `scenario ${number}: ${result}\n`;
    }
  }
}
