// The Genie plugin waits 120 s for an answer unless told otherwise, and a live answer takes up to about 130 s: the server sets the wait itself.
import { readFileSync } from "node:fs";
import path from "node:path";
import { genie } from "@databricks/appkit";
import { expect, test } from "vitest";
import { GENIE_TIMEOUT_MS } from "../config";

test("the wait is past the slowest live answer and under the 300 s at which Databricks Apps cuts a stream", () => {
  expect(GENIE_TIMEOUT_MS).toBeGreaterThan(130_000);
  expect(GENIE_TIMEOUT_MS).toBeLessThan(300_000);
});

test("the plugin the server mounts is given it, and the plugin hands it to the connector that polls Genie", () => {
  const index = readFileSync(path.resolve(__dirname, "../index.ts"), "utf8");
  expect(index).toMatch(/genie\(\{ spaces: \{ default: GENIE_SPACE_ID \}, timeout: GENIE_TIMEOUT_MS \}\)/);
  const def = genie({ spaces: { default: "space" }, timeout: GENIE_TIMEOUT_MS }) as unknown as { plugin: new (c: unknown) => { config: { timeout: number }; genieConnector: { config: { timeout: number } } }; config: unknown };
  const plugin = new def.plugin(def.config);
  expect(plugin.config.timeout).toBe(GENIE_TIMEOUT_MS);
  expect(plugin.genieConnector.config.timeout).toBe(GENIE_TIMEOUT_MS);
});
