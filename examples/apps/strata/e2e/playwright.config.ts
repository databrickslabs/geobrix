// End-to-end checks of the presenter path, run against the built client served by the fixture server in recorded mode:
// no workspace is needed. `pnpm e2e` builds the client first.
import { mkdirSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { defineConfig, devices } from "@playwright/test";

const here = path.dirname(fileURLToPath(import.meta.url));
const app = path.resolve(here, "..");
export const PORT = Number(process.env.STRATA_E2E_PORT) || 3112;
/** Two more servers for the optional private step: the same file (a made-up one, written to a temp folder, never to content/private), with the flag on and with it off. */
export const PRIVATE_ON_PORT = PORT + 1;
export const PRIVATE_OFF_PORT = PORT + 2;
/** A server of its own for the serving-system checks (tilecache.spec.ts): they read what the server's tile caches hold, which another spec's tiles must not fill. */
export const SERVING_PORT = PORT + 3;
const privateDir = path.join(tmpdir(), "strata-e2e-private");
mkdirSync(privateDir, { recursive: true });
writeFileSync(
  path.join(privateDir, "roadmap.yaml"),
  [
    "step:",
    "  id: example-private-step",
    "  title: An example private step",
    "  seconds: 20",
    "  explainer: example-private-step",
    "  reveals: 1",
    "explainer:",
    "  headline: An example private step",
    "  lead: A made-up step for the test of the optional private content.",
    "  hood:",
    "    headline: Example card",
    "    sentence: A made-up card for a test.",
    "    side: databricks",
    "    icon: layers",
    "    facts: [{ v: \"1\", l: \"example\" }, { v: \"2\", l: \"example\" }]",
    "items:",
    "  - { quarter: Q1, title: Example item one }",
    "  - { quarter: Q2, title: Example item two }",
    "",
  ].join("\n"),
);

export default defineConfig({
  testDir: here,
  testMatch: /.*\.spec\.ts/,
  timeout: 240_000,
  expect: { timeout: 10_000 },
  fullyParallel: true,
  workers: process.env.CI ? 2 : 4,
  reporter: [["list"]],
  outputDir: path.join(app, "test-results"),
  use: {
    baseURL: `http://localhost:${PORT}`,
    ...devices["Desktop Chrome"],
    // The map needs WebGL: a headless browser draws it in software.
    launchOptions: { args: ["--use-angle=swiftshader", "--enable-unsafe-swiftshader", "--ignore-gpu-blocklist"] },
  },
  projects: [{ name: "chromium", use: { browserName: "chromium" } }],
  webServer: [
    {
      command: "pnpm exec tsx server/dev/devServer.ts",
      cwd: app,
      url: `http://localhost:${PORT}/api/strata/config`,
      reuseExistingServer: false,
      timeout: 60_000,
      env: {
        PORT: String(PORT),
        STRATA_STATIC: "dist/client",
        // The presenter menu shows its rehearsal controls only where the rehearsal is on.
        STRATA_REHEARSAL: "1",
        // The fake engines read the way the app's do: the requests that arrive together are one statement (and /dev/statements lists them).
        STRATA_FAKE_BATCH: "1",
        // The committed recording of the presenter path; the tests only read it.
        STRATA_RECORDINGS_DIR: path.join(here, "fixtures", "recording"),
      },
    },
    {
      command: "pnpm exec tsx server/dev/devServer.ts",
      cwd: app,
      url: `http://localhost:${PRIVATE_ON_PORT}/api/strata/config`,
      reuseExistingServer: false,
      timeout: 60_000,
      env: {
        PORT: String(PRIVATE_ON_PORT),
        STRATA_STATIC: "dist/client",
        STRATA_RECORDINGS_DIR: path.join(here, "fixtures", "recording"),
        STRATA_PRIVATE_DIR: privateDir,
        STRATA_PRIVATE_CONTENT: "1",
      },
    },
    {
      command: "pnpm exec tsx server/dev/devServer.ts",
      cwd: app,
      url: `http://localhost:${PRIVATE_OFF_PORT}/api/strata/config`,
      reuseExistingServer: false,
      timeout: 60_000,
      env: {
        PORT: String(PRIVATE_OFF_PORT),
        STRATA_STATIC: "dist/client",
        STRATA_RECORDINGS_DIR: path.join(here, "fixtures", "recording"),
        STRATA_PRIVATE_DIR: privateDir,
        STRATA_PRIVATE_CONTENT: "0",
      },
    },
    {
      command: "pnpm exec tsx server/dev/devServer.ts",
      cwd: app,
      url: `http://localhost:${SERVING_PORT}/api/strata/config`,
      reuseExistingServer: false,
      timeout: 60_000,
      env: {
        PORT: String(SERVING_PORT),
        STRATA_STATIC: "dist/client",
        STRATA_REHEARSAL: "1",
        STRATA_FAKE_BATCH: "1",
        STRATA_RECORDINGS_DIR: path.join(here, "fixtures", "recording"),
      },
    },
  ],
});
