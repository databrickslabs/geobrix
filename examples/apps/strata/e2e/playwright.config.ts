// End-to-end checks of the presenter path, run against the built client served by the fixture server in recorded mode:
// no workspace is needed. `pnpm e2e` builds the client first.
import path from "node:path";
import { fileURLToPath } from "node:url";
import { defineConfig, devices } from "@playwright/test";

const here = path.dirname(fileURLToPath(import.meta.url));
const app = path.resolve(here, "..");
export const PORT = Number(process.env.STRATA_E2E_PORT) || 3112;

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
  webServer: {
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
      // The committed recording of the presenter path; the tests only read it.
      STRATA_RECORDINGS_DIR: path.join(here, "fixtures", "recording"),
    },
  },
});
