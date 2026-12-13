import { mkdtempSync, writeFileSync } from "node:fs";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import express from "express";
import { afterEach, describe, expect, test } from "vitest";
import { registerPrivateRoutes } from "../routes/private";

// The optional private content: served only where the target turns it on AND the file is there. A stand-in file with made-up
// content is used here; the real one is never in the repository.
const FILE = "step:\n  id: example-step\n  title: Example\n  seconds: 10\nexplainer:\n  headline: h\n  lead: l\nitems:\n  - { quarter: Q1, title: t }\n";

async function ask(opts: { file: boolean; enabled?: boolean }): Promise<number> {
  const dir = mkdtempSync(path.join(tmpdir(), "strata-private-"));
  if (opts.file) writeFileSync(path.join(dir, "roadmap.yaml"), FILE);
  const app = express();
  registerPrivateRoutes(app, { dir, enabled: opts.enabled });
  const server = app.listen(0);
  try {
    const port = (server.address() as AddressInfo).port;
    const res = await fetch(`http://127.0.0.1:${port}/api/strata/private/roadmap`);
    if (res.status === 200) expect((await res.json()).items).toHaveLength(1);
    else expect(await res.text()).toBe("");
    return res.status;
  } finally {
    server.close();
  }
}

describe("the private roadmap route", () => {
  const was = process.env.STRATA_PRIVATE_CONTENT;
  afterEach(() => {
    if (was === undefined) delete process.env.STRATA_PRIVATE_CONTENT;
    else process.env.STRATA_PRIVATE_CONTENT = was;
  });

  test("the file is there and the target allows it: it is served", async () => {
    expect(await ask({ file: true, enabled: true })).toBe(200);
  });

  test("the file is there and the flag is off: nothing is served", async () => {
    expect(await ask({ file: true, enabled: false })).toBe(204);
    delete process.env.STRATA_PRIVATE_CONTENT;
    expect(await ask({ file: true })).toBe(204);
    process.env.STRATA_PRIVATE_CONTENT = "0";
    expect(await ask({ file: true })).toBe(204);
  });

  test("the flag is on and there is no file: nothing is served", async () => {
    expect(await ask({ file: false, enabled: true })).toBe(204);
  });

  test("the flag in the environment turns it on, and only the value 1 does", async () => {
    process.env.STRATA_PRIVATE_CONTENT = "1";
    expect(await ask({ file: true })).toBe(200);
    process.env.STRATA_PRIVATE_CONTENT = "true";
    expect(await ask({ file: true })).toBe(204);
  });
});
