import { mkdtempSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { expect, test } from "vitest";
import { makeRecorder } from "../recorder";
import { filesApiRoot, localRoot } from "../recordingFs";

test("a recording on a local disk is written, listed, read and cleared", async () => {
  const dir = mkdtempSync(path.join(os.tmpdir(), "strata-rec-"));
  const root = localRoot(dir);
  expect(await root.names()).toEqual([]);
  const rec = makeRecorder(root.open("one"), { sleep: async () => undefined });
  await rec.capture({ route: "/q", params: {}, status: 200, headers: {}, body: "e30=", ms: 0 });
  expect(await root.names()).toEqual(["one"]);
  expect((await makeRecorder(root.open("one")).stats()).count).toBe(1);
  expect((await rec.serve("/q", {}))?.body.toString()).toBe("{}");
  await rec.clear();
  expect(await root.names()).toEqual([]);
});

/** A Files API that keeps files in memory. */
function fakeFiles() {
  const files = new Map<string, string>();
  const dirs = new Set<string>(["/Volumes/c/s/v/recordings"]);
  const calls: string[] = [];
  const fake = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const u = new URL(String(input));
    const p = decodeURIComponent(u.pathname);
    const method = init?.method ?? "GET";
    calls.push(`${method} ${p}`);
    const auth = new Headers(init?.headers).get("authorization");
    if (auth !== "Bearer t") return new Response("no", { status: 401 });
    if (p.startsWith("/api/2.0/fs/directories")) {
      const d = p.slice("/api/2.0/fs/directories".length);
      if (method === "PUT") {
        dirs.add(d);
        return new Response(null, { status: 204 });
      }
      if (![...dirs].some((x) => x === d || x.startsWith(`${d}/`))) return new Response("{}", { status: 404 });
      const contents = [
        ...[...files].filter(([f]) => f.startsWith(`${d}/`) && !f.slice(d.length + 1).includes("/")).map(([f, v]) => ({ name: f.slice(d.length + 1), is_directory: false, file_size: v.length })),
        ...[...dirs].filter((x) => x.startsWith(`${d}/`) && !x.slice(d.length + 1).includes("/")).map((x) => ({ name: x.slice(d.length + 1), is_directory: true })),
      ];
      return Response.json({ contents });
    }
    const f = p.slice("/api/2.0/fs/files".length);
    if (method === "PUT") {
      files.set(f, String(init?.body));
      return new Response(null, { status: 204 });
    }
    if (method === "DELETE") {
      files.delete(f);
      return new Response(null, { status: 204 });
    }
    return files.has(f) ? new Response(files.get(f)) : new Response("", { status: 404 });
  }) as typeof fetch;
  return { files, dirs, calls, fetch: fake };
}

test("a recording on a Volume goes through the Files API as the app's own identity", async () => {
  const fake = fakeFiles();
  const root = filesApiRoot({ host: "https://ws.example", authHeaders: async () => new Headers({ authorization: "Bearer t" }), fetch: fake.fetch }, "/Volumes/c/s/v/recordings/");
  const rec = makeRecorder(root.open("rehearsal-dev"), { sleep: async () => undefined });
  await rec.capture({ route: "/q", params: { a: 1 }, status: 200, headers: {}, body: "e30=", ms: 0 });
  await rec.capture({ route: "/q", params: { a: 2 }, status: 200, headers: {}, body: "e30=", ms: 0 });
  expect([...fake.files.keys()].every((k) => k.startsWith("/Volumes/c/s/v/recordings/rehearsal-dev/"))).toBe(true);
  expect(fake.calls.filter((c) => c.startsWith("PUT /api/2.0/fs/directories")).length).toBe(1);
  expect(await root.names()).toEqual(["rehearsal-dev"]);
  // a new reader sees both
  expect((await makeRecorder(root.open("rehearsal-dev")).stats()).count).toBe(2);
  expect((await makeRecorder(root.open("rehearsal-dev"), { sleep: async () => undefined }).serve("/q", { a: 2 }))?.status).toBe(200);
  await rec.clear();
  expect(fake.files.size).toBe(0);
});

test("a folder that does not exist is an empty list, not an error", async () => {
  const fake = fakeFiles();
  const root = filesApiRoot({ host: "https://ws.example", authHeaders: async () => new Headers({ authorization: "Bearer t" }), fetch: fake.fetch }, "/Volumes/c/s/v/none");
  expect(await root.names()).toEqual([]);
  expect(await root.open("x").list()).toEqual([]);
});

test("a refused call is an error with the status", async () => {
  const fake = fakeFiles();
  const root = filesApiRoot({ host: "https://ws.example", authHeaders: async () => new Headers(), fetch: fake.fetch }, "/Volumes/c/s/v/recordings");
  await expect(root.names()).rejects.toThrow("401");
});
