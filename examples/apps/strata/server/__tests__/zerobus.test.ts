import { mkdtempSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, expect, test } from "vitest";
import { volumeReplaySource } from "../replay/source";
import { realZerobus, resolveZerobusEndpoint, withScheme } from "../replay/zerobus";

function fakeFetch(handler: (url: string) => Response) {
  const calls: string[] = [];
  const fn = (async (url: string | URL | Request) => {
    calls.push(String(url));
    return handler(String(url));
  }) as typeof fetch;
  return { fn, calls };
}
const auth = async () => new Headers({ Authorization: "Bearer t" });

describe("the Zerobus endpoint is asked of the workspace", () => {
  test("it is https://<workspace id>.zerobus.<region>.cloud.databricks.com, from the org-id header and the metastore region", async () => {
    const f = fakeFetch((url) =>
      url.endsWith("/scim/v2/Me") ? new Response("{}", { headers: { "x-databricks-org-id": "1234567890" } }) : new Response(JSON.stringify({ region: "us-west-2" })),
    );
    const e = await resolveZerobusEndpoint({ host: "https://ws.example.test", authHeaders: auth, fetch: f.fn });
    expect(e).toBe("https://1234567890.zerobus.us-west-2.cloud.databricks.com");
    expect(f.calls).toEqual(["https://ws.example.test/api/2.0/preview/scim/v2/Me", "https://ws.example.test/api/2.1/unity-catalog/metastore_summary"]);
  });

  test("a setting wins, and gets its scheme", async () => {
    const f = fakeFetch(() => new Response("{}"));
    expect(await resolveZerobusEndpoint({ host: "https://h", authHeaders: auth, fetch: f.fn, override: "1.zerobus.us-east-1.cloud.databricks.com/" })).toBe("https://1.zerobus.us-east-1.cloud.databricks.com");
    expect(f.calls).toHaveLength(0);
    expect(withScheme("https://x")).toBe("https://x");
  });

  test("with no workspace id or no region it says to set the endpoint", async () => {
    const noId = fakeFetch(() => new Response("{}"));
    await expect(resolveZerobusEndpoint({ host: "https://h", authHeaders: auth, fetch: noId.fn })).rejects.toThrow(/STRATA_ZEROBUS_ENDPOINT/);
    const noRegion = fakeFetch((url) => (url.endsWith("/Me") ? new Response("{}", { headers: { "x-databricks-org-id": "1" } }) : new Response("{}", { status: 403 })));
    await expect(resolveZerobusEndpoint({ host: "https://h", authHeaders: auth, fetch: noRegion.fn })).rejects.toThrow(/region/);
  });
});

describe("the SDK stream", () => {
  test("opens a JSON stream on the table as the service principal, and sends each record without waiting for its acknowledgement", async () => {
    const seen: unknown[] = [];
    let created: unknown[] = [];
    class FakeSdk {
      constructor(
        public endpoint: string,
        public url: string,
      ) {
        seen.push([endpoint, url]);
      }
      async createStream(...args: unknown[]) {
        created = args;
        return { ingestRecordOffset: async (r: unknown) => (seen.push(r), 1n), flush: async () => {}, close: async () => {} };
      }
    }
    const z = realZerobus({ endpoint: "https://1.zerobus.r.cloud.databricks.com", workspaceUrl: "https://ws", table: "c.s.telemetry_raw", clientId: "id", clientSecret: "secret" }, async () => ({ default: { ZerobusSdk: FakeSdk } }));
    const stream = await z.open();
    await stream.send({ gauge_id: "g", ts: 1, ingested_at: "2026-12-12T10:00:00.000Z", payload: "{}" });
    expect(seen[0]).toEqual(["https://1.zerobus.r.cloud.databricks.com", "https://ws"]);
    expect(created).toEqual([{ tableName: "c.s.telemetry_raw" }, "id", "secret", { recordType: 0 }]);
    expect(seen[1]).toEqual({ gauge_id: "g", ts: 1, ingested_at: "2026-12-12T10:00:00.000Z", payload: "{}" });
  });
});

describe("reading the replay file", () => {
  const line = JSON.stringify({ gauge_id: "g", ts: "t", lon: 1, lat: 2, parameter: "p", unit: "u", value: 3, site_name: "s" });

  test("a local file is read as is", async () => {
    const dir = mkdtempSync(path.join(os.tmpdir(), "strata-replay-"));
    const file = path.join(dir, "usgs_x.jsonl");
    writeFileSync(file, line);
    expect(await volumeReplaySource({ file }).read()).toBe(line);
  });

  test("a Volume folder is listed with the Files API and the newest usgs file is read", async () => {
    const f = fakeFetch((url) =>
      url.includes("/fs/directories/")
        ? new Response(JSON.stringify({ contents: [{ name: "usgs_2026-12-01.jsonl" }, { name: "usgs_2026-12-09.jsonl" }, { name: "sub", is_directory: true }] }))
        : new Response(line),
    );
    const src = volumeReplaySource({ volumeDir: "/Volumes/c/s/v", api: { host: "https://ws", authHeaders: auth, fetch: f.fn } });
    expect(await src.read()).toBe(line);
    expect(f.calls).toEqual(["https://ws/api/2.0/fs/directories/Volumes/c/s/v/replay", "https://ws/api/2.0/fs/files/Volumes/c/s/v/replay/usgs_2026-12-09.jsonl"]);
    expect(src.describe()).toBe("/Volumes/c/s/v/replay/usgs_2026-12-09.jsonl");
  });

  test("a folder with no replay file, and a refused read, are errors that name the path", async () => {
    const empty = fakeFetch(() => new Response(JSON.stringify({ contents: [{ name: "notes.txt" }] })));
    await expect(volumeReplaySource({ volumeDir: "/Volumes/c/s/v", api: { host: "https://ws", authHeaders: auth, fetch: empty.fn } }).read()).rejects.toThrow(/no usgs_\*\.jsonl in \/Volumes\/c\/s\/v\/replay/);
    const denied = fakeFetch(() => new Response("no", { status: 403 }));
    await expect(volumeReplaySource({ file: "/Volumes/c/s/v/replay/usgs_1.jsonl", api: { host: "https://ws", authHeaders: auth, fetch: denied.fn } }).read()).rejects.toThrow(/403/);
  });
});
