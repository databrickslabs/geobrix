import express from "express";
import { Readable } from "node:stream";
import type { AddressInfo } from "node:net";
import { describe, expect, test } from "vitest";
import { makeProducts, PRODUCT_NAME, PRODUCT_PATH, filesApiSource, registerProductRoutes, sqlProductTable, type ProductRow, type ProductSource } from "../routes/products";
import type { SqlRunner } from "../sql/runner";

const TIF = Buffer.from("II*\0 a tiny tiff");
const ROWS: ProductRow[] = [
  { aoi: "hero", kind: "dem", path: "/Volumes/cat/sch/products/hero/dem.tif", bytes: 264_000 },
  { aoi: "escarpment", kind: "naip", path: "/Volumes/cat/sch/products/escarpment/naip.tif", bytes: 137_000_000 },
];

function source(seen: string[] = [], heads: string[] = []): ProductSource {
  return {
    async open(path) {
      seen.push(path);
      return { body: Readable.from([TIF]), length: TIF.length };
    },
    async head(path) {
      heads.push(path);
      return { length: TIF.length };
    },
  };
}

async function serve(rows: ProductRow[], src: ProductSource, root?: string) {
  const app = express();
  registerProductRoutes(app, makeProducts({ table: async () => rows, source: src, root }));
  const server = await new Promise<import("node:http").Server>((r) => {
    const x = app.listen(0, () => r(x));
  });
  return { base: `http://127.0.0.1:${(server.address() as AddressInfo).port}`, close: () => server.close() };
}

describe("a product is named by a lease and a kind, and found in the table", () => {
  test("streams the file the table names, with the name built from the two words", async () => {
    const seen: string[] = [];
    const { base, close } = await serve(ROWS, source(seen));
    try {
      const res = await fetch(`${base}/api/products/hero/dem`);
      expect(res.status).toBe(200);
      expect(res.headers.get("content-type")).toBe("image/tiff");
      expect(res.headers.get("content-disposition")).toBe('attachment; filename="hero_dem.tif"');
      expect(res.headers.get("content-length")).toBe(String(TIF.length));
      expect(Buffer.from(await res.arrayBuffer())).toEqual(TIF);
      // The path opened is the table's, whole.
      expect(seen).toEqual(["/Volumes/cat/sch/products/hero/dem.tif"]);
    } finally {
      close();
    }
  });

  test("a pair the table does not list is a 404, and nothing is opened", async () => {
    const seen: string[] = [];
    const { base, close } = await serve(ROWS, source(seen));
    try {
      for (const p of ["hero/naip", "other/dem", "escarpment/dem"]) expect((await fetch(`${base}/api/products/${p}`)).status, p).toBe(404);
      expect(seen).toEqual([]);
    } finally {
      close();
    }
  });
});

describe("a client cannot name a path", () => {
  const attacks = [
    "..%2F..%2Fetc%2Fpasswd/dem",
    "hero/..%2F..%2Fsecret",
    "hero/%2e%2e%2f%2e%2e%2fsecret",
    "hero%2Fdem/x",
    "hero/dem.tif",
    "hero/dem%00",
    "hero/dem%0a",
    "HERO/dem",
    "%2FVolumes%2Fcat%2Fsch%2Fproducts%2Fhero%2Fdem.tif/x",
    "hero/dem%2F..%2Fnaip",
    "hero/..",
    "../hero/dem",
    "hero\\dem/x",
  ];
  test.each(attacks)("%s is refused or not found, and nothing is opened", async (p) => {
    const seen: string[] = [];
    const { base, close } = await serve(ROWS, source(seen));
    try {
      const res = await fetch(`${base}/api/products/${p}`);
      expect([400, 404]).toContain(res.status);
      expect(seen).toEqual([]);
    } finally {
      close();
    }
  });

  test("the words that name a product are plain lower-case words", () => {
    for (const ok of ["hero", "escarpment", "dem", "naip_2024", "a".repeat(32)]) expect(PRODUCT_NAME.test(ok), ok).toBe(true);
    for (const bad of ["", "..", "a/b", "A", "1a", "a.b", "a b", "a\n", "a".repeat(33), "a".repeat(40)]) expect(PRODUCT_NAME.test(bad), JSON.stringify(bad)).toBe(false);
  });
});

describe("what the table may name", () => {
  test("only a tif of the products Volume, in plain segments", () => {
    expect(PRODUCT_PATH.test("/Volumes/geospatial_docs/strata/products/hero/dem.tif")).toBe(true);
    for (const bad of [
      "/Volumes/c/s/products/hero/../../../etc/passwd",
      "/Volumes/c/s/products/hero/dem.tif/../x.tif",
      "/Volumes/c/s/data/hero/dem.tif",
      "/Volumes/c/s/products/hero/dem.txt",
      "/etc/passwd",
      "file:/Volumes/c/s/products/hero/dem.tif",
      "/Volumes/c/s/products//hero/dem.tif",
      "/Volumes/c/s/products/hero/dem.tif\n",
      "/Volumes/c/s/products/hero/sub/dem.tif",
      "dbfs:/Volumes/c/s/products/hero/dem.tif",
    ])
      expect(PRODUCT_PATH.test(bad), bad).toBe(false);
  });

  test("a table that names a path outside the products Volume is not followed (403) and opens nothing", async () => {
    const seen: string[] = [];
    const { base, close } = await serve([{ aoi: "hero", kind: "dem", path: "/Volumes/c/s/data/secrets/key.tif", bytes: 1 }, { aoi: "hero", kind: "naip", path: "/Volumes/c/s/products/hero/../../x.tif", bytes: 1 }], source(seen));
    try {
      expect((await fetch(`${base}/api/products/hero/dem`)).status).toBe(403);
      expect((await fetch(`${base}/api/products/hero/naip`)).status).toBe(403);
      expect(seen).toEqual([]);
    } finally {
      close();
    }
  });
});

describe("a row opens only its own file, in the app's own folder", () => {
  test("a row whose path is the file of another lease or kind is not opened", async () => {
    const seen: string[] = [];
    const rows: ProductRow[] = [
      { aoi: "hero", kind: "dem", path: "/Volumes/cat/sch/products/escarpment/dem.tif", bytes: 1 },
      { aoi: "hero", kind: "naip", path: "/Volumes/cat/sch/products/hero/dem.tif", bytes: 1 },
    ];
    const { base, close } = await serve(rows, source(seen));
    try {
      expect((await fetch(`${base}/api/products/hero/dem`)).status).toBe(403);
      expect((await fetch(`${base}/api/products/hero/naip`)).status).toBe(403);
      expect((await fetch(`${base}/api/products/hero/dem`, { method: "HEAD" })).status).toBe(403);
      expect(seen).toEqual([]);
    } finally {
      close();
    }
  });

  test("with the app's folder set, another schema's products Volume is not opened", async () => {
    const seen: string[] = [];
    const rows: ProductRow[] = [
      { aoi: "hero", kind: "dem", path: "/Volumes/cat/other/products/hero/dem.tif", bytes: 1 },
      { aoi: "hero", kind: "naip", path: "/Volumes/cat/sch/products/hero/naip.tif", bytes: 1 },
    ];
    const { base, close } = await serve(rows, source(seen), "/Volumes/cat/sch/products/");
    try {
      expect((await fetch(`${base}/api/products/hero/dem`)).status).toBe(403);
      expect((await fetch(`${base}/api/products/hero/naip`)).status).toBe(200);
      expect(seen).toEqual(["/Volumes/cat/sch/products/hero/naip.tif"]);
    } finally {
      close();
    }
  });
});

describe("a HEAD says whether the download would work, and reads no bytes", () => {
  test("answers the headers and the size of the file, and opens nothing", async () => {
    const seen: string[] = [];
    const heads: string[] = [];
    const { base, close } = await serve(ROWS, source(seen, heads));
    try {
      const res = await fetch(`${base}/api/products/hero/dem`, { method: "HEAD" });
      expect(res.status).toBe(200);
      expect(res.headers.get("content-type")).toBe("image/tiff");
      expect(res.headers.get("content-length")).toBe(String(TIF.length));
      expect((await res.arrayBuffer()).byteLength).toBe(0);
      expect(seen).toEqual([]);
      expect(heads).toEqual(["/Volumes/cat/sch/products/hero/dem.tif"]);
      expect((await fetch(`${base}/api/products/escarpment/naip`, { method: "HEAD" })).status).toBe(200);
      expect((await fetch(`${base}/api/products/nobody/dem`, { method: "HEAD" })).status).toBe(404);
      expect((await fetch(`${base}/api/products/..%2Fx/dem`, { method: "HEAD" })).status).toBe(400);
    } finally {
      close();
    }
  });

  test("the Files API is asked with a HEAD, and a missing file is a 404", async () => {
    const methods: string[] = [];
    const mk = (status: number) => filesApiSource({ host: "https://h", authHeaders: async () => new Headers(), fetch: (async (_u: string, init: RequestInit) => (methods.push(String(init.method)), new Response(null, { status, headers: { "content-length": "99" } }))) as unknown as typeof fetch });
    expect(await mk(200).head("/Volumes/c/s/products/hero/dem.tif")).toEqual({ length: 99 });
    expect(methods).toEqual(["HEAD"]);
    await expect(mk(404).head("/Volumes/c/s/products/hero/dem.tif")).rejects.toMatchObject({ status: 404 });
    await expect(mk(500).head("/Volumes/c/s/products/hero/dem.tif")).rejects.toMatchObject({ status: 502 });
  });
});

describe("only GET", () => {
  test("a POST, a PUT and a DELETE are not routes", async () => {
    const { base, close } = await serve(ROWS, source());
    try {
      for (const method of ["POST", "PUT", "DELETE", "PATCH"]) expect((await fetch(`${base}/api/products/hero/dem`, { method })).status, method).toBe(404);
    } finally {
      close();
    }
  });
});

describe("the table and the Volume", () => {
  test("the table is read on the warehouse, once a minute", async () => {
    const calls: string[] = [];
    const runner: SqlRunner = {
      async run(sql) {
        calls.push(sql);
        return { rows: [{ aoi_name: "hero", kind: "dem", path: "/Volumes/c/s/products/hero/dem.tif", bytes: "264" }], columns: [] };
      },
    };
    let t = 0;
    const table = sqlProductTable(runner, "cat.sch", 60_000, () => t);
    expect(await table()).toEqual([{ aoi: "hero", kind: "dem", path: "/Volumes/c/s/products/hero/dem.tif", bytes: 264 }]);
    t = 30_000;
    await table();
    expect(calls).toHaveLength(1);
    t = 61_000;
    await table();
    expect(calls).toHaveLength(2);
    expect(calls[0]).toBe("SELECT aoi_name, kind, path, bytes FROM cat.sch.aoi_products");
    expect(() => sqlProductTable(runner, "cat.sch; DROP")).toThrow(/not a plain name/);
  });

  test("the Files API is asked for the table's path, as the app, and the body is streamed", async () => {
    const urls: string[] = [];
    const fetcher = (async (url: string, init: RequestInit) => {
      urls.push(`${url} ${(init.headers as Headers).get("authorization")}`);
      return new Response(TIF, { status: 200, headers: { "content-length": String(TIF.length) } });
    }) as unknown as typeof fetch;
    const s = filesApiSource({ host: "https://example.cloud.databricks.com/", authHeaders: async () => new Headers({ authorization: "Bearer t" }), fetch: fetcher });
    const { body, length } = await s.open("/Volumes/c/s/products/hero/dem.tif");
    const chunks: Buffer[] = [];
    for await (const c of body) chunks.push(Buffer.from(c));
    expect(Buffer.concat(chunks)).toEqual(TIF);
    expect(length).toBe(TIF.length);
    expect(urls).toEqual(["https://example.cloud.databricks.com/api/2.0/fs/files/Volumes/c/s/products/hero/dem.tif Bearer t"]);
  });

  test("a file the table names that is not on the Volume is a 404; any other answer is a 502", async () => {
    const mk = (status: number) => filesApiSource({ host: "https://h", authHeaders: async () => new Headers(), fetch: (async () => new Response("", { status })) as unknown as typeof fetch });
    await expect(mk(404).open("/Volumes/c/s/products/hero/dem.tif")).rejects.toMatchObject({ status: 404 });
    await expect(mk(500).open("/Volumes/c/s/products/hero/dem.tif")).rejects.toMatchObject({ status: 502 });
  });
});
