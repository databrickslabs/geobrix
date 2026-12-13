// The products of a lease: each COG is a download the app streams, found by the lease and the kind, never by a path.
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { expect, test } from "@playwright/test";
import { hashOf, openApp, watch } from "./helpers";

const here = path.dirname(fileURLToPath(import.meta.url));
const rows = JSON.parse(readFileSync(path.resolve(here, "../fixtures/queries/aoi_products.json"), "utf8")) as { aoi_name: string; kind: string; bytes: number }[];

test("each product downloads as a GeoTIFF named for its lease and kind", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("ras-download"), query: "e2e=1" });
  await expect(page.locator("[data-product]")).toHaveCount(rows.length);
  for (const r of rows) {
    const [download] = await Promise.all([page.waitForEvent("download"), page.locator(`[data-product="${r.aoi_name}/${r.kind}"] a`).click()]);
    expect(download.suggestedFilename()).toBe(`${r.aoi_name}_${r.kind}.tif`);
    const file = await download.path();
    const head = readFileSync(file).subarray(0, 4);
    // A TIFF starts with II*\0 (or MM\0*).
    expect([...head]).toEqual([0x49, 0x49, 0x2a, 0x00]);
  }
  expect(w.errors).toEqual([]);
});

test("in recorded mode the download is still a GET that goes through, and a client cannot name a path", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-download"), query: "e2e=1" });
  const ok = await page.request.get("/api/products/hero/dem", { headers: { "x-strata-recorded": "1" } });
  expect(ok.status()).toBe(200);
  expect(ok.headers()["content-type"]).toBe("image/tiff");
  expect(ok.headers()["content-disposition"]).toBe('attachment; filename="hero_dem.tif"');
  for (const attack of ["..%2F..%2Fetc%2Fpasswd/dem", "hero/..%2F..%2Fsecret", "hero/%2e%2e%2fdem", "%2FVolumes%2Fc%2Fs%2Fproducts%2Fhero%2Fdem.tif/x", "hero/dem%00", "nobody/dem", "hero/nothing"]) {
    const res = await page.request.get(`/api/products/${attack}`, { headers: { "x-strata-recorded": "1" } });
    expect([400, 404], attack).toContain(res.status());
    expect(res.headers()["content-type"] ?? "").not.toContain("image/tiff");
  }
  // Nothing but a GET.
  for (const method of ["post", "put", "delete"] as const) {
    const res = await page.request[method]("/api/products/hero/dem", { headers: { "x-strata-recorded": "1" } });
    expect([404, 409], method).toContain(res.status());
  }
});

test("in a room with no connection to the workspace there is no link that fails, and the sentence says why", async ({ page }) => {
  // The probe of each product fails, as it does where the app cannot reach the workspace.
  await page.route("**/api/products/**", (route) => route.abort("failed"));
  await openApp(page, { hash: hashOf("ras-download"), query: "e2e=1" });
  await expect(page.locator("[data-offline]")).toHaveText("Downloads need a live connection");
  await expect(page.locator("[data-product] a")).toHaveCount(0);
  for (const r of rows) {
    const li = page.locator(`[data-product="${r.aoi_name}/${r.kind}"]`);
    await expect(li).toContainText(`products/${r.aoi_name}/${r.kind}.tif`);
    await expect(li).toContainText(/\d+ (KB|MB)/);
  }
});

test("a HEAD of a product answers its size and reads no file", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-download"), query: "e2e=1" });
  const res = await page.request.head("/api/products/hero/dem");
  expect(res.status()).toBe(200);
  expect(Number(res.headers()["content-length"])).toBeGreaterThan(0);
  expect((await res.body()).length).toBe(0);
});
