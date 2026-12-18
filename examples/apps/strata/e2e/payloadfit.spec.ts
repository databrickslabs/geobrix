// The VARIANT payload panel with the readings a live run lands: full-precision floats and a long site name, about 240 characters a row, where the
// committed recording's rows are short (about 160). Every payload has to fit its cell whole at both sizes of the room: the layout audit
// calls a cell that cuts words off a finding, and a presenter reading the VARIANT should not have to hover for its end.
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { expect, test } from "@playwright/test";
import { tableFromArrays, tableToIPC } from "apache-arrow";
import { audit } from "./layoutAudit";
import { hashOf, openApp, steps, THEMES, VIEWPORTS, watch } from "./helpers";

const here = path.dirname(fileURLToPath(import.meta.url));
const RECORDED = JSON.parse(readFileSync(path.join(here, "fixtures/recording/e2e/000047-1b481eb93a3f.json"), "utf8")) as { headers: Record<string, string> };

/** What the panel's rows hold live: the payload as the Zerobus stream landed it, floats at full precision. */
const LIVE = [
  { id: "FX0004", value: "32.58861111111111", lon: "-103.78333333333333", lat: "31.900277777777777", site: "Delaware River near Red Bluff, Loving County, TX (USGS 08408500)" },
  { id: "FX0003", value: "16.380000000000003", lon: "-103.62472222222223", lat: "31.521666666666665", site: "Toyah Creek near Pecos, Reeves County, TX" },
  { id: "FX0002", value: "131.96000000000001", lon: "-104.03111111111112", lat: "32.04194444444444", site: "Pecos River below Red Bluff Reservoir, NM" },
  { id: "FX0001", value: "56.98333333333333", lon: "-103.93583333333334", lat: "31.835555555555555", site: "Pecos River near Orla" },
  { id: "FX0008", value: "1067.0500000000002", lon: "-103.64388888888889", lat: "31.88111111111111", site: "Pecos River at Mentone, Loving County" },
];

const ARROW = tableToIPC(
  tableFromArrays({
    gauge_id: LIVE.map((r) => r.id),
    ingested_at: LIVE.map((_, i) => 1797305897514000 - i * 301000),
    // The text as the stream landed it: the numbers are written out, not parsed and printed again.
    payload: LIVE.map((r) => `{"value":${r.value},"unit":"ft3/s","parameter":"00060","lon":${r.lon},"lat":${r.lat},"site_name":${JSON.stringify(r.site)},"source_ts":"2026-12-10T06:45:00+00:00"}`),
    value: Float64Array.from(LIVE.map((r) => Number(r.value))),
    site: LIVE.map((r) => r.site),
  }),
  "stream",
);

for (const viewport of VIEWPORTS) {
  for (const theme of THEMES) {
    test(`long live payloads fit their cells whole: ${theme} theme at ${viewport.width}x${viewport.height}`, async ({ page }) => {
      const w = watch(page);
      await page.setViewportSize(viewport);
      await page.route("**/api/live/query/payload_sample", (route) => route.fulfill({ status: 200, headers: RECORDED.headers, body: Buffer.from(ARROW) }));
      await openApp(page, { theme, hash: hashOf("tel-variant"), stepByStep: false });
      await expect(page.locator(".app")).toHaveAttribute("data-step", "tel-variant");
      await expect(page.locator(".payload-json code")).toHaveCount(LIVE.length);
      expect(steps().some((s) => s.id === "tel-variant")).toBe(true);
      // Whole: no payload is clamped (its content is no taller than its box), and the audit finds nothing at the step.
      const clamped = await page.locator(".payload-json code").evaluateAll((cs) => cs.map((c) => `${c.scrollWidth}x${c.scrollHeight} in ${c.clientWidth}x${c.clientHeight}`).filter((_, i) => cs[i].scrollHeight > cs[i].clientHeight + 1 || cs[i].scrollWidth > cs[i].clientWidth + 1));
      expect(clamped, "payloads cut off").toEqual([]);
      expect(await audit(page, { scope: ".app", allow: [] })).toEqual([]);
      expect(w.errors).toEqual([]);
    });
  }
}
