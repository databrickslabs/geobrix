// A gauge answer to a question that asks for a circle is drawn as the circle, even when Genie's SQL did not return one: the app draws it from the gauge's place.
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, watch } from "./helpers";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const GAUGE = Object.keys((JSON.parse(readFileSync(path.join(HERE, "../client/src/map/places.json"), "utf8")) as { gauges: Record<string, unknown> }).gauges)[0];
const surface = (page: Page) => page.locator(".map-surface").first();

/** Genie answers with the metrics of one gauge and no geometry column. */
async function genie(page: Page): Promise<void> {
  await page.route("**/api/genie/default/messages", async (route) => {
    const events = [
      { type: "message_start", conversationId: "conv-1", messageId: "m1", spaceId: "s1" },
      { type: "message_result", message: { status: "COMPLETED", content: "Done.", attachments: [{ query: { query: "SELECT gauge_id, metric, value FROM t" } }, { text: { content: "The ground." } }] } },
      {
        type: "query_result",
        data: {
          manifest: { schema: { columns: [{ name: "gauge_id" }, { name: "metric" }, { name: "value" }] } },
          result: { data_array: [[GAUGE, "mean_slope_pct", "1.07"], [GAUGE, "min_elevation_m", "744.05"]] },
        },
      },
    ];
    await route.fulfill({ status: 200, contentType: "text/event-stream", body: events.map((e) => `data: ${JSON.stringify(e)}\n\n`).join("") });
  });
}

test("Q1 draws the 2 km circle round the gauge it names when Genie's SQL returned no circle", async ({ page }) => {
  const w = watch(page);
  await genie(page);
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false, query: "e2e=1" });
  await page.locator('button[data-question="q1"]').click();
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "done");
  await expect.poll(async () => (await surface(page).getAttribute("data-answer-places")) ?? "").toBe("2");
  await expect(page.locator('.map-legend li[data-layer="answer"]')).toContainText("An area the answer names");
  expect(w.errors, "console errors").toEqual([]);
});

test("a question that asks for no circle keeps the gauge as a dot", async ({ page }) => {
  await genie(page);
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false, query: "e2e=1" });
  await page.locator(".agent textarea").fill("What is the ground like at the lowest falling stream gauge?");
  await page.locator(".genie-dock").getByRole("button", { name: /^Ask$/ }).click();
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "done");
  await expect.poll(async () => (await surface(page).getAttribute("data-answer-places")) ?? "").toBe("2");
  await expect(page.locator('.map-legend li[data-layer="answer"]')).toContainText("A place the answer names");
});
