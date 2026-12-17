// The Genie Agent's dock follows the layers on the map: the chips and Suggestions re-rank as layers are switched off in the legend or added with + Layers, and fresh ideas are
// asked about the layers on the map, marked as for the earlier map when the layers change, and refreshed on request.
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, watch } from "./helpers";

const dock = (page: Page) => page.locator(".genie-dock");
const open = async (page: Page, id: string, o: { recorded?: boolean } = {}) => {
  await openApp(page, { hash: hashOf(id), stepByStep: false, query: "e2e=1", ...o });
  await page.keyboard.press("/");
  await expect(dock(page)).toHaveAttribute("data-state", "open");
};
const chips = (page: Page) => page.locator("button[data-question]").evaluateAll((els) => els.map((e) => e.getAttribute("data-question")));
const addLayer = async (page: Page, id: string) => {
  if ((await page.locator(".lg-panel").count()) === 0) await page.locator(".map-legend .lg-add").click();
  await page.locator(`.lg-panel input[data-layer="${id}"]`).check();
};
const closePanel = async (page: Page) => {
  await page.keyboard.press("Escape");
  await expect(page.locator(".lg-panel")).toHaveCount(0);
};

test("on the replay, switching the gauges off drops the gauge questions from the chips, and switching them on brings them back", async ({ page }) => {
  const w = watch(page);
  await open(page, "tel-replay");
  await expect.poll(() => chips(page)).toEqual(expect.arrayContaining(["q1", "q8"]));
  const toggle = page.locator('.map-legend li[data-layer="gauges"] button.lg-toggle');
  await toggle.click();
  await expect.poll(() => chips(page)).not.toContain("q1");
  expect(await chips(page)).not.toContain("q8");
  expect(await chips(page)).not.toContain("q5");
  await toggle.click();
  await expect.poll(() => chips(page)).toEqual(expect.arrayContaining(["q1", "q8"]));
  expect(w.errors, "console errors").toEqual([]);
});

test("on the change step, adding the public land brings its questions into the Suggestions, and the Genie step keeps its full menu", async ({ page }) => {
  await open(page, "ras-change");
  await page.locator('button[data-ideas-btn="suggest"]').click();
  const ids = () => page.locator("button[data-suggest]").evaluateAll((els) => els.map((e) => e.getAttribute("data-suggest")));
  const before = await ids();
  expect(before.length).toBeGreaterThan(0);
  expect(before).not.toContain("q9");
  await addLayer(page, "surface");
  await closePanel(page);
  await expect.poll(ids).toContain("q9");
  // the chips follow too
  expect(await chips(page)).toEqual(expect.arrayContaining(["q6", "q9"]));
  // the Genie step is the full menu: it does not follow the layers
  await page.evaluate((h) => (window.location.hash = h), hashOf("agent-genie"));
  await expect(page.locator(".app")).toHaveAttribute("data-step", "agent-genie");
  await expect.poll(() => chips(page)).toEqual(expect.arrayContaining(["q1", "q12", "q3", "q10"]));
});

test("the start question follows the layers while the box is untouched, and a typed one stays", async ({ page }) => {
  await open(page, "ras-change");
  const box = page.locator(".genie-dock textarea");
  const first = await box.inputValue();
  expect(first).not.toBe("");
  // the new ground is the step's own layer: switched off in the legend, the question about it is not the start any more
  await page.locator('.map-legend li[data-layer="change"] button.lg-toggle').click();
  await expect.poll(() => box.inputValue()).not.toBe(first);
  await page.locator('.map-legend li[data-layer="change"] button.lg-toggle').click();
  await expect.poll(() => box.inputValue()).toBe(first);
  await box.fill("How many wells are in the lease?");
  await page.locator('.map-legend li[data-layer="change"] button.lg-toggle').click();
  await addLayer(page, "surface");
  await closePanel(page);
  await expect(box).toHaveValue("How many wells are in the lease?");
});

test("fresh ideas for one map are marked as for the earlier map when the layers change, and Refresh asks about the map now", async ({ page }) => {
  const asked: string[] = [];
  await page.route("**/api/genie/default/messages", async (route) => {
    asked.push((JSON.parse(route.request().postData() ?? "{}") as { content: string }).content);
    const message = { messageId: "m1", conversationId: "c1", spaceId: "s1", status: "COMPLETED", content: "", attachments: [{ text: { content: "I can only fetch data." } }, { attachmentId: "sq", suggestedQuestions: { questions: ["Which operator has the most wells?", "What is the total length of roads on BLM land?"] } }] };
    const events = [{ type: "message_start", conversationId: "c1", messageId: "m1", spaceId: "s1" }, { type: "status", status: "ASKING_AI" }, { type: "message_result", message }];
    await route.fulfill({ status: 200, contentType: "text/event-stream", body: events.map((e) => `data: ${JSON.stringify(e)}\n\n`).join("") });
  });
  await page.setViewportSize({ width: 1920, height: 1080 });
  await open(page, "ras-change", { recorded: false });
  await page.locator('button[data-ideas-btn="genie"]').click();
  await expect(page.locator("[data-map-changed]")).toHaveCount(0);
  await page.locator("button[data-fresh]").click();
  await expect(page.locator("button[data-fresh-idea]").first()).toBeVisible();
  expect(asked).toHaveLength(1);
  await expect(page.locator("[data-fresh-stale]")).toHaveCount(0);
  // adding a layer asks nothing; it marks the ideas and offers the refresh and the cue
  await addLayer(page, "watersheds");
  await closePanel(page);
  await expect(page.locator("[data-fresh-stale]")).toContainText("for the earlier map");
  await expect(page.locator("[data-map-changed]")).toHaveText("The map has changed — ✦ Fresh ideas for this map");
  expect(asked).toHaveLength(1);
  await page.screenshot({ path: "/tmp/strata-fresh-stale.png" });
  await page.locator("[data-fresh-stale] button").click();
  await expect(page.locator("[data-fresh-stale]")).toHaveCount(0);
  expect(asked).toHaveLength(2);
  // the refreshed prompt is made of the layers on the map, the watersheds among them
  expect(asked[1]).toContain("Watersheds");
  expect(asked[0]).not.toContain("Watersheds");
  // asking again for the same layers shows what came back, and asks Genie nothing
  await page.locator("button[data-fresh]").click();
  await expect(page.locator("button[data-fresh-idea]").first()).toBeVisible();
  expect(asked).toHaveLength(2);
});
