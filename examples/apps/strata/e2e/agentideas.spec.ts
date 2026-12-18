// The Agent dock's ideas: the Suggestions (the validated questions the map in view is about) and Genie recommends (the questions the pre-show checked, and fresh
// ideas asked now). Recorded mode, the committed e2e recording, except where a test stands in Genie itself to hold its answer back.
import AxeBuilder from "@axe-core/playwright";
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, THEMES, VIEWPORTS } from "./helpers";

const surface = (page: Page) => page.locator(".map-surface").first();
const attr = async (page: Page, name: string) => (await surface(page).getAttribute(name)) ?? "";
const go = async (page: Page, id: string) => {
  await page.evaluate((h) => (window.location.hash = h), hashOf(id));
  await expect(page.locator(".app")).toHaveAttribute("data-step", id);
};
/** Where the map's camera is. */
const camera = (page: Page) => page.evaluate(() => { const m = (window as unknown as { __strataMap: { getCenter(): { lng: number; lat: number }; getZoom(): number; isMoving(): boolean } }).__strataMap; return { lng: m.getCenter().lng, lat: m.getCenter().lat, zoom: m.getZoom(), moving: m.isMoving() }; });

const dock = (page: Page) => page.locator(".genie-dock");
const open = async (page: Page, id: string, o: { recorded?: boolean } = {}) => {
  await openApp(page, { hash: hashOf(id), stepByStep: false, ...o });
  await page.keyboard.press("/");
  await expect(dock(page)).toHaveAttribute("data-state", "open");
};
const suggestBtn = (page: Page) => page.locator('button[data-ideas-btn="suggest"]');
const genieBtn = (page: Page) => page.locator('button[data-ideas-btn="genie"]');
const suggestions = (page: Page) => page.locator("button[data-suggest]");

test("Suggestions: a ✦ beside the chips lists three to five questions for the layers of the map, under a header that names them", async ({ page }) => {
  await open(page, "reg-zoom");
  await suggestBtn(page).click();
  const head = page.locator('[data-ideas="suggest"] .agent-ideas-head');
  await expect(head).toHaveText(/^For .+ on this map$/);
  await expect(head).toContainText(/wells/i);
  // Off the Genie step only the questions about the map's layers are offered: Basin to pad draws land, roads and wells.
  const n = await suggestions(page).count();
  expect(n).toBeGreaterThanOrEqual(1);
  expect(n).toBeLessThanOrEqual(5);
  // The questions offered are those the recording holds: asking one plays its recorded answer, and the list closes.
  const id = await suggestions(page).first().getAttribute("data-suggest");
  await suggestions(page).first().click();
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "done");
  await expect(page.locator('[data-ideas="suggest"]')).toHaveCount(0);
  expect(id).toMatch(/^q\d+$/);
});

test("Suggestions: the pill offers them too, and the list follows the map: other layers, other questions", async ({ page }) => {
  await openApp(page, { hash: hashOf("reg-zoom"), stepByStep: false });
  await page.locator("button.genie-pill-ideas").click();
  await expect(dock(page)).toHaveAttribute("data-state", "open");
  const header = page.locator('[data-ideas="suggest"] .agent-ideas-head');
  const wells = await suggestions(page).evaluateAll((els) => els.map((e) => e.getAttribute("data-suggest")));
  const wellsHeader = await header.textContent();
  await page.evaluate((h) => (window.location.hash = h), hashOf("ras-viewshed"));
  await expect(page.locator(".app")).toHaveAttribute("data-step", "ras-viewshed");
  await page.locator("button.genie-pill-ideas").click();
  await expect(header).not.toHaveText(wellsHeader ?? "");
  expect(await suggestions(page).evaluateAll((els) => els.map((e) => e.getAttribute("data-suggest")))).not.toEqual(wells);
});

test("Genie recommends: the questions the pre-show checked are there at once, each with the time it took, and a click asks it", async ({ page }) => {
  await open(page, "reg-zoom");
  await genieBtn(page).click();
  await expect(page.locator('[data-ideas="genie"] .agent-ideas-head')).toHaveText("Recommended by Genie Agent for this map");
  const chips = page.locator("button[data-recommended]");
  await expect(chips).toHaveCount(2);
  await expect(chips.first().locator(".agent-idea-meta")).toHaveText(/^\d+ s · [\d,]+ rows?/);
  await expect(page.locator("[data-fresh-wait]")).toHaveCount(0);
  // The set was played from the recording of the rehearsal, and so is the answer of the question asked.
  const text = await chips.first().locator(".agent-idea-question").innerText();
  await chips.first().click();
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "done");
  await expect(page.locator(".genie-dock textarea")).toHaveValue(text);
});

test("Genie recommends in recorded mode plays the set from the recording, marked as played", async ({ page }) => {
  const seen: string[] = [];
  page.on("response", (r) => {
    if (r.url().includes("/api/genie/recommends")) seen.push(`${r.status()} ${r.headers()["x-strata-recorded"] ?? "-"}`);
  });
  await open(page, "reg-zoom");
  await genieBtn(page).click();
  await expect(page.locator("button[data-recommended]")).toHaveCount(2);
  expect(seen[0]).toBe("200 hit");
});

test("Genie recommends: Fresh ideas asks live, counts the wait, and marks what comes back as not checked yet", async ({ page }) => {
  let asked = "";
  await page.route("**/api/genie/default/messages", async (route) => {
    asked = (JSON.parse(route.request().postData() ?? "{}") as { content: string }).content;
    await new Promise((r) => setTimeout(r, 3500));
    const message = { messageId: "m1", conversationId: "c1", spaceId: "s1", status: "COMPLETED", content: "", attachments: [{ text: { content: "I can only fetch data." } }, { attachmentId: "sq", suggestedQuestions: { questions: ["How many wells are on BLM land?", "Which operator has the most wells?", "What is the total length of roads on BLM land?", "How many new pads are in Lease A?"] } }] };
    const events = [{ type: "message_start", conversationId: "c1", messageId: "m1", spaceId: "s1" }, { type: "status", status: "ASKING_AI" }, { type: "message_result", message }];
    await route.fulfill({ status: 200, contentType: "text/event-stream", body: events.map((e) => `data: ${JSON.stringify(e)}\n\n`).join("") });
  });
  await open(page, "reg-zoom", { recorded: false });
  await genieBtn(page).click();
  await page.locator("button[data-fresh]").click();
  const wait = page.locator("[data-fresh-wait]");
  await expect(wait).toHaveText(/^Genie is thinking… \d+ s$/);
  const first = Number(/(\d+) s/.exec((await wait.textContent()) ?? "")![1]);
  await expect.poll(async () => Number(/(\d+) s/.exec((await wait.textContent()) ?? "0 s")![1]), { timeout: 5000 }).toBeGreaterThan(first);
  await expect(wait).toHaveCount(0, { timeout: 10_000 });
  const fresh = page.locator("button[data-fresh-idea]");
  // the first asks for what the Trust land chip asks (the wells on public land), and the last is about a lease this map does not show: neither is offered
  await expect(fresh).toHaveCount(2);
  await expect(fresh.locator(".agent-idea-question")).toHaveText(["Which operator has the most wells?", "What is the total length of roads on BLM land?"]);
  await expect(fresh.first().locator(".agent-idea-unchecked")).toHaveText("not checked yet");
  // The ask for ideas carries the note on the map area after its words (the switch is on).
  const [words, note] = asked.split("\n\n");
  expect(note).toMatch(/^Answer for this map area only: POLYGON\(\(/);
  expect(words).toMatch(/^This map shows .+ over .+\. Suggest three specific questions, naming places or numbers, each answerable with one query\. Every question must be about .+\. Don't suggest these, the app already asks them: .+\.$/);
  expect(words).not.toMatch(/\bnear\b/i);
});

test("Genie recommends: with nothing checked for the map and no fresh idea, the curated Suggestions stand in", async ({ page }) => {
  await page.route("**/api/genie/default/messages", async (route) => {
    const message = { messageId: "m1", conversationId: "c1", spaceId: "s1", status: "COMPLETED", content: "", attachments: [{ text: { content: "I can only fetch data." } }] };
    const events = [{ type: "message_start", conversationId: "c1", messageId: "m1", spaceId: "s1" }, { type: "message_result", message }];
    await route.fulfill({ status: 200, contentType: "text/event-stream", body: events.map((e) => `data: ${JSON.stringify(e)}\n\n`).join("") });
  });
  await open(page, "ras-viewshed", { recorded: false });
  await genieBtn(page).click();
  const fallback = page.locator('[data-fallback="1"]');
  await expect(fallback).toContainText("Genie has no checked questions for this map yet");
  await expect(page.locator("button[data-recommended]")).toHaveCount(0);
  expect(await fallback.locator("button[data-suggest]").count()).toBeGreaterThanOrEqual(1);
  await page.locator("button[data-fresh]").click();
  await expect(page.locator("[data-fresh-wait]")).toHaveCount(0, { timeout: 10_000 });
  await expect(fallback).toBeVisible();
});

for (const theme of THEMES) {
  for (const vp of VIEWPORTS) {
    test(`axe: Genie recommends open, ${theme} theme, ${vp.width}x${vp.height}`, async ({ page }) => {
      await page.setViewportSize(vp);
      await openApp(page, { theme, hash: hashOf("reg-zoom"), stepByStep: false });
      await page.keyboard.press("/");
      await genieBtn(page).click();
      await expect(page.locator("button[data-recommended]")).toHaveCount(2);
      const violations = (await new AxeBuilder({ page }).include(".genie-dock").analyze()).violations
        .filter((v) => v.impact === "serious" || v.impact === "critical")
        .map((v) => `${v.id}: ${v.nodes.slice(0, 3).map((n) => n.target.join(" ")).join(" | ")}`);
      expect(violations).toEqual([]);
    });
  }
}

test("Imagery & slope: no chip and no suggestion is about the gauges, which the map does not draw", async ({ page }) => {
  await openApp(page, { hash: "#raster/imagery-and-slope", stepByStep: false });
  await page.keyboard.press("/");
  await expect(dock(page)).toHaveAttribute("data-state", "open");
  const chips = await page.locator("button[data-question]").evaluateAll((els) => els.map((e) => `${e.getAttribute("data-question")} ${e.textContent} ${e.getAttribute("data-tip")}`));
  expect(chips.length).toBeGreaterThan(0);
  for (const c of chips) expect(c, c).not.toMatch(/gauge/i);
  await suggestBtn(page).click();
  const texts = await suggestions(page).evaluateAll((els) => els.map((e) => e.textContent ?? ""));
  expect(texts.length).toBeGreaterThan(0);
  for (const t of texts) expect(t, t).not.toMatch(/gauge/i);
  expect(await page.locator('[data-ideas="suggest"] .agent-ideas-head').textContent()).not.toMatch(/gauge/i);
});

test("Change: nothing is suggested for the acres of new disturbance, the new pads or the pads with no well, which the card above already shows", async ({ page }) => {
  await openApp(page, { hash: "#raster/change", stepByStep: false });
  await page.keyboard.press("/");
  await suggestBtn(page).click();
  const texts = await suggestions(page).evaluateAll((els) => els.map((e) => e.textContent ?? ""));
  expect(texts.length).toBeGreaterThan(0);
  for (const t of texts) {
    expect(t, t).not.toMatch(/acres? of new (disturbance|ground)/i);
    expect(t, t).not.toMatch(/how many new pads/i);
  }
  await expect(page.locator('.change-card [data-figure="acres"]')).toBeVisible();
});

test("Micro-relief: when Genie suggests nothing the list says so, keeps the curated suggestions that fit, and never says 0 fresh ideas", async ({ page }) => {
  let asks = 0;
  await page.route("**/api/genie/default/messages", async (route) => {
    asks++;
    const message = { messageId: "m1", conversationId: "c1", spaceId: "s1", status: "COMPLETED", content: "", attachments: [{ text: { content: "I can only fetch data from the available tables." } }, { attachmentId: "x" }] };
    const events = [{ type: "message_start", conversationId: "c1", messageId: "m1", spaceId: "s1" }, { type: "message_result", message }];
    await route.fulfill({ status: 200, contentType: "text/event-stream", body: events.map((e) => `data: ${JSON.stringify(e)}\n\n`).join("") });
  });
  await open(page, "ras-micro", { recorded: false });
  await genieBtn(page).click();
  await page.locator("button[data-fresh]").click();
  await expect(page.locator("[data-fresh-none]")).toHaveText("Genie had no new questions for this map.");
  expect(asks).toBe(2);
  await expect(page.locator('[data-ideas="genie"]')).not.toContainText(/\b0 fresh ideas/i);
  expect(await page.locator('[data-fallback="1"] button[data-suggest]').count()).toBeGreaterThanOrEqual(1);
});

test("Reset map on the Genie step: the cells leave the map, the camera is back at the step's view, and the question stays in the history", async ({ page }) => {
  await openApp(page, { hash: hashOf("agent-genie"), query: "e2e=1", stepByStep: false });
  await expect(dock(page)).toHaveAttribute("data-state", "open");
  await page.waitForTimeout(1500);
  await expect.poll(async () => (await camera(page)).moving, { timeout: 15_000 }).toBe(false);
  const home = await camera(page);
  await page.locator('button[data-question="q12"]').click();
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "done");
  await expect.poll(() => attr(page, "data-answer-places")).toBe("10");
  await expect(page.locator(".genie-head [data-answer-chip]")).toHaveText("↺ Reset map");
  await page.evaluate(() => (window as unknown as { __strataMap: { jumpTo(o: object): void } }).__strataMap.jumpTo({ center: [-101, 30], zoom: 6 }));
  const reset = page.locator("button[data-reset-map]");
  await expect(reset).toHaveText("Reset map");
  expect(await reset.getAttribute("data-tip")).toBe("Reset map\nClear the answer from the map and go back to this step's view");
  await reset.click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("");
  await expect(page.locator('.map-legend li[data-layer="answer"]')).toHaveCount(0);
  await expect(page.locator("button[data-reset-map]")).toHaveCount(0);
  await expect(page.locator(".genie-head [data-answer-chip]")).toHaveCount(0);
  await expect.poll(async () => Math.abs((await camera(page)).zoom - home.zoom), { timeout: 15_000 }).toBeLessThan(0.15);
  const back = await camera(page);
  expect(Math.abs(back.lng - home.lng)).toBeLessThan(0.05);
  expect(Math.abs(back.lat - home.lat)).toBeLessThan(0.05);
  // The conversation stays: Q12 is in the history and shows the cells again with no new question.
  await expect(page.locator("button.agent-earlier[data-history]").first()).toBeVisible();
  await page.locator("button.agent-earlier[data-history]").first().click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("10");
});

test("Reset map on another step: Change draws the pads of the answer, and Reset map takes them off and puts the camera and the layers back", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-change"), query: "e2e=1", stepByStep: false });
  await page.keyboard.press("/");
  await page.waitForTimeout(1500);
  const home = await camera(page);
  await page.locator('button[data-question="q3"]').click();
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "done");
  await expect.poll(() => attr(page, "data-focus")).toMatch(/^change:/);
  await page.evaluate(() => (window as unknown as { __strataMap: { jumpTo(o: object): void } }).__strataMap.jumpTo({ center: [-101, 30], zoom: 7 }));
  await page.locator("button[data-reset-map]").click();
  await expect.poll(() => attr(page, "data-focus")).toBe("");
  await expect.poll(async () => Math.abs((await camera(page)).zoom - home.zoom), { timeout: 15_000 }).toBeLessThan(0.15);
  expect(Math.abs((await camera(page)).lng - home.lng)).toBeLessThan(0.05);
  await expect(page.locator("button.agent-earlier[data-history]").first()).toBeVisible();
});

test("An answer asked on one map step is drawn there, not carried to the next: the pill there says it is ready, and the Agent step has it", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-change"), stepByStep: false });
  await page.keyboard.press("/");
  await page.locator('button[data-question="q3"]').click();
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "done");
  await expect.poll(() => attr(page, "data-focus")).toMatch(/^change:/);
  await go(page, "tel-replay");
  // The dock is minimized there and the map draws none of it: the pill says an answer is ready.
  await expect(dock(page)).toHaveAttribute("data-state", "min");
  expect(await attr(page, "data-answer-places")).toBe("");
  expect(await attr(page, "data-focus")).toBe("");
  await expect(page.locator(".genie-pill")).toHaveText("Answer ready · back to Agent");
  await expect(page.locator(".genie-pill-chip")).toHaveCount(0);
  // Back on the map it was asked on, it opens with its own layers; the Agent step draws the answer.
  await go(page, "ras-change");
  expect(await attr(page, "data-focus")).toBe("");
  await go(page, "agent-genie");
  await expect.poll(() => attr(page, "data-focus")).toMatch(/^change:/);
});
