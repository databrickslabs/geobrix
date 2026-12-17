// The Agent dock's ideas: the Suggestions (the validated questions the map in view is about) and Genie recommends (the questions the pre-show checked, and fresh
// ideas asked now). Recorded mode, the committed e2e recording, except where a test stands in Genie itself to hold its answer back.
import AxeBuilder from "@axe-core/playwright";
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, THEMES, VIEWPORTS } from "./helpers";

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
  const n = await suggestions(page).count();
  expect(n).toBeGreaterThanOrEqual(3);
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
    const message = { messageId: "m1", conversationId: "c1", spaceId: "s1", status: "COMPLETED", content: "", attachments: [{ text: { content: "I can only fetch data." } }, { attachmentId: "sq", suggestedQuestions: { questions: ["How many wells are on Lease A?", "Which operator has the most pads?"] } }] };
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
  await expect(fresh).toHaveCount(2);
  await expect(fresh.first().locator(".agent-idea-unchecked")).toHaveText("not checked yet");
  expect(asked).toMatch(/^This map shows .+ over .+\. Suggest three specific questions, naming places or numbers, each answerable with one query\.$/);
  expect(asked).not.toMatch(/\bnear\b/i);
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
  expect(await fallback.locator("button[data-suggest]").count()).toBeGreaterThanOrEqual(3);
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
