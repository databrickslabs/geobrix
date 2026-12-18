// A Genie question outlives a step change: ask on the Agent step, move to another map while it runs, and the pill there counts the wait, then says the answer is ready; the Agent step
// opens again with the question and the answer, and draws the answer on its map as it first came (layers, fit, pulse). Nothing clears but Clear. Recorded mode, the committed e2e recording.
import AxeBuilder from "@axe-core/playwright";
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, ready, THEMES, watch } from "./helpers";

type Mlmap = { getBounds(): { getWest(): number; getSouth(): number; getEast(): number; getNorth(): number }; getZoom(): number; isMoving(): boolean };
const surface = (page: Page) => page.locator(".map-surface").first();
const attr = async (page: Page, name: string) => (await surface(page).getAttribute(name)) ?? "";
const layersOf = async (page: Page) => (await page.locator(".map-layer").getAttribute("data-layers")) ?? "";
const camera = (page: Page) =>
  page.evaluate(() => {
    const m = (window as unknown as { __strataMap: Mlmap }).__strataMap;
    const b = m.getBounds();
    return { w: b.getWest(), s: b.getSouth(), e: b.getEast(), n: b.getNorth(), zoom: m.getZoom(), moving: m.isMoving() };
  });
/** The map comes to rest on a view that holds the answer's places. */
const fitted = async (page: Page) => {
  const [bw, bs, be, bn] = (await attr(page, "data-answer-bounds")).split(",").map(Number);
  await expect.poll(async () => (await camera(page)).moving, { timeout: 15000 }).toBe(false);
  await expect.poll(async () => { const c = await camera(page); return c.w <= bw && c.s <= bs && c.e >= be && c.n >= bn; }, { timeout: 15000 }).toBe(true);
};
const watchPulse = (page: Page) =>
  page.evaluate(() => {
    const w = window as unknown as { __pulsed: number; __pulseOn: boolean };
    w.__pulsed = 0;
    const read = () => {
      const on = document.querySelector<HTMLElement>(".map-surface")?.dataset.pulse === "1";
      if (on && !w.__pulseOn) w.__pulsed++;
      w.__pulseOn = on;
    };
    new MutationObserver(read).observe(document.body, { attributes: true, subtree: true, attributeFilter: ["data-pulse"] });
  });
const pulsed = (page: Page) => page.evaluate(() => (window as unknown as { __pulsed: number }).__pulsed);
/** Moves to a step through its link, as the address bar does. */
const go = async (page: Page, id: string) => {
  await page.evaluate((h) => { window.location.hash = h; }, hashOf(id));
  await expect(page.locator(".app")).toHaveAttribute("data-step", id);
  await ready(page);
};
const OTHER = "ras-change";
const Q12 = 'button[data-question="q12"]';
const pill = (page: Page) => page.locator(".genie-pill");

/** Genie holds the question until the test lets it go, then the recording answers it; the browser's clock is the test's. */
async function held(page: Page): Promise<{ release: () => void; posted: () => number }> {
  let n = 0;
  let release: () => void = () => undefined;
  const gate = new Promise<void>((r) => (release = r));
  await page.route("**/api/genie/default/messages", async (route) => {
    n++;
    await gate;
    await route.continue().catch(() => undefined);
  });
  return { release, posted: () => n };
}

test("leave while Genie is answering: the pill counts the wait, then says the answer is ready; back on the Agent step it is drawn as it first came", async ({ page }) => {
  const w = watch(page);
  await page.clock.install();
  const { release, posted } = await held(page);
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false, query: "e2e=1" });
  const defaultLayers = await layersOf(page);
  await page.locator(Q12).click();
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "asking");
  await go(page, OTHER);
  const otherLayers = await layersOf(page);
  // the question is still out: the pill says so and counts
  await expect(pill(page)).toHaveAttribute("data-pill", "asking");
  await expect(pill(page)).toHaveText(/^Genie is answering · \d+ s$/);
  await page.clock.fastForward(42_000);
  await expect(pill(page)).toHaveText(/^Genie is answering · (4[2-9]|5\d) s$/);
  expect(posted()).toBe(1);
  release();
  await expect(pill(page)).toHaveAttribute("data-pill", "ready");
  await expect(pill(page)).toHaveText("Answer ready · back to Agent");
  // another map draws no answer, and keeps its own layers
  expect(await attr(page, "data-answer-places")).toBe("");
  expect(await layersOf(page)).toBe(otherLayers);
  expect(posted()).toBe(1);
  // a click goes back to the Agent step: the dock opens with the question and the answer, and the map draws it again, fitted, and pulses
  await watchPulse(page);
  await pill(page).click();
  await expect(page.locator(".app")).toHaveAttribute("data-step", "agent-genie");
  expect(await page.evaluate(() => window.location.hash)).toBe(hashOf("agent-genie"));
  await expect(page.locator(".genie-dock")).toHaveAttribute("data-state", "open");
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "done");
  await expect(page.locator(".agent textarea")).toHaveValue(/lease-sized cells/);
  await expect(page.locator(".agent-table tbody tr")).toHaveCount(10);
  await expect.poll(() => attr(page, "data-answer-places")).toBe("10");
  await expect(page.locator(".agent-places")).toHaveText("All 10 rows are on the map.");
  // the layers its question and answer name are back, over the step's own
  expect(await layersOf(page)).toContain(defaultLayers);
  expect(await layersOf(page)).toMatch(/screening/);
  await fitted(page);
  await expect.poll(() => pulsed(page)).toBeGreaterThanOrEqual(1);
  expect(posted()).toBe(1);
  expect(w.errors, "console errors").toEqual([]);
});

test("ask, wait for the answer, leave and come back: the question, the answer and its layer are there, fitted again", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false, query: "e2e=1" });
  await page.locator(Q12).click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("10");
  await fitted(page);
  const said = await page.locator(".agent-text").innerText();
  const asked = await page.locator(".agent textarea").inputValue();
  await go(page, OTHER);
  await expect(pill(page)).toHaveAttribute("data-pill", "ready");
  expect(await attr(page, "data-answer-places")).toBe("");
  await watchPulse(page);
  await go(page, "agent-genie");
  await expect(page.locator(".genie-dock")).toHaveAttribute("data-state", "open");
  await expect(page.locator(".agent textarea")).toHaveValue(asked);
  await expect(page.locator(".agent-text")).toHaveText(said);
  await expect(page.locator(".agent-table tbody tr")).toHaveCount(10);
  await expect.poll(() => attr(page, "data-answer-places")).toBe("10");
  expect(await layersOf(page)).toMatch(/screening/);
  await fitted(page);
  await expect.poll(() => pulsed(page)).toBeGreaterThanOrEqual(1);
  expect(w.errors, "console errors").toEqual([]);
});

test("a focus answer (Q7's wells) comes back focused on the Agent step", async ({ page }) => {
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false, query: "e2e=1" });
  await page.locator('button[data-question="q7"]').click();
  await expect.poll(() => attr(page, "data-focus")).toBe("wells:16");
  await go(page, OTHER);
  expect(await attr(page, "data-focus")).toBe("");
  await go(page, "agent-genie");
  await expect.poll(() => attr(page, "data-focus")).toBe("wells:16");
});

test("another map opens with its own layers and no answer, whatever Genie was asked", async ({ page }) => {
  await openApp(page, { hash: hashOf(OTHER), stepByStep: false, query: "e2e=1" });
  const own = await layersOf(page);
  await go(page, "agent-genie");
  await page.locator(Q12).click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("10");
  await go(page, OTHER);
  expect(await layersOf(page)).toBe(own);
  expect(await attr(page, "data-answer-places")).toBe("");
  expect(await attr(page, "data-focus")).toBe("");
  await expect(page.locator(".map-legend")).not.toContainText("Genie answer");
  // a step with no map between the two changes nothing either
  await go(page, "agent-wiring");
  await go(page, "agent-genie");
  await expect.poll(() => attr(page, "data-answer-places")).toBe("10");
});

test("Clear empties the question, the answer and the map, and keeps the earlier questions; Reset map keeps the conversation", async ({ page }) => {
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false, query: "e2e=1" });
  const start = await page.locator(".agent textarea").inputValue();
  const defaultLayers = await layersOf(page);
  await expect(page.locator(".genie-head [data-clear]")).toHaveCount(0);
  await page.locator('button[data-question="q1"]').click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("1");
  await page.locator(Q12).click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("10");
  // Reset map: the map goes back, the dock keeps the question and the answer
  await page.locator("button[data-reset-map]").click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("");
  await expect.poll(() => layersOf(page)).toBe(defaultLayers);
  await expect(page.locator(".agent-table tbody tr")).toHaveCount(10);
  await expect(page.locator(".agent textarea")).not.toHaveValue(start);
  // Clear: the conversation goes, the earlier question stays
  await page.locator(".genie-head [data-clear]").click();
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "idle");
  await expect(page.locator(".agent textarea")).toHaveValue(start);
  await expect(page.locator(".agent-table")).toHaveCount(0);
  await expect(page.locator(".agent-text")).toHaveCount(0);
  expect(await attr(page, "data-answer-places")).toBe("");
  await expect(page.locator(".genie-head [data-clear]")).toHaveCount(0);
  await expect(page.locator("button.agent-earlier")).toHaveCount(2);
  // an earlier question comes back from memory
  await page.locator("button.agent-earlier").first().click();
  await expect(page.locator(".agent-table tbody tr")).toHaveCount(10);
});

test("Clear on the pill of another map ends the question there; the Agent step opens empty, and the other map is untouched", async ({ page }) => {
  await page.clock.install();
  const { release } = await held(page);
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false, query: "e2e=1" });
  const start = await page.locator(".agent textarea").inputValue();
  await page.locator(Q12).click();
  await go(page, OTHER);
  const layers = await layersOf(page);
  await expect(pill(page)).toHaveAttribute("data-pill", "asking");
  await page.locator(".genie-pill-clear").click();
  await expect(pill(page)).not.toHaveAttribute("data-pill", /.+/);
  await expect(pill(page)).toContainText("Ask Genie Agent about this map…");
  await expect.poll(() => layersOf(page)).toBe(layers);
  release();
  await page.waitForTimeout(1500);
  // the answer that came after is dropped
  await expect(pill(page)).toContainText("Ask Genie Agent about this map…");
  expect(await attr(page, "data-answer-places")).toBe("");
  await go(page, "agent-genie");
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "idle");
  await expect(page.locator(".agent textarea")).toHaveValue(start);
  expect(await attr(page, "data-answer-places")).toBe("");
  await expect.poll(() => layersOf(page)).not.toMatch(/screening/);
});

const serious = async (page: Page) => (await new AxeBuilder({ page }).analyze()).violations.filter((v) => v.impact === "serious" || v.impact === "critical").map((v) => `${v.id}: ${v.nodes.slice(0, 3).map((n) => n.target.join(" ")).join(" | ")}`);

for (const theme of THEMES) {
  test(`axe: the pill answering and ready on another map, and the dock with its answer and Clear, ${theme} theme`, async ({ page }) => {
    await page.clock.install();
    const { release } = await held(page);
    await openApp(page, { theme, hash: hashOf("agent-genie"), stepByStep: false, query: "e2e=1" });
    await page.locator(Q12).click();
    await go(page, OTHER);
    await expect(pill(page)).toHaveAttribute("data-pill", "asking");
    await page.waitForTimeout(800);
    expect(await serious(page)).toEqual([]);
    release();
    await expect(pill(page)).toHaveAttribute("data-pill", "ready");
    await page.waitForTimeout(800);
    expect(await serious(page)).toEqual([]);
    await pill(page).click();
    await expect(page.locator(".agent-table tbody tr")).toHaveCount(10);
    await expect(page.locator(".genie-head [data-clear]")).toBeVisible();
    await page.waitForTimeout(1500);
    expect(await serious(page)).toEqual([]);
  });
}
