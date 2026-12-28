// An answer lands on the map: the camera eases to fit it in the room above the open dock, and its features pulse twice, then rest. Recorded mode, the committed e2e recording.
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, watch } from "./helpers";

type Mlmap = { getBounds(): { getWest(): number; getSouth(): number; getEast(): number; getNorth(): number }; getZoom(): number; getPitch(): number; getBearing(): number; isMoving(): boolean };
const surface = (page: Page) => page.locator(".map-surface").first();
const attr = async (page: Page, name: string) => (await surface(page).getAttribute(name)) ?? "";
const camera = (page: Page) => page.evaluate(() => { const m = (window as unknown as { __strataMap: Mlmap }).__strataMap; const b = m.getBounds(); return { w: b.getWest(), s: b.getSouth(), e: b.getEast(), n: b.getNorth(), zoom: m.getZoom(), moving: m.isMoving() }; });
/** Records whether the map's pulse ran: the attribute it carries while it does. */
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

test("after Q12 the camera has eased to fit every answer cell, clear of the dock, and the pulse ran once and stopped", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false, query: "e2e=1" });
  await expect(page.locator(".genie-dock")).toHaveAttribute("data-state", "open");
  await watchPulse(page);
  // the step's own camera has come to rest: the view the fit leaves
  await expect.poll(async () => (await camera(page)).moving, { timeout: 15000 }).toBe(false);
  const before = await camera(page);
  await page.locator('button[data-question="q12"]').click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("10");
  const [bw, bs, be, bn] = (await attr(page, "data-answer-bounds")).split(",").map(Number);
  // the fit starts a moment after the answer lands (the dock settles first), and the step's own view may already hold the cells: a camera at rest that holds them
  // proves nothing until it has left the view it opened on, so wait for the ease to begin ...
  await expect.poll(async () => Math.abs((await camera(page)).zoom - before.zoom), { timeout: 15000 }).toBeGreaterThan(0.3);
  // ... then the camera comes to rest on a view that holds the cells
  await expect.poll(async () => (await camera(page)).moving, { timeout: 15000 }).toBe(false);
  await expect.poll(async () => { const c = await camera(page); return c.w <= bw && c.s <= bs && c.e >= be && c.n >= bn; }, { timeout: 15000 }).toBe(true);
  const after = await camera(page);
  expect(after.zoom).toBeLessThanOrEqual(14.01);
  expect(after.zoom).not.toBeCloseTo(before.zoom, 1);
  // clear of the open dock: the cells are in the part of the canvas above it (the dock's top edge is in the canvas' pixels)
  const clear = await page.evaluate(
    ({ bw, bs, be, bn }) => {
      const m = (window as unknown as { __strataMap: { project(p: number[]): { x: number; y: number } } }).__strataMap;
      const dock = document.querySelector(".genie-dock")!.getBoundingClientRect();
      const host = document.querySelector(".map-surface")!.getBoundingClientRect();
      const south = m.project([bw, bs]);
      const north = m.project([be, bn]);
      return { southEdge: host.top + Math.max(south.y, north.y), dockTop: dock.top };
    },
    { bw, bs, be, bn },
  );
  expect(clear.southEdge, "the cells end above the dock").toBeLessThanOrEqual(clear.dockTop + 2);
  // the pulse ran once, and is over
  await expect.poll(() => pulsed(page)).toBe(1);
  await expect.poll(() => attr(page, "data-pulse"), { timeout: 5000 }).toBe("");
  expect(w.errors, "console errors").toEqual([]);
});

test("a focus pulses too: the wells of Q7 flash, then rest as the focus", async ({ page }) => {
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false, query: "e2e=1" });
  await watchPulse(page);
  await page.locator('button[data-question="q7"]').click();
  await expect.poll(() => attr(page, "data-focus")).toBe("wells:16");
  await expect.poll(() => pulsed(page)).toBeGreaterThanOrEqual(1);
  await expect.poll(() => attr(page, "data-pulse"), { timeout: 5000 }).toBe("");
  expect(await attr(page, "data-focus")).toBe("wells:16");
});

test("with reduced motion the answer is fitted at once and nothing pulses", async ({ page }) => {
  await page.emulateMedia({ reducedMotion: "reduce" });
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false, query: "e2e=1" });
  await watchPulse(page);
  await page.locator('button[data-question="q12"]').click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("10");
  await page.waitForTimeout(2000);
  expect(await pulsed(page)).toBe(0);
});

test("a single place does not take the camera past z14", async ({ page }) => {
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false, query: "e2e=1" });
  // Q1 draws one circle round a gauge
  await page.locator('button[data-question="q1"]').click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("1");
  await expect.poll(async () => (await camera(page)).moving, { timeout: 15000 }).toBe(false);
  expect((await camera(page)).zoom).toBeLessThanOrEqual(14.01);
});

test("an earlier answer shown again from the dock is fitted again", async ({ page }) => {
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false, query: "e2e=1" });
  const opened = await camera(page);
  await page.locator('button[data-question="q12"]').click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("10");
  // the fit starts a moment after the answer lands: wait for the camera to leave the step's view, then to rest
  await expect.poll(async () => Math.abs((await camera(page)).zoom - opened.zoom), { timeout: 15000 }).toBeGreaterThan(0.3);
  await expect.poll(async () => (await camera(page)).moving, { timeout: 15000 }).toBe(false);
  const first = await camera(page);
  await page.locator('button[data-question="q1"]').click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("1");
  await expect.poll(async () => (await camera(page)).moving, { timeout: 15000 }).toBe(false);
  await page.locator("button.agent-earlier").first().click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("10");
  await expect.poll(async () => { const c = await camera(page); return !c.moving && Math.abs(c.zoom - first.zoom) < 0.3; }, { timeout: 15000 }).toBe(true);
});
