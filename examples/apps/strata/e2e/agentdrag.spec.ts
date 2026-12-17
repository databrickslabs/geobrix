// The Genie dock can be moved: its header is the handle (pointer, arrow keys, Home, double-click); the place lasts across steps and a reload; the frame of an answer keeps
// clear of the dock wherever it is. Recorded mode, the committed e2e recording.
import AxeBuilder from "@axe-core/playwright";
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, THEMES, VIEWPORTS, watch } from "./helpers";

const dock = (page: Page) => page.locator(".genie-dock");
const grip = (page: Page) => page.getByRole("button", { name: "Move the Genie dock" });
const surface = (page: Page) => page.locator(".map-surface").first();
const attr = async (page: Page, name: string) => (await surface(page).getAttribute(name)) ?? "";
const box = async (page: Page) => (await dock(page).boundingBox())!;
const centre = (page: Page) => page.evaluate(() => { const c = (window as unknown as { __strataMap: { getCenter(): { lng: number; lat: number } } }).__strataMap.getCenter(); return [c.lng, c.lat]; });
const go = async (page: Page, id: string) => {
  await page.evaluate((h) => (window.location.hash = h), hashOf(id));
  await expect(page.locator(".app")).toHaveAttribute("data-step", id);
};
const open = async (page: Page) => {
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false, query: "e2e=1" });
  await expect(dock(page)).toHaveAttribute("data-state", "open");
  await expect.poll(async () => (await box(page)).height).toBeGreaterThan(100);
};
/** Drags the header from its empty area by (dx, dy). */
const dragHeader = async (page: Page, dx: number, dy: number) => {
  const h = (await page.locator(".genie-head").boundingBox())!;
  const x = h.x + h.width * 0.55;
  const y = h.y + h.height / 2;
  await page.mouse.move(x, y);
  await page.mouse.down();
  await page.mouse.move(x + dx / 2, y + dy / 2, { steps: 4 });
  await page.mouse.move(x + dx, y + dy, { steps: 4 });
  await page.mouse.up();
};

test("the header is a labelled handle with a grab cursor; dragging it to the top-left moves the dock there and leaves the map where it was", async ({ page }) => {
  const w = watch(page);
  await open(page);
  await expect(grip(page)).toBeVisible();
  expect(await page.locator(".genie-head").evaluate((el) => getComputedStyle(el).cursor)).toBe("grab");
  const before = await box(page);
  const cam = await centre(page);
  await dragHeader(page, -3000, -3000);
  const stage = (await page.locator(".stage-host").boundingBox())!;
  await expect.poll(async () => (await box(page)).x).toBeCloseTo(stage.x, 0);
  const moved = await box(page);
  expect(moved.y).toBeCloseTo(stage.y, 0);
  expect(moved.width).toBeCloseTo(before.width, 0);
  expect(await centre(page)).toEqual(cam);
  expect(w.errors, "console errors").toEqual([]);
});

test("an answer is fitted clear of the dock moved to the top-left: its cells are right of it or below it", async ({ page }) => {
  await open(page);
  await dragHeader(page, -3000, -3000);
  await expect.poll(async () => (await box(page)).x).toBeLessThan(40);
  await page.locator('button[data-question="q12"]').click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("10");
  await expect.poll(() => page.evaluate(() => (window as unknown as { __strataMap: { isMoving(): boolean } }).__strataMap.isMoving()), { timeout: 15000 }).toBe(false);
  const [bw, bs, be, bn] = (await attr(page, "data-answer-bounds")).split(",").map(Number);
  const r = await page.evaluate(
    ({ bw, bs, be, bn }) => {
      const m = (window as unknown as { __strataMap: { project(p: number[]): { x: number; y: number } } }).__strataMap;
      const host = document.querySelector(".map-surface")!.getBoundingClientRect();
      const a = m.project([bw, bs]);
      const b = m.project([be, bn]);
      const d = document.querySelector(".genie-dock")!.getBoundingClientRect();
      return { left: host.left + Math.min(a.x, b.x), right: host.left + Math.max(a.x, b.x), top: host.top + Math.min(a.y, b.y), bottom: host.top + Math.max(a.y, b.y), dock: { right: d.right, bottom: d.bottom } };
    },
    { bw, bs, be, bn },
  );
  const clear = r.left >= r.dock.right - 2 || r.top >= r.dock.bottom - 2;
  expect(clear, `the cells (${JSON.stringify({ l: r.left, t: r.top })}) are clear of the dock (${JSON.stringify(r.dock)})`).toBe(true);
});

test("the arrow keys move the dock 16 px, Shift 64 px; Home puts it back; and the arrows do not step the talk", async ({ page }) => {
  await open(page);
  const home = await box(page);
  await grip(page).focus();
  await page.keyboard.press("ArrowLeft");
  await expect.poll(async () => Math.round(home.x - (await box(page)).x)).toBe(16);
  await page.keyboard.press("Shift+ArrowUp");
  await expect.poll(async () => Math.round(home.y - (await box(page)).y)).toBe(64);
  await expect(page.locator(".app")).toHaveAttribute("data-step", "agent-genie");
  await page.keyboard.press("Home");
  await expect.poll(async () => Math.round((await box(page)).x - home.x)).toBe(0);
  expect(Math.round(Math.abs((await box(page)).y - home.y))).toBeLessThanOrEqual(1);
});

test("a double-click on the header puts the dock back, and Escape still minimizes it", async ({ page }) => {
  await open(page);
  const home = await box(page);
  await dragHeader(page, -200, -120);
  await expect.poll(async () => Math.round(home.x - (await box(page)).x)).toBeGreaterThan(100);
  const h = (await page.locator(".genie-head").boundingBox())!;
  await page.mouse.dblclick(h.x + h.width * 0.55, h.y + h.height / 2);
  await expect.poll(async () => Math.round(Math.abs((await box(page)).x - home.x))).toBeLessThanOrEqual(1);
  await grip(page).focus();
  await page.keyboard.press("Escape");
  await expect(dock(page)).toHaveAttribute("data-state", "min");
});

test("the place lasts across a step change and a reload, and the pill is always in its own slot", async ({ page }) => {
  await open(page);
  const home = await box(page);
  await dragHeader(page, -300, -100);
  await expect.poll(async () => Math.round(home.x - (await box(page)).x)).toBeGreaterThan(200);
  const moved = await box(page);
  // the pill, on a step where the dock is minimized, is in its default slot
  await go(page, "reg-zoom");
  await expect(dock(page)).toHaveAttribute("data-state", "min");
  const pill = await box(page);
  expect(Math.abs(pill.x + pill.width / 2 - (await page.locator(".stage-host").boundingBox())!.width / 2 - (await page.locator(".stage-host").boundingBox())!.x)).toBeLessThan(200);
  await page.keyboard.press("/");
  await expect(dock(page)).toHaveAttribute("data-state", "open");
  await expect.poll(async () => Math.round(Math.abs((await box(page)).x - moved.x))).toBeLessThanOrEqual(1);
  expect(Math.round(Math.abs((await box(page)).y - moved.y))).toBeLessThanOrEqual(1);
  // a reload keeps it
  await go(page, "agent-genie");
  await page.reload();
  await expect(dock(page)).toHaveAttribute("data-state", "open");
  await expect.poll(async () => Math.round(Math.abs((await box(page)).x - moved.x))).toBeLessThanOrEqual(2);
});

for (const vp of VIEWPORTS) {
  test(`the moved dock stays inside the stage at ${vp.width}x${vp.height}, and a resize holds it there`, async ({ page }) => {
    await page.setViewportSize(vp);
    await open(page);
    await dragHeader(page, 3000, 3000);
    const stage = (await page.locator(".stage-host").boundingBox())!;
    await expect.poll(async () => { const b = await box(page); return Math.round(b.x + b.width - (stage.x + stage.width)); }).toBeLessThanOrEqual(1);
    await page.setViewportSize({ width: 1280, height: 720 });
    await expect.poll(async () => { const b = await box(page); const s = (await page.locator(".stage-host").boundingBox())!; return b.x + b.width <= s.x + s.width + 1 && b.y + b.height <= s.y + s.height + 1 && b.x >= s.x - 1 && b.y >= s.y - 1; }).toBe(true);
  });
}

for (const theme of THEMES) {
  test(`axe finds nothing serious with the dock moved, ${theme} theme`, async ({ page }) => {
    await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false, query: "e2e=1", theme });
    await expect(dock(page)).toHaveAttribute("data-state", "open");
    await dragHeader(page, -250, -150);
    const bad = (await new AxeBuilder({ page }).analyze()).violations.filter((v) => v.impact === "serious" || v.impact === "critical").map((v) => `${v.id}: ${v.nodes.slice(0, 3).map((n) => n.target.join(" ")).join(" | ")}`);
    expect(bad).toEqual([]);
  });
}
