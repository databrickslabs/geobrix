// The legend's + Layers: a panel of every layer the map can draw, the step's own checked, the rest added on a check for this step only; the Genie Agent works on what is
// added; the dock follows the layers on the map. Recorded mode, the committed e2e recording.
import AxeBuilder from "@axe-core/playwright";
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, THEMES, VIEWPORTS, watch } from "./helpers";

type Mlmap = { getLayer(id: string): unknown; getLayoutProperty(id: string, p: string): unknown };
const surface = (page: Page) => page.locator(".map-surface").first();
const attr = async (page: Page, name: string) => (await surface(page).getAttribute(name)) ?? "";
const go = async (page: Page, id: string) => {
  await page.evaluate((h) => (window.location.hash = h), hashOf(id));
  await expect(page.locator(".app")).toHaveAttribute("data-step", id);
};
const panel = (page: Page) => page.locator(".lg-panel");
const sw = (page: Page, id: string) => panel(page).locator(`input[data-layer="${id}"]`);
const openPanel = async (page: Page) => {
  await page.locator(".map-legend .lg-add").click();
  await expect(panel(page)).toBeVisible();
};
const applied = (page: Page) => page.locator(".map-layer").getAttribute("data-applied").then((v) => (v ?? "").split(",").filter(Boolean));
/** The style layer is on the map and not switched off. */
const drawn = (page: Page, id: string) => page.evaluate((l) => { const m = (window as unknown as { __strataMap: Mlmap }).__strataMap; return !!m.getLayer(l) && m.getLayoutProperty(l, "visibility") !== "none"; }, id);
const serious = async (page: Page) =>
  (await new AxeBuilder({ page }).analyze()).violations.filter((v) => v.impact === "serious" || v.impact === "critical").map((v) => `${v.id}: ${v.nodes.slice(0, 3).map((n) => n.target.join(" ")).join(" | ")}`);

test("on the change step: the watersheds and the roads are added, draw, are counted in the legend, and the next step does not have them", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("ras-change"), stepByStep: false, query: "e2e=1" });
  await expect.poll(() => applied(page)).toContain("change");
  expect(await applied(page)).not.toContain("roads");
  await openPanel(page);
  // the step's own layers are checked and the others are not
  await expect(sw(page, "change")).toBeChecked();
  await expect(sw(page, "pipelines")).toBeChecked();
  await expect(sw(page, "imagery")).toBeChecked();
  // the wells of the lease are the step's own wells: the row is checked, and says so
  await expect(sw(page, "wells")).toBeChecked();
  await expect(panel(page).locator('.lg-panel-row:has(input[data-layer="wells"])')).toContainText("this lease's");
  await expect(sw(page, "watersheds")).not.toBeChecked();
  await expect(sw(page, "roads")).not.toBeChecked();
  await sw(page, "watersheds").check();
  await sw(page, "roads").check();
  await expect.poll(() => applied(page)).toEqual(expect.arrayContaining(["watersheds", "roads"]));
  await expect.poll(() => drawn(page, "strata-roads")).toBe(true);
  await expect(page.locator(".map-legend .lg-head")).toContainText("2 added");
  await expect(page.locator('.map-legend .lg-group[data-role="added"]')).toHaveText("Added");
  // what is new on the map is above the ground it stands on
  expect(await page.locator(".map-legend .lg-group").allTextContents()).toEqual(["The point of this step", "Supporting", "Added", "Context"]);
  await expect(page.locator('.map-legend li[data-layer="roads"]')).toHaveAttribute("data-role", "added");
  await expect(page.locator('.map-legend li[data-layer="watersheds"]')).toHaveAttribute("data-role", "added");
  // a step's own layer unchecked is the legend's switch
  await sw(page, "pipelines").uncheck();
  await expect(page.locator('.map-legend li[data-layer="pipelines"]')).toHaveAttribute("data-hidden", "1");
  await expect(page.locator(".map-legend .lg-head")).toContainText("1 hidden");
  await page.keyboard.press("Escape");
  await expect(panel(page)).toHaveCount(0);
  await expect(page.locator(".map-legend .lg-add")).toBeFocused();
  // the next step opens with its own layers
  await go(page, "ras-bands");
  await expect.poll(() => applied(page)).toContain("rgb_2024");
  expect(await applied(page)).not.toContain("watersheds");
  expect(await applied(page)).not.toContain("roads");
  await expect(page.locator(".map-legend .lg-head")).not.toContainText("added");
  expect(w.errors, "console errors").toEqual([]);
});

test("Reset map takes the added layers off and puts the step's own back", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-change"), stepByStep: false, query: "e2e=1" });
  await expect.poll(() => applied(page)).toContain("change");
  await openPanel(page);
  await sw(page, "roads").check();
  await sw(page, "pipelines").uncheck();
  await page.keyboard.press("Escape");
  await expect(page.locator(".map-legend .lg-head")).toContainText("1 added");
  await page.keyboard.press("/");
  await expect(page.locator(".genie-dock")).toHaveAttribute("data-state", "open");
  // the dock's Reset map shows while an answer is on the map
  await page.locator('button[data-question="q3"]').click();
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "done");
  await page.locator("button[data-reset-map]").click();
  await expect(page.locator(".map-legend .lg-head")).not.toContainText("added");
  await expect.poll(() => applied(page)).not.toContain("roads");
  await expect(page.locator('.map-legend li[data-layer="pipelines"]')).not.toHaveAttribute("data-hidden", "1");
});

test("on the Genie step: an answer of well ids brings the wells and is focused on them, and unchecking the Wells row takes both off", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false, query: "e2e=1" });
  await expect.poll(() => applied(page)).toContain("answer");
  expect(await applied(page)).not.toContain("wells");
  // the dimmed wells are the step's own: the Wells row is checked before anything is asked
  await openPanel(page);
  await expect(sw(page, "wells")).toBeChecked();
  await page.keyboard.press("Escape");
  await page.locator('button[data-question="q7"]').click();
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "done");
  await expect.poll(() => attr(page, "data-focus")).toBe("wells:16");
  await expect(page.locator('.map-legend li[data-layer="wells"] .lg-focus')).toContainText("focused by Genie Agent (16 of 16)");
  await expect(page.locator(".agent-places")).toHaveText("Focused on the map: Wells, 16 of 16 rows.");
  // and takes the layer off: the same rows are the temporary layer
  await openPanel(page);
  await sw(page, "wells").uncheck();
  await expect.poll(() => attr(page, "data-focus")).toBe("");
  expect(w.errors, "console errors").toEqual([]);
});

test("every layer the panel offers can be added, one after the other, and nothing throws where the recorded tiles do not reach", async ({ page }) => {
  const errors: string[] = [];
  page.on("pageerror", (e) => errors.push(e.message));
  await openApp(page, { hash: hashOf("ras-change"), stepByStep: false, query: "e2e=1" });
  await expect.poll(() => applied(page)).toContain("change");
  await openPanel(page);
  await expect(panel(page).getByRole("status")).toHaveCount(0);
  const ids = await panel(page).locator("input[data-layer]:not(:checked):not(:disabled)").evaluateAll((els) => els.map((e) => e.getAttribute("data-layer") ?? ""));
  expect(ids.length).toBeGreaterThan(10);
  for (const id of ids) await sw(page, id).check();
  await expect(page.locator(".map-legend .lg-head")).toContainText(`${ids.length} added`);
  // let the map ask for what it wants, then pan to the edge of the recorded window and out of it
  await page.waitForTimeout(1500);
  await page.evaluate(() => { const m = (window as unknown as { __strataMap: { jumpTo(o: unknown): void } }).__strataMap; m.jumpTo({ center: [-102.9, 31.2], zoom: 10 }); });
  await page.waitForTimeout(1500);
  expect(errors).toEqual([]);
});

test("the panel is a dialog with the focus in it: Tab stays inside, Escape closes it and returns the focus", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-change"), stepByStep: false, query: "e2e=1" });
  await expect.poll(() => applied(page)).toContain("change");
  await openPanel(page);
  await expect(panel(page)).toHaveAttribute("role", "dialog");
  expect(await page.evaluate(() => !!document.activeElement?.closest(".lg-panel"))).toBe(true);
  for (let i = 0; i < 60; i++) {
    await page.keyboard.press("Tab");
    expect(await page.evaluate(() => !!document.activeElement?.closest(".lg-panel")), `after ${i + 1} Tabs`).toBe(true);
  }
  // a switch is a keyboard switch: Space adds the layer, and the arrow keys do not step the talk
  await sw(page, "roads").focus();
  await page.keyboard.press("Space");
  await expect(sw(page, "roads")).toBeChecked();
  await page.keyboard.press("ArrowRight");
  await expect(page.locator(".app")).toHaveAttribute("data-step", "ras-change");
  await page.keyboard.press("Escape");
  await expect(panel(page)).toHaveCount(0);
  await expect(page.locator(".map-legend .lg-add")).toBeFocused();
});

for (const theme of THEMES) {
  for (const vp of VIEWPORTS) {
    test(`axe: the layers panel open, ${theme} theme, ${vp.width}x${vp.height}`, async ({ page }) => {
      await page.setViewportSize(vp);
      await openApp(page, { theme, hash: hashOf("ras-change"), stepByStep: false, query: "e2e=1" });
      await expect.poll(() => applied(page)).toContain("change");
      await openPanel(page);
      await sw(page, "roads").check();
      await expect(panel(page).locator("legend").first()).toBeVisible();
      expect(await serious(page)).toEqual([]);
    });
  }
}

test("on the 3D terrain step the layers drawn on the deck cannot be added, and say why", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-terrain"), stepByStep: false, query: "e2e=1" });
  await expect.poll(() => applied(page)).toContain("terrain");
  await openPanel(page);
  await expect(sw(page, "counties")).toBeDisabled();
  await expect(sw(page, "screening")).toBeDisabled();
  await expect(panel(page).locator("#lg-note-counties")).toHaveText("Not drawn over the 3D terrain");
  await expect(sw(page, "roads")).toBeEnabled();
});
