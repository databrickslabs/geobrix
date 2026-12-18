// The Genie Agent turns on the layers a question needs: those its subjects name when Ask is pressed, and the one its answer's ids belong to when it comes. Recorded mode, the
// committed e2e recording (the questions are the chips' own, so the recording holds their answers).
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, watch } from "./helpers";

const surface = (page: Page) => page.locator(".map-surface").first();
const attr = async (page: Page, name: string) => (await surface(page).getAttribute(name)) ?? "";
const legendIds = (page: Page) => page.locator(".map-legend li[data-layer]").evaluateAll((els) => els.map((e) => e.getAttribute("data-layer")));
const entry = (page: Page, id: string) => page.locator(`.map-legend li[data-layer="${id}"]`);
const done = (page: Page) => expect(page.locator(".agent")).toHaveAttribute("data-state", "done");

test("the Genie step opens on the basin's relief, the two leases, the wells and the pipelines; the counties are off until a question names them", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false, query: "e2e=1" });
  await expect.poll(() => legendIds(page), { timeout: 30000 }).toEqual(expect.arrayContaining(["relief_basin", "leases", "wells_dim", "pipelines_dim"]));
  expect(await legendIds(page)).not.toContain("counties");
  expect(await legendIds(page)).not.toContain("answer");
  await expect(page.locator(".map-legend .lg-head")).not.toContainText("added");
  // asking Q12 turns the counties on at Ask, under Added, for Genie's question, and the answer's cells are drawn
  await page.locator('button[data-question="q12"]').click();
  await expect(entry(page, "counties")).toHaveAttribute("data-role", "added");
  await expect(entry(page, "counties").locator(".lg-genie")).toHaveText("for Genie's question");
  await done(page);
  await expect.poll(() => attr(page, "data-answer-places")).toBe("10");
  await expect(page.locator(".map-legend .lg-head")).toContainText("added");
  // the layers Genie turned on are listed above the context
  await expect.poll(() => page.locator(".map-legend .lg-group").allTextContents()).toEqual(["Genie Agent", "Added", "Context"]);
  // Reset map takes what Genie added off again, and the neutral picture stays
  await page.locator("button[data-reset-map]").click();
  await expect.poll(() => legendIds(page)).not.toContain("counties");
  expect(await legendIds(page)).toEqual(expect.arrayContaining(["relief_basin", "leases", "wells_dim", "pipelines_dim"]));
  expect(w.errors, "console errors").toEqual([]);
});

test("on the change step, a question about gauges and watersheds turns them on, under Added, and the next step does not have them", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-change"), stepByStep: false, query: "e2e=1" });
  await expect.poll(() => legendIds(page), { timeout: 30000 }).toContain("change");
  expect(await legendIds(page)).not.toContain("gauges");
  await page.keyboard.press("/");
  await expect(page.locator(".genie-dock")).toHaveAttribute("data-state", "open");
  // the text of Q8 typed: the recording holds its answer
  const q8 = "Which stream gauges are falling right now? Give their latest reading and the HUC-12 watershed each one is in.";
  await page.locator(".genie-dock textarea").fill(q8);
  await page.getByRole("button", { name: "Ask", exact: true }).click();
  await expect(entry(page, "gauges")).toHaveAttribute("data-role", "added");
  await expect(entry(page, "watersheds")).toHaveAttribute("data-role", "added");
  await expect(entry(page, "gauges").locator(".lg-genie")).toHaveText("for Genie's question");
  await expect(entry(page, "gauges").locator("button.lg-remove")).toBeVisible();
  await done(page);
  await expect(page.locator(".map-legend .lg-head")).toContainText("2 added");
  await page.evaluate((h) => (window.location.hash = h), hashOf("ras-bands"));
  await expect(page.locator(".app")).toHaveAttribute("data-step", "ras-bands");
  await expect.poll(() => legendIds(page)).not.toContain("gauges");
  expect(await legendIds(page)).not.toContain("watersheds");
});

test("a wells answer on a map with no wells adds them under Added and focuses them", async ({ page }) => {
  // the Genie step has the dimmed wells only: Q7 names the wells and its answer carries their ids
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false, query: "e2e=1" });
  await expect.poll(() => legendIds(page), { timeout: 30000 }).toContain("wells_dim");
  expect(await legendIds(page)).not.toContain("wells");
  expect(await legendIds(page)).not.toContain("pipelines");
  await page.locator('button[data-question="q7"]').click();
  await expect(entry(page, "wells")).toHaveAttribute("data-role", "added");
  await done(page);
  await expect.poll(() => attr(page, "data-focus")).toBe("wells:16");
  await expect(entry(page, "wells").locator(".lg-focus")).toContainText("focused by Genie Agent (16 of 16)");
  // Q7 names the pipelines too: the Genie step draws them quiet, so the question brings them at full strength over the quiet ones
  await expect(entry(page, "pipelines")).toHaveAttribute("data-role", "added");
  await expect(entry(page, "pipelines_dim")).toHaveCount(1);
});

test("a wells answer on a step that draws the wells, switched off in the legend, switches them on and does not add them", async ({ page }) => {
  await openApp(page, { hash: hashOf("eng-tiles"), stepByStep: false, query: "e2e=1" });
  await page.keyboard.press("/");
  await expect(entry(page, "wells")).toBeVisible();
  await entry(page, "wells").locator("button.lg-toggle").click();
  await expect(entry(page, "wells")).toHaveAttribute("data-hidden", "1");
  await page.locator('button[data-question="q7"]').click();
  await expect(entry(page, "wells")).not.toHaveAttribute("data-hidden", "1");
  await done(page);
  await expect.poll(() => attr(page, "data-focus")).toBe("wells:16");
  // the wells are the step's own (not added); Q7 also names the roads, which the step does not draw, and those are the one layer added
  await expect(entry(page, "wells")).not.toHaveAttribute("data-role", "added");
  await expect(entry(page, "roads")).toHaveAttribute("data-role", "added");
  await expect(page.locator(".map-legend .lg-head")).toContainText("1 added");
});

test("on the Genie step the Wells row of + Layers is checked as dimmed; unchecking removes the dimmed wells, and checking brings them back", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false, query: "e2e=1" });
  await expect.poll(() => legendIds(page), { timeout: 30000 }).toContain("wells_dim");
  await page.locator(".map-legend .lg-add").click();
  const wells = page.locator('.lg-panel input[data-layer="wells"]');
  await expect(wells).toBeChecked();
  await expect(page.locator('.lg-panel-row:has(input[data-layer="wells"])')).toContainText("dimmed on this step");
  // The quiet pipelines of the step are the Pipelines row the same way.
  await expect(page.locator('.lg-panel input[data-layer="pipelines"]')).toBeChecked();
  await expect(page.locator('.lg-panel-row:has(input[data-layer="pipelines"])')).toContainText("dimmed on this step");
  // The dimmed wells are not a row of their own.
  await expect(page.locator('.lg-panel input[data-layer="wells_dim"]')).toHaveCount(0);
  // The legend still lists them, and the row follows its switch.
  await expect(entry(page, "wells_dim")).toBeVisible();
  await wells.uncheck();
  await expect(wells).not.toBeChecked();
  await expect(entry(page, "wells_dim").locator("button.lg-toggle")).toHaveAttribute("aria-checked", "false");
  await wells.check();
  await expect(wells).toBeChecked();
  await expect(entry(page, "wells_dim").locator("button.lg-toggle")).toHaveAttribute("aria-checked", "true");
  // Switching it off in the legend unchecks the row.
  await entry(page, "wells_dim").locator("button.lg-toggle").click();
  await expect(wells).not.toBeChecked();
  expect(await legendIds(page)).toContain("wells_dim");
  expect(w.errors, "console errors").toEqual([]);
});

test("Q1 on the Genie step turns on the gauges, the slope and the new ground, in the Added group above the context, and plays from the recording", async ({ page }) => {
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false, query: "e2e=1" });
  await expect.poll(() => legendIds(page), { timeout: 30000 }).toContain("wells_dim");
  await page.locator('button[data-question="q1"]').click();
  for (const id of ["gauges", "slope", "change"]) await expect(entry(page, id)).toHaveAttribute("data-role", "added");
  await done(page);
  await expect(page.locator(".map-legend .lg-group").last()).toHaveText("Context");
  expect(await page.locator(".map-legend .lg-group").allTextContents()).toEqual(expect.arrayContaining(["Added", "Context"]));
});
